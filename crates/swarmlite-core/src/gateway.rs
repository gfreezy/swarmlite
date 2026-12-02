use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use swarmlite_stack::{PathRegexpMatcher, RequestMatcher, Route};

use crate::model::{
    ClusterGatewayConfig, ClusterState, DEFAULT_GATEWAY_CACHE_ADMISSION_WINDOW_SECONDS,
    DEFAULT_GATEWAY_CACHE_AFTER_REQUESTS, DEFAULT_GATEWAY_CACHE_LOW_WATER_PERCENT,
    DEFAULT_GATEWAY_CACHE_MAX_SIZE_BYTES, DEFAULT_GATEWAY_CACHE_SQLITE_BUSY_TIMEOUT_SECONDS,
    DEFAULT_GATEWAY_CACHE_SQLITE_CLEANUP_INTERVAL_SECONDS,
    DEFAULT_GATEWAY_CACHE_SQLITE_JOURNAL_SIZE_LIMIT_BYTES,
    DEFAULT_GATEWAY_CACHE_SQLITE_MMAP_SIZE_BYTES, DEFAULT_GATEWAY_CACHE_SQLITE_READ_CONNECTIONS,
    DEFAULT_GATEWAY_CACHE_SQLITE_TOUCH_WINDOW_SECONDS, DesiredTaskState, GatewayCacheConfig,
    ObservedTaskState, RecoveredStackGateway, ServicePortKey, ServiceRecord,
};

pub use swarmlite_stack::{HttpServer, StorageConfig, routed_service_ports, storage};

const ACCESS_LOG_NAME: &str = "swarmlite_access";
const ACCESS_LOG_NAMESPACE: &str = "http.log.access.swarmlite_access";

pub fn generate(state: &ClusterState, listen: &[String]) -> HttpServer {
    swarmlite_stack::generate(
        state
            .gateway_routes
            .iter()
            .map(|(stack_key, stack)| (stack_key.as_str(), &stack.gateway)),
        listen,
        |stack_name, service_name, target_port, protocol| {
            state
                .gateway_routes
                .get(stack_name)
                .and_then(|stack| {
                    stack
                        .upstreams
                        .get(&ServicePortKey::new(service_name, target_port, protocol))
                })
                .cloned()
                .unwrap_or_default()
        },
    )
}

pub fn config(state: &ClusterState, gateway: &ClusterGatewayConfig, controller: String) -> Value {
    let mut server = generate(state, &gateway.listen);
    server.routes.insert(0, gateway_probe_route());
    let mut server = serde_json::to_value(server).expect("HTTP server serializes to JSON");
    apply_cache_runtime_config(&mut server, &gateway.cache);
    let server_object = server.as_object_mut().expect("HTTP server is an object");
    if gateway.logging.access.enabled == Some(true) {
        server_object.insert(
            "logs".to_owned(),
            json!({ "default_logger_name": ACCESS_LOG_NAME }),
        );
    }
    if let Some(seconds) = gateway.http.timeouts.read_header_seconds {
        server_object.insert("read_header_timeout".to_owned(), duration(seconds));
    }
    if let Some(seconds) = gateway.http.timeouts.read_body_seconds {
        server_object.insert("read_timeout".to_owned(), duration(seconds));
    }
    if let Some(seconds) = gateway.http.timeouts.write_seconds {
        server_object.insert("write_timeout".to_owned(), duration(seconds));
    }
    if let Some(seconds) = gateway.http.timeouts.idle_seconds {
        server_object.insert("idle_timeout".to_owned(), duration(seconds));
    }
    if let Some(bytes) = gateway.http.max_header_bytes {
        server_object.insert("max_header_bytes".to_owned(), json!(bytes));
    }
    if let Some(enabled) = gateway.http.http3_enabled {
        let protocols = if enabled {
            json!(["h1", "h2", "h3"])
        } else {
            json!(["h1", "h2"])
        };
        server_object.insert("protocols".to_owned(), protocols);
    }

    let storage = storage(controller);
    let mut http = json!({
        "servers": {
            "swarmlite": server
        }
    });
    let http_object = http.as_object_mut().expect("HTTP app is an object");
    if gateway.metrics.enabled == Some(true) {
        let mut metrics = serde_json::Map::new();
        if let Some(per_host) = gateway.metrics.per_host {
            metrics.insert("per_host".to_owned(), json!(per_host));
        }
        http_object.insert("metrics".to_owned(), Value::Object(metrics));
    }
    if let Some(seconds) = gateway.shutdown.grace_period_seconds {
        http_object.insert("grace_period".to_owned(), duration(seconds));
    }
    let mut apps = json!({ "http": http });
    let tcp_routes = state
        .gateway_routes
        .iter()
        .flat_map(|(stack_name, stack)| {
            stack.gateway.tcp_routes.iter().map(move |route| {
                let upstreams = stack
                    .upstreams
                    .get(&ServicePortKey::tcp(
                        &route.backend.service,
                        route.backend.port,
                    ))
                    .cloned()
                    .unwrap_or_default();
                json!({
                    "id": format!("{stack_name}:{}", route.listen),
                    "listen": format!(":{}", route.listen),
                    "upstreams": upstreams,
                })
            })
        })
        .collect::<Vec<_>>();
    if !tcp_routes.is_empty() {
        apps["swarmlite_tcp"] = json!({ "routes": tcp_routes });
    }

    let mut config = json!({
        "admin": {
            "listen": "0.0.0.0:2019",
            "config": { "persist": true }
        },
        "storage": storage,
        "apps": apps
    });
    if let Some(logging) = logging_config(gateway) {
        config
            .as_object_mut()
            .expect("Caddy config is an object")
            .insert("logging".to_owned(), logging);
    }
    config
}

/// The deploy route is independent of application stacks and precedes their
/// redirects/catch-alls. No admin credential is injected into this proxy.
pub fn config_with_deployment(
    state: &ClusterState,
    gateway: &ClusterGatewayConfig,
    controller: String,
    deploy_port: u16,
) -> Value {
    let mut value = config(state, gateway, controller.clone());
    let mut upstream = url::Url::parse(&controller).expect("validated controller URL");
    upstream
        .set_port(Some(deploy_port))
        .expect("HTTP controller URL supports a port");
    let address = match upstream.host().expect("controller URL has a host") {
        url::Host::Ipv6(host) => format!("[{host}]:{deploy_port}"),
        host => format!("{host}:{deploy_port}"),
    };
    let mut proxy = json!({
        "@id": "swarmlite-system-deploy",
        "match": [{"protocol": "http", "path_regexp": {"pattern": "^/v1/deploy(/|$)"}}],
        "handle": [{"handler": "reverse_proxy", "upstreams": [{"dial": address}], "transport": {"protocol": "http", "dial_timeout": 5_000_000_000_u64}}],
        "terminal": true
    });
    let mut deployment_routes = Vec::new();
    if let Some(domain) = gateway.deploy.domain.as_deref() {
        proxy["match"][0]["protocol"] = json!("https");
        proxy["match"][0]["host"] = json!([domain]);
        deployment_routes.push(json!({
            "@id": "swarmlite-system-deploy-http-denied",
            "match": [{"protocol": "http", "path_regexp": {"pattern": "^/v1/deploy(/|$)"}}],
            "handle": [{"handler": "static_response", "status_code": 403, "body": "Deployment requires HTTPS.\n"}],
            "terminal": true
        }));
        // A business HTTP-only route must not suppress the system domain's
        // automatic certificate management.
        if let Some(skip) =
            value["apps"]["http"]["servers"]["swarmlite"]["automatic_https"]["skip"].as_array_mut()
        {
            skip.retain(|host| host.as_str() != Some(domain));
        }
    }
    deployment_routes.push(proxy);
    // Reserve the namespace even for wrong HTTPS hosts or unsupported protocols.
    deployment_routes.push(json!({
        "@id": "swarmlite-system-deploy-unmatched",
        "match": [{"path_regexp": {"pattern": "^/v1/deploy(/|$)"}}],
        "handle": [{"handler": "static_response", "status_code": 404}],
        "terminal": true
    }));
    value["apps"]["http"]["servers"]["swarmlite"]["routes"]
        .as_array_mut()
        .expect("generated routes")
        .splice(0..0, deployment_routes);
    value
}

fn apply_cache_runtime_config(value: &mut Value, cache: &GatewayCacheConfig) {
    match value {
        Value::Array(values) => {
            for value in values {
                apply_cache_runtime_config(value, cache);
            }
        }
        Value::Object(object) => {
            if object.get("handler").and_then(Value::as_str) == Some("cache") {
                object.insert(
                    "max_size_bytes".to_owned(),
                    json!(
                        cache
                            .max_size_bytes
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_MAX_SIZE_BYTES)
                    ),
                );
                object.insert(
                    "low_water_percent".to_owned(),
                    json!(
                        cache
                            .low_water_percent
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_LOW_WATER_PERCENT)
                    ),
                );
                object.insert(
                    "admission_window".to_owned(),
                    duration(
                        cache
                            .admission
                            .window_seconds
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_ADMISSION_WINDOW_SECONDS),
                    ),
                );
                object.insert(
                    "cache_after_requests".to_owned(),
                    json!(
                        cache
                            .admission
                            .cache_after_requests
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_AFTER_REQUESTS)
                    ),
                );
                object.insert(
                    "touch_window".to_owned(),
                    duration(
                        cache
                            .sqlite
                            .touch_window_seconds
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_TOUCH_WINDOW_SECONDS),
                    ),
                );
                if let Some(value) = cache.sqlite.cache_size_kib {
                    object.insert("cache_size_kib".to_owned(), json!(value));
                }
                object.insert(
                    "mmap_size_bytes".to_owned(),
                    json!(
                        cache
                            .sqlite
                            .mmap_size_bytes
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_MMAP_SIZE_BYTES)
                    ),
                );
                object.insert(
                    "read_connections".to_owned(),
                    json!(
                        cache
                            .sqlite
                            .read_connections
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_READ_CONNECTIONS)
                    ),
                );
                object.insert(
                    "busy_timeout".to_owned(),
                    duration(
                        cache
                            .sqlite
                            .busy_timeout_seconds
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_BUSY_TIMEOUT_SECONDS),
                    ),
                );
                object.insert(
                    "cleanup_interval".to_owned(),
                    duration(
                        cache
                            .sqlite
                            .cleanup_interval_seconds
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_CLEANUP_INTERVAL_SECONDS),
                    ),
                );
                object.insert(
                    "journal_size_limit".to_owned(),
                    json!(
                        cache
                            .sqlite
                            .journal_size_limit_bytes
                            .unwrap_or(DEFAULT_GATEWAY_CACHE_SQLITE_JOURNAL_SIZE_LIMIT_BYTES)
                    ),
                );
            }
            for value in object.values_mut() {
                apply_cache_runtime_config(value, cache);
            }
        }
        _ => {}
    }
}

fn duration(seconds: u64) -> Value {
    Value::String(format!("{seconds}s"))
}

fn logging_config(gateway: &ClusterGatewayConfig) -> Option<Value> {
    let runtime_level = gateway.logging.runtime.level;
    let access_enabled = gateway.logging.access.enabled == Some(true);
    if runtime_level.is_none() && !access_enabled {
        return None;
    }

    let mut default_log =
        serde_json::Map::from_iter([("writer".to_owned(), json!({ "output": "stderr" }))]);
    if let Some(level) = runtime_level {
        default_log.insert("level".to_owned(), json!(level.as_caddy_str()));
    }

    let mut logs = serde_json::Map::new();
    if access_enabled {
        default_log.insert("exclude".to_owned(), json!([ACCESS_LOG_NAMESPACE]));
        let mut access_log = serde_json::Map::from_iter([
            ("writer".to_owned(), json!({ "output": "stdout" })),
            ("include".to_owned(), json!([ACCESS_LOG_NAMESPACE])),
        ]);
        if let Some(format) = gateway.logging.access.format {
            access_log.insert(
                "encoder".to_owned(),
                json!({ "format": format.as_caddy_str() }),
            );
        }
        if gateway.logging.access.sampling.enabled == Some(true) {
            let mut sampling =
                serde_json::Map::from_iter([("interval".to_owned(), json!(1_000_000_000_u64))]);
            if let Some(first) = gateway.logging.access.sampling.first {
                sampling.insert("first".to_owned(), json!(first));
            }
            if let Some(thereafter) = gateway.logging.access.sampling.thereafter {
                sampling.insert("thereafter".to_owned(), json!(thereafter));
            }
            access_log.insert("sampling".to_owned(), Value::Object(sampling));
        }
        logs.insert(ACCESS_LOG_NAME.to_owned(), Value::Object(access_log));
    }
    logs.insert("default".to_owned(), Value::Object(default_log));
    Some(json!({ "logs": logs }))
}

fn gateway_probe_route() -> Route {
    Route {
        id: "swarmlite-gateway-owner-probe".to_owned(),
        matchers: vec![RequestMatcher {
            host: Vec::new(),
            protocol: "http",
            path_regexp: Some(PathRegexpMatcher {
                pattern: r"^/\.well-known/swarmlite/gateway-owner$".to_owned(),
            }),
        }],
        handle: vec![json!({ "handler": "swarmlite_gateway_probe" })],
        terminal: true,
    }
}

pub fn replace_stack_route(state: &mut ClusterState, stack_name: &str) -> bool {
    let next = stack_fragment(state, stack_name);
    match next {
        Some(next) if state.gateway_routes.get(stack_name) != Some(&next) => {
            state.gateway_routes.insert(stack_name.to_owned(), next);
            true
        }
        Some(_) => false,
        None => state.gateway_routes.remove(stack_name).is_some(),
    }
}

/// Refresh route fragments only after every currently running routed Task has
/// reported its node identity. This preserves recovered last-known-good
/// upstreams during Controller startup while Agents are still reconnecting.
pub fn refresh_ready_stack_routes(state: &mut ClusterState) -> bool {
    let stack_names = state.stacks.keys().cloned().collect::<Vec<_>>();
    let mut changed = false;
    for stack_name in stack_names {
        let Some(stack) = state.stacks.get(&stack_name) else {
            continue;
        };
        let routed_services = stack
            .gateway
            .http_routes
            .iter()
            .flat_map(|route| &route.rules)
            .filter_map(|rule| rule.backend.service.as_deref())
            .chain(
                stack
                    .gateway
                    .tcp_routes
                    .iter()
                    .map(|route| route.backend.service.as_str()),
            )
            .map(|service| format!("{stack_name}.{service}"))
            .collect::<BTreeSet<_>>();
        let all_running_tasks_reported = state
            .tasks
            .values()
            .filter(|task| {
                routed_services.contains(&task.service_id)
                    && task.desired == DesiredTaskState::Running
            })
            .all(|task| state.nodes.contains_key(&task.node_id));
        if all_running_tasks_reported {
            changed |= replace_stack_route(state, &stack_name);
        }
    }
    changed
}

fn stack_fragment(state: &ClusterState, stack_name: &str) -> Option<RecoveredStackGateway> {
    let stack = state.stacks.get(stack_name)?;
    if !stack.gateway.has_routes() {
        return None;
    }
    let mut upstreams = BTreeMap::new();
    let keys = stack
        .gateway
        .http_routes
        .iter()
        .flat_map(|route| &route.rules)
        .filter_map(|rule| {
            rule.backend.service.as_deref().map(|service| {
                ServicePortKey::new(service, rule.backend.port, rule.backend.protocol)
            })
        })
        .chain(
            stack
                .gateway
                .tcp_routes
                .iter()
                .map(|route| ServicePortKey::tcp(&route.backend.service, route.backend.port)),
        );
    for key in keys {
        let service_name = &key.service;
        let service_id = format!("{stack_name}.{service_name}");
        let addresses = state
            .tasks
            .values()
            .filter(|task| {
                task.service_id == service_id
                    && task.desired == DesiredTaskState::Running
                    && task.observed == ObservedTaskState::Healthy
                    && !state.service_operations.values().any(|op| {
                        op.restarting_task(&task.id)
                            && op
                                .tasks
                                .iter()
                                .find(|target| !target.completed)
                                .is_some_and(|target| target.task_id == task.id)
                    })
            })
            .filter_map(|task| {
                let node = state.nodes.get(&task.node_id)?;
                let port = task
                    .ports
                    .iter()
                    .find(|port| port.target == key.target_port && port.protocol == "tcp")?;
                Some(format!(
                    "{}:{}",
                    format_host(&node.address),
                    port.published?
                ))
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        upstreams.insert(key, addresses);
    }
    Some(RecoveredStackGateway {
        gateway: stack.gateway.clone(),
        upstreams,
    })
}

pub fn service_ports(state: &ClusterState, service: &ServiceRecord) -> BTreeSet<u16> {
    state
        .stacks
        .get(&service.stack)
        .map(|stack| routed_service_ports(&stack.gateway, &service.name))
        .unwrap_or_default()
}

pub fn is_service_routed(state: &ClusterState, service: &ServiceRecord) -> bool {
    !service_ports(state, service).is_empty()
}

pub fn is_service_http_routed(state: &ClusterState, service: &ServiceRecord) -> bool {
    state.stacks.get(&service.stack).is_some_and(|stack| {
        !swarmlite_stack::http_routed_service_ports(&stack.gateway, &service.name).is_empty()
    })
}

fn format_host(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::model::{
        NodeRecord, PortBinding, ServicePort, ServiceSpec, StackRecord, TaskRecord,
    };
    use swarmlite_stack::parse_stack;

    use super::*;

    fn gateway_with_listen(listen: &[&str]) -> ClusterGatewayConfig {
        ClusterGatewayConfig {
            listen: listen.iter().map(|value| (*value).to_owned()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn resolves_only_healthy_running_internal_tasks() {
        let parsed = parse_stack(
            r#"
services:
  web:
    image: nginx
    expose: [80]
x-swarmlite:
  http_routes:
    - hostnames: [example.com]
      rules:
        - backend: { service: web, port: 80 }
"#,
        )
        .unwrap();
        let mut state = ClusterState::default();
        state.stacks.insert(
            "demo".into(),
            StackRecord {
                name: "demo".into(),
                applied_at_unix_ms: 1,
                services: vec!["demo.web".into()],
                gateway: parsed.gateway,
                deployment: None,
                deployment_history: BTreeMap::new(),
                last_healthy_snapshot: None,
            },
        );
        state.services.insert("demo.web".into(), service());
        state
            .nodes
            .insert("node-a".into(), node("node-a", "10.0.0.21"));
        state
            .nodes
            .insert("node-b".into(), node("node-b", "2001:db8::2"));
        state.tasks.insert(
            "healthy".into(),
            task(
                "healthy",
                "node-a",
                DesiredTaskState::Running,
                ObservedTaskState::Healthy,
                20_001,
            ),
        );
        state.tasks.insert(
            "starting".into(),
            task(
                "starting",
                "node-b",
                DesiredTaskState::Running,
                ObservedTaskState::Starting,
                20_002,
            ),
        );
        let mut unresolved = task(
            "unresolved",
            "node-b",
            DesiredTaskState::Running,
            ObservedTaskState::Healthy,
            20_003,
        );
        unresolved.ports[0].published = None;
        state.tasks.insert("unresolved".into(), unresolved);
        assert!(replace_stack_route(&mut state, "demo"));

        let value = serde_json::to_value(generate(&state, &[":80".into(), ":443".into()])).unwrap();
        let proxy = value["routes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|route| route["handle"].as_array().into_iter().flatten())
            .find(|handler| handler["handler"] == "reverse_proxy")
            .unwrap();
        assert_eq!(
            proxy["upstreams"],
            serde_json::json!([{"dial": "10.0.0.21:20001"}])
        );
    }

    #[test]
    fn keeps_cache_configuration_inside_cached_routes() {
        let uncached = config(
            &ClusterState::default(),
            &gateway_with_listen(&[":80"]),
            "controller".into(),
        );
        assert!(uncached["apps"].get("cache").is_none());

        let parsed = parse_stack(
            r#"
services:
  web:
    image: nginx
    expose: [80]
x-swarmlite:
  http_routes:
    - hostnames: [example.com]
      rules:
        - cache:
            ttl: 5m
          backend: { service: web }
"#,
        )
        .unwrap();
        let mut state = ClusterState::default();
        state.stacks.insert(
            "demo".into(),
            StackRecord {
                name: "demo".into(),
                applied_at_unix_ms: 1,
                services: vec!["demo.web".into()],
                gateway: parsed.gateway,
                deployment: None,
                deployment_history: BTreeMap::new(),
                last_healthy_snapshot: None,
            },
        );
        assert!(replace_stack_route(&mut state, "demo"));

        let mut gateway = gateway_with_listen(&[":80"]);
        gateway.cache.max_size_bytes = Some(2_147_483_648);
        gateway.cache.low_water_percent = Some(80);
        gateway.cache.admission.window_seconds = Some(120);
        gateway.cache.admission.cache_after_requests = Some(4);
        gateway.cache.sqlite.touch_window_seconds = Some(180);
        gateway.cache.sqlite.cache_size_kib = Some(8_192);
        gateway.cache.sqlite.mmap_size_bytes = Some(0);
        gateway.cache.sqlite.read_connections = Some(6);
        gateway.cache.sqlite.busy_timeout_seconds = Some(3);
        gateway.cache.sqlite.cleanup_interval_seconds = Some(60);
        gateway.cache.sqlite.journal_size_limit_bytes = Some(33_554_432);
        let cached = config(&state, &gateway, "controller".into());
        assert!(cached["apps"].get("cache").is_none());
        let cache = cached["apps"]["http"]["servers"]["swarmlite"]["routes"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|route| route["handle"].as_array().into_iter().flatten())
            .find(|handler| handler["handler"] == "cache")
            .unwrap();
        assert_eq!(cache["path"], "/cache/native-v1/cache.db");
        assert_eq!(cache["max_size_bytes"], 2_147_483_648_u64);
        assert_eq!(cache["low_water_percent"], 80);
        assert_eq!(cache["admission_window"], "120s");
        assert_eq!(cache["cache_after_requests"], 4);
        assert_eq!(cache["touch_window"], "180s");
        assert_eq!(cache["cache_size_kib"], 8_192);
        assert_eq!(cache["mmap_size_bytes"], 0);
        assert_eq!(cache["read_connections"], 6);
        assert_eq!(cache["busy_timeout"], "3s");
        assert_eq!(cache["cleanup_interval"], "60s");
        assert_eq!(cache["journal_size_limit"], 33_554_432);
    }

    #[test]
    fn deployment_route_is_http_only_terminal_and_precedes_application_routes() {
        let value = config_with_deployment(
            &ClusterState::default(),
            &gateway_with_listen(&[":80", ":443"]),
            "http://10.0.0.5:17080".into(),
            17082,
        );
        let route = &value["apps"]["http"]["servers"]["swarmlite"]["routes"][0];
        assert_eq!(route["@id"], "swarmlite-system-deploy");
        assert_eq!(route["match"][0]["protocol"], "http");
        assert!(route["match"][0].get("host").is_none());
        assert_eq!(route["handle"][0]["upstreams"][0]["dial"], "10.0.0.5:17082");
        assert_eq!(route["terminal"], true);
        assert!(route["handle"][0].get("headers").is_none());
        assert!(route["handle"][0].get("lb_try_duration").is_none());
        assert_eq!(
            value["apps"]["http"]["servers"]["swarmlite"]["routes"][1]["@id"],
            "swarmlite-system-deploy-unmatched"
        );
        let ipv6 = config_with_deployment(
            &ClusterState::default(),
            &gateway_with_listen(&[":80"]),
            "http://[fd00::5]:17080".into(),
            18082,
        );
        assert_eq!(
            ipv6["apps"]["http"]["servers"]["swarmlite"]["routes"][0]["handle"][0]["upstreams"][0]
                ["dial"],
            "[fd00::5]:18082"
        );
    }

    #[test]
    fn deployment_domain_requires_https_and_reserves_the_namespace_for_every_host() {
        let mut gateway = gateway_with_listen(&[":80", ":443"]);
        gateway.deploy.domain = Some("deploy.example.com".into());
        let state = ClusterState::default();
        let original = config(&state, &gateway, "http://10.0.0.5:17080".into());
        let value = config_with_deployment(&state, &gateway, "http://10.0.0.5:17080".into(), 17082);
        let server = &value["apps"]["http"]["servers"]["swarmlite"];
        assert_eq!(server["listen"], json!([":80", ":443"]));
        assert_eq!(server["automatic_https"]["disable_redirects"], true);
        let routes = server["routes"].as_array().unwrap();
        let deny = &routes[0];
        assert_eq!(deny["match"][0]["protocol"], "http");
        assert!(deny["match"][0].get("host").is_none());
        assert_eq!(deny["handle"][0]["handler"], "static_response");
        assert_eq!(deny["handle"][0]["status_code"], 403);
        assert!(deny["handle"][0].get("headers").is_none());
        let proxy = &routes[1];
        assert_eq!(proxy["match"][0]["protocol"], "https");
        assert_eq!(proxy["match"][0]["host"], json!(["deploy.example.com"]));
        assert_eq!(proxy["handle"][0]["upstreams"][0]["dial"], "10.0.0.5:17082");
        assert_eq!(routes[2]["handle"][0]["status_code"], 404);
        assert!(routes[2]["match"][0].get("host").is_none());
        assert!(routes[2]["match"][0].get("protocol").is_none());
        for route in &routes[..3] {
            assert_eq!(route["terminal"], true);
            assert_eq!(
                route["match"][0]["path_regexp"]["pattern"],
                "^/v1/deploy(/|$)"
            );
        }
        assert_eq!(
            &routes[3..],
            original["apps"]["http"]["servers"]["swarmlite"]["routes"]
                .as_array()
                .unwrap()
        );
    }

    #[test]
    fn http_only_business_routes_do_not_disable_the_deployment_certificate() {
        let mut gateway = ClusterGatewayConfig::default();
        gateway.deploy.domain = Some("deploy.example.com".into());
        let mut state = ClusterState::default();
        state.gateway_routes.insert(
            "business".into(),
            RecoveredStackGateway {
                gateway: serde_json::from_value(json!({
                    "tls": "disabled", "http": "serve",
                    "http_routes": [{"hostnames": ["deploy.example.com", "http.example.com"],
                        "rules": [{"backend": {"host": "upstream.example.com", "port": 80}}]}]
                }))
                .unwrap(),
                upstreams: BTreeMap::new(),
            },
        );
        let original = config(&state, &gateway, "http://10.0.0.5:17080".into());
        assert_eq!(
            original["apps"]["http"]["servers"]["swarmlite"]["automatic_https"]["skip"],
            json!(["deploy.example.com", "http.example.com"])
        );
        let value = config_with_deployment(&state, &gateway, "http://10.0.0.5:17080".into(), 17082);
        assert_eq!(
            value["apps"]["http"]["servers"]["swarmlite"]["automatic_https"]["skip"],
            json!(["http.example.com"])
        );
        assert_eq!(
            &value["apps"]["http"]["servers"]["swarmlite"]["routes"]
                .as_array()
                .unwrap()[3..],
            original["apps"]["http"]["servers"]["swarmlite"]["routes"]
                .as_array()
                .unwrap()
        );
    }

    #[test]
    fn gateway_owner_probe_precedes_user_routes_and_uses_http_only() {
        let value = config(
            &ClusterState::default(),
            &gateway_with_listen(&[":80", ":443"]),
            "http://controller:17080".into(),
        );
        let route = &value["apps"]["http"]["servers"]["swarmlite"]["routes"][0];
        assert_eq!(route["@id"], "swarmlite-gateway-owner-probe");
        assert_eq!(route["match"][0]["protocol"], "http");
        assert_eq!(
            route["match"][0]["path_regexp"]["pattern"],
            r"^/\.well-known/swarmlite/gateway-owner$"
        );
        assert!(route["match"][0].get("host").is_none());
        assert_eq!(route["handle"][0]["handler"], "swarmlite_gateway_probe");
        assert_eq!(route["terminal"], true);
        assert_eq!(value["storage"]["gateway_id_env"], "SWARMLITE_GATEWAY_ID");
        assert_eq!(value["storage"]["probe_timeout"], "2s");
        assert_eq!(value["storage"]["owner_cache_ttl"], "1m");
    }

    #[test]
    fn renders_gateway_metrics_logging_timeouts_and_protocols() {
        let mut gateway = gateway_with_listen(&[":80", ":443"]);
        gateway.metrics.enabled = Some(true);
        gateway.metrics.per_host = Some(false);
        gateway.logging.runtime.level = Some(crate::model::GatewayLogLevel::Warn);
        gateway.logging.access.enabled = Some(true);
        gateway.logging.access.format = Some(crate::model::GatewayAccessLogFormat::Json);
        gateway.logging.access.sampling.enabled = Some(true);
        gateway.logging.access.sampling.first = Some(0);
        gateway.logging.access.sampling.thereafter = Some(25);
        gateway.shutdown.grace_period_seconds = Some(0);
        gateway.http.timeouts.read_header_seconds = Some(0);
        gateway.http.timeouts.read_body_seconds = Some(30);
        gateway.http.timeouts.write_seconds = Some(45);
        gateway.http.timeouts.idle_seconds = Some(300);
        gateway.http.max_header_bytes = Some(0);
        gateway.http.http3_enabled = Some(false);

        let value = config(&ClusterState::default(), &gateway, "controller".into());
        let http = &value["apps"]["http"];
        let server = &http["servers"]["swarmlite"];
        assert_eq!(http["metrics"]["per_host"], false);
        assert_eq!(http["grace_period"], "0s");
        assert_eq!(server["read_header_timeout"], "0s");
        assert_eq!(server["read_timeout"], "30s");
        assert_eq!(server["write_timeout"], "45s");
        assert_eq!(server["idle_timeout"], "300s");
        assert_eq!(server["max_header_bytes"], 0);
        assert_eq!(server["protocols"], json!(["h1", "h2"]));
        assert_eq!(server["logs"]["default_logger_name"], ACCESS_LOG_NAME);

        let logs = &value["logging"]["logs"];
        assert_eq!(logs["default"]["writer"]["output"], "stderr");
        assert_eq!(logs["default"]["level"], "WARN");
        assert_eq!(logs["default"]["exclude"], json!([ACCESS_LOG_NAMESPACE]));
        assert_eq!(logs[ACCESS_LOG_NAME]["writer"]["output"], "stdout");
        assert_eq!(
            logs[ACCESS_LOG_NAME]["include"],
            json!([ACCESS_LOG_NAMESPACE])
        );
        assert_eq!(logs[ACCESS_LOG_NAME]["encoder"]["format"], "json");
        assert_eq!(
            logs[ACCESS_LOG_NAME]["sampling"],
            json!({ "interval": 1_000_000_000_u64, "first": 0, "thereafter": 25 })
        );
    }

    #[test]
    fn omits_unset_optional_gateway_fields() {
        let value = config(
            &ClusterState::default(),
            &gateway_with_listen(&[":80"]),
            "controller".into(),
        );
        let http = &value["apps"]["http"];
        let server = &http["servers"]["swarmlite"];
        assert!(http.get("metrics").is_none());
        assert!(http.get("grace_period").is_none());
        assert!(server.get("read_header_timeout").is_none());
        assert!(server.get("logs").is_none());
        assert!(server.get("protocols").is_none());
        assert!(value.get("logging").is_none());
        assert_eq!(value["apps"].as_object().unwrap().len(), 1);
        assert!(value["apps"].get("swarmlite_tcp").is_none());
    }

    #[test]
    fn optional_tcp_extensions_leave_http_config_and_v1_recovery_unchanged() {
        let yaml = "services:\n  web: {image: nginx, expose: [80]}\nx-swarmlite:\n  http_routes:\n    - hostnames: [example.com]\n      rules: [{backend: {service: web, port: 80}}]\n";
        let parsed = parse_stack(yaml).unwrap();
        let fragment = RecoveredStackGateway {
            gateway: parsed.gateway,
            upstreams: BTreeMap::from([(
                ServicePortKey::new("web", 80, swarmlite_stack::HttpBackendProtocol::Http),
                vec!["10.0.0.21:20001".into()],
            )]),
        };
        let mut state = ClusterState::default();
        state.gateway_routes.insert("demo".into(), fragment);
        let settings = gateway_with_listen(&[":80", ":443"]);
        let expected_config = config(&state, &settings, "controller".into());
        let expected_snapshot =
            crate::model::GatewayRecoverySnapshot::new("cluster", 7, state.gateway_routes.clone());
        assert!(expected_config["apps"].get("swarmlite_tcp").is_none());
        assert_eq!(expected_snapshot.format_version, 1);
        for extension in [
            "  tcp_routes: []\n",
            "  tcp_routes: null\n",
            "  future_gateway_option: {enabled: true}\n",
        ] {
            state.gateway_routes.get_mut("demo").unwrap().gateway =
                parse_stack(&format!("{yaml}{extension}")).unwrap().gateway;
            assert_eq!(
                config(&state, &settings, "controller".into()),
                expected_config
            );
            let snapshot = crate::model::GatewayRecoverySnapshot::new(
                "cluster",
                7,
                state.gateway_routes.clone(),
            );
            assert_eq!(snapshot, expected_snapshot);
            let value = serde_json::to_value(snapshot).unwrap();
            assert!(
                value["stacks"]["demo"]["gateway"]
                    .get("tcp_routes")
                    .is_none()
            );
        }
    }

    #[test]
    fn tcp_routes_resolve_healthy_endpoints_update_to_zero_and_round_trip_recovery() {
        let parsed = parse_stack(
            r#"
services:
  web: { image: nginx, expose: [80] }
x-swarmlite:
  tcp_routes:
    - listen: 8099
      backend: {service: web, port: 80}
"#,
        )
        .unwrap();
        let mut state = ClusterState::default();
        state.stacks.insert(
            "demo".into(),
            StackRecord {
                name: "demo".into(),
                applied_at_unix_ms: 1,
                services: vec!["demo.web".into()],
                gateway: parsed.gateway,
                deployment: None,
                deployment_history: BTreeMap::new(),
                last_healthy_snapshot: None,
            },
        );
        state
            .nodes
            .insert("node-a".into(), node("node-a", "10.0.0.21"));
        state
            .nodes
            .insert("node-b".into(), node("node-b", "2001:db8::2"));
        state.tasks.insert(
            "a".into(),
            task(
                "a",
                "node-a",
                DesiredTaskState::Running,
                ObservedTaskState::Healthy,
                20001,
            ),
        );
        state.tasks.insert(
            "b".into(),
            task(
                "b",
                "node-b",
                DesiredTaskState::Running,
                ObservedTaskState::Healthy,
                20002,
            ),
        );
        state.tasks.insert(
            "bad".into(),
            task(
                "bad",
                "node-b",
                DesiredTaskState::Running,
                ObservedTaskState::Failed,
                20003,
            ),
        );
        assert!(refresh_ready_stack_routes(&mut state));
        let value = config(&state, &gateway_with_listen(&[":80"]), "controller".into());
        assert_eq!(
            value["apps"]["swarmlite_tcp"]["routes"][0],
            json!({
                "id": "demo:8099", "listen": ":8099", "upstreams": ["10.0.0.21:20001", "[2001:db8::2]:20002"]
            })
        );
        assert!(is_service_routed(&state, &service()));
        assert!(!is_service_http_routed(&state, &service()));
        let snapshot =
            crate::model::GatewayRecoverySnapshot::new("cluster", 1, state.gateway_routes.clone());
        assert_eq!(snapshot.format_version, 2);
        snapshot.validate_for_cluster("cluster").unwrap();
        let encoded = serde_json::to_vec(&snapshot).unwrap();
        let recovered: crate::model::GatewayRecoverySnapshot =
            serde_json::from_slice(&encoded).unwrap();
        assert_eq!(snapshot, recovered);
        let mut incompatible = recovered.clone();
        incompatible.format_version = 1;
        assert!(incompatible.validate_for_cluster("cluster").is_err());
        let mut duplicate = recovered;
        duplicate
            .stacks
            .insert("other".into(), duplicate.stacks["demo"].clone());
        assert!(duplicate.validate_for_cluster("cluster").is_err());
        for task in state.tasks.values_mut() {
            task.observed = ObservedTaskState::Failed;
        }
        assert!(refresh_ready_stack_routes(&mut state));
        let value = config(&state, &gateway_with_listen(&[":80"]), "controller".into());
        assert_eq!(
            value["apps"]["swarmlite_tcp"]["routes"][0]["upstreams"],
            json!([])
        );
        state
            .stacks
            .get_mut("demo")
            .unwrap()
            .gateway
            .tcp_routes
            .clear();
        assert!(refresh_ready_stack_routes(&mut state));
        assert!(!state.gateway_routes.contains_key("demo"));
    }

    fn service() -> ServiceRecord {
        ServiceRecord {
            job_cursor: None,
            id: "demo.web".into(),
            stack: "demo".into(),
            name: "web".into(),
            revision: 1,
            spec: ServiceSpec {
                image: "nginx".into(),
                pull_policy: Default::default(),
                command: Vec::new(),
                entrypoint: Vec::new(),
                environment: Vec::new(),
                expose: Vec::new(),
                ports: vec![ServicePort {
                    target: 80,
                    published: None,
                    protocol: "tcp".into(),
                }],
                volumes: Vec::new(),
                configs: Vec::new(),
                container_labels: BTreeMap::new(),
                service_labels: BTreeMap::new(),
                healthcheck: None,
                replicas: 1,
                constraints: Vec::new(),
                max_replicas_per_node: None,
                max_surge: 1,
                stop_grace_period_seconds: 10,
                stop_signal: None,
                container: Default::default(),
                job: None,
            },
            deleted: false,
        }
    }

    fn node(id: &str, address: &str) -> NodeRecord {
        NodeRecord {
            supports_service_operations: false,
            metrics: None,
            supports_jobs: true,
            id: id.into(),
            address: address.into(),
            swarmlite_version: None,
            labels: BTreeMap::new(),
            cpu_millis: 1000,
            memory_bytes: 1024,
            port_range_start: 20_000,
            port_range_end: 29_999,
            gateway_enabled: false,
        }
    }

    fn task(
        id: &str,
        node_id: &str,
        desired: DesiredTaskState,
        observed: ObservedTaskState,
        published: u16,
    ) -> TaskRecord {
        TaskRecord {
            image_id: None,
            job: None,
            id: id.into(),
            service_id: "demo.web".into(),
            revision: 1,
            slot: 0,
            node_id: node_id.into(),
            desired,
            observed,
            ports: vec![PortBinding {
                target: 80,
                published: Some(published),
                protocol: "tcp".into(),
            }],
            config_digests: Vec::new(),
            container_id: None,
            drain_until_unix_ms: None,
            applied_generation: None,
            reconcile_error: None,
        }
    }
}
