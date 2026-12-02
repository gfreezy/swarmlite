use super::*;

impl Controller {
    pub(super) async fn heartbeat(
        &self,
        node_id: &str,
        heartbeat: NodeHeartbeat,
    ) -> Result<HeartbeatResponse, ControllerError> {
        let NodeHeartbeat {
            mut node,
            tasks,
            task_inventory_error,
            task_results,
            task_progress,
            image_results,
            image_progress,
            gateway: gateway_report,
        } = heartbeat;
        if node_id != node.id {
            return Err(ControllerError::Invalid(
                "node ID in path and request body differ".to_owned(),
            ));
        }
        let mut inner = self.inner.lock().await;
        let previous = inner.state.clone();
        let mut changed = false;
        let mut soft_changed = false;
        let (gateway_enabled, desired_labels) = {
            let member = inner.state.members.get_mut(node_id).ok_or_else(|| {
                ControllerError::Invalid("node must join before sending heartbeats".to_owned())
            })?;
            if member.address != node.address {
                member.address.clone_from(&node.address);
                changed = true;
            }
            (member.gateway_enabled, member.labels.clone())
        };
        node.gateway_enabled = gateway_enabled;
        node.labels.clone_from(&desired_labels);
        let gateway_report_changed =
            gateway_enabled && inner.gateway_reports.get(node_id) != Some(&gateway_report);
        let gateway_report_applied = gateway_report.error.is_none()
            && gateway_report.applied_generation == Some(inner.gateway_generation);
        if gateway_enabled {
            soft_changed |= gateway_report_changed;
            inner
                .gateway_reports
                .insert(node_id.to_owned(), gateway_report);
        } else {
            soft_changed |= inner.gateway_reports.remove(node_id).is_some();
        }
        if let Some(sample) = node.metrics.take() {
            metrics::record(&mut inner, &self.metrics_store, node_id, sample);
        }
        inner.live_nodes.insert(node_id.to_owned(), Instant::now());
        inner.state.nodes.insert(node_id.to_owned(), node);
        if gateway_report_changed && gateway_report_applied {
            let now = unix_ms();
            for stack in inner.state.stacks.values_mut() {
                if let Some(deployment) = stack
                    .deployment
                    .as_mut()
                    .filter(|deployment| deployment.wait_for_gateway)
                {
                    changed |= mark_deployment_progress_record(deployment, now);
                }
            }
        }

        let reports: HashMap<_, _> = tasks
            .into_iter()
            .map(|report| (report.id.clone(), report))
            .collect();
        let reported_ids = reports.keys().cloned().collect::<BTreeSet<_>>();
        if task_inventory_error.is_none() {
            let disappeared = inner
                .state
                .unclaimed_tasks
                .values()
                .filter(|task| task.node_id == node_id && !reported_ids.contains(&task.id))
                .map(|task| (task.id.clone(), task.stack.clone()))
                .collect::<Vec<_>>();
            for (task_id, stack_name) in disappeared {
                inner.state.unclaimed_tasks.remove(&task_id);
                inner
                    .task_progress
                    .retain(|(progress_task_id, _), _| progress_task_id != &task_id);
                changed = true;
                changed |=
                    mark_current_deployment_progress(&mut inner.state, &stack_name, unix_ms());
            }
        }
        for report in reports.values() {
            // Unknown cron containers are only ever stopped, never adopted/restarted.
            if report.job.is_some() && !inner.state.tasks.contains_key(&report.id) {
                continue;
            }
            if inner.state.tasks.contains_key(&report.id) {
                changed |= inner.state.unclaimed_tasks.remove(&report.id).is_some();
                continue;
            }
            let unclaimed = report
                .cluster_id
                .as_deref()
                .filter(|cluster_id| *cluster_id == self.config.cluster.cluster_id)
                .and_then(|_| {
                    Some(UnclaimedTask {
                        id: report.id.clone(),
                        stack: report.stack.clone()?,
                        service: report.service.clone()?,
                        slot: report.slot?,
                        revision: report.revision.unwrap_or(1),
                        spec_hash: report.spec_hash.clone()?,
                        node_id: node_id.to_owned(),
                        observed: report.observed.clone(),
                        ports: report.ports.clone(),
                        config_digests: report.config_digests.clone(),
                        container_id: report.container_id.clone(),
                    })
                });
            if let Some(unclaimed) = unclaimed
                && inner.state.unclaimed_tasks.get(&report.id) != Some(&unclaimed)
            {
                inner
                    .state
                    .unclaimed_tasks
                    .insert(report.id.clone(), unclaimed);
                changed = true;
            }
        }
        let assigned_ids: Vec<String> = inner
            .state
            .tasks
            .values()
            .filter(|task| task.node_id == node_id)
            .map(|task| task.id.clone())
            .collect();
        let mut remove = Vec::new();
        let mut observed_failures = Vec::new();
        for id in assigned_ids {
            let task = inner.state.tasks.get_mut(&id).unwrap();
            if let Some(job) = &mut task.job {
                if let Some(report) = reports.get(&id) {
                    if task.reconcile_error.take().is_some() {
                        changed = true;
                    }
                    if job.runtime != report.job {
                        job.runtime = report.job.clone();
                        changed = true;
                    }
                    if task.observed != report.observed || task.container_id != report.container_id
                    {
                        task.observed = report.observed.clone();
                        task.container_id = report.container_id.clone();
                        changed = true;
                    }
                } else if task_inventory_error.is_none()
                    && task.container_id.is_some()
                    && !task.observed.is_job_terminal()
                    && task.observed != ObservedTaskState::Unknown
                {
                    task.observed = ObservedTaskState::Unknown;
                    changed = true;
                }
                continue;
            }
            match reports.get(&id) {
                Some(report) => {
                    if task.image_id != report.image_id {
                        task.image_id.clone_from(&report.image_id);
                        soft_changed = true;
                    }
                    if task.observed != report.observed || task.container_id != report.container_id
                    {
                        task.observed = report.observed.clone();
                        task.container_id = report.container_id.clone();
                        soft_changed = true;
                    }
                    let ports_resolved = task.ports.len() == report.ports.len()
                        && task.ports.iter().all(|expected| {
                            report.ports.iter().any(|actual| {
                                actual.target == expected.target
                                    && actual.protocol == expected.protocol
                                    && actual.published.is_some()
                            })
                        });
                    if ports_resolved && task.ports != report.ports {
                        task.ports.clone_from(&report.ports);
                        changed = true;
                    }
                    if task.config_digests.is_empty() && !report.config_digests.is_empty() {
                        task.config_digests.clone_from(&report.config_digests);
                        changed = true;
                    }
                    if task.desired == DesiredTaskState::Running
                        && report.observed == ObservedTaskState::Failed
                    {
                        observed_failures.push((id.clone(), "container reported failed"));
                    }
                }
                None if task_inventory_error.is_some() => {}
                None if task.desired == DesiredTaskState::Stopped => {
                    remove.push(id);
                }
                None if matches!(
                    task.observed,
                    ObservedTaskState::Starting
                        | ObservedTaskState::Running
                        | ObservedTaskState::Healthy
                ) =>
                {
                    task.observed = ObservedTaskState::Failed;
                    soft_changed = true;
                    observed_failures.push((id.clone(), "container disappeared from the runtime"));
                }
                None => {}
            }
        }
        let mut just_restarted = Vec::new();
        for report in &task_results {
            if let Some(operation) = inner.state.service_operations.values_mut().find(|op| {
                op.view.status.active()
                    && op.view.kind
                        == swarmlite_core::service_operations::ServiceOperationKind::Restart
                    && op.generation == report.desired_generation
                    && op.tasks.iter().any(|task| {
                        task.task_id == report.task_id
                            && task.node_id == node_id
                            && task.deadline_unix_ms.is_some()
                            && !task.completed
                    })
            }) {
                if report.error.is_some() {
                    let code = if report
                        .error
                        .as_deref()
                        .is_some_and(|message| message.contains("restart_outcome_unknown"))
                    {
                        "restart_outcome_unknown"
                    } else {
                        "restart_failed"
                    };
                    super::service_operations::fail(operation, code, unix_ms());
                    operation.view.revision += 1;
                    changed = true;
                } else if report.applied_generation == Some(operation.generation)
                    && let Some(target) = operation
                        .tasks
                        .iter_mut()
                        .find(|task| task.task_id == report.task_id)
                    && !target.restarted
                {
                    target.restarted = true;
                    just_restarted.push(target.task_id.clone());
                    operation.view.revision += 1;
                    changed = true;
                }
                continue;
            }
            if let Some(task) = inner
                .state
                .tasks
                .get_mut(&report.task_id)
                .filter(|t| t.node_id == node_id && t.job.is_some())
            {
                if let Some(error) = report
                    .error
                    .as_ref()
                    .filter(|_| !reports.contains_key(&report.task_id))
                    && !task.observed.is_job_terminal()
                {
                    task.observed = ObservedTaskState::Unknown;
                    task.reconcile_error = Some(crate::model::TaskReconcileError {
                        phase: report.phase,
                        message: error.clone(),
                    });
                    changed = true;
                }
                continue;
            }
            let phase = if report.error.is_none() {
                crate::model::TaskReconcilePhase::Verify
            } else {
                report.phase
            };
            let (progress_changed, deployment_progressed) = apply_task_progress(
                &mut inner,
                node_id,
                &TaskReconcileProgress {
                    task_id: report.task_id.clone(),
                    desired_generation: report.desired_generation,
                    phase,
                    attempt: 0,
                    current_bytes: None,
                    total_bytes: None,
                    updated_at_unix_ms: unix_ms(),
                },
            );
            soft_changed |= progress_changed;
            changed |= deployment_progressed;
            let (task_changed, deployment_changed) =
                apply_task_result(&mut inner.state, node_id, report);
            soft_changed |= task_changed;
            changed |= deployment_changed;
        }
        for id in just_restarted {
            // The inventory in this heartbeat might have raced with completion.
            // Require another fresh heartbeat before accepting post-restart health.
            if let Some(task) = inner.state.tasks.get_mut(&id) {
                task.observed = ObservedTaskState::Starting;
            }
        }
        for progress in &image_progress {
            let progress_changed = apply_image_progress(&mut inner.state, node_id, progress);
            changed |= progress_changed;
            changed |= mark_progress_for_generation(
                &mut inner.state,
                progress.deployment_generation,
                progress.updated_at_unix_ms,
            );
        }
        for report in &image_results {
            if let Some(operation) = inner.state.service_operations.values_mut().find(|op| {
                op.view.kind
                    == swarmlite_core::service_operations::ServiceOperationKind::PullRedeploy
                    && op.generation == report.deployment_generation
                    && op.image == report.image
                    && op.preparing_nodes.contains(node_id)
            }) {
                if !operation.prepared_images.contains_key(node_id) {
                    let image_id = report.resolved_image_id.as_ref().filter(|id| {
                        !id.is_empty() && id.len() <= 256 && !id.chars().any(char::is_control)
                    });
                    if let Some(image_id) = image_id.filter(|_| {
                        report.error.is_none()
                            && report.services.len() == 1
                            && report.services[0].service_id == operation.view.service
                    }) {
                        operation
                            .prepared_images
                            .insert(node_id.into(), image_id.clone());
                    } else {
                        if operation.view.deployment_generation.is_none() {
                            super::service_operations::fail(
                                operation,
                                "image_pull_failed",
                                unix_ms(),
                            );
                        } else {
                            operation.view.blocked = true;
                            operation.view.error = Some("node_image_preparation_failed".into());
                        }
                    }
                    operation.view.revision += 1;
                    operation.updated_at_unix_ms = unix_ms();
                    changed = true;
                }
                continue;
            }
            let report_changed = apply_image_resolution_report(&mut inner.state, node_id, report);
            changed |= report_changed;
            if report_changed {
                changed |= mark_progress_for_generation(
                    &mut inner.state,
                    report.deployment_generation,
                    unix_ms(),
                );
            }
        }
        for progress in &task_progress {
            if inner
                .state
                .tasks
                .get(&progress.task_id)
                .is_some_and(|t| t.job.is_some())
            {
                continue;
            }
            let (progress_changed, deployment_progressed) =
                apply_task_progress(&mut inner, node_id, progress);
            soft_changed |= progress_changed;
            changed |= deployment_progressed;
        }
        let reported_failures = task_results
            .iter()
            .filter(|report| report.error.is_some())
            .map(|report| report.task_id.as_str())
            .collect::<BTreeSet<_>>();
        for (task_id, message) in observed_failures {
            if reported_failures.contains(task_id.as_str()) {
                continue;
            }
            let Some(desired_generation) = task_deployment_generation(&inner.state, &task_id)
            else {
                continue;
            };
            let report = TaskReconcileReport {
                task_id,
                desired_generation,
                applied_generation: None,
                phase: crate::model::TaskReconcilePhase::Verify,
                error: Some(message.to_owned()),
            };
            let (task_changed, deployment_changed) =
                apply_task_result(&mut inner.state, node_id, &report);
            soft_changed |= task_changed;
            changed |= deployment_changed;
        }
        for id in remove {
            inner.state.tasks.remove(&id);
            inner.task_progress.retain(|(task_id, _), _| task_id != &id);
            changed = true;
        }

        let live = current_live_nodes(&inner, self.config.node_timeout_seconds);
        changed |= self.advance_service_operations_locked(&mut inner);
        changed |= scheduler::reconcile(&mut inner.state, &live);
        changed |= gateway::refresh_ready_stack_routes(&mut inner.state);
        changed |= self.refresh_stack_deployments_locked(&mut inner, unix_ms())?;
        changed |= self.advance_service_operations_locked(&mut inner);
        if changed && let Err(error) = self.commit_locked(&mut inner).await {
            inner.state = previous;
            return Err(error.into());
        }
        if !changed {
            self.refresh_gateway_snapshot(&mut inner)?;
            if soft_changed {
                self.notify_status_locked(&mut inner);
            }
        }
        self.acknowledge_gateway_drains(&mut inner).await?;

        let generation = inner.generation;
        let assignments = inner
            .state
            .tasks
            .values()
            .filter(|task| {
                task.node_id == node_id
                    && matches!(
                        task.desired,
                        DesiredTaskState::Running | DesiredTaskState::Draining
                    )
            })
            .filter_map(|task| {
                let service = inner.state.services.get(&task.service_id)?;
                let restart_operation = inner
                    .state
                    .service_operations
                    .values()
                    .find(|op| op.restarting_task(&task.id));
                let restart = restart_operation.and_then(|op| {
                    op.tasks
                        .iter()
                        .find(|target| target.task_id == task.id)
                        .map(
                            |target| swarmlite_core::service_operations::RestartAssignment {
                                operation_id: op.view.operation_id.clone(),
                                container_id: target.container_id.clone(),
                                image_id: target.image_id.clone(),
                                deadline_unix_ms: target.deadline_unix_ms.unwrap_or(0),
                                execute: op
                                    .tasks
                                    .iter()
                                    .find(|target| !target.completed)
                                    .is_some_and(|current| current.task_id == task.id)
                                    && target.deadline_unix_ms.is_some(),
                            },
                        )
                });
                let pinned_operation = inner.state.service_operations.values().find(|op| {
                    op.view.kind
                        == swarmlite_core::service_operations::ServiceOperationKind::PullRedeploy
                        && op.view.service == service.id
                        && op.target_revision == task.revision
                        && op.view.deployment_generation.is_some()
                });
                let prepared_image_id = pinned_operation
                    .and_then(|op| op.prepared_images.get(node_id))
                    .cloned();
                if pinned_operation.is_some()
                    && (prepared_image_id.is_none()
                        || !inner
                            .state
                            .nodes
                            .get(node_id)
                            .is_some_and(|node| node.supports_service_operations))
                {
                    return None;
                }
                if let Some(job) = &task.job {
                    if !inner
                        .state
                        .nodes
                        .get(node_id)
                        .is_some_and(|node| node.supports_jobs)
                    {
                        return None;
                    }
                    if unix_ms() < job.not_before_unix_ms || unix_ms() >= job.start_deadline_unix_ms
                    {
                        return None;
                    }
                }
                let deployment_generation = inner
                    .state
                    .stacks
                    .get(&service.stack)
                    .and_then(|stack| stack.deployment.as_ref())
                    .map_or(0, |deployment| deployment.generation);
                let deployment_retry_revision = inner
                    .state
                    .stacks
                    .get(&service.stack)
                    .and_then(|stack| stack.deployment.as_ref())
                    .map_or(0, |deployment| deployment.retry_revision);
                Some(TaskAssignment {
                    restart,
                    prepared_image_id,
                    job: task.job.clone(),
                    id: task.id.clone(),
                    cluster_id: self.config.cluster.cluster_id.clone(),
                    stack: service.stack.clone(),
                    service: service.name.clone(),
                    service_id: task.service_id.clone(),
                    revision: task.revision,
                    slot: task.slot,
                    desired: task.desired.clone(),
                    spec: task
                        .job
                        .as_ref()
                        .map_or_else(|| service.spec.clone(), |job| (*job.spec).clone()),
                    ports: task.ports.clone(),
                    generation,
                    deployment_generation: restart_operation
                        .map_or(deployment_generation, |op| op.generation),
                    deployment_retry_revision,
                    spec_hash: service_spec_hash(
                        task.job
                            .as_ref()
                            .map_or(&service.spec, |job| job.spec.as_ref()),
                    ),
                    image_resolved: can_use_cached_image(&inner.state, service, task),
                })
            })
            .collect();
        let mut image_assignments = image_assignments_for_node(&inner.state, node_id);
        image_assignments.extend(
            inner
                .state
                .service_operations
                .values()
                .filter(|op| {
                    op.pins_images(&inner.state)
                        && inner
                            .state
                            .nodes
                            .get(node_id)
                            .is_some_and(|node| node.supports_service_operations)
                        && op.preparing_nodes.contains(node_id)
                        && !op.prepared_images.contains_key(node_id)
                })
                .map(|op| ImageResolutionAssignment {
                    deployment_generation: op.generation,
                    image: op.image.clone(),
                    services: vec![ImageResolutionServiceAssignment {
                        service_id: op.view.service.clone(),
                        task_ids: Vec::new(),
                    }],
                }),
        );
        let mut remove_tasks = inner
            .state
            .tasks
            .values()
            .filter(|task| task.node_id == node_id && task.desired == DesiredTaskState::Stopped)
            .filter_map(|task| {
                let service = inner.state.services.get(&task.service_id)?;
                let deployment_generation = inner
                    .state
                    .stacks
                    .get(&service.stack)
                    .and_then(|stack| stack.deployment.as_ref())
                    .map_or(0, |deployment| deployment.generation);
                Some(TaskRemovalAssignment {
                    retain_job_container: task.job.is_some() && !service.deleted,
                    id: task.id.clone(),
                    deployment_generation,
                })
            })
            .collect::<Vec<_>>();
        let gateway_ready = gateway_ready_for_current_snapshot(&inner);
        remove_tasks.extend(inner.state.unclaimed_tasks.values().filter_map(|task| {
            if task.node_id != node_id {
                return None;
            }
            let deployment = inner.state.stacks.get(&task.stack)?.deployment.as_ref()?;
            deployment_replacement_ready(
                &inner.state,
                &task.stack,
                deployment.generation,
                gateway_ready && super::gateway_control::tcp_stack_ready(&inner, &task.stack),
            )
            .then(|| TaskRemovalAssignment {
                retain_job_container: false,
                id: task.id.clone(),
                deployment_generation: deployment.generation,
            })
        }));
        remove_tasks.extend(
            reports
                .values()
                .filter(|report| {
                    report.job.is_some() && !inner.state.tasks.contains_key(&report.id)
                })
                .map(|report| TaskRemovalAssignment {
                    retain_job_container: false,
                    id: report.id.clone(),
                    deployment_generation: 0,
                }),
        );
        let gateway_config = self.gateway_assignment(&inner, gateway_enabled);
        let registry_credentials = inner.state.registry_credentials.clone();
        let registry_credentials_hash = crate::registry::credentials_hash(&registry_credentials);
        Ok(HeartbeatResponse {
            generation,
            cluster: inner.cluster.clone(),
            assignments,
            image_assignments,
            gateway_enabled,
            labels: desired_labels,
            remove_tasks,
            gateway_config,
            registry_credentials,
            registry_credentials_hash,
        })
    }

    pub(super) async fn status(&self) -> StatusResponse {
        let inner = self.inner.lock().await;
        let generation = inner.generation;
        let mut state = inner.state.clone();
        state.registry_credentials.clear();
        let recovery = recovery_status(&state);
        let enabled = state
            .members
            .values()
            .filter(|member| member.gateway_enabled)
            .map(|member| member.id.as_str())
            .collect::<Vec<_>>();
        let applied_generation = (!enabled.is_empty()
            && enabled.iter().all(|node_id| {
                inner.gateway_reports.get(*node_id).is_some_and(|report| {
                    report.error.is_none()
                        && report.applied_generation == Some(inner.gateway_generation)
                })
            }))
        .then_some(inner.gateway_generation);
        let endpoint_errors = enabled
            .iter()
            .filter_map(|node_id| {
                inner
                    .gateway_reports
                    .get(*node_id)
                    .and_then(|report| report.error.clone())
                    .map(|error| ((*node_id).to_owned(), error))
            })
            .collect();
        StatusResponse {
            cluster_id: self.config.cluster.cluster_id.clone(),
            generation,
            controller_id: self.config.cluster.controller_id.clone(),
            gateway: GatewayStatus {
                enabled: state.members.values().any(|member| member.gateway_enabled),
                desired_generation: inner.gateway_generation,
                applied_generation,
                endpoint_errors,
            },
            recovery,
            state,
        }
    }
}

fn image_assignments_for_node(
    state: &ClusterState,
    node_id: &str,
) -> Vec<ImageResolutionAssignment> {
    let mut grouped = BTreeMap::<(u64, String), BTreeMap<String, Vec<String>>>::new();
    for deployment in state
        .stacks
        .values()
        .filter_map(|stack| stack.deployment.as_ref())
        .filter(|deployment| deployment.status.is_active())
    {
        for resolution in deployment
            .image_resolutions
            .values()
            .filter(|resolution| !resolution.status.is_complete())
        {
            let Some(node) = resolution
                .nodes
                .get(node_id)
                .filter(|node| !node.status.is_complete())
            else {
                continue;
            };
            grouped
                .entry((deployment.generation, resolution.image.clone()))
                .or_default()
                .insert(resolution.service_id.clone(), node.task_ids.clone());
        }
    }
    grouped
        .into_iter()
        .map(
            |((deployment_generation, image), services)| ImageResolutionAssignment {
                deployment_generation,
                image,
                services: services
                    .into_iter()
                    .map(|(service_id, task_ids)| ImageResolutionServiceAssignment {
                        service_id,
                        task_ids,
                    })
                    .collect(),
            },
        )
        .collect()
}

fn can_use_cached_image(state: &ClusterState, service: &ServiceRecord, task: &TaskRecord) -> bool {
    let Some(stack) = state.stacks.get(&service.stack) else {
        return false;
    };
    let Some(deployment) = &stack.deployment else {
        return false;
    };
    // Restore from local storage when possible, even for services that normally refresh tags.
    if task.job.is_none()
        && service.spec.pull_policy != swarmlite_stack::PullPolicy::Never
        && deployment.status.is_active()
        && super::deployment::is_cancellation_restoration(stack, deployment.generation)
    {
        return true;
    }
    deployment
        .image_resolutions
        .get(&service.id)
        .is_some_and(|resolution| {
            resolution.status == ImageResolutionStatus::Changed
                && resolution.image == service.spec.image
                && resolution.baseline_revision.checked_add(1) == Some(task.revision)
                && resolution.nodes.get(&task.node_id).is_some_and(|node| {
                    node.status.is_complete() && node.resolved_image_id.is_some()
                })
        })
}

fn apply_task_progress(
    inner: &mut Inner,
    node_id: &str,
    progress: &TaskReconcileProgress,
) -> (bool, bool) {
    let Some((stack_name, deployment_generation)) =
        task_deployment_target(&inner.state, &progress.task_id, node_id)
    else {
        return (false, false);
    };
    if progress.desired_generation != deployment_generation {
        return (false, false);
    }
    let task_id = progress.task_id.clone();
    let key = (task_id, progress.phase);
    if inner.task_progress.get(&key) == Some(progress) {
        return (false, false);
    }
    inner.task_progress.insert(key, progress.clone());
    let deployment_changed = mark_deployment_progress(
        &mut inner.state,
        &stack_name,
        deployment_generation,
        progress.updated_at_unix_ms,
    );
    (true, deployment_changed)
}

fn mark_progress_for_generation(
    state: &mut ClusterState,
    generation: u64,
    progress_at_unix_ms: i64,
) -> bool {
    let stack_name = state.stacks.iter().find_map(|(stack_name, stack)| {
        stack
            .deployment
            .as_ref()
            .filter(|deployment| deployment.generation == generation)
            .map(|_| stack_name.clone())
    });
    stack_name.is_some_and(|stack_name| {
        mark_deployment_progress(state, &stack_name, generation, progress_at_unix_ms)
    })
}

fn mark_deployment_progress_record(
    deployment: &mut StackDeploymentRecord,
    progress_at_unix_ms: i64,
) -> bool {
    if !deployment.status.is_active() || progress_at_unix_ms <= deployment.last_progress_at_unix_ms
    {
        return false;
    }
    deployment.last_progress_at_unix_ms = progress_at_unix_ms;
    if deployment.status == StackDeploymentStatus::Stalled {
        deployment.status = StackDeploymentStatus::Reconciling;
        for condition in deployment.conditions.iter_mut().filter(|condition| {
            condition.kind == StackDeploymentConditionKind::ProgressDeadlineExceeded
                && condition.resolved_at_unix_ms.is_none()
        }) {
            condition.resolved_at_unix_ms = Some(progress_at_unix_ms);
        }
    }
    true
}

fn task_deployment_generation(state: &ClusterState, task_id: &str) -> Option<u64> {
    if let Some(task) = state.tasks.get(task_id) {
        let service = state.services.get(&task.service_id)?;
        return state
            .stacks
            .get(&service.stack)?
            .deployment
            .as_ref()
            .map(|deployment| deployment.generation);
    }
    let task = state.unclaimed_tasks.get(task_id)?;
    state
        .stacks
        .get(&task.stack)?
        .deployment
        .as_ref()
        .map(|deployment| deployment.generation)
}

fn task_deployment_target(
    state: &ClusterState,
    task_id: &str,
    node_id: &str,
) -> Option<(String, u64)> {
    let stack_name = if let Some(task) = state.tasks.get(task_id) {
        if task.node_id != node_id {
            return None;
        }
        state.services.get(&task.service_id)?.stack.clone()
    } else {
        let task = state
            .unclaimed_tasks
            .get(task_id)
            .filter(|task| task.node_id == node_id)?;
        task.stack.clone()
    };
    let generation = state
        .stacks
        .get(&stack_name)?
        .deployment
        .as_ref()?
        .generation;
    Some((stack_name, generation))
}

fn mark_current_deployment_progress(
    state: &mut ClusterState,
    stack_name: &str,
    progress_at_unix_ms: i64,
) -> bool {
    let Some(generation) = state
        .stacks
        .get(stack_name)
        .and_then(|stack| stack.deployment.as_ref())
        .map(|deployment| deployment.generation)
    else {
        return false;
    };
    mark_deployment_progress(state, stack_name, generation, progress_at_unix_ms)
}

fn gateway_ready_for_current_snapshot(inner: &Inner) -> bool {
    let enabled = inner
        .state
        .members
        .values()
        .filter(|member| member.gateway_enabled)
        .map(|member| member.id.as_str())
        .collect::<Vec<_>>();
    !enabled.is_empty()
        && enabled.iter().all(|node_id| {
            inner.gateway_reports.get(*node_id).is_some_and(|report| {
                report.error.is_none()
                    && report.applied_generation == Some(inner.gateway_generation)
            })
        })
}
