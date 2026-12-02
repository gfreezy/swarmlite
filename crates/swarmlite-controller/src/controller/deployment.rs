use super::*;

#[derive(Clone, Copy)]
enum RevisionPolicy<'a> {
    DetectChanges,
    Restore,
    Force(&'a str),
    Prepared(&'a str, &'a str),
    Preserve(&'a str),
}

impl RevisionPolicy<'_> {
    fn forces(self, service: &str) -> bool {
        matches!(self, Self::Force(target) | Self::Prepared(target, _) if target == service)
    }

    fn preserves(self, service: &str) -> bool {
        matches!(self, Self::Preserve(target) if target == service)
    }

    fn refreshes_images(self) -> bool {
        matches!(self, Self::DetectChanges)
    }
}

enum DeploymentInput {
    Apply { stack: ParsedStack, replace: bool },
    Cancel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceUpdatePlan {
    VerifyOnly,
    ResolveImage,
    Reconcile { bump_revision: bool },
}

fn service_update_plan(
    previous: &ServiceRecord,
    next: &swarmlite_stack::ServiceSpec,
    routing_ports_changed: bool,
    revision_policy: RevisionPolicy<'_>,
) -> ServiceUpdatePlan {
    let service_changed = previous.deleted || previous.spec != *next || routing_ports_changed;
    if revision_policy.forces(&previous.name) {
        return ServiceUpdatePlan::Reconcile {
            bump_revision: true,
        };
    }
    if service_changed {
        return ServiceUpdatePlan::Reconcile {
            bump_revision: !revision_policy.preserves(&previous.name),
        };
    }
    if next.job.is_none()
        && revision_policy.refreshes_images()
        && next.pull_policy.refreshes_cached_image(&next.image)
    {
        ServiceUpdatePlan::ResolveImage
    } else {
        ServiceUpdatePlan::VerifyOnly
    }
}

pub(super) struct StackDeployment<'a> {
    active: &'a std::sync::Mutex<BTreeSet<String>>,
    stack_name: String,
}

impl Drop for StackDeployment<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.stack_name);
    }
}

impl Controller {
    pub(super) async fn apply_prepared_service_operation(
        &self,
        operation_id: &str,
        target: &str,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        let (service, parsed) = {
            let inner = self.inner.lock().await;
            let service = resolve_service(&inner.state, target, "restart --pull")?;
            let operation = inner
                .state
                .service_operations
                .get(operation_id)
                .ok_or_else(|| ControllerError::NotFound("operation not found".into()))?;
            if !operation.view.status.active()
                || operation.view.deployment_generation.is_some()
                || operation.target_revision != service.revision + 1
                || operation.image != service.spec.image
            {
                return Err(ControllerError::Conflict(
                    "operation configuration changed".into(),
                ));
            }
            let parsed = current_stack(&inner.state, &service.stack)?;
            (service, parsed)
        };
        let _deployment = self.begin_stack_deployment(&service.stack)?;
        self.apply_guarded(
            &service.stack,
            DeploymentInput::Apply {
                stack: parsed,
                replace: false,
            },
            RevisionPolicy::Prepared(&service.name, operation_id),
            BTreeMap::new(),
        )
        .await
    }

    pub(super) async fn validate_apply(
        &self,
        stack_name: &str,
        parsed: &ParsedStack,
    ) -> Result<(), ControllerError> {
        validate_stack_name(stack_name)?;
        let _deployment = self.begin_stack_deployment(stack_name)?;
        let inner = self.inner.lock().await;
        validate_apply_locked(&inner, stack_name, &parsed.gateway, false)
    }

    #[cfg(test)]
    pub(super) async fn apply(
        &self,
        stack_name: &str,
        parsed: ParsedStack,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        self.apply_with_registry_credentials(stack_name, parsed, BTreeMap::new())
            .await
    }

    #[cfg(test)]
    pub(super) async fn apply_with_registry_credentials(
        &self,
        stack_name: &str,
        parsed: ParsedStack,
        registry_credentials: BTreeMap<String, RegistryCredential>,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        self.apply_with_registry_credentials_mode(stack_name, parsed, registry_credentials, false)
            .await
    }

    pub(super) async fn apply_with_registry_credentials_mode(
        &self,
        stack_name: &str,
        parsed: ParsedStack,
        registry_credentials: BTreeMap<String, RegistryCredential>,
        replace: bool,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        validate_stack_name(stack_name)?;
        let _deployment = self.begin_stack_deployment(stack_name)?;
        self.apply_guarded(
            stack_name,
            DeploymentInput::Apply {
                stack: parsed,
                replace,
            },
            RevisionPolicy::DetectChanges,
            registry_credentials,
        )
        .await
    }

    pub(super) async fn scale_service(
        &self,
        target: &str,
        replicas: u32,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        let service = {
            let inner = self.inner.lock().await;
            let service = resolve_service(&inner.state, target, "scale")?;
            if service.spec.job.is_some() {
                return Err(ControllerError::Invalid(
                    "scheduled jobs cannot be scaled or restarted; edit and deploy the schedule"
                        .into(),
                ));
            }
            service
        };
        let stack_name = service.stack.clone();
        let _deployment = self.begin_stack_deployment(&stack_name)?;
        let mut parsed = {
            let inner = self.inner.lock().await;
            current_stack(&inner.state, &stack_name)?
        };
        parsed
            .services
            .get_mut(&service.name)
            .expect("resolved service must be present")
            .replicas = replicas;
        self.apply_guarded(
            &stack_name,
            DeploymentInput::Apply {
                stack: parsed,
                replace: false,
            },
            RevisionPolicy::Preserve(&service.name),
            BTreeMap::new(),
        )
        .await
    }

    pub(super) async fn force_update_service(
        &self,
        target: &str,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        let service = {
            let inner = self.inner.lock().await;
            let service = resolve_service(&inner.state, target, "restart")?;
            if service.spec.job.is_some() {
                return Err(ControllerError::Invalid(
                    "scheduled jobs cannot be scaled or restarted; edit and deploy the schedule"
                        .into(),
                ));
            }
            service
        };
        let _deployment = self.begin_stack_deployment(&service.stack)?;
        let parsed = {
            let inner = self.inner.lock().await;
            current_stack(&inner.state, &service.stack)?
        };
        self.apply_guarded(
            &service.stack,
            DeploymentInput::Apply {
                stack: parsed,
                replace: false,
            },
            RevisionPolicy::Force(&service.name),
            BTreeMap::new(),
        )
        .await
    }

    pub(super) async fn remove_stack(
        &self,
        stack_name: &str,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        validate_stack_name(stack_name)?;
        {
            let inner = self.inner.lock().await;
            require_stack(&inner.state, stack_name, "rm")?;
        }
        let _deployment = self.begin_stack_deployment(stack_name)?;
        self.apply_guarded(
            stack_name,
            DeploymentInput::Apply {
                stack: ParsedStack {
                    services: Default::default(),
                    gateway: Default::default(),
                },
                replace: false,
            },
            RevisionPolicy::DetectChanges,
            BTreeMap::new(),
        )
        .await
    }

    pub(super) async fn cancel_stack_deployment(
        &self,
        stack_name: &str,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        validate_stack_name(stack_name)?;
        let _deployment = self.begin_stack_deployment(stack_name)?;
        self.apply_guarded(
            stack_name,
            DeploymentInput::Cancel,
            RevisionPolicy::Restore,
            BTreeMap::new(),
        )
        .await
    }

    async fn apply_guarded(
        &self,
        stack_name: &str,
        input: DeploymentInput,
        revision_policy: RevisionPolicy<'_>,
        registry_credentials: BTreeMap<String, RegistryCredential>,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        let mut inner = self.inner.lock().await;
        let cancelling = matches!(&input, DeploymentInput::Cancel);
        let (parsed, replace) = match input {
            DeploymentInput::Apply { stack, replace } => (stack, replace),
            DeploymentInput::Cancel => {
                let stack = inner.state.stacks.get(stack_name).ok_or_else(|| {
                    ControllerError::NotFound(format!("stack {stack_name:?} not found"))
                })?;
                let deployment = stack
                    .deployment
                    .as_ref()
                    .filter(|deployment| deployment.status.is_active())
                    .ok_or_else(|| {
                        ControllerError::Conflict(format!(
                            "stack {stack_name:?} has no active deployment to cancel"
                        ))
                    })?;
                if is_cancellation_restoration(stack, deployment.generation) {
                    return deployment_response(&inner, stack_name, Some(deployment.generation));
                }
                let baseline = last_healthy_snapshot(stack).ok_or_else(|| {
                    ControllerError::Conflict(format!(
                        "stack {stack_name:?} has no known recovery snapshot"
                    ))
                })?;
                (
                    ParsedStack {
                        services: baseline.services.clone(),
                        gateway: baseline.gateway.clone(),
                    },
                    true,
                )
            }
        };
        let ParsedStack {
            services,
            gateway: stack_gateway,
        } = parsed;
        let snapshot = StackDeploymentSnapshot {
            services: services.clone(),
            gateway: stack_gateway.clone(),
        };
        let owned_operation = match revision_policy {
            RevisionPolicy::Prepared(_, id) => Some(id),
            _ => None,
        };
        if let Some(id) = owned_operation {
            let op =
                inner.state.service_operations.get(id).ok_or_else(|| {
                    ControllerError::Conflict("operation no longer exists".into())
                })?;
            let service = inner.state.services.get(&op.view.service).ok_or_else(|| {
                ControllerError::Conflict("operation target no longer exists".into())
            })?;
            if !op.view.status.active()
                || op.view.deployment_generation.is_some()
                || service.revision.checked_add(1) != Some(op.target_revision)
                || service.spec.image != op.image
            {
                return Err(ControllerError::Conflict(
                    "operation configuration changed".into(),
                ));
            }
        }
        let conflicting = inner
            .state
            .service_operations
            .values()
            .filter(|op| {
                op.stack == stack_name
                    && op.view.status.active()
                    && Some(op.view.operation_id.as_str()) != owned_operation
            })
            .map(|op| op.view.operation_id.clone())
            .collect::<Vec<_>>();
        if !conflicting.is_empty() && !replace {
            return Err(ControllerError::Conflict(
                "stack has an active service operation".into(),
            ));
        }
        validate_apply_locked(&inner, stack_name, &stack_gateway, replace)?;
        for (name, spec) in &services {
            if inner
                .state
                .services
                .get(&service_id(stack_name, name))
                .is_some_and(|s| s.spec.job.is_some() != spec.job.is_some())
            {
                return Err(ControllerError::Invalid(format!(
                    "{name}: cannot change between service and job; use a different name"
                )));
            }
        }
        let previous = inner.state.clone();
        for id in conflicting {
            if let Some(op) = inner.state.service_operations.get_mut(&id) {
                let reason = if cancelling {
                    "deployment_cancelled"
                } else {
                    "superseded"
                };
                super::service_operations::fail(op, reason, unix_ms());
                op.view.revision += 1;
            }
        }
        inner
            .state
            .registry_credentials
            .extend(registry_credentials);
        let deployment_generation = inner.generation + 1;
        let started_at_unix_ms = unix_ms();
        let previous_gateway = inner
            .state
            .gateway_routes
            .get(stack_name)
            .map(|stack| stack.gateway.clone())
            .or_else(|| {
                inner
                    .state
                    .stacks
                    .get(stack_name)
                    .map(|stack| stack.gateway.clone())
            })
            .unwrap_or_default();
        let live = current_live_nodes(&inner, self.config.node_timeout_seconds);
        let wait_for_gateway = previous_gateway.has_routes() || stack_gateway.has_routes();
        let desired_ids: BTreeSet<String> = services
            .keys()
            .map(|name| service_id(stack_name, name))
            .collect();
        let mut new_service_ids = BTreeSet::new();
        let mut image_resolutions = BTreeMap::new();
        for service in inner
            .state
            .services
            .values_mut()
            .filter(|service| service.stack == stack_name)
        {
            service.deleted = !desired_ids.contains(&service.id);
        }
        for (name, spec) in services {
            let id = service_id(stack_name, &name);
            let routing_ports_changed = gateway::routed_service_ports(&previous_gateway, &name)
                != gateway::routed_service_ports(&stack_gateway, &name);
            let update_plan = previous.services.get(&id).map(|existing| {
                service_update_plan(existing, &spec, routing_ports_changed, revision_policy)
            });
            match inner.state.services.get_mut(&id) {
                Some(existing) => {
                    match update_plan.expect("existing service has a previous record") {
                        ServiceUpdatePlan::VerifyOnly => {
                            if revision_policy.refreshes_images() {
                                image_resolutions.insert(
                                    id.clone(),
                                    DeploymentImageResolutionRecord {
                                        service_id: id,
                                        service: name,
                                        image: spec.image.clone(),
                                        baseline_revision: existing.revision,
                                        status: ImageResolutionStatus::Skipped,
                                        nodes: BTreeMap::new(),
                                    },
                                );
                            }
                        }
                        ServiceUpdatePlan::ResolveImage => {
                            if existing.revision == u64::MAX {
                                let service_id = existing.id.clone();
                                inner.state = previous;
                                return Err(ControllerError::Invalid(format!(
                                    "service {service_id:?} revision overflow"
                                )));
                            }
                            let mut targets =
                                BTreeMap::<String, DeploymentImageResolutionNodeRecord>::new();
                            for task in previous.tasks.values().filter(|task| {
                                task.service_id == existing.id
                                    && task.revision == existing.revision
                                    && task.desired == DesiredTaskState::Running
                                    && live.contains(&task.node_id)
                                    && task.container_id.is_some()
                                    && matches!(
                                        task.observed,
                                        ObservedTaskState::Starting
                                            | ObservedTaskState::Running
                                            | ObservedTaskState::Healthy
                                    )
                            }) {
                                targets
                                    .entry(task.node_id.clone())
                                    .or_insert_with(|| DeploymentImageResolutionNodeRecord {
                                        task_ids: Vec::new(),
                                        status: ImageResolutionStatus::Checking,
                                        old_image_ids: BTreeMap::new(),
                                        resolved_image_id: None,
                                        error: None,
                                    })
                                    .task_ids
                                    .push(task.id.clone());
                            }
                            let status = if targets.is_empty() {
                                ImageResolutionStatus::Unchanged
                            } else {
                                ImageResolutionStatus::Checking
                            };
                            image_resolutions.insert(
                                id.clone(),
                                DeploymentImageResolutionRecord {
                                    service_id: id,
                                    service: name,
                                    image: spec.image.clone(),
                                    baseline_revision: existing.revision,
                                    status,
                                    nodes: targets,
                                },
                            );
                        }
                        ServiceUpdatePlan::Reconcile { bump_revision } => {
                            if bump_revision {
                                let Some(revision) = existing.revision.checked_add(1) else {
                                    let service_id = existing.id.clone();
                                    inner.state = previous;
                                    return Err(ControllerError::Invalid(format!(
                                        "service {service_id:?} revision overflow"
                                    )));
                                };
                                existing.revision = revision;
                            }
                            existing.spec = spec;
                            existing.deleted = false;
                        }
                    }
                }
                None => {
                    new_service_ids.insert(id.clone());
                    inner.state.services.insert(
                        id.clone(),
                        ServiceRecord {
                            job_cursor: None,
                            id,
                            stack: stack_name.to_owned(),
                            name,
                            revision: 1,
                            spec,
                            deleted: false,
                        },
                    );
                }
            }
        }
        let mut deployment_history = previous
            .stacks
            .get(stack_name)
            .map(|stack| stack.deployment_history.clone())
            .unwrap_or_default();
        if let Some(mut previous_deployment) = previous
            .stacks
            .get(stack_name)
            .and_then(|stack| stack.deployment.clone())
        {
            if previous_deployment.status.is_active() {
                previous_deployment.status = if cancelling {
                    StackDeploymentStatus::Cancelled
                } else {
                    StackDeploymentStatus::Superseded
                };
                previous_deployment.finished_at_unix_ms = Some(started_at_unix_ms);
                previous_deployment.superseded_by = Some(deployment_generation);
            }
            deployment_history.insert(previous_deployment.generation, previous_deployment);
        }
        while deployment_history.len() > 20 {
            let Some(oldest) = deployment_history.keys().next().copied() else {
                break;
            };
            deployment_history.remove(&oldest);
        }
        let baseline = match previous.stacks.get(stack_name) {
            Some(stack) => last_healthy_snapshot(stack).cloned(),
            None => Some(StackDeploymentSnapshot::default()),
        };
        let progress_deadline_seconds = inner.cluster.deployment.progress_deadline_seconds;
        inner.state.stacks.insert(
            stack_name.to_owned(),
            StackRecord {
                name: stack_name.to_owned(),
                applied_at_unix_ms: started_at_unix_ms,
                services: desired_ids.into_iter().collect(),
                gateway: stack_gateway,
                deployment: Some(StackDeploymentRecord {
                    generation: deployment_generation,
                    status: StackDeploymentStatus::Reconciling,
                    started_at_unix_ms,
                    last_progress_at_unix_ms: started_at_unix_ms,
                    progress_deadline_seconds,
                    wait_for_gateway,
                    finished_at_unix_ms: None,
                    superseded_by: None,
                    retry_revision: 0,
                    errors: Vec::new(),
                    image_resolutions,
                    conditions: Vec::new(),
                    snapshot,
                }),
                deployment_history,
                last_healthy_snapshot: baseline,
            },
        );
        restore_unclaimed_service_revisions(&mut inner.state, &new_service_ids);
        if let Some(id) = owned_operation {
            let operation = inner
                .state
                .service_operations
                .get_mut(id)
                .expect("owned operation exists");
            operation.view.deployment_generation = Some(deployment_generation);
            operation.view.phase = "waiting_health".into();
            operation.view.revision += 1;
            operation.updated_at_unix_ms = unix_ms();
        }
        adopt_unclaimed_tasks(&mut inner.state, stack_name);
        scheduler::reconcile(&mut inner.state, &live);
        gateway::replace_stack_route(&mut inner.state, stack_name);
        if let Err(error) = self.refresh_stack_deployments_locked(&mut inner, unix_ms()) {
            inner.state = previous;
            return Err(error.into());
        }
        if let Err(error) = self.commit_locked(&mut inner).await {
            inner.state = previous;
            return Err(error.into());
        }
        deployment_response(&inner, stack_name, Some(deployment_generation))
    }

    pub(super) fn begin_stack_deployment(
        &self,
        stack_name: &str,
    ) -> Result<StackDeployment<'_>, ControllerError> {
        let mut active = self
            .deploying_stacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !active.insert(stack_name.to_owned()) {
            return Err(ControllerError::Conflict(format!(
                "stack {stack_name:?} already has a deployment in progress"
            )));
        }
        Ok(StackDeployment {
            active: &self.deploying_stacks,
            stack_name: stack_name.to_owned(),
        })
    }

    pub(super) async fn wait_for_deployment(
        &self,
        stack_name: &str,
        generation: Option<u64>,
        after_revision: Option<u64>,
        wait: Duration,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        let mut changes = self.status_changes.subscribe();
        let snapshot = {
            let inner = self.inner.lock().await;
            deployment_response(&inner, stack_name, generation)?
        };
        if after_revision != Some(snapshot.revision) || snapshot.status.is_terminal() {
            return Ok(snapshot);
        }
        let _ = tokio::time::timeout(wait, changes.changed()).await;
        let inner = self.inner.lock().await;
        deployment_response(&inner, stack_name, generation)
    }

    pub(super) async fn list_stack_deployments(
        &self,
        stack_name: &str,
    ) -> Result<StackDeploymentListResponse, ControllerError> {
        let inner = self.inner.lock().await;
        stack_deployment_list(&inner, stack_name)
    }

    pub(super) async fn list_deployments(&self) -> Result<DeploymentListResponse, ControllerError> {
        let inner = self.inner.lock().await;
        let mut stacks = Vec::new();
        for stack_name in inner.state.stacks.keys() {
            let deployments = stack_deployment_list(&inner, stack_name)?;
            if deployments.current.is_some() || !deployments.history.is_empty() {
                stacks.push(deployments);
            }
        }
        Ok(DeploymentListResponse { stacks })
    }

    pub(super) async fn retry_stack_deployment(
        &self,
        stack_name: &str,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        validate_stack_name(stack_name)?;
        let _deployment = self.begin_stack_deployment(stack_name)?;
        let mut inner = self.inner.lock().await;
        if inner.state.service_operations.values().any(|op| {
            op.stack == stack_name
                && op.view.status.active()
                && op.view.deployment_generation.is_none()
        }) {
            return Err(ControllerError::Conflict(
                "stack has an active service operation".into(),
            ));
        }
        let previous = inner.state.clone();
        let now = unix_ms();
        let service_ids = inner
            .state
            .stacks
            .get(stack_name)
            .ok_or_else(|| ControllerError::NotFound(format!("stack {stack_name:?} not found")))?
            .services
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>();
        let generation = {
            let deployment = inner
                .state
                .stacks
                .get_mut(stack_name)
                .and_then(|stack| stack.deployment.as_mut())
                .ok_or_else(|| {
                    ControllerError::NotFound(format!(
                        "stack {stack_name:?} has no deployment to retry"
                    ))
                })?;
            if !matches!(
                deployment.status,
                StackDeploymentStatus::Stalled
                    | StackDeploymentStatus::Blocked
                    | StackDeploymentStatus::Failed
            ) {
                return Err(ControllerError::Conflict(format!(
                    "deployment {} for stack {stack_name:?} is {:?} and cannot be retried",
                    deployment.generation, deployment.status
                )));
            }
            deployment.retry_revision =
                deployment.retry_revision.checked_add(1).ok_or_else(|| {
                    ControllerError::Invalid("deployment retry revision overflow".into())
                })?;
            deployment.status = StackDeploymentStatus::Reconciling;
            deployment.last_progress_at_unix_ms = now;
            deployment.finished_at_unix_ms = None;
            deployment.errors.clear();
            for condition in deployment
                .conditions
                .iter_mut()
                .filter(|condition| condition.resolved_at_unix_ms.is_none())
            {
                condition.resolved_at_unix_ms = Some(now);
            }
            for resolution in deployment.image_resolutions.values_mut() {
                if resolution.status == ImageResolutionStatus::Failed {
                    resolution.status = ImageResolutionStatus::Checking;
                }
                for node in resolution.nodes.values_mut() {
                    if node.status == ImageResolutionStatus::Failed {
                        node.status = ImageResolutionStatus::Checking;
                        node.error = None;
                    }
                }
            }
            deployment.generation
        };
        for operation in inner.state.service_operations.values_mut().filter(|op| {
            op.stack == stack_name
                && op.view.deployment_generation == Some(generation)
                && op.view.status
                    == swarmlite_core::service_operations::ServiceOperationStatus::Failed
        }) {
            operation.view.status =
                swarmlite_core::service_operations::ServiceOperationStatus::Running;
            operation.view.error = None;
            operation.view.blocked = false;
            operation.view.stalled = false;
            operation.finished_at_unix_ms = None;
            operation.updated_at_unix_ms = now;
            operation.view.revision += 1;
        }
        for task in
            inner.state.tasks.values_mut().filter(|task| {
                service_ids.contains(&task.service_id) && task.reconcile_error.is_some()
            })
        {
            task.reconcile_error = None;
            task.applied_generation = None;
            task.observed = ObservedTaskState::Pending;
        }
        if let Err(error) = self.commit_locked(&mut inner).await {
            inner.state = previous;
            return Err(error.into());
        }
        deployment_response(&inner, stack_name, Some(generation))
    }

    pub(super) async fn rollback_stack(
        &self,
        stack_name: &str,
        generation: Option<u64>,
    ) -> Result<StackDeploymentResponse, ControllerError> {
        validate_stack_name(stack_name)?;
        let _deployment = self.begin_stack_deployment(stack_name)?;
        let snapshot = {
            let inner = self.inner.lock().await;
            let stack = inner.state.stacks.get(stack_name).ok_or_else(|| {
                ControllerError::NotFound(format!("stack {stack_name:?} not found"))
            })?;
            let deployment = if let Some(generation) = generation {
                stack
                    .deployment
                    .as_ref()
                    .filter(|deployment| deployment.generation == generation)
                    .or_else(|| stack.deployment_history.get(&generation))
                    .ok_or_else(|| {
                        ControllerError::NotFound(format!(
                            "deployment generation {generation} for stack {stack_name:?} not found"
                        ))
                    })?
            } else {
                stack
                    .deployment_history
                    .values()
                    .rev()
                    .find(|deployment| deployment.status == StackDeploymentStatus::Healthy)
                    .ok_or_else(|| {
                        ControllerError::NotFound(format!(
                            "stack {stack_name:?} has no previous healthy deployment"
                        ))
                    })?
            };
            deployment.snapshot.clone()
        };
        self.apply_guarded(
            stack_name,
            DeploymentInput::Apply {
                stack: ParsedStack {
                    services: snapshot.services,
                    gateway: snapshot.gateway,
                },
                replace: true,
            },
            RevisionPolicy::DetectChanges,
            BTreeMap::new(),
        )
        .await
    }

    pub(super) fn refresh_stack_deployments_locked(
        &self,
        inner: &mut Inner,
        now_unix_ms: i64,
    ) -> Result<bool, StorageError> {
        let (gateway_generation, _, _) = self.next_gateway_snapshot(inner)?;
        let enabled = inner
            .state
            .members
            .values()
            .filter(|member| member.gateway_enabled)
            .map(|member| member.id.as_str())
            .collect::<Vec<_>>();
        let gateway_ready = !enabled.is_empty()
            && enabled.iter().all(|node_id| {
                inner.gateway_reports.get(*node_id).is_some_and(|report| {
                    report.error.is_none() && report.applied_generation == Some(gateway_generation)
                })
            });
        let unready_tcp = inner
            .state
            .stacks
            .keys()
            .filter(|stack| !super::gateway_control::tcp_stack_ready(inner, stack))
            .cloned()
            .collect::<BTreeSet<_>>();
        Ok(refresh_stack_deployments(
            &mut inner.state,
            now_unix_ms,
            gateway_ready,
            &unready_tcp,
        ))
    }
}

pub(super) fn is_cancellation_restoration(stack: &StackRecord, generation: u64) -> bool {
    stack
        .deployment_history
        .values()
        .next_back()
        .is_some_and(|previous| {
            previous.status == StackDeploymentStatus::Cancelled
                && previous.superseded_by == Some(generation)
        })
}

pub(super) fn last_healthy_snapshot(stack: &StackRecord) -> Option<&StackDeploymentSnapshot> {
    stack
        .deployment
        .as_ref()
        .filter(|deployment| deployment.status == StackDeploymentStatus::Healthy)
        .map(|deployment| &deployment.snapshot)
        .or(stack.last_healthy_snapshot.as_ref())
        .or_else(|| {
            stack
                .deployment_history
                .values()
                .rev()
                .find(|deployment| deployment.status == StackDeploymentStatus::Healthy)
                .map(|deployment| &deployment.snapshot)
        })
}

fn validate_apply_locked(
    inner: &Inner,
    stack_name: &str,
    stack_gateway: &StackGatewaySpec,
    replace: bool,
) -> Result<(), ControllerError> {
    if inner
        .state
        .stacks
        .get(stack_name)
        .and_then(|stack| stack.deployment.as_ref())
        .is_some_and(|deployment| deployment.status.is_active())
        && !replace
    {
        return Err(ControllerError::Conflict(format!(
            "stack {stack_name:?} already has a deployment in progress"
        )));
    }
    let has_gateway = inner
        .state
        .members
        .values()
        .any(|member| member.gateway_enabled);
    if !has_gateway && stack_gateway.has_routes() {
        return Err(ControllerError::Invalid(
            "gateway routing is enabled but no node has its gateway enabled".to_owned(),
        ));
    }
    validate_gateway_hostname_ownership(&inner.state, stack_name, stack_gateway)?;
    for route in &stack_gateway.tcp_routes {
        if inner.cluster.gateway.listen.iter().any(|listen| {
            listen
                .rsplit_once(':')
                .and_then(|(_, port)| port.parse::<u16>().ok())
                == Some(route.listen)
        }) {
            return Err(ControllerError::Invalid(format!(
                "TCP listen port {} conflicts with the Gateway HTTP listener",
                route.listen
            )));
        }
    }
    inner
        .generation
        .checked_add(1)
        .ok_or_else(|| ControllerError::Invalid("control-plane generation overflow".to_owned()))?;
    Ok(())
}

pub(super) fn refresh_stack_deployments(
    state: &mut ClusterState,
    now_unix_ms: i64,
    gateway_ready: bool,
    unready_tcp: &BTreeSet<String>,
) -> bool {
    let stack_names = state.stacks.keys().cloned().collect::<Vec<_>>();
    let mut changed = false;
    for stack_name in stack_names {
        let Some(deployment) = state
            .stacks
            .get(&stack_name)
            .and_then(|stack| stack.deployment.clone())
        else {
            continue;
        };
        if deployment.status.is_terminal() {
            continue;
        }
        let next_status = if deployment_is_healthy(
            state,
            &stack_name,
            deployment.generation,
            gateway_ready && !unready_tcp.contains(&stack_name),
        ) {
            Some(StackDeploymentStatus::Healthy)
        } else {
            let deadline_seconds = deployment.progress_deadline_seconds;
            let timeout_ms =
                i64::try_from(deadline_seconds.saturating_mul(1_000)).unwrap_or(i64::MAX);
            (now_unix_ms.saturating_sub(deployment.last_progress_at_unix_ms) >= timeout_ms
                && deployment.status != StackDeploymentStatus::Stalled)
                .then_some(StackDeploymentStatus::Stalled)
        };
        if let Some(status) = next_status {
            let stack = state
                .stacks
                .get_mut(&stack_name)
                .expect("stack was present above");
            let deployment = stack
                .deployment
                .as_mut()
                .expect("deployment was present above");
            deployment.status = status;
            if status.is_terminal() {
                if status == StackDeploymentStatus::Healthy {
                    stack.last_healthy_snapshot = Some(deployment.snapshot.clone());
                    resolve_deployment_condition(
                        deployment,
                        StackDeploymentConditionKind::ProgressDeadlineExceeded,
                        now_unix_ms,
                    );
                    resolve_deployment_condition(
                        deployment,
                        StackDeploymentConditionKind::UserActionRequired,
                        now_unix_ms,
                    );
                }
                deployment.finished_at_unix_ms = Some(now_unix_ms);
            } else {
                set_deployment_condition(
                    deployment,
                    StackDeploymentConditionKind::ProgressDeadlineExceeded,
                    now_unix_ms,
                    "no_progress".into(),
                    format!(
                        "deployment made no observable progress for {} seconds",
                        deployment.progress_deadline_seconds
                    ),
                );
            }
            changed = true;
        }
    }
    changed
}

pub(super) fn apply_task_result(
    state: &mut ClusterState,
    node_id: &str,
    report: &TaskReconcileReport,
) -> (bool, bool) {
    let Some(task) = state.tasks.get(&report.task_id) else {
        return apply_unclaimed_task_result(state, node_id, report);
    };
    if task.node_id != node_id {
        return (false, false);
    }
    let task_revision = task.revision;
    let Some(service) = state.services.get(&task.service_id) else {
        return (false, false);
    };
    let service_revision = service.revision;
    let stack_name = service.stack.clone();
    let service_name = service.name.clone();
    let Some(deployment) = state
        .stacks
        .get(&stack_name)
        .and_then(|stack| stack.deployment.as_ref())
    else {
        return (false, false);
    };
    if report.desired_generation != deployment.generation
        || report
            .applied_generation
            .is_some_and(|generation| generation != report.desired_generation)
        || (report.error.is_none()) != report.applied_generation.is_some()
    {
        return (false, false);
    }

    let mut soft_changed = false;
    let task = state
        .tasks
        .get_mut(&report.task_id)
        .expect("task was present above");
    let next_error = report.error.as_ref().map(|message| TaskReconcileError {
        phase: report.phase,
        message: message.clone(),
    });
    if task.applied_generation != report.applied_generation || task.reconcile_error != next_error {
        task.applied_generation = report.applied_generation;
        task.reconcile_error = next_error;
        soft_changed = true;
    }
    if report.error.is_some() && task.observed != ObservedTaskState::Failed {
        task.observed = ObservedTaskState::Failed;
        soft_changed = true;
    }

    let Some(message) = report.error.as_ref() else {
        return (soft_changed, false);
    };
    if task_revision != service_revision && report.phase != crate::model::TaskReconcilePhase::Remove
    {
        return (soft_changed, false);
    }
    let deployment = state
        .stacks
        .get_mut(&stack_name)
        .and_then(|stack| stack.deployment.as_mut())
        .expect("deployment was present above");
    if deployment.status.is_terminal() {
        return (soft_changed, false);
    }
    let error = StackDeploymentError {
        task_id: report.task_id.clone(),
        service: service_name,
        node_id: node_id.to_owned(),
        phase: report.phase,
        message: message.clone(),
    };
    let mut deployment_changed = false;
    if !deployment.errors.contains(&error) {
        deployment.errors.push(error);
        deployment_changed = true;
    }
    if deployment.status.is_active() {
        let blocked = deployment_error_requires_user(message);
        deployment.status = if blocked {
            set_deployment_condition(
                deployment,
                StackDeploymentConditionKind::UserActionRequired,
                unix_ms(),
                "runtime_dependency".into(),
                message.clone(),
            );
            StackDeploymentStatus::Blocked
        } else {
            StackDeploymentStatus::Failed
        };
        deployment.finished_at_unix_ms = (!blocked).then(unix_ms);
        deployment_changed = true;
    }
    (true, deployment_changed)
}

fn apply_unclaimed_task_result(
    state: &mut ClusterState,
    node_id: &str,
    report: &TaskReconcileReport,
) -> (bool, bool) {
    let Some(task) = state
        .unclaimed_tasks
        .get(&report.task_id)
        .filter(|task| task.node_id == node_id)
    else {
        return (false, false);
    };
    let stack_name = task.stack.clone();
    let service_name = task.service.clone();
    let Some(deployment) = state
        .stacks
        .get(&stack_name)
        .and_then(|stack| stack.deployment.as_ref())
    else {
        return (false, false);
    };
    if report.desired_generation != deployment.generation
        || report
            .applied_generation
            .is_some_and(|generation| generation != report.desired_generation)
        || (report.error.is_none()) != report.applied_generation.is_some()
    {
        return (false, false);
    }
    let Some(message) = report.error.as_ref() else {
        return (false, false);
    };
    let deployment = state
        .stacks
        .get_mut(&stack_name)
        .and_then(|stack| stack.deployment.as_mut())
        .expect("deployment was present above");
    if deployment.status.is_terminal() {
        return (false, false);
    }
    let error = StackDeploymentError {
        task_id: report.task_id.clone(),
        service: service_name,
        node_id: node_id.to_owned(),
        phase: report.phase,
        message: message.clone(),
    };
    let mut deployment_changed = false;
    if !deployment.errors.contains(&error) {
        deployment.errors.push(error);
        deployment_changed = true;
    }
    if deployment.status.is_active() {
        let blocked = deployment_error_requires_user(message);
        deployment.status = if blocked {
            set_deployment_condition(
                deployment,
                StackDeploymentConditionKind::UserActionRequired,
                unix_ms(),
                "runtime_dependency".into(),
                message.clone(),
            );
            StackDeploymentStatus::Blocked
        } else {
            StackDeploymentStatus::Failed
        };
        deployment.finished_at_unix_ms = (!blocked).then(unix_ms);
        deployment_changed = true;
    }
    (false, deployment_changed)
}

pub(super) fn apply_image_progress(
    state: &mut ClusterState,
    node_id: &str,
    progress: &ImageResolutionProgress,
) -> bool {
    if !matches!(
        progress.status,
        ImageResolutionStatus::Checking
            | ImageResolutionStatus::Pulling
            | ImageResolutionStatus::Comparing
    ) {
        return false;
    }
    let Some(deployment) = state
        .stacks
        .values_mut()
        .filter_map(|stack| stack.deployment.as_mut())
        .find(|deployment| {
            deployment.generation == progress.deployment_generation && deployment.status.is_active()
        })
    else {
        return false;
    };
    let mut changed = false;
    for resolution in deployment
        .image_resolutions
        .values_mut()
        .filter(|resolution| resolution.image == progress.image && !resolution.status.is_complete())
    {
        let Some(node) = resolution.nodes.get_mut(node_id) else {
            continue;
        };
        if !node.status.is_complete() && node.status != progress.status {
            node.status = progress.status;
            changed = true;
        }
        let aggregate = resolution
            .nodes
            .values()
            .filter(|node| !node.status.is_complete())
            .map(|node| node.status)
            .max()
            .unwrap_or(resolution.status);
        if !resolution.status.is_complete() && resolution.status != aggregate {
            resolution.status = aggregate;
            changed = true;
        }
    }
    changed
}

pub(super) fn apply_image_resolution_report(
    state: &mut ClusterState,
    node_id: &str,
    report: &ImageResolutionReport,
) -> bool {
    let Some(stack_name) = state.stacks.iter().find_map(|(stack_name, stack)| {
        stack
            .deployment
            .as_ref()
            .filter(|deployment| {
                deployment.generation == report.deployment_generation
                    && deployment.status.is_active()
            })
            .map(|_| stack_name.clone())
    }) else {
        return false;
    };

    let expected = state
        .stacks
        .get(&stack_name)
        .and_then(|stack| stack.deployment.as_ref())
        .into_iter()
        .flat_map(|deployment| deployment.image_resolutions.values())
        .filter(|resolution| {
            resolution.image == report.image
                && !resolution.status.is_complete()
                && resolution
                    .nodes
                    .get(node_id)
                    .is_some_and(|node| !node.status.is_complete())
        })
        .map(|resolution| (resolution.service_id.clone(), resolution.clone()))
        .collect::<BTreeMap<_, _>>();
    if expected.is_empty() {
        return false;
    }

    let validation_error = report.error.clone().or_else(|| {
        let Some(resolved_image_id) = report.resolved_image_id.as_deref() else {
            return Some("runtime did not report the resolved image ID".to_owned());
        };
        if resolved_image_id.is_empty() {
            return Some("runtime reported an empty image ID".to_owned());
        }
        let reported = report
            .services
            .iter()
            .map(|service| service.service_id.as_str())
            .collect::<BTreeSet<_>>();
        let expected_ids = expected.keys().map(String::as_str).collect::<BTreeSet<_>>();
        if reported != expected_ids {
            return Some("image resolution report did not cover the assigned services".to_owned());
        }
        for service in &report.services {
            let expected_tasks = expected[&service.service_id]
                .nodes
                .get(node_id)
                .expect("target node was filtered above")
                .task_ids
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            let reported_tasks = service
                .old_image_ids
                .keys()
                .map(String::as_str)
                .collect::<BTreeSet<_>>();
            if expected_tasks != reported_tasks {
                return Some(format!(
                    "image resolution report for service {:?} did not cover its running tasks",
                    service.service_id
                ));
            }
            let changed = service
                .old_image_ids
                .values()
                .any(|image_id| image_id != resolved_image_id);
            if service.changed != changed {
                return Some(format!(
                    "image resolution report for service {:?} contained an inconsistent comparison",
                    service.service_id
                ));
            }
        }
        None
    });
    if let Some(message) = validation_error {
        let deployment = state
            .stacks
            .get_mut(&stack_name)
            .and_then(|stack| stack.deployment.as_mut())
            .expect("deployment was found above");
        for resolution in deployment
            .image_resolutions
            .values_mut()
            .filter(|resolution| expected.contains_key(&resolution.service_id))
        {
            resolution.status = ImageResolutionStatus::Failed;
            if let Some(node) = resolution.nodes.get_mut(node_id) {
                node.status = ImageResolutionStatus::Failed;
                node.error = Some(message.clone());
            }
            let error = StackDeploymentError {
                task_id: format!("image:{}", report.image),
                service: resolution.service.clone(),
                node_id: node_id.to_owned(),
                phase: crate::model::TaskReconcilePhase::Pull,
                message: message.clone(),
            };
            if !deployment.errors.contains(&error) {
                deployment.errors.push(error);
            }
        }
        let now = unix_ms();
        if deployment_error_requires_user(&message) {
            set_deployment_condition(
                deployment,
                StackDeploymentConditionKind::UserActionRequired,
                now,
                "image_pull_dependency".into(),
                message,
            );
            deployment.status = StackDeploymentStatus::Blocked;
            deployment.finished_at_unix_ms = None;
        } else {
            deployment.status = StackDeploymentStatus::Failed;
            deployment.finished_at_unix_ms = Some(now);
        }
        return true;
    }

    let resolved_image_id = report
        .resolved_image_id
        .as_ref()
        .expect("validated successful report has an image ID")
        .clone();
    let reports = report
        .services
        .iter()
        .map(|service| (service.service_id.as_str(), service))
        .collect::<BTreeMap<_, _>>();
    let mut changed_services = Vec::new();
    {
        let deployment = state
            .stacks
            .get_mut(&stack_name)
            .and_then(|stack| stack.deployment.as_mut())
            .expect("deployment was found above");
        for resolution in deployment
            .image_resolutions
            .values_mut()
            .filter(|resolution| expected.contains_key(&resolution.service_id))
        {
            let service_report = reports[resolution.service_id.as_str()];
            let node = resolution
                .nodes
                .get_mut(node_id)
                .expect("target node was validated above");
            node.old_image_ids.clone_from(&service_report.old_image_ids);
            node.resolved_image_id = Some(resolved_image_id.clone());
            node.error = None;
            node.status = if service_report.changed {
                ImageResolutionStatus::Changed
            } else {
                ImageResolutionStatus::Unchanged
            };
            if resolution
                .nodes
                .values()
                .all(|node| node.status.is_complete())
            {
                resolution.status = if resolution
                    .nodes
                    .values()
                    .any(|node| node.status == ImageResolutionStatus::Changed)
                {
                    changed_services
                        .push((resolution.service_id.clone(), resolution.baseline_revision));
                    ImageResolutionStatus::Changed
                } else {
                    ImageResolutionStatus::Unchanged
                };
            }
        }
    }
    for (service_id, baseline_revision) in changed_services {
        let service = state
            .services
            .get_mut(&service_id)
            .expect("image resolution references an existing service");
        if service.revision == baseline_revision {
            service.revision = service
                .revision
                .checked_add(1)
                .expect("image resolution revision overflow was validated at apply time");
        }
    }
    true
}

fn deployment_is_healthy(
    state: &ClusterState,
    stack_name: &str,
    generation: u64,
    gateway_ready: bool,
) -> bool {
    deployment_replacement_ready(state, stack_name, generation, gateway_ready)
        && state.tasks.values().all(|task| {
            if task.job.is_some() {
                return true;
            }
            let Some(service) = state.services.get(&task.service_id) else {
                return true;
            };
            if service.stack != stack_name {
                return true;
            }
            let is_current = !service.deleted
                && task.revision == service.revision
                && task.desired == DesiredTaskState::Running;
            is_current || task.observed == ObservedTaskState::Lost
        })
        && !state
            .unclaimed_tasks
            .values()
            .any(|task| task.stack == stack_name)
}

pub(super) fn deployment_replacement_ready(
    state: &ClusterState,
    stack_name: &str,
    generation: u64,
    gateway_ready: bool,
) -> bool {
    let Some(stack) = state.stacks.get(stack_name) else {
        return false;
    };
    let Some(deployment) = stack
        .deployment
        .as_ref()
        .filter(|deployment| deployment.generation == generation)
    else {
        return false;
    };
    if !deployment
        .image_resolutions
        .values()
        .all(|resolution| resolution.status.is_complete())
    {
        return false;
    }
    let replicas_healthy = stack.services.iter().all(|service_id| {
        let Some(service) = state
            .services
            .get(service_id)
            .filter(|service| !service.deleted)
        else {
            return false;
        };
        if service.spec.job.is_some() {
            return true;
        }
        state
            .tasks
            .values()
            .filter(|task| {
                task.service_id == service.id
                    && task.revision == service.revision
                    && task.desired == DesiredTaskState::Running
                    && task.observed == ObservedTaskState::Healthy
                    && task.applied_generation == Some(generation)
                    && task.ports.iter().all(|port| port.published.is_some())
            })
            .count()
            >= service.spec.replicas as usize
    });
    (!deployment.wait_for_gateway || gateway_ready) && replicas_healthy
}

fn deployment_response(
    inner: &Inner,
    stack_name: &str,
    generation: Option<u64>,
) -> Result<StackDeploymentResponse, ControllerError> {
    let stack = inner
        .state
        .stacks
        .get(stack_name)
        .ok_or_else(|| ControllerError::NotFound(format!("stack {stack_name:?} not found")))?;
    let generation = generation.or_else(|| {
        stack
            .deployment
            .as_ref()
            .map(|deployment| deployment.generation)
    });
    let generation = generation.ok_or_else(|| {
        ControllerError::NotFound(format!("stack {stack_name:?} has no deployments"))
    })?;
    let (deployment, current) = if let Some(deployment) = stack
        .deployment
        .as_ref()
        .filter(|deployment| deployment.generation == generation)
    {
        (deployment, true)
    } else if let Some(deployment) = stack.deployment_history.get(&generation) {
        (deployment, false)
    } else {
        return Err(ControllerError::NotFound(format!(
            "deployment generation {generation} for stack {stack_name:?} not found"
        )));
    };
    let services = if current {
        stack
            .services
            .iter()
            .filter_map(|service_id| inner.state.services.get(service_id))
            .filter(|service| !service.deleted)
            .map(|service| {
                let tasks = inner.state.tasks.values().filter(|task| {
                    task.service_id == service.id
                        && task.revision == service.revision
                        && task.desired == DesiredTaskState::Running
                });
                let mut applied = 0_u32;
                let mut healthy = 0_u32;
                for task in tasks {
                    if task.applied_generation == Some(generation) {
                        applied += 1;
                        if task.observed == ObservedTaskState::Healthy {
                            healthy += 1;
                        }
                    }
                }
                StackDeploymentServiceProgress {
                    service: service.name.clone(),
                    replicas: service.spec.replicas,
                    applied,
                    healthy,
                }
            })
            .collect()
    } else {
        deployment
            .snapshot
            .services
            .iter()
            .map(|(service, spec)| {
                let converged = deployment.status == StackDeploymentStatus::Healthy;
                StackDeploymentServiceProgress {
                    service: service.clone(),
                    replicas: spec.replicas,
                    applied: if converged { spec.replicas } else { 0 },
                    healthy: if converged { spec.replicas } else { 0 },
                }
            })
            .collect()
    };
    let mut task_phase_counts = BTreeMap::new();
    for progress in inner
        .task_progress
        .values()
        .filter(|progress| current && progress.desired_generation == generation)
    {
        let progress_stack = inner
            .state
            .tasks
            .get(&progress.task_id)
            .and_then(|task| inner.state.services.get(&task.service_id))
            .map(|service| service.stack.as_str())
            .or_else(|| {
                inner
                    .state
                    .unclaimed_tasks
                    .get(&progress.task_id)
                    .map(|task| task.stack.as_str())
            });
        if progress_stack == Some(stack_name) {
            *task_phase_counts.entry(progress.phase).or_insert(0_u32) += 1;
        }
    }
    let task_phases = task_phase_counts
        .into_iter()
        .map(|(phase, tasks)| StackDeploymentTaskPhaseProgress { phase, tasks })
        .collect();
    let image_resolutions = deployment
        .image_resolutions
        .values()
        .map(|resolution| StackDeploymentImageProgress {
            service: resolution.service.clone(),
            image: resolution.image.clone(),
            status: resolution.status,
            completed_nodes: u32::try_from(
                resolution
                    .nodes
                    .values()
                    .filter(|node| node.status.is_complete())
                    .count(),
            )
            .unwrap_or(u32::MAX),
            total_nodes: u32::try_from(resolution.nodes.len()).unwrap_or(u32::MAX),
        })
        .collect();
    let pending_removals = if current {
        let assigned = inner.state.tasks.values().filter(|task| {
            if task.job.is_some() {
                return false;
            }
            let Some(service) = inner.state.services.get(&task.service_id) else {
                return false;
            };
            if service.stack != stack_name {
                return false;
            }
            let is_current = !service.deleted
                && task.revision == service.revision
                && task.desired == DesiredTaskState::Running;
            !is_current && task.observed != ObservedTaskState::Lost
        });
        let unclaimed = inner
            .state
            .unclaimed_tasks
            .values()
            .filter(|task| task.stack == stack_name);
        u32::try_from(assigned.count().saturating_add(unclaimed.count())).unwrap_or(u32::MAX)
    } else {
        0
    };
    let gateway = (current && deployment.wait_for_gateway).then(|| {
        let enabled = inner
            .state
            .members
            .values()
            .filter(|member| member.gateway_enabled)
            .map(|member| member.id.as_str())
            .collect::<Vec<_>>();
        let applied_nodes = enabled
            .iter()
            .filter(|node_id| {
                inner.gateway_reports.get(**node_id).is_some_and(|report| {
                    report.error.is_none()
                        && report.applied_generation == Some(inner.gateway_generation)
                })
            })
            .count();
        let errors = enabled
            .iter()
            .filter_map(|node_id| {
                inner
                    .gateway_reports
                    .get(*node_id)
                    .and_then(|report| report.error.clone())
                    .map(|error| ((*node_id).to_owned(), error))
            })
            .collect();
        StackDeploymentGatewayProgress {
            generation: inner.gateway_generation,
            applied_nodes: u32::try_from(applied_nodes).unwrap_or(u32::MAX),
            total_nodes: u32::try_from(enabled.len()).unwrap_or(u32::MAX),
            errors,
        }
    });
    Ok(StackDeploymentResponse {
        stack: stack_name.to_owned(),
        generation,
        revision: inner.status_revision,
        status: deployment.status,
        started_at_unix_ms: deployment.started_at_unix_ms,
        last_progress_at_unix_ms: deployment.last_progress_at_unix_ms,
        progress_deadline_seconds: deployment.progress_deadline_seconds,
        finished_at_unix_ms: deployment.finished_at_unix_ms,
        superseded_by: deployment.superseded_by,
        retry_revision: deployment.retry_revision,
        services,
        pending_removals,
        task_phases,
        image_resolutions,
        gateway,
        errors: deployment.errors.clone(),
        conditions: deployment.conditions.clone(),
    })
}

fn stack_deployment_list(
    inner: &Inner,
    stack_name: &str,
) -> Result<StackDeploymentListResponse, ControllerError> {
    let stack = inner
        .state
        .stacks
        .get(stack_name)
        .ok_or_else(|| ControllerError::NotFound(format!("stack {stack_name:?} not found")))?;
    let current = stack
        .deployment
        .as_ref()
        .map(|deployment| deployment_response(inner, stack_name, Some(deployment.generation)))
        .transpose()?;
    let history = stack
        .deployment_history
        .values()
        .rev()
        .map(|deployment| StackDeploymentSummary {
            generation: deployment.generation,
            status: deployment.status,
            started_at_unix_ms: deployment.started_at_unix_ms,
            last_progress_at_unix_ms: deployment.last_progress_at_unix_ms,
            progress_deadline_seconds: deployment.progress_deadline_seconds,
            finished_at_unix_ms: deployment.finished_at_unix_ms,
            superseded_by: deployment.superseded_by,
            retry_revision: deployment.retry_revision,
        })
        .collect();
    Ok(StackDeploymentListResponse {
        stack: stack_name.to_owned(),
        current,
        history,
    })
}

fn deployment_error_requires_user(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "unauthorized",
        "authentication required",
        "denied",
        "forbidden",
        "no basic auth credentials",
        "port is already allocated",
        "no matching node",
        "insufficient disk",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

fn set_deployment_condition(
    deployment: &mut StackDeploymentRecord,
    kind: StackDeploymentConditionKind,
    now_unix_ms: i64,
    reason: String,
    message: String,
) {
    if let Some(condition) = deployment
        .conditions
        .iter_mut()
        .find(|condition| condition.kind == kind && condition.resolved_at_unix_ms.is_none())
    {
        condition.reason = reason;
        condition.message = message;
        return;
    }
    deployment.conditions.push(StackDeploymentCondition {
        kind,
        observed_at_unix_ms: now_unix_ms,
        resolved_at_unix_ms: None,
        reason,
        message,
    });
}

fn resolve_deployment_condition(
    deployment: &mut StackDeploymentRecord,
    kind: StackDeploymentConditionKind,
    now_unix_ms: i64,
) {
    for condition in deployment
        .conditions
        .iter_mut()
        .filter(|condition| condition.kind == kind && condition.resolved_at_unix_ms.is_none())
    {
        condition.resolved_at_unix_ms = Some(now_unix_ms);
    }
}

pub(super) fn mark_deployment_progress(
    state: &mut ClusterState,
    stack_name: &str,
    generation: u64,
    progress_at_unix_ms: i64,
) -> bool {
    let Some(deployment) = state
        .stacks
        .get_mut(stack_name)
        .and_then(|stack| stack.deployment.as_mut())
        .filter(|deployment| deployment.generation == generation && deployment.status.is_active())
    else {
        return false;
    };
    let mut changed = false;
    if progress_at_unix_ms > deployment.last_progress_at_unix_ms {
        deployment.last_progress_at_unix_ms = progress_at_unix_ms;
        changed = true;
    }
    if deployment.status == StackDeploymentStatus::Stalled {
        deployment.status = StackDeploymentStatus::Reconciling;
        deployment.finished_at_unix_ms = None;
        resolve_deployment_condition(
            deployment,
            StackDeploymentConditionKind::ProgressDeadlineExceeded,
            progress_at_unix_ms,
        );
        changed = true;
    }
    changed
}
