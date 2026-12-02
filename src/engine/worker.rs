use crate::dsl::dsl_parser::{DoBlock, MockLatency, MockResponse, Step};
use crate::engine::config::parse_duration;
use crate::engine::context::{VuContext, compute_context_diff, redact_map};
use crate::engine::ldap::LdapExecutor;
use crate::engine::protocol::{
    CassandraExecutor, GrpcExecutor, HttpExecutor, KafkaExecutor, PostgresExecutor,
    ProtocolExecutor, ProtocolResponse, ScriptExecutor, build_url_with_params,
};
use crate::engine::state::{
    ExecutionPlan, ExecutionTask, StepRequestTrace, StepResponseTrace, StepResult, StepStatus,
    ValidationResult,
};
use crate::engine::storage::sled_store::SledStore;
use anyhow::{Result, anyhow};
use chrono::Utc;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::task::JoinSet;
use tokio::time::{Duration, sleep};

pub struct VuWorker {
    pub vu_id: u32,
    pub plan: Arc<ExecutionPlan>,
    pub store: Arc<SledStore>,
    pub async_tasks: HashMap<String, tokio::task::JoinHandle<()>>,
    pub mock_call_counts: HashMap<String, usize>,
}

impl VuWorker {
    pub fn new(vu_id: u32, plan: Arc<ExecutionPlan>, store: Arc<SledStore>) -> Self {
        Self {
            vu_id,
            plan,
            store,
            async_tasks: HashMap::new(),
            mock_call_counts: HashMap::new(),
        }
    }

    #[tracing::instrument(
        name = "evento.vu",
        skip(self),
        fields(run_id = %self.plan.run_id, vu_id = self.vu_id)
    )]
    pub async fn run(&mut self) -> Result<Option<String>> {
        let mut context = VuContext::new(self.plan.run_id.clone(), self.vu_id);
        context.grpc_defaults = self.plan.config.grpc.clone();
        context.ldap_defaults = self.plan.config.ldap.clone();

        let mut current_idx = 0;
        let num_tasks = self.plan.tasks.len();

        while current_idx < num_tasks {
            // Check if cancelled
            if let Ok(Some(state_json)) = self.store.get_run_state(&self.plan.run_id)
                && state_json.contains("Cancelled")
            {
                break;
            }

            let task = self.plan.tasks[current_idx].clone();

            // Handle wait_for barrier
            if let Some(wait_list) = &task.step_definition.wait_for {
                for wait_step in wait_list {
                    if let Some(handle) = self.async_tasks.remove(wait_step) {
                        let _ = handle.await;
                    }
                }
            }

            // Handle async execution (fire-and-forget)
            if task.step_definition.r#async.unwrap_or(false) {
                let mut ctx_clone = context.clone();
                let mut worker_clone =
                    VuWorker::new(self.vu_id, self.plan.clone(), self.store.clone());

                let handle = tokio::spawn(async move {
                    let _ = worker_clone.execute_task(&task, &mut ctx_clone).await;
                });

                self.async_tasks
                    .insert(self.plan.tasks[current_idx].step_name.clone(), handle);
                current_idx += 1;
                continue;
            }

            // Execute the step sequentially
            let status = self.execute_task(&task, &mut context).await?;

            if let StepStatus::Failed(reason) = status {
                if let Some(on_failure) = &task.step_definition.on_failure
                    && let Some(idx) = self
                        .plan
                        .tasks
                        .iter()
                        .position(|t| t.step_name == *on_failure)
                {
                    current_idx = idx;
                    continue;
                }
                return Ok(Some(format!(
                    "VU {} step '{}' failed: {}",
                    self.vu_id, task.step_name, reason
                )));
            } else if let Some(on_success) = &task.step_definition.on_success
                && let Some(idx) = self
                    .plan
                    .tasks
                    .iter()
                    .position(|t| t.step_name == *on_success)
            {
                current_idx = idx;
                continue;
            }

            current_idx += 1;
        }

        Ok(None)
    }

    fn execute_task_boxed<'a>(
        &'a mut self,
        task: &'a ExecutionTask,
        ctx: &'a mut VuContext,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<StepStatus>> + Send + 'a>> {
        Box::pin(self.execute_task(task, ctx))
    }

    async fn execute_task(
        &mut self,
        task: &ExecutionTask,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let step_def = &task.step_definition;

        // Handle Parallel Block Execution (§5.3)
        if let Some(branches) = &step_def.parallel {
            let branches = branches.clone();
            let fut: std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<StepStatus>> + Send + '_>,
            > = Box::pin(self.execute_parallel(task, &branches, ctx));
            return fut.await;
        }

        // Handle Loop Execution (§5.4)
        if let Some(loop_config) = &step_def.loop_config {
            if let (Some(over_var), Some(from_expr)) = (&loop_config.over, &loop_config.from) {
                let resolved_from = ctx.interpolate(from_expr);
                match serde_json::from_str::<serde_json::Value>(&resolved_from) {
                    Ok(serde_json::Value::Array(items)) => {
                        let max_count = match &loop_config.count {
                            Some(serde_yaml::Value::Number(n)) => n.as_u64().map(|v| v as usize),
                            Some(serde_yaml::Value::String(s)) => {
                                ctx.interpolate(s).parse::<usize>().ok()
                            }
                            _ => None,
                        };
                        let iter_items: Vec<&serde_json::Value> = match max_count {
                            Some(limit) => items.iter().take(limit).collect(),
                            None => items.iter().collect(),
                        };

                        for (iter, item) in iter_items.into_iter().enumerate() {
                            let item_str = match item {
                                serde_json::Value::String(s) => s.clone(),
                                other => other.to_string(),
                            };
                            ctx.set(over_var.clone(), item_str);

                            if let Some(do_block) = &step_def.do_steps {
                                let inner_status = self
                                    .execute_do_block(do_block, &task.task_id, iter as u64, ctx)
                                    .await?;
                                if let StepStatus::Failed(_) = inner_status {
                                    return Ok(inner_status);
                                }
                            }
                        }
                    }
                    _ => {
                        let reason = format!(
                            "Loop 'from' expression '{}' did not resolve to a JSON array (got: '{}')",
                            from_expr, resolved_from
                        );
                        let status = StepStatus::Failed(reason);
                        let vars = ctx.redacted_variables();
                        let result = StepResult {
                            run_id: self.plan.run_id.clone(),
                            vu_id: self.vu_id,
                            task_id: task.task_id.clone(),
                            step_name: task.step_name.clone(),
                            retry_attempt: 1,
                            status: status.clone(),
                            latency_ms: 0,
                            executed_at: Utc::now(),
                            request: None,
                            response: None,
                            context_diff: HashMap::new(),
                            validations: Vec::new(),
                            context_before: vars.clone(),
                            context_after: vars,
                        };
                        let key = format!(
                            "run:{}:vu:{}:task:{}:attempt:1",
                            self.plan.run_id, self.vu_id, task.task_id
                        );
                        self.store.set_vu_context(
                            &self.plan.run_id,
                            self.vu_id,
                            &key,
                            &serde_json::to_string(&result)?,
                        )?;
                        return Ok(status);
                    }
                }
            } else {
                let count = match &loop_config.count {
                    Some(serde_yaml::Value::Number(n)) => n.as_u64().unwrap_or(0),
                    Some(serde_yaml::Value::String(s)) => {
                        let resolved = ctx.interpolate(s);
                        resolved.parse::<u64>().unwrap_or(0)
                    }
                    _ => 0,
                };

                for iter in 0..count {
                    if let Some(do_block) = &step_def.do_steps {
                        let inner_status = self
                            .execute_do_block(do_block, &task.task_id, iter, ctx)
                            .await?;
                        if let StepStatus::Failed(_) = inner_status {
                            return Ok(inner_status);
                        }
                    }
                }
            }
            return Ok(StepStatus::Success);
        }

        // Handle Retry and Within Logic
        let max_attempts = step_def.retry.as_ref().map(|r| r.max_attempts).unwrap_or(1);
        let within_duration = step_def
            .within
            .as_ref()
            .map(|w| match w {
                crate::dsl::dsl_parser::WithinConfig::Duration(d) => d,
                crate::dsl::dsl_parser::WithinConfig::Structured(s) => &s.duration,
            })
            .and_then(|d| parse_duration(d));

        let default_step_timeout = Duration::from_millis(self.plan.config.step_timeout_ms);
        let step_timeout = step_def
            .timeout
            .as_deref()
            .and_then(parse_duration)
            .unwrap_or(default_step_timeout);

        let mut attempt = 1;
        let mut final_status = StepStatus::Success;
        let loop_start_time = std::time::Instant::now();

        loop {
            if attempt > max_attempts && within_duration.is_none() {
                break;
            }
            if let Some(limit) = within_duration
                && loop_start_time.elapsed() >= limit
            {
                final_status = StepStatus::Failed("Within duration exceeded".to_string());
                break;
            }

            let start = Utc::now();
            let context_before = ctx.redacted_variables();
            let outcome = self
                .execute_single_attempt(step_def, step_timeout, ctx)
                .await;

            let latency_ms = (Utc::now() - start).num_milliseconds().max(0) as u64;
            let context_after = ctx.redacted_variables();
            let context_diff = compute_context_diff(&context_before, &context_after);

            let include_payloads = match self.plan.config.trace_mode.as_str() {
                "full" => true,
                "failures_only" => matches!(outcome.status, StepStatus::Failed(_)),
                _ => false,
            };

            let status = outcome.status;
            let result = StepResult {
                run_id: self.plan.run_id.clone(),
                vu_id: self.vu_id,
                task_id: task.task_id.clone(),
                step_name: task.step_name.clone(),
                retry_attempt: attempt,
                status: status.clone(),
                latency_ms,
                executed_at: Utc::now(),
                request: if include_payloads {
                    outcome.request
                } else {
                    None
                },
                response: if include_payloads {
                    outcome.response
                } else {
                    None
                },
                context_diff,
                validations: outcome.validations,
                context_before,
                context_after,
            };

            let result_json = serde_json::to_string(&result)?;
            let key = format!(
                "run:{}:vu:{}:task:{}:attempt:{}",
                self.plan.run_id, self.vu_id, task.task_id, attempt
            );
            self.store
                .set_vu_context(&self.plan.run_id, self.vu_id, &key, &result_json)?;

            final_status = status.clone();

            if let StepStatus::Success = status {
                break;
            }

            let retry_allowed = match step_def.retry.as_ref().and_then(|r| r.retry_on.as_ref()) {
                Some(codes) => {
                    outcome.is_transport_error
                        || outcome.http_status.is_some_and(|s| codes.contains(&s))
                }
                None => true,
            };
            if !retry_allowed {
                break;
            }

            let delay = if within_duration.is_some() {
                Duration::from_millis(500)
            } else if let Some(retry) = &step_def.retry {
                compute_retry_delay(retry, attempt)
            } else {
                Duration::from_millis(0)
            };

            if delay.as_millis() > 0 {
                sleep(delay).await;
            }

            if within_duration.is_none() && attempt >= max_attempts {
                break;
            }
            attempt += 1;
        }

        Ok(final_status)
    }

    #[tracing::instrument(
        level = "debug",
        name = "evento.step",
        skip_all,
        fields(
            run_id = %self.plan.run_id,
            vu_id = self.vu_id,
            step_name = %step_def.name,
            protocol = tracing::field::Empty
        )
    )]
    async fn execute_single_attempt(
        &mut self,
        step_def: &Step,
        step_timeout: Duration,
        ctx: &mut VuContext,
    ) -> AttemptOutcome {
        let mock_strategy = self.plan.config.mock_strategy.as_str();
        let has_protocol = step_def.protocol.is_some();
        let has_script = step_def.script.is_some();
        let is_script_protocol = step_def.protocol.as_deref() == Some("script");
        let is_script_only = (!has_protocol && has_script) || is_script_protocol;

        let (resolved_protocol_label, use_mock, exec_outcome): (
            &str,
            bool,
            Result<ProtocolResponse>,
        ) = if is_script_only {
            let res =
                match tokio::time::timeout(step_timeout, ScriptExecutor.execute(step_def, ctx))
                    .await
                {
                    Ok(res) => res,
                    Err(_) => Err(anyhow!("Step timeout of {:?} exceeded", step_timeout)),
                };
            ("script", false, res)
        } else {
            let use_mock = match mock_strategy {
                "required" => {
                    if step_def.mock.is_none() {
                        return AttemptOutcome {
                                status: StepStatus::Failed(
                                    "Mock strategy is 'required', but no mock configuration found for step"
                                        .to_string(),
                                ),
                                request: Some(build_request_trace(
                                    step_def,
                                    step_def.protocol.as_deref().unwrap_or("unknown"),
                                    false,
                                    ctx,
                                )),
                                response: None,
                                validations: Vec::new(),
                                http_status: None,
                                is_transport_error: false,
                            };
                    }
                    true
                }
                "auto" => step_def.mock.is_some(),
                "disabled" => false,
                _ => false,
            };

            let raw_protocol = step_def.protocol.as_deref().unwrap_or("unknown");
            let resolved_protocol = resolve_protocol_name(raw_protocol, step_def);

            if use_mock {
                let res = match tokio::time::timeout(step_timeout, self.execute_mock(step_def, ctx))
                    .await
                {
                    Ok(res) => res,
                    Err(_) => Err(anyhow!("Step timeout of {:?} exceeded", step_timeout)),
                };
                (resolved_protocol, true, res)
            } else if step_def.protocol.is_none() {
                return AttemptOutcome {
                    status: StepStatus::Failed(
                        "No mock or protocol configuration found".to_string(),
                    ),
                    request: None,
                    response: None,
                    validations: Vec::new(),
                    http_status: None,
                    is_transport_error: false,
                };
            } else {
                let fut = async {
                    match resolved_protocol {
                        "http" | "https" => HttpExecutor.execute(step_def, ctx).await,
                        "grpc" => GrpcExecutor.execute(step_def, ctx).await,
                        "ldap" => LdapExecutor.execute(step_def, ctx).await,
                        "postgres" => PostgresExecutor.execute(step_def, ctx).await,
                        "cassandra" => CassandraExecutor.execute(step_def, ctx).await,
                        "kafka" | "eventhub" => KafkaExecutor.execute(step_def, ctx).await,
                        "script" => ScriptExecutor.execute(step_def, ctx).await,
                        other => Err(anyhow!("Unsupported protocol: {}", other)),
                    }
                };
                let res = match tokio::time::timeout(step_timeout, fut).await {
                    Ok(res) => res,
                    Err(_) => Err(anyhow!("Step timeout of {:?} exceeded", step_timeout)),
                };
                (resolved_protocol, false, res)
            }
        };

        let request_trace = build_request_trace(step_def, resolved_protocol_label, use_mock, ctx);
        tracing::Span::current().record("protocol", resolved_protocol_label);

        match exec_outcome {
            Ok(response) => {
                tracing::debug!(
                    step_name = %step_def.name,
                    protocol = resolved_protocol_label,
                    status_code = response.status_code,
                    latency_ms = response.latency_ms,
                    mocked = use_mock,
                    "step attempt finished"
                );
                let response_trace = StepResponseTrace {
                    status_code: response.status_code,
                    headers: redact_map(&response.headers),
                    body: response
                        .body_json
                        .clone()
                        .or_else(|| response.body_text.clone().map(serde_json::Value::String)),
                };

                if let Some(extract_map) = &step_def.extract {
                    for (var_name, extract_path) in extract_map {
                        if let Some(extracted_val) = response.extract(extract_path) {
                            ctx.set(var_name.clone(), extracted_val);
                        }
                    }
                }

                let mut validations = Vec::new();
                let mut first_failed_rule: Option<String> = None;
                let mut has_status_validation = false;
                if let Some(rules) = &step_def.validate {
                    for rule in rules {
                        if rule.trim_start().starts_with("response.status") {
                            has_status_validation = true;
                        }
                        let passed = ctx.evaluate_boolean_rule(rule, &response);
                        if !passed && first_failed_rule.is_none() {
                            first_failed_rule = Some(rule.clone());
                        }
                        validations.push(ValidationResult {
                            rule: rule.clone(),
                            passed,
                        });
                    }
                }

                let status_error = if let Some(expected) = &step_def.expected_status {
                    if !expected.contains(response.status_code) {
                        Some(format!(
                            "Unexpected status {}: expected {}",
                            response.status_code, expected
                        ))
                    } else {
                        None
                    }
                } else {
                    let fail_on_http_error = step_def
                        .fail_on_http_error
                        .unwrap_or(self.plan.config.fail_on_http_error);
                    if fail_on_http_error && !has_status_validation {
                        if resolved_protocol_label == "grpc" && response.status_code != 0 {
                            Some(format!("gRPC Error {}", response.status_code))
                        } else if resolved_protocol_label == "ldap" && response.status_code != 0 {
                            Some(format!("LDAP Error {}", response.status_code))
                        } else if !matches!(resolved_protocol_label, "grpc" | "ldap")
                            && response.status_code >= 400
                        {
                            Some(format!("Protocol Error {}", response.status_code))
                        } else {
                            None
                        }
                    } else {
                        None
                    }
                };

                let status = if let Some(err) = status_error {
                    StepStatus::Failed(err)
                } else if let Some(rule) = first_failed_rule {
                    StepStatus::Failed(format!("Validation failed: {}", rule))
                } else {
                    StepStatus::Success
                };

                AttemptOutcome {
                    status,
                    request: Some(request_trace),
                    response: Some(response_trace),
                    validations,
                    http_status: Some(response.status_code),
                    is_transport_error: false,
                }
            }
            Err(e) => {
                tracing::warn!(
                    step_name = %step_def.name,
                    protocol = resolved_protocol_label,
                    error = %format!("{e:#}"),
                    "step attempt transport error"
                );
                AttemptOutcome {
                    status: StepStatus::Failed(e.to_string()),
                    request: Some(request_trace),
                    response: None,
                    validations: Vec::new(),
                    http_status: None,
                    is_transport_error: true,
                }
            }
        }
    }

    async fn execute_mock(&mut self, step_def: &Step, ctx: &VuContext) -> Result<ProtocolResponse> {
        let mock = step_def
            .mock
            .as_ref()
            .ok_or_else(|| anyhow!("No mock configuration found"))?;

        let count_entry = self
            .mock_call_counts
            .entry(step_def.name.clone())
            .or_insert(0);
        *count_entry += 1;
        let call_count = *count_entry;

        let mut extras = HashMap::new();
        extras.insert("$mock.call_count".to_string(), call_count.to_string());
        if let Some(body_yaml) = &step_def.body
            && let Ok(body_json) = serde_json::to_value(body_yaml)
        {
            let interpolated_req = interpolate_json_value(&body_json, ctx, &extras);
            flatten_json_into_extras("$request.body", &interpolated_req, &mut extras);
        }

        let start = std::time::Instant::now();

        if let Some(behavior) = &mock.behavior {
            if let Some(latency) = &behavior.latency {
                let dur = sample_mock_latency(latency, ctx, &extras);
                if !dur.is_zero() {
                    sleep(dur).await;
                }
            }

            if let Some(timeout_rate) = behavior.timeout_rate
                && rand::random::<f64>() < timeout_rate
            {
                return Err(anyhow!("Mock simulated timeout"));
            }

            if let Some(error_rate) = behavior.error_rate
                && rand::random::<f64>() < error_rate
            {
                if let Some(err_resp) = &behavior.error_response {
                    let mut resp = build_mock_protocol_response(
                        err_resp,
                        ctx,
                        &extras,
                        start.elapsed().as_millis() as u64,
                    )?;
                    if err_resp.status.is_none() {
                        resp.status_code = 500;
                    }
                    return Ok(resp);
                }
                return Ok(ProtocolResponse {
                    status_code: 500,
                    latency_ms: start.elapsed().as_millis() as u64,
                    headers: HashMap::new(),
                    body_json: Some(serde_json::json!({ "error": "Chaos Error Injected" })),
                    body_text: Some("Chaos Error Injected".to_string()),
                    body_bytes: None,
                });
            }
        }

        // Select from stateful responses sequence or single response
        let selected_response: Option<&MockResponse> = if let Some(seq) = &mock.responses {
            if seq.is_empty() {
                mock.response.as_ref()
            } else {
                let idx = call_count - 1;
                if idx < seq.len() {
                    Some(&seq[idx])
                } else {
                    match mock.on_exhausted.as_deref().unwrap_or("repeat_last") {
                        "cycle" => Some(&seq[idx % seq.len()]),
                        "error" => {
                            return Err(anyhow!(
                                "Mock responses exhausted for step '{}' after {} calls",
                                step_def.name,
                                seq.len()
                            ));
                        }
                        _ => seq.last(),
                    }
                }
            }
        } else {
            mock.response.as_ref()
        };

        let Some(resp_def) = selected_response else {
            return Ok(ProtocolResponse {
                status_code: 200,
                latency_ms: start.elapsed().as_millis() as u64,
                headers: HashMap::new(),
                body_json: None,
                body_text: None,
                body_bytes: None,
            });
        };

        if let Some(lat_str) = resp_def.latency.as_deref().or(resp_def.delay.as_deref()) {
            let resolved_lat = ctx.interpolate_with_extras(lat_str, &extras);
            if let Some(dur) = parse_duration(&resolved_lat)
                && !dur.is_zero()
            {
                sleep(dur).await;
            }
        }

        build_mock_protocol_response(resp_def, ctx, &extras, start.elapsed().as_millis() as u64)
    }

    async fn execute_parallel(
        &mut self,
        task: &ExecutionTask,
        branches: &[Vec<Step>],
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        let start = Utc::now();
        let context_before = ctx.redacted_variables();
        let mut join_set = JoinSet::new();

        for (branch_idx, branch_steps) in branches.iter().enumerate() {
            let mut branch_worker =
                VuWorker::new(self.vu_id, self.plan.clone(), self.store.clone());
            let mut branch_ctx = ctx.clone();
            let steps_owned = branch_steps.clone();
            let parent_id = task.task_id.clone();

            join_set.spawn(async move {
                for (step_idx, step) in steps_owned.into_iter().enumerate() {
                    let sub_task = ExecutionTask {
                        task_id: format!("{}_par_{}_{}", parent_id, branch_idx, step_idx),
                        step_name: step.name.clone(),
                        dependencies: vec![],
                        step_definition: step,
                    };
                    let status = branch_worker
                        .execute_task_boxed(&sub_task, &mut branch_ctx)
                        .await?;
                    if let StepStatus::Failed(reason) = status {
                        return Ok((StepStatus::Failed(reason), branch_ctx.variables));
                    }
                }
                Ok::<_, anyhow::Error>((StepStatus::Success, branch_ctx.variables))
            });
        }

        let mut overall_status = StepStatus::Success;
        while let Some(res) = join_set.join_next().await {
            match res {
                Ok(Ok((status, branch_vars))) => {
                    for (k, v) in branch_vars {
                        ctx.set(k, v);
                    }
                    if let StepStatus::Failed(_) = status
                        && matches!(overall_status, StepStatus::Success)
                    {
                        overall_status = status;
                    }
                }
                Ok(Err(e)) => {
                    overall_status = StepStatus::Failed(e.to_string());
                }
                Err(e) => {
                    overall_status = StepStatus::Failed(format!("Parallel task panic: {}", e));
                }
            }
        }

        let latency_ms = (Utc::now() - start).num_milliseconds().max(0) as u64;
        let context_after = ctx.redacted_variables();
        let context_diff = compute_context_diff(&context_before, &context_after);
        let result = StepResult {
            run_id: self.plan.run_id.clone(),
            vu_id: self.vu_id,
            task_id: task.task_id.clone(),
            step_name: task.step_name.clone(),
            retry_attempt: 1,
            status: overall_status.clone(),
            latency_ms,
            executed_at: Utc::now(),
            request: None,
            response: None,
            context_diff,
            validations: Vec::new(),
            context_before,
            context_after,
        };
        let key = format!(
            "run:{}:vu:{}:task:{}:attempt:1",
            self.plan.run_id, self.vu_id, task.task_id
        );
        self.store.set_vu_context(
            &self.plan.run_id,
            self.vu_id,
            &key,
            &serde_json::to_string(&result)?,
        )?;

        Ok(overall_status)
    }

    async fn execute_do_block(
        &mut self,
        do_block: &DoBlock,
        parent_task_id: &str,
        iter: u64,
        ctx: &mut VuContext,
    ) -> Result<StepStatus> {
        match do_block {
            DoBlock::Single(step) => {
                let task = ExecutionTask {
                    task_id: format!("{}_iter_{}_inner", parent_task_id, iter),
                    step_name: step.name.clone(),
                    dependencies: vec![],
                    step_definition: *step.clone(),
                };
                self.execute_task_boxed(&task, ctx).await
            }
            DoBlock::Multiple(steps) => {
                for (i, step) in steps.iter().enumerate() {
                    let task = ExecutionTask {
                        task_id: format!("{}_iter_{}_inner_{}", parent_task_id, iter, i),
                        step_name: step.name.clone(),
                        dependencies: vec![],
                        step_definition: step.clone(),
                    };
                    let status = self.execute_task_boxed(&task, ctx).await?;
                    if let StepStatus::Failed(_) = status {
                        return Ok(status);
                    }
                }
                Ok(StepStatus::Success)
            }
            DoBlock::Inline(inline) => {
                let step = Step {
                    name: format!("{}_inline_{}", parent_task_id, iter),
                    description: None,
                    protocol: inline.protocol.clone(),
                    endpoint: inline.endpoint.clone(),
                    method: inline.method.clone(),
                    headers: inline.headers.clone(),
                    params: inline.params.clone(),
                    body: inline.body.clone(),
                    expected_status: inline.expected_status.clone(),
                    fail_on_http_error: inline.fail_on_http_error,
                    topic: None,
                    message: inline.message.clone(),
                    mode: None,
                    expect: None,
                    within: None,
                    service: inline.service.clone(),
                    metadata: inline.metadata.clone(),
                    proto: inline.proto.clone(),
                    proto_includes: inline.proto_includes.clone(),
                    descriptor_set: inline.descriptor_set.clone(),
                    tls: inline.tls.clone(),
                    ldap: inline.ldap.clone(),
                    connection: None,
                    query: None,
                    r#async: None,
                    validate: None,
                    on_success: None,
                    on_failure: None,
                    parallel: None,
                    loop_config: None,
                    do_steps: None,
                    wait_for: None,
                    timeout: None,
                    on_timeout: None,
                    retry: None,
                    extract: None,
                    track_metric: None,
                    script: None,
                    runtime: None,
                    transform: None,
                    use_module: None,
                    with: None,
                    outputs_to: None,
                    mock: None,
                };
                let task = ExecutionTask {
                    task_id: format!("{}_iter_{}_inline", parent_task_id, iter),
                    step_name: step.name.clone(),
                    dependencies: vec![],
                    step_definition: step,
                };
                self.execute_task_boxed(&task, ctx).await
            }
        }
    }
}

struct AttemptOutcome {
    status: StepStatus,
    request: Option<StepRequestTrace>,
    response: Option<StepResponseTrace>,
    validations: Vec<ValidationResult>,
    http_status: Option<u16>,
    is_transport_error: bool,
}

fn build_request_trace(
    step_def: &Step,
    protocol: &str,
    mocked: bool,
    ctx: &VuContext,
) -> StepRequestTrace {
    let target = if matches!(protocol, "kafka" | "eventhub")
        && let (Some(conn), Some(topic)) = (
            step_def
                .connection
                .as_deref()
                .or(step_def.endpoint.as_deref()),
            step_def.topic.as_deref(),
        ) {
        Some(format!(
            "{} (topic: {})",
            ctx.interpolate(conn),
            ctx.interpolate(topic)
        ))
    } else if matches!(protocol, "http" | "https") {
        step_def
            .endpoint
            .as_deref()
            .map(|ep| build_url_with_params(ep, step_def.params.as_ref(), ctx))
    } else if protocol == "grpc" {
        let ep = step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or_else(|| {
                ctx.grpc_defaults
                    .as_ref()
                    .and_then(|g| g.endpoint.as_deref())
            })
            .map(|s| ctx.interpolate(s));
        let svc = step_def.service.as_deref().map(|s| ctx.interpolate(s));
        match (ep, svc) {
            (Some(e), Some(s)) => Some(format!("{} ({})", e, s)),
            (Some(e), None) => Some(e),
            (None, Some(s)) => Some(s),
            (None, None) => None,
        }
    } else if protocol == "ldap" {
        let ep = step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or_else(|| {
                ctx.ldap_defaults
                    .as_ref()
                    .and_then(|l| l.endpoint.as_deref())
            })
            .map(|s| ctx.interpolate(s))
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                let env_ep = crate::engine::ldap::LdapSettings::from_env().endpoint;
                if env_ep.trim().is_empty() {
                    None
                } else {
                    Some(env_ep)
                }
            });
        let op = step_def
            .ldap
            .as_ref()
            .and_then(|l| l.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "search".to_string());
        match ep {
            Some(e) => Some(format!("{} ({})", e, op)),
            None => Some(op),
        }
    } else {
        step_def
            .endpoint
            .as_deref()
            .or(step_def.connection.as_deref())
            .or(step_def.topic.as_deref())
            .map(|s| ctx.interpolate(s))
    };

    let mut interpolated_headers = HashMap::new();
    if protocol == "grpc"
        && let Some(default_meta) = ctx.grpc_defaults.as_ref().and_then(|g| g.metadata.as_ref())
    {
        for (k, v) in default_meta {
            interpolated_headers.insert(k.clone(), ctx.interpolate(v));
        }
    }
    if let Some(hdrs) = step_def.metadata.as_ref().or(step_def.headers.as_ref()) {
        for (k, v) in hdrs {
            interpolated_headers.insert(k.clone(), ctx.interpolate(v));
        }
    }
    let headers = redact_map(&interpolated_headers);

    let empty = HashMap::new();
    let body = if protocol == "ldap" {
        let ldap_cfg = step_def.ldap.as_ref();
        let mut obj = serde_json::Map::new();
        let op = ldap_cfg
            .and_then(|l| l.operation.as_deref())
            .or(step_def.method.as_deref())
            .map(|s| ctx.interpolate(s))
            .unwrap_or_else(|| "search".to_string());
        obj.insert("operation".to_string(), serde_json::Value::String(op));
        if let Some(base) = ldap_cfg.and_then(|l| l.base_dn.as_deref()).or_else(|| {
            ctx.ldap_defaults
                .as_ref()
                .and_then(|d| d.base_dn.as_deref())
        }) {
            obj.insert(
                "base_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(base)),
            );
        }
        if let Some(scope) = ldap_cfg.and_then(|l| l.scope.as_deref()) {
            obj.insert(
                "scope".to_string(),
                serde_json::Value::String(ctx.interpolate(scope)),
            );
        }
        if let Some(filter) = ldap_cfg
            .and_then(|l| l.filter.as_deref())
            .or(step_def.query.as_deref())
        {
            obj.insert(
                "filter".to_string(),
                serde_json::Value::String(ctx.interpolate(filter)),
            );
        }
        if let Some(attrs) = ldap_cfg.and_then(|l| l.attributes.as_ref()) {
            let list: Vec<serde_json::Value> = attrs
                .iter()
                .map(|a| serde_json::Value::String(ctx.interpolate(a)))
                .collect();
            obj.insert("attributes".to_string(), serde_json::Value::Array(list));
        }
        if let Some(user_dn) = ldap_cfg.and_then(|l| l.user_dn.as_deref()) {
            obj.insert(
                "user_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(user_dn)),
            );
        }
        if let Some(bind_dn) = ldap_cfg.and_then(|l| l.bind_dn.as_deref()).or_else(|| {
            ctx.ldap_defaults
                .as_ref()
                .and_then(|d| d.bind_dn.as_deref())
        }) {
            obj.insert(
                "bind_dn".to_string(),
                serde_json::Value::String(ctx.interpolate(bind_dn)),
            );
        }
        if ldap_cfg.and_then(|l| l.password.as_ref()).is_some() {
            obj.insert(
                "password".to_string(),
                serde_json::Value::String("[REDACTED]".to_string()),
            );
        }
        if ldap_cfg.and_then(|l| l.bind_password.as_ref()).is_some()
            || ctx
                .ldap_defaults
                .as_ref()
                .and_then(|d| d.bind_password.as_ref())
                .is_some()
        {
            obj.insert(
                "bind_password".to_string(),
                serde_json::Value::String("[REDACTED]".to_string()),
            );
        }
        Some(serde_json::Value::Object(obj))
    } else if let Some(body_yaml) = &step_def.body {
        serde_json::to_value(body_yaml)
            .ok()
            .map(|v| interpolate_json_value(&v, ctx, &empty))
    } else if let Some(query) = &step_def.query {
        Some(serde_json::Value::String(ctx.interpolate(query)))
    } else if let Some(script) = &step_def.script {
        Some(serde_json::Value::String(script.clone()))
    } else if let Some(msg_yaml) = &step_def.message {
        serde_json::to_value(msg_yaml)
            .ok()
            .map(|v| interpolate_json_value(&v, ctx, &empty))
    } else {
        None
    };

    StepRequestTrace {
        protocol: protocol.to_string(),
        mocked,
        method: step_def.method.clone(),
        target,
        headers,
        body,
    }
}

fn resolve_protocol_name<'a>(raw: &'a str, step: &Step) -> &'a str {
    if raw == "grpc.server_streaming" {
        return "grpc";
    }
    if raw == "ldaps" {
        return "ldap";
    }
    if raw == "database"
        && let Some(conn) = step.connection.as_deref().or(step.endpoint.as_deref())
        && (conn.starts_with("postgres://") || conn.starts_with("postgresql://"))
    {
        return "postgres";
    }
    raw
}

fn compute_retry_delay(retry: &crate::dsl::dsl_parser::RetryConfig, attempt: u32) -> Duration {
    let base = retry
        .delay
        .as_deref()
        .and_then(parse_duration)
        .unwrap_or_else(|| Duration::from_millis(1000));
    let raw = match retry.backoff.as_deref().unwrap_or("constant") {
        "linear" => base.saturating_mul(attempt),
        "exponential" => {
            let mult = 2u32.saturating_pow(attempt.saturating_sub(1).min(10));
            base.saturating_mul(mult)
        }
        _ => base,
    };
    raw.min(Duration::from_secs(30))
}

fn sample_mock_latency(
    latency: &MockLatency,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
) -> Duration {
    match latency {
        MockLatency::Fixed(fixed_str) => {
            let resolved = ctx.interpolate_with_extras(fixed_str, extras);
            parse_duration(&resolved).unwrap_or(Duration::ZERO)
        }
        MockLatency::Distribution(dist) => match dist.distribution.as_str() {
            "uniform" => {
                let min_ms = dist
                    .min
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let max_ms = dist
                    .max
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(min_ms);
                let sampled = if max_ms > min_ms {
                    min_ms + rand::random::<f64>() * (max_ms - min_ms)
                } else {
                    min_ms
                };
                Duration::from_millis(sampled.max(0.0) as u64)
            }
            "normal" => {
                let mean_ms = dist
                    .mean
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let stddev_ms = dist
                    .stddev
                    .as_deref()
                    .and_then(parse_duration)
                    .map(|d| d.as_millis() as f64)
                    .unwrap_or(0.0);
                let u1 = rand::random::<f64>().max(f64::EPSILON);
                let u2 = rand::random::<f64>();
                let z = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
                let sampled = (mean_ms + z * stddev_ms).max(0.0);
                Duration::from_millis(sampled as u64)
            }
            _ => Duration::ZERO,
        },
    }
}

fn build_mock_protocol_response(
    resp: &MockResponse,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
    latency_ms: u64,
) -> Result<ProtocolResponse> {
    let status_code = resp.status.unwrap_or(200);
    let mut headers = HashMap::new();
    if let Some(hdrs) = &resp.headers {
        for (k, v) in hdrs {
            headers.insert(k.clone(), ctx.interpolate_with_extras(v, extras));
        }
    }

    let body_json = if let Some(body_yaml) = &resp.body {
        let json_val = serde_json::to_value(body_yaml)?;
        Some(interpolate_json_value(&json_val, ctx, extras))
    } else if let Some(msg_yaml) = &resp.message {
        let json_val = serde_json::to_value(msg_yaml)?;
        Some(interpolate_json_value(&json_val, ctx, extras))
    } else if let Some(rows_yaml) = &resp.rows {
        let mut rows_json = Vec::with_capacity(rows_yaml.len());
        for row in rows_yaml {
            let json_val = serde_json::to_value(row)?;
            rows_json.push(interpolate_json_value(&json_val, ctx, extras));
        }
        Some(serde_json::json!({
            "row_count": rows_json.len(),
            "rows": rows_json
        }))
    } else {
        None
    };

    let body_text = body_json.as_ref().map(|v| match v {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    });

    Ok(ProtocolResponse {
        status_code,
        latency_ms,
        headers,
        body_json,
        body_text,
        body_bytes: None,
    })
}

fn interpolate_json_value(
    val: &serde_json::Value,
    ctx: &VuContext,
    extras: &HashMap<String, String>,
) -> serde_json::Value {
    match val {
        serde_json::Value::String(s) => {
            serde_json::Value::String(ctx.interpolate_with_extras(s, extras))
        }
        serde_json::Value::Array(arr) => serde_json::Value::Array(
            arr.iter()
                .map(|v| interpolate_json_value(v, ctx, extras))
                .collect(),
        ),
        serde_json::Value::Object(map) => {
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                out.insert(k.clone(), interpolate_json_value(v, ctx, extras));
            }
            serde_json::Value::Object(out)
        }
        other => other.clone(),
    }
}

fn flatten_json_into_extras(
    prefix: &str,
    val: &serde_json::Value,
    extras: &mut HashMap<String, String>,
) {
    match val {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                let key = format!("{}.{}", prefix, k);
                flatten_json_into_extras(&key, v, extras);
            }
        }
        serde_json::Value::Array(arr) => {
            for (i, v) in arr.iter().enumerate() {
                let key = format!("{}.{}", prefix, i);
                flatten_json_into_extras(&key, v, extras);
            }
        }
        serde_json::Value::String(s) => {
            extras.insert(prefix.to_string(), s.clone());
        }
        serde_json::Value::Null => {}
        other => {
            extras.insert(prefix.to_string(), other.to_string());
        }
    }
}
