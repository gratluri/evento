use crate::dsl::dsl_parser::TestPlan;
use crate::engine::config::parse_duration;
use crate::engine::state::{ExecutionConfig, ExecutionPlan, ExecutionTask, PlanMetadata};
use anyhow::{Result, bail};
use chrono::Utc;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

pub struct Compiler;

impl Compiler {
    /// Compiles a TestPlan AST into a flat, topologically-sorted ExecutionPlan DAG.
    pub fn compile(plan: &TestPlan) -> Result<ExecutionPlan> {
        if plan.scenario.is_empty() {
            bail!("Scenario must contain at least one step");
        }

        let run_id = Uuid::new_v4().to_string();

        // Auto-derive namespace: Replace '.' with '/'
        let namespace = plan.test.replace('.', "/");

        let mock_strategy = plan
            .config
            .as_ref()
            .and_then(|c| c.mock_strategy.clone())
            .unwrap_or_else(|| "auto".to_string());

        if !matches!(mock_strategy.as_str(), "auto" | "disabled" | "required") {
            bail!(
                "Invalid mock_strategy '{}': expected one of 'auto', 'disabled', or 'required'",
                mock_strategy
            );
        }

        let duration_ms = match plan
            .config
            .as_ref()
            .and_then(|c| c.timeout.as_deref().or(c.duration.as_deref()))
        {
            Some(dur_str) => match parse_duration(dur_str) {
                Some(d) => d.as_millis().max(1) as u64,
                None => bail!("Invalid timeout/duration value '{}'", dur_str),
            },
            None => 60_000,
        };

        let step_timeout_ms = match plan.config.as_ref().and_then(|c| c.step_timeout.as_deref()) {
            Some(dur_str) => match parse_duration(dur_str) {
                Some(d) => d.as_millis().max(1) as u64,
                None => bail!("Invalid step_timeout value '{}'", dur_str),
            },
            None => 10_000,
        };

        let virtual_users = plan
            .config
            .as_ref()
            .and_then(|c| c.virtual_users)
            .unwrap_or(1)
            .max(1);

        let trace_mode = match plan.config.as_ref().and_then(|c| c.trace_mode.clone()) {
            Some(mode) => {
                if !matches!(mode.as_str(), "full" | "failures_only" | "off") {
                    bail!(
                        "Invalid trace_mode '{}': expected one of 'full', 'failures_only', or 'off'",
                        mode
                    );
                }
                mode
            }
            None => {
                if virtual_users <= 5 {
                    "full".to_string()
                } else {
                    "failures_only".to_string()
                }
            }
        };

        let fail_on_http_error = plan
            .config
            .as_ref()
            .and_then(|c| c.fail_on_http_error)
            .unwrap_or(true);

        let grpc = plan.config.as_ref().and_then(|c| c.grpc.clone());
        let ldap = plan.config.as_ref().and_then(|c| c.ldap.clone());

        let config = ExecutionConfig {
            virtual_users,
            duration_ms,
            step_timeout_ms,
            mock_strategy,
            trace_mode,
            fail_on_http_error,
            grpc,
            ldap,
        };

        // Check for duplicate step names first
        let mut step_names = HashSet::new();
        for step in &plan.scenario {
            if !step_names.insert(step.name.clone()) {
                bail!("Duplicate step name '{}' in scenario", step.name);
            }
        }

        // Validate branching targets
        for step in &plan.scenario {
            if let Some(target) = &step.on_success
                && !step_names.contains(target)
            {
                bail!(
                    "Step '{}' references unknown on_success target '{}'",
                    step.name,
                    target
                );
            }
            if let Some(target) = &step.on_failure
                && !step_names.contains(target)
            {
                bail!(
                    "Step '{}' references unknown on_failure target '{}'",
                    step.name,
                    target
                );
            }
        }

        let mut tasks = Vec::new();

        // Map from step_name -> task_id to resolve dependencies
        let mut step_to_task_id = HashMap::new();
        let mut previous_task_id: Option<String> = None;

        for step in &plan.scenario {
            let task_id = Uuid::new_v4().to_string();
            step_to_task_id.insert(step.name.clone(), task_id.clone());

            let mut dependencies = Vec::new();

            // Resolve explicit dependencies (wait_for) or fall back to implicit sequential
            if let Some(wait_for) = &step.wait_for {
                for dep_name in wait_for {
                    if let Some(dep_task_id) = step_to_task_id.get(dep_name) {
                        dependencies.push(dep_task_id.clone());
                    } else {
                        bail!("Step '{}' waits for unknown step '{}'", step.name, dep_name);
                    }
                }
            } else if let Some(prev) = &previous_task_id {
                // If not explicitly parallel or waiting, default to sequential after the last step
                dependencies.push(prev.clone());
            }

            tasks.push(ExecutionTask {
                task_id: task_id.clone(),
                step_name: step.name.clone(),
                dependencies,
                step_definition: step.clone(),
            });

            previous_task_id = Some(task_id);
        }

        Ok(ExecutionPlan {
            run_id,
            namespace,
            config,
            data_sources: plan.data_sources.clone().unwrap_or_default(),
            tasks,
            metadata: PlanMetadata {
                submitted_at: Utc::now(),
                description: plan.description.clone(),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dsl::dsl_parser::{MockConfig, Step};

    fn make_minimal_step(name: &str) -> Step {
        Step {
            name: name.to_string(),
            description: None,
            protocol: Some("http".to_string()),
            endpoint: None,
            method: None,
            headers: None,
            params: None,
            body: None,
            expected_status: None,
            fail_on_http_error: None,
            topic: None,
            message: None,
            mode: None,
            expect: None,
            within: None,
            service: None,
            metadata: None,
            proto: None,
            proto_includes: None,
            descriptor_set: None,
            tls: None,
            ldap: None,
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
            mock: Some(MockConfig {
                response: None,
                responses: None,
                on_exhausted: None,
                behavior: None,
                request_schema: None,
                response_schema: None,
            }),
        }
    }

    #[test]
    fn test_compiler_linear_flow() {
        let plan = TestPlan {
            test: "sales.buyflow.basic".to_string(),
            description: None,
            imports: None,
            config: None,
            data_sources: None,
            functions: None,
            scenario: vec![make_minimal_step("step1"), make_minimal_step("step2")],
            validation: None,
            outputs: None,
            metadata: None,
            base: None,
            extends: None,
        };

        let exec_plan = Compiler::compile(&plan).unwrap();

        assert_eq!(exec_plan.namespace, "sales/buyflow/basic");
        assert_eq!(exec_plan.tasks.len(), 2);
        assert_eq!(exec_plan.config.mock_strategy, "auto");
        assert_eq!(exec_plan.config.duration_ms, 60_000);
        assert_eq!(exec_plan.config.step_timeout_ms, 10_000);

        // step2 should depend on step1
        assert_eq!(exec_plan.tasks[1].dependencies.len(), 1);
        assert_eq!(
            exec_plan.tasks[1].dependencies[0],
            exec_plan.tasks[0].task_id
        );
    }

    #[test]
    fn test_compiler_parses_durations_and_rejects_bad_targets() {
        let yaml = r#"
test: orders.checkout
config:
  virtual_users: 5
  duration: 2m
  step_timeout: 2500ms
scenario:
  - name: step1
    protocol: https
    endpoint: /api/orders
    on_failure: handle_err
  - name: handle_err
    protocol: script
    script: "context.err = \"1\";"
"#;
        let plan = TestPlan::from_yaml_str(yaml).unwrap();
        let compiled = Compiler::compile(&plan).unwrap();
        assert_eq!(compiled.config.mock_strategy, "auto");
        assert_eq!(compiled.config.duration_ms, 120_000);
        assert_eq!(compiled.config.step_timeout_ms, 2_500);
        assert_eq!(compiled.config.virtual_users, 5);

        let bad_yaml = r#"
test: orders.bad_branch
scenario:
  - name: step1
    protocol: http
    endpoint: /
    on_success: non_existent_step
"#;
        let bad_plan = TestPlan::from_yaml_str(bad_yaml).unwrap();
        let err = Compiler::compile(&bad_plan).unwrap_err();
        assert!(err.to_string().contains("non_existent_step"));
    }

    #[test]
    fn test_compiler_trace_mode_defaults_override_and_validation() {
        let low_vu = TestPlan::from_yaml_str(
            r#"
test: trace.low_vu
config:
  virtual_users: 5
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&low_vu).unwrap().config.trace_mode,
            "full"
        );

        let high_vu = TestPlan::from_yaml_str(
            r#"
test: trace.high_vu
config:
  virtual_users: 6
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&high_vu).unwrap().config.trace_mode,
            "failures_only"
        );

        let explicit_full = TestPlan::from_yaml_str(
            r#"
test: trace.explicit
config:
  virtual_users: 20
  trace_mode: full
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        assert_eq!(
            Compiler::compile(&explicit_full).unwrap().config.trace_mode,
            "full"
        );

        let invalid = TestPlan::from_yaml_str(
            r#"
test: trace.invalid
config:
  trace_mode: verbose
scenario:
  - name: s1
    protocol: https
    endpoint: /
"#,
        )
        .unwrap();
        let err = Compiler::compile(&invalid).unwrap_err();
        assert!(err.to_string().contains("Invalid trace_mode"));
    }
}
