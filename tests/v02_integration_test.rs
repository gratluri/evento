use evento::admin::server::RunLimiter;
use evento::dsl::dsl_parser::TestPlan;
use evento::engine::compiler::Compiler;
use evento::engine::config::StorageConfig;
use evento::engine::manager::RunManager;
use evento::engine::state::{RunState, StepResult, StepStatus};
use evento::engine::storage::postgres_store::PostgresStore;
use evento::engine::storage::sled_store::SledStore;
use evento::mcp::server::McpBackend;
use serde_json::{Map, Value};
use std::sync::Arc;
use tempfile::tempdir;
use tokio::sync::RwLock;

fn make_temp_store() -> (Arc<SledStore>, tempfile::TempDir) {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let sled = Arc::new(SledStore::new(&cfg).unwrap());
    (sled, temp)
}

async fn execute_yaml(yaml: &str, store: Arc<SledStore>) -> (String, RunState, Vec<StepResult>) {
    let plan = TestPlan::from_yaml_str(yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    let manager = RunManager::new(exec, store.clone());
    manager.execute().await.unwrap();

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .filter_map(|r| serde_json::from_str(&r).ok())
        .collect();
    (run_id, state, results)
}

#[tokio::test]
async fn test_pre_implementation_mock_sequence_faker_and_extract() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: orders.pre_impl_seq
config:
  virtual_users: 1
scenario:
  - name: create_job
    protocol: https
    endpoint: /api/jobs
    method: POST
    body:
      amount: 42.5
    mock:
      response:
        status: 201
        body:
          jobId: "${$faker.uuid()}"
          echoAmount: "${$request.body.amount}"
    extract:
      jobId: response.body.jobId
      echoAmount: json.echoAmount
    validate:
      - response.status == 201

  - name: poll_job
    protocol: https
    endpoint: "/api/jobs/${jobId}"
    method: GET
    within: 5s
    mock:
      responses:
        - status: 200
          body:
            status: "processing"
            call: "${$mock.call_count}"
        - status: 200
          body:
            status: "completed"
            call: "${$mock.call_count}"
      on_exhausted: repeat_last
    extract:
      finalCall: json.call
    validate:
      - json.status == "completed"
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    // 1 attempt for create_job + 2 attempts for poll_job ("processing" -> "completed")
    assert_eq!(results.len(), 3);
    let poll_success = results
        .iter()
        .find(|r| r.step_name == "poll_job" && r.status == StepStatus::Success)
        .expect("Expected poll_job to succeed on 2nd attempt");
    assert_eq!(poll_success.retry_attempt, 2);
    assert_eq!(
        poll_success
            .context_after
            .get("echoAmount")
            .map(String::as_str),
        Some("42.5")
    );
    assert_eq!(
        poll_success
            .context_after
            .get("finalCall")
            .map(String::as_str),
        Some("2")
    );
    let job_id = poll_success.context_after.get("jobId").unwrap();
    assert!(uuid::Uuid::parse_str(job_id).is_ok());
}

#[tokio::test]
async fn test_chaos_failure_retry_backoff_and_branching() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: chaos.retry_and_branch
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: flaky_step
    protocol: https
    endpoint: /api/flaky
    retry:
      max_attempts: 2
      backoff: exponential
      delay: 10ms
    mock:
      behavior:
        error_rate: 1.0
        error_response:
          status: 503
      response:
        status: 200
    on_failure: recovery_step
    on_success: unreachable_step

  - name: unreachable_step
    protocol: script
    script: |
      context.reached_unreachable = "true";

  - name: recovery_step
    protocol: script
    script: |
      context.recovered = "yes";
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3); // 2 failed attempts + 1 recovery step
    assert!(results.iter().all(|r| r.step_name != "unreachable_step"));
    let rec = results
        .iter()
        .find(|r| r.step_name == "recovery_step")
        .unwrap();
    assert_eq!(rec.status, StepStatus::Success);
    assert_eq!(
        rec.context_after.get("recovered").map(String::as_str),
        Some("yes")
    );
}

#[tokio::test]
async fn test_parallel_execution_and_secret_redaction() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: flow.parallel_and_redaction
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: parallel_fetch
    parallel:
      - - name: fetch_token
          protocol: https
          endpoint: /auth
          mock:
            response:
              status: 200
              body:
                token: "super-secret-jwt"
          extract:
            auth_token: json.token
      - - name: fetch_profile
          protocol: https
          endpoint: /profile
          mock:
            response:
              status: 200
              body:
                tier: "enterprise"
          extract:
            customer_tier: json.tier

  - name: verify_context
    protocol: script
    script: |
      context.saw_tier = context.customer_tier;
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    let verify = results
        .iter()
        .find(|r| r.step_name == "verify_context")
        .unwrap();
    assert_eq!(verify.status, StepStatus::Success);
    assert_eq!(
        verify.context_after.get("saw_tier").map(String::as_str),
        Some("enterprise")
    );
    assert_eq!(
        verify.context_after.get("auth_token").map(String::as_str),
        Some("[REDACTED]")
    );
}

#[tokio::test]
async fn test_rhai_infinite_loop_hits_operation_limit() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: security.rhai_op_limit
scenario:
  - name: infinite_loop
    protocol: script
    script: |
      let i = 0;
      loop {
        i += 1;
      }
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 1);
    match &results[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("Script error")),
        other => panic!("Expected Script error failure, got {:?}", other),
    }
}

#[tokio::test]
async fn test_mcp_backend_full_agent_workflow() {
    let (store, _tmp) = make_temp_store();
    let backend = McpBackend::Embedded {
        sled: store,
        postgres: Arc::new(RwLock::new(None)),
        limiter: Arc::new(RunLimiter::new(4, 50)),
    };

    // 1. Spec & templates
    let spec = backend
        .handle_tool("get_dsl_specification", &Map::new().into_iter().collect())
        .await;
    assert!(spec.contains("eDSL"));

    let templates_raw = backend
        .handle_tool(
            "get_test_templates",
            &[(
                "category".to_string(),
                Value::String("pre_implementation_mock".to_string()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let templates_json: Value = serde_json::from_str(&templates_raw).unwrap();
    let pre_impl_yaml = templates_json["templates"]["pre_implementation_mock"]
        .as_str()
        .unwrap()
        .to_string();

    // 2. Validate valid & invalid YAML
    let valid_raw = backend
        .handle_tool(
            "validate_dsl",
            &[(
                "yaml_content".to_string(),
                Value::String(pre_impl_yaml.clone()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let valid_json: Value = serde_json::from_str(&valid_raw).unwrap();
    assert_eq!(valid_json["valid"], true);

    let invalid_raw = backend
        .handle_tool(
            "validate_dsl",
            &[(
                "yaml_content".to_string(),
                Value::String("test: bad\nscenario: []".to_string()),
            )]
            .into_iter()
            .collect(),
        )
        .await;
    let invalid_json: Value = serde_json::from_str(&invalid_raw).unwrap();
    assert_eq!(invalid_json["valid"], false);

    // 3. Run test via MCP
    let run_raw = backend
        .handle_tool(
            "run_test",
            &[
                ("yaml_content".to_string(), Value::String(pre_impl_yaml)),
                ("wait".to_string(), Value::Bool(true)),
            ]
            .into_iter()
            .collect(),
        )
        .await;
    let run_json: Value = serde_json::from_str(&run_raw).unwrap();
    let run_id = run_json["run_id"].as_str().unwrap().to_string();
    assert_eq!(run_json["state"], "Completed");
    assert_eq!(run_json["summary"]["failed_steps"], 0);

    // 4. Query results, list_runs, cancel_run
    let fetched_raw = backend
        .handle_tool(
            "get_run_results",
            &[("run_id".to_string(), Value::String(run_id.clone()))]
                .into_iter()
                .collect(),
        )
        .await;
    let fetched: Value = serde_json::from_str(&fetched_raw).unwrap();
    assert_eq!(fetched["run_id"], run_id);

    let list_raw = backend.handle_tool("list_runs", &Default::default()).await;
    let list_json: Value = serde_json::from_str(&list_raw).unwrap();
    assert!(!list_json["runs"].as_array().unwrap().is_empty());

    let cancel_raw = backend
        .handle_tool(
            "cancel_run",
            &[("run_id".to_string(), Value::String(run_id))]
                .into_iter()
                .collect(),
        )
        .await;
    let cancel_json: Value = serde_json::from_str(&cancel_raw).unwrap();
    assert_eq!(cancel_json["status"], "Cancelled");
}

#[tokio::test]
async fn test_offline_postgres_degrades_gracefully_to_sled() {
    let temp = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        postgres_url: Some("postgres://user:pass@127.0.0.1:59999/evento_db".to_string()),
        ..Default::default()
    };

    let pg_result = PostgresStore::new(&cfg).await;
    assert!(pg_result.is_err());

    let sled = Arc::new(SledStore::new(&cfg).unwrap());
    let plan = TestPlan::from_yaml_str(
        r#"
test: resilience.sled_fallback
scenario:
  - name: check_mock
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
"#,
    )
    .unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    sled.store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();
    let manager = RunManager::with_postgres(exec, sled.clone(), None);
    manager.execute().await.unwrap();
    let state = sled.get_run_state(&run_id).unwrap().unwrap();
    assert!(state.contains("Completed"));
}
