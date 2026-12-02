use evento::admin::server::RunLimiter;
use evento::dsl::dsl_parser::TestPlan;
use evento::engine::compiler::Compiler;
use evento::engine::config::StorageConfig;
use evento::engine::manager::RunManager;
use evento::engine::state::{ContextChange, RunState, StepResult, StepStatus};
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
    assert!(
        matches!(state, RunState::Failed(_)),
        "Unrecovered script error must mark run Failed, got {state:?}"
    );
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

#[tokio::test]
async fn test_step_trace_request_response_headers_and_context_diff() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: trace.smoke_checkout
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: create_order
    protocol: https
    endpoint: /api/orders
    method: POST
    headers:
      Authorization: "Bearer super-secret-jwt"
      X-Trace-Id: "trace-100"
    body:
      amount: 49.99
    mock:
      response:
        status: 201
        headers:
          X-Request-Id: "req-abc"
          Set-Cookie: "sid=secret-cookie"
        body:
          orderId: "${$faker.uuid()}"
          amount: "${$request.body.amount}"
    extract:
      orderId: json.orderId
    validate:
      - response.status == 201
      - json.amount == 49.99

  - name: confirm_order
    protocol: https
    endpoint: "/api/orders/${orderId}/confirm"
    method: POST
    headers:
      X-Order-Ref: "${orderId}"
    body:
      action: "confirm"
    mock:
      response:
        status: 200
        headers:
          X-Request-Id: "req-def"
        body:
          orderId: "${orderId}"
          status: "confirmed"
    extract:
      orderId: json.orderId
      orderStatus: json.status
    validate:
      - response.status == 200
      - json.status == "confirmed"
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 2);

    let step1 = results
        .iter()
        .find(|r| r.step_name == "create_order")
        .unwrap();
    let req1 = step1.request.as_ref().unwrap();
    assert_eq!(req1.protocol, "https");
    assert!(req1.mocked);
    assert_eq!(req1.method.as_deref(), Some("POST"));
    assert_eq!(req1.target.as_deref(), Some("/api/orders"));
    assert_eq!(
        req1.headers.get("Authorization").map(String::as_str),
        Some("[REDACTED]")
    );
    assert_eq!(
        req1.headers.get("X-Trace-Id").map(String::as_str),
        Some("trace-100")
    );
    assert_eq!(req1.body.as_ref().unwrap()["amount"], 49.99);

    let resp1 = step1.response.as_ref().unwrap();
    assert_eq!(resp1.status_code, 201);
    assert_eq!(
        resp1.headers.get("X-Request-Id").map(String::as_str),
        Some("req-abc")
    );
    assert_eq!(
        resp1.headers.get("Set-Cookie").map(String::as_str),
        Some("[REDACTED]")
    );
    let generated_order_id = resp1.body.as_ref().unwrap()["orderId"]
        .as_str()
        .unwrap()
        .to_string();

    assert_eq!(
        step1.context_diff.get("orderId"),
        Some(&ContextChange::Added {
            value: generated_order_id.clone()
        })
    );
    assert_eq!(step1.validations.len(), 2);
    assert!(step1.validations.iter().all(|v| v.passed));

    let step2 = results
        .iter()
        .find(|r| r.step_name == "confirm_order")
        .unwrap();
    let req2 = step2.request.as_ref().unwrap();
    assert_eq!(
        req2.target.as_deref(),
        Some(format!("/api/orders/{}/confirm", generated_order_id).as_str())
    );
    assert_eq!(
        req2.headers.get("X-Order-Ref").map(String::as_str),
        Some(generated_order_id.as_str())
    );
    // orderId stayed identical -> omitted from context_diff; only orderStatus was added
    assert!(!step2.context_diff.contains_key("orderId"));
    assert_eq!(
        step2.context_diff.get("orderStatus"),
        Some(&ContextChange::Added {
            value: "confirmed".to_string()
        })
    );
}

#[tokio::test]
async fn test_step_trace_no_payload_size_cap() {
    let (store, _tmp) = make_temp_store();
    let large_payload = "x".repeat(256 * 1024);
    let yaml = format!(
        r#"
test: trace.large_payload
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: big_step
    protocol: https
    endpoint: /api/large
    method: POST
    body:
      blob: "{}"
    mock:
      response:
        status: 200
        body:
          blob: "{}"
"#,
        large_payload, large_payload
    );

    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 1);
    let req_blob = results[0].request.as_ref().unwrap().body.as_ref().unwrap()["blob"]
        .as_str()
        .unwrap();
    let resp_blob = results[0].response.as_ref().unwrap().body.as_ref().unwrap()["blob"]
        .as_str()
        .unwrap();
    assert_eq!(req_blob.len(), 256 * 1024);
    assert_eq!(resp_blob.len(), 256 * 1024);
}

#[tokio::test]
async fn test_trace_mode_failures_only_and_off() {
    let (store, _tmp) = make_temp_store();
    // Automatic default for virtual_users: 6 -> failures_only
    let yaml_auto_high_vu = r#"
test: trace.auto_failures_only
config:
  mock_strategy: required
  virtual_users: 6
scenario:
  - name: pass_step
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
        body:
          ok: true
  - name: fail_step
    protocol: https
    endpoint: /fail
    mock:
      response:
        status: 500
        body:
          err: "boom"
"#;
    let (_run_id, _state, results) = execute_yaml(yaml_auto_high_vu, store.clone()).await;
    let passed = results.iter().find(|r| r.step_name == "pass_step").unwrap();
    let failed = results.iter().find(|r| r.step_name == "fail_step").unwrap();
    assert!(passed.request.is_none());
    assert!(passed.response.is_none());
    assert!(failed.request.is_some());
    assert!(failed.response.is_some());

    // Explicit trace_mode: off omits request and response on both passing and failing steps
    let yaml_off = r#"
test: trace.off
config:
  mock_strategy: required
  virtual_users: 1
  trace_mode: off
scenario:
  - name: pass_step
    protocol: https
    endpoint: /ok
    mock:
      response:
        status: 200
  - name: fail_step
    protocol: https
    endpoint: /fail
    mock:
      response:
        status: 500
"#;
    let (_run_id2, _state2, results_off) = execute_yaml(yaml_off, store).await;
    assert!(
        results_off
            .iter()
            .all(|r| r.request.is_none() && r.response.is_none())
    );
}

#[tokio::test]
async fn test_script_seeded_array_loop_and_dollar_variable_substitution() {
    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: loop.script_seeded_accounts
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_accounts
    protocol: script
    script: |
      context.accounts = [
        "100000000001",
        "100000000002",
        "100000000003"
      ];

  - name: validate_accounts
    loop:
      over: current_account
      from: "${$context.accounts}"
    do:
      - name: fetch_customer_graph
        protocol: https
        endpoint: /msapi/customergraph
        method: GET
        headers:
          cg-account-id: "${$current_account}"
          cg-topics: "individuals,accounts"
        mock:
          response:
            status: 200
            body:
              accountId: "${$current_account}"
              accountStatus: "ACTIVE"
        extract:
          responseStatus: response.status
          responseBody: response.body

      - name: assert_account_active
        protocol: script
        script: |
          if context.responseStatus != "200" {
            throw "HTTP status was not 200";
          }
          let body_text = context.responseBody.to_string();
          if !body_text.contains("\"accountStatus\":\"ACTIVE\"") {
            throw "ACTIVE account status not found";
          }
          context.last_checked = context.current_account;
"#;

    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);

    // 1 seed_accounts + 3 * (fetch_customer_graph + assert_account_active) = 7 StepResults
    assert_eq!(results.len(), 7);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let mut fetch_results: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "fetch_customer_graph")
        .collect();
    fetch_results.sort_by_key(|r| r.executed_at);
    assert_eq!(fetch_results.len(), 3);

    let sent_headers: Vec<&str> = fetch_results
        .iter()
        .map(|r| {
            r.request
                .as_ref()
                .unwrap()
                .headers
                .get("cg-account-id")
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(
        sent_headers,
        vec!["100000000001", "100000000002", "100000000003"]
    );

    let last_assert = results
        .iter()
        .filter(|r| r.step_name == "assert_account_active")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_assert
            .context_after
            .get("last_checked")
            .map(String::as_str),
        Some("100000000003")
    );
    assert!(
        last_assert
            .context_after
            .get("responseBody")
            .unwrap()
            .contains("100000000003")
    );
}

#[tokio::test]
async fn test_loop_object_field_substitution_and_invalid_from_fails() {
    let (store, _tmp) = make_temp_store();
    let yaml_ok = r#"
test: loop.object_field_substitution
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_products
    protocol: script
    script: |
      context.products = [
        #{ id: "p-1", qty: 2 },
        #{ id: "p-2", qty: 5 }
      ];

  - name: iterate_products
    loop:
      over: item
      from: "${$context.products}"
      count: 1
    do:
      - name: check_product
        protocol: https
        endpoint: "/api/products/${$item.id}"
        method: GET
        mock:
          response:
            status: 200
            body:
              id: "${$item.id}"
        validate:
          - response.status == 200
"#;

    let (_run_id, state, results) = execute_yaml(yaml_ok, store.clone()).await;
    assert_eq!(state, RunState::Completed);
    let checks: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "check_product")
        .collect();
    assert_eq!(checks.len(), 1); // count: 1 capped the 2-item array
    assert_eq!(
        checks[0].request.as_ref().unwrap().target.as_deref(),
        Some("/api/products/p-1")
    );

    // Invalid/unresolved loop `from` expression must record a failed StepResult
    let yaml_bad = r#"
test: loop.invalid_from
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: broken_loop
    loop:
      over: item
      from: "${$context.missing_list}"
    do:
      - name: never_runs
        protocol: https
        endpoint: /api/noop
        mock:
          response:
            status: 200
"#;
    let (_run_id_bad, state_bad, results_bad) = execute_yaml(yaml_bad, store).await;
    assert!(
        matches!(state_bad, RunState::Failed(_)),
        "Unresolved loop source must mark run Failed, got {state_bad:?}"
    );
    assert_eq!(results_bad.len(), 1);
    assert_eq!(results_bad[0].step_name, "broken_loop");
    match &results_bad[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("did not resolve to a JSON array")),
        other => panic!("Expected Failed status, got {:?}", other),
    }
}

#[tokio::test]
async fn test_real_http_script_loop_header_substitution_and_rhai_assert() {
    use std::collections::HashMap;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind local loopback test server");
    let port = listener.local_addr().unwrap().port();

    type CapturedRequests = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: CapturedRequests = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let captured_srv = captured.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _addr)) = listener.accept().await else {
                break;
            };
            let captured_conn = captured_srv.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }

                let raw_req = String::from_utf8_lossy(&buf);
                let mut lines = raw_req.split("\r\n");
                let request_line = lines.next().unwrap_or_default().to_string();
                let mut headers = HashMap::new();
                for line in lines {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }

                let acct = headers.get("cg-account-id").cloned().unwrap_or_default();
                captured_conn.lock().await.push((request_line, headers));

                let body = if acct == "999999999999" {
                    r#"{"accountId":"999999999999","accountStatus":"SUSPENDED","state":"inactive"}"#
                        .to_string()
                } else {
                    format!(r#"{{"accountId":"{acct}","accountStatus":"ACTIVE","state":"active"}}"#)
                };

                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let build_yaml = |accounts_literal: &str| {
        format!(
            r#"
test: real_http.script_loop_customer_graph
config:
  mode: realtime
  mock_strategy: disabled
  virtual_users: 1
  timeout: 3m
  step_timeout: 20s
scenario:
  - name: seed_accounts
    protocol: script
    script: |
      context.accounts = {accounts_literal};

  - name: validate_accounts
    loop:
      over: current_account
      from: "${{$context.accounts}}"
    do:
      - name: fetch_customer_graph
        protocol: http
        endpoint: "http://127.0.0.1:{port}/msapi/customergraph/v1/customer-graph-data"
        method: GET
        headers:
          Authorization: "Basic dGVzdC11c2VyOnRlc3QtcGFzcw=="
          cg-account-id: "${{$current_account}}"
          cg-topics: "individuals,accounts,subscribers"
          service-type: "WIRELESS"
          x-att-clientid: "evento-validation-test"
        extract:
          responseStatus: response.status
          responseBody: response.body

      - name: assert_account_active
        protocol: script
        script: |
          if context.responseStatus != "200" {{
            throw "HTTP status was not 200";
          }}
          let body_text = context.responseBody.to_string();
          if !body_text.contains("\"accountStatus\":\"ACTIVE\"") && !body_text.contains("\"state\":\"active\"") {{
            throw "ACTIVE account status not found";
          }}
          context.last_validated_account = context.current_account;
"#
        )
    };

    let (store, _tmp) = make_temp_store();

    // Sub-case A: Passing 3-account loop over real HTTP
    let yaml_ok = build_yaml(r#"["552641246858", "555665688059", "555956827182"]"#);
    let (_run_id, state, results) = execute_yaml(&yaml_ok, store.clone()).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 7, "Unexpected results count: {results:#?}");
    assert!(
        results.iter().all(|r| r.status == StepStatus::Success),
        "Unexpected failed step: {results:#?}"
    );

    {
        let wire_reqs = captured.lock().await;
        assert_eq!(wire_reqs.len(), 3);
        let wire_accounts: Vec<&str> = wire_reqs
            .iter()
            .map(|(_, h)| h.get("cg-account-id").unwrap().as_str())
            .collect();
        assert_eq!(
            wire_accounts,
            vec!["552641246858", "555665688059", "555956827182"]
        );
        for (req_line, h) in wire_reqs.iter() {
            assert!(
                req_line.starts_with("GET /msapi/customergraph/v1/customer-graph-data "),
                "Unexpected request line: {req_line}"
            );
            assert_eq!(
                h.get("authorization").map(String::as_str),
                Some("Basic dGVzdC11c2VyOnRlc3QtcGFzcw==")
            );
            assert_eq!(
                h.get("cg-topics").map(String::as_str),
                Some("individuals,accounts,subscribers")
            );
            assert_eq!(h.get("service-type").map(String::as_str), Some("WIRELESS"));
            assert_eq!(
                h.get("x-att-clientid").map(String::as_str),
                Some("evento-validation-test")
            );
        }
    }

    let mut fetch_results: Vec<&StepResult> = results
        .iter()
        .filter(|r| r.step_name == "fetch_customer_graph")
        .collect();
    fetch_results.sort_by_key(|r| r.executed_at);
    assert_eq!(fetch_results.len(), 3);
    for (idx, expected_acct) in ["552641246858", "555665688059", "555956827182"]
        .iter()
        .enumerate()
    {
        let req_trace = fetch_results[idx].request.as_ref().unwrap();
        assert_eq!(
            req_trace.headers.get("cg-account-id").map(String::as_str),
            Some(*expected_acct)
        );
        assert_eq!(
            req_trace.headers.get("Authorization").map(String::as_str),
            Some("[REDACTED]")
        );
        let resp_trace = fetch_results[idx].response.as_ref().unwrap();
        assert_eq!(resp_trace.status_code, 200);
        let resp_body = resp_trace.body.as_ref().unwrap();
        assert_eq!(resp_body["accountId"], *expected_acct);
        assert_eq!(resp_body["accountStatus"], "ACTIVE");
    }

    let last_assert = results
        .iter()
        .filter(|r| r.step_name == "assert_account_active")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_assert
            .context_after
            .get("last_validated_account")
            .map(String::as_str),
        Some("555956827182")
    );

    // Sub-case B: Negative assertion path aborts loop on SUSPENDED account
    captured.lock().await.clear();
    let yaml_fail = build_yaml(r#"["552641246858", "999999999999", "555956827182"]"#);
    let (_run_id_fail, state_fail, results_fail) = execute_yaml(&yaml_fail, store).await;
    assert!(
        matches!(state_fail, RunState::Failed(_)),
        "Aborted assertion loop must mark run Failed, got {state_fail:?}"
    );

    {
        let wire_reqs = captured.lock().await;
        assert_eq!(wire_reqs.len(), 2);
        let wire_accounts: Vec<&str> = wire_reqs
            .iter()
            .map(|(_, h)| h.get("cg-account-id").unwrap().as_str())
            .collect();
        assert_eq!(wire_accounts, vec!["552641246858", "999999999999"]);
    }

    assert_eq!(results_fail.len(), 5);
    let failed_assert = results_fail
        .iter()
        .find(|r| {
            r.step_name == "assert_account_active" && matches!(r.status, StepStatus::Failed(_))
        })
        .expect("Expected failing assert_account_active step");
    match &failed_assert.status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("ACTIVE account status not found"),
            "Unexpected failure message: {msg}"
        ),
        other => panic!("Expected Failed status, got {:?}", other),
    }

    server_handle.abort();
}

#[tokio::test]
async fn test_loop_edge_cases_empty_unicode_leading_zeros_and_non_json_body() {
    let (store, _tmp) = make_temp_store();

    // Case 1: Empty JSON array executes zero iterations and succeeds cleanly
    let yaml_empty = r#"
test: loop.edge.empty_array
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_empty
    protocol: script
    script: |
      context.accounts = [];
  - name: iterate_empty
    loop:
      over: acct
      from: "${$context.accounts}"
    do:
      - name: should_not_execute
        protocol: https
        endpoint: /api/never
        mock:
          response:
            status: 200
  - name: after_empty_loop
    protocol: script
    script: |
      context.finished_empty_loop = "true";
"#;
    let (_run_id_e, state_e, results_e) = execute_yaml(yaml_empty, store.clone()).await;
    assert_eq!(state_e, RunState::Completed);
    assert!(
        results_e
            .iter()
            .all(|r| r.step_name != "should_not_execute")
    );
    let after_step = results_e
        .iter()
        .find(|r| r.step_name == "after_empty_loop")
        .expect("after_empty_loop should execute");
    assert_eq!(after_step.status, StepStatus::Success);
    assert_eq!(
        after_step
            .context_after
            .get("finished_empty_loop")
            .map(String::as_str),
        Some("true")
    );

    // Case 2: Leading zeros ("00123"), Unicode ("café-日本語"), and XML payload extraction
    let yaml_formats = r#"
test: loop.edge.leading_zeros_unicode_xml
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: seed_edge_accounts
    protocol: script
    script: |
      context.accounts = ["00123", "café-日本語", "acct-with-dash"];
  - name: iterate_edge_accounts
    loop:
      over: acct
      from: "${$context.accounts}"
    do:
      - name: fetch_xml_account
        protocol: https
        endpoint: "/api/xml/accounts/${$acct}"
        method: GET
        headers:
          X-Account-Id: "${$acct}"
        mock:
          response:
            status: 200
            body: "<account><id>${$acct}</id><status>ACTIVE</status></account>"
        extract:
          responseBody: response.body
      - name: verify_edge_account
        protocol: script
        script: |
          let expected_tag = "<id>" + context.acct + "</id>";
          if !context.responseBody.contains(expected_tag) {
            throw "Expected XML tag missing for " + context.acct;
          }
          context.seen_ids = if "seen_ids" in context { context.seen_ids + "," + context.acct } else { context.acct };
"#;
    let (_run_id_f, state_f, results_f) = execute_yaml(yaml_formats, store).await;
    assert_eq!(state_f, RunState::Completed);
    // 1 seed + 3 * (fetch_xml_account + verify_edge_account) = 7 StepResults
    assert_eq!(results_f.len(), 7);
    assert!(results_f.iter().all(|r| r.status == StepStatus::Success));

    let mut fetch_steps: Vec<&StepResult> = results_f
        .iter()
        .filter(|r| r.step_name == "fetch_xml_account")
        .collect();
    fetch_steps.sort_by_key(|r| r.executed_at);
    let sent_ids: Vec<&str> = fetch_steps
        .iter()
        .map(|r| {
            r.request
                .as_ref()
                .unwrap()
                .headers
                .get("X-Account-Id")
                .unwrap()
                .as_str()
        })
        .collect();
    assert_eq!(sent_ids, vec!["00123", "café-日本語", "acct-with-dash"]);

    let last_verify = results_f
        .iter()
        .filter(|r| r.step_name == "verify_edge_account")
        .max_by_key(|r| r.executed_at)
        .unwrap();
    assert_eq!(
        last_verify
            .context_after
            .get("seen_ids")
            .map(String::as_str),
        Some("00123,café-日本語,acct-with-dash")
    );
    assert!(
        last_verify
            .context_after
            .get("responseBody")
            .unwrap()
            .contains("<account><id>acct-with-dash</id><status>ACTIVE</status></account>")
    );
}

#[tokio::test]
async fn test_multi_vu_context_isolation_in_loops() {
    use std::collections::{HashMap, HashSet};

    let (store, _tmp) = make_temp_store();
    let yaml = r#"
test: loop.multi_vu_isolation
config:
  mock_strategy: required
  virtual_users: 3
  trace_mode: full
scenario:
  - name: create_vu_session
    protocol: https
    endpoint: /api/session
    method: POST
    mock:
      response:
        status: 200
        body:
          sessionId: "${$faker.uuid()}"
    extract:
      vu_session_id: json.sessionId

  - name: seed_vu_items
    protocol: script
    script: |
      context.items = [context.vu_session_id + "-1", context.vu_session_id + "-2"];

  - name: loop_vu_items
    loop:
      over: item
      from: "${$context.items}"
    do:
      - name: fetch_item
        protocol: https
        endpoint: "/api/items/${$item}"
        method: GET
        headers:
          X-Item: "${$item}"
        mock:
          response:
            status: 200
            body:
              item: "${$item}"
        validate:
          - response.status == 200
"#;
    let (_run_id, state, results) = execute_yaml(yaml, store).await;
    assert_eq!(state, RunState::Completed);
    // 3 VUs * (1 create_vu_session + 1 seed_vu_items + 2 fetch_item) = 12 StepResults
    assert_eq!(results.len(), 12);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let mut vu_sessions: HashMap<u32, String> = HashMap::new();
    for r in results
        .iter()
        .filter(|r| r.step_name == "create_vu_session")
    {
        let sid = r.context_after.get("vu_session_id").unwrap().clone();
        assert_ne!(
            sid, "${$faker.uuid()}",
            "UUID generator placeholder must resolve"
        );
        vu_sessions.insert(r.vu_id, sid);
    }
    assert_eq!(vu_sessions.len(), 3);
    let unique_sessions: HashSet<&String> = vu_sessions.values().collect();
    assert_eq!(
        unique_sessions.len(),
        3,
        "Each VU must have a distinct vu_session_id (got {vu_sessions:?})"
    );

    let mut items_by_vu: HashMap<u32, Vec<String>> = HashMap::new();
    for r in results.iter().filter(|r| r.step_name == "fetch_item") {
        let expected_prefix = vu_sessions.get(&r.vu_id).unwrap();
        let sent_item = r
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("X-Item")
            .unwrap()
            .clone();
        assert!(
            sent_item.starts_with(expected_prefix),
            "VU {} leaked context: got {} expected prefix {}",
            r.vu_id,
            sent_item,
            expected_prefix
        );
        items_by_vu.entry(r.vu_id).or_default().push(sent_item);
    }

    assert_eq!(items_by_vu.len(), 3);
    for (vu_id, items) in &items_by_vu {
        let sid = vu_sessions.get(vu_id).unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.contains(&format!("{sid}-1")));
        assert!(items.contains(&format!("{sid}-2")));
    }
}

#[tokio::test]
async fn test_config_fail_on_http_error_false_and_run_state_on_unrecovered_failure() {
    let (store, _tmp) = make_temp_store();

    let build_yaml = |expected_err: &str| {
        format!(
            r#"
test: http.fail_on_http_error_false
config:
  mock_strategy: required
  virtual_users: 1
  fail_on_http_error: false
scenario:
  - name: call_service
    protocol: https
    endpoint: /api/v1/accounts
    method: GET
    params:
      id: "00123"
    mock:
      response:
        status: 404
        body:
          errorCode: "ERR_NOT_FOUND"
          detail: "Account missing"
    extract:
      httpStatus: response.status
      errorCode: json.errorCode

  - name: assert_error_code
    protocol: script
    script: |
      if context.httpStatus != "404" {{
        throw "Unexpected HTTP status " + context.httpStatus;
      }}
      if context.errorCode != "{expected_err}" {{
        throw "Invalid error code: " + context.errorCode;
      }}
"#
        )
    };

    let (_id_ok, state_ok, results_ok) =
        execute_yaml(&build_yaml("ERR_NOT_FOUND"), store.clone()).await;
    assert_eq!(state_ok, RunState::Completed);
    assert_eq!(results_ok.len(), 2);
    assert!(results_ok.iter().all(|r| r.status == StepStatus::Success));
    let call_step = results_ok
        .iter()
        .find(|r| r.step_name == "call_service")
        .unwrap();
    assert_eq!(
        call_step.request.as_ref().unwrap().target.as_deref(),
        Some("/api/v1/accounts?id=00123")
    );

    let (_id_bad, state_bad, results_bad) = execute_yaml(&build_yaml("ERR_EXPECTED"), store).await;
    match state_bad {
        RunState::Failed(msg) => assert!(
            msg.contains("assert_error_code") && msg.contains("Invalid error code: ERR_NOT_FOUND"),
            "Unexpected run failure reason: {msg}"
        ),
        other => panic!("Expected RunState::Failed, got {other:?}"),
    }
    let failed_step = results_bad
        .iter()
        .find(|r| r.step_name == "assert_error_code")
        .unwrap();
    assert!(matches!(failed_step.status, StepStatus::Failed(_)));
}

#[tokio::test]
async fn test_real_http_expected_404_params_extract_retry_on_and_validation() {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind local loopback server");
    let port = listener.local_addr().unwrap().port();

    type WireReqs = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: WireReqs = Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let flaky_counter = Arc::new(AtomicUsize::new(0));

    let captured_srv = captured.clone();
    let flaky_srv = flaky_counter.clone();

    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let captured_conn = captured_srv.clone();
            let flaky_conn = flaky_srv.clone();
            tokio::spawn(async move {
                let mut buf = Vec::with_capacity(4096);
                let mut chunk = [0u8; 1024];
                loop {
                    let Ok(n) = socket.read(&mut chunk).await else {
                        return;
                    };
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }

                let raw_req = String::from_utf8_lossy(&buf);
                let mut lines = raw_req.split("\r\n");
                let request_line = lines.next().unwrap_or_default().to_string();
                let mut headers = HashMap::new();
                for line in lines {
                    if line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':') {
                        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                    }
                }
                let mode = headers
                    .get("x-test-mode")
                    .map(String::as_str)
                    .unwrap_or("ok_404")
                    .to_string();
                captured_conn.lock().await.push((request_line, headers));

                let (status_line, content_type, body) = match mode.as_str() {
                    "wrong_code_404" => (
                        "HTTP/1.1 404 Not Found",
                        "application/json",
                        r#"{"errorCode":"OTHER_ERR","message":"Wrong error"}"#,
                    ),
                    "unexpected_200" => (
                        "HTTP/1.1 200 OK",
                        "application/json",
                        r#"{"errorCode":"NONE"}"#,
                    ),
                    "html_404" => (
                        "HTTP/1.1 404 Not Found",
                        "text/html",
                        "<html><body>Not Found</body></html>",
                    ),
                    "flaky_503_then_404" => {
                        let attempt = flaky_conn.fetch_add(1, Ordering::SeqCst);
                        if attempt == 0 {
                            (
                                "HTTP/1.1 503 Service Unavailable",
                                "application/json",
                                r#"{"errorCode":"TEMP_DOWN"}"#,
                            )
                        } else {
                            (
                                "HTTP/1.1 404 Not Found",
                                "application/json",
                                r#"{"errorCode":"ACCT_NOT_FOUND","retryRecovered":true}"#,
                            )
                        }
                    }
                    "hard_400" => (
                        "HTTP/1.1 400 Bad Request",
                        "application/json",
                        r#"{"errorCode":"BAD_INPUT"}"#,
                    ),
                    _ => (
                        "HTTP/1.1 404 Not Found",
                        "application/json",
                        r#"{"errorCode":"ACCT_NOT_FOUND","message":"Account missing"}"#,
                    ),
                };

                let response = format!(
                    "{status_line}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
                let _ = socket.shutdown().await;
            });
        }
    });

    let (store, _tmp) = make_temp_store();

    // Sub-case A: Inline status + JSON errorCode validation with headers & URL-encoded params -> Completed
    let yaml_a = format!(
        r#"
test: real_http.404_inline_validate_ok
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: seed_query
    protocol: script
    script: |
      context.q_val = "a&b=c";
      context.u_val = "café-日本語";
  - name: lookup_missing
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-client-id: evento-wire-test
      x-test-mode: ok_404
    params:
      filter: "${{$q_val}}"
      label: "${{$u_val}}"
    extract:
      errorCode: json.errorCode
      httpStatus: response.status
    validate:
      - response.status == 404
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_a, state_a, results_a) = execute_yaml(&yaml_a, store.clone()).await;
    assert_eq!(state_a, RunState::Completed);
    assert!(results_a.iter().all(|r| r.status == StepStatus::Success));
    let lookup_a = results_a
        .iter()
        .find(|r| r.step_name == "lookup_missing")
        .unwrap();
    assert_eq!(
        lookup_a.context_after.get("errorCode").map(String::as_str),
        Some("ACCT_NOT_FOUND")
    );
    assert_eq!(
        lookup_a.context_after.get("httpStatus").map(String::as_str),
        Some("404")
    );
    {
        let wire = captured.lock().await;
        assert_eq!(wire.len(), 1);
        assert_eq!(
            wire[0].0,
            "GET /api/v1/accounts?filter=a%26b%3Dc&label=caf%C3%A9-%E6%97%A5%E6%9C%AC%E8%AA%9E HTTP/1.1"
        );
        assert_eq!(
            wire[0].1.get("x-client-id").map(String::as_str),
            Some("evento-wire-test")
        );
    }

    // Sub-case B: 404 received with wrong errorCode -> Step Failed + Run Failed
    captured.lock().await.clear();
    let yaml_b = yaml_a
        .replace(
            "real_http.404_inline_validate_ok",
            "real_http.404_wrong_code",
        )
        .replace("x-test-mode: ok_404", "x-test-mode: wrong_code_404");
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_b, store.clone()).await;
    assert!(matches!(state_b, RunState::Failed(_)));
    let lookup_b = results_b
        .iter()
        .find(|r| r.step_name == "lookup_missing")
        .unwrap();
    match &lookup_b.status {
        StepStatus::Failed(msg) => assert!(msg.contains("Validation failed: json.errorCode")),
        other => panic!("Expected Validation failed, got {other:?}"),
    }

    // Sub-case C: expected_status: 404 + extract + follow-up Rhai validation -> Completed
    captured.lock().await.clear();
    let yaml_c = format!(
        r#"
test: real_http.expected_404_then_rhai
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: check_404
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-test-mode: ok_404
    expected_status: 404
    extract:
      responseStatus: response.status
      errorCode: json.errorCode
      responseBody: response.body
  - name: validate_error_in_rhai
    protocol: script
    script: |
      if context.responseStatus != "404" {{
        throw "Expected 404";
      }}
      if context.errorCode != "ACCT_NOT_FOUND" {{
        throw "Unexpected errorCode: " + context.errorCode;
      }}
      if !context.responseBody.contains("Account missing") {{
        throw "Missing error description";
      }}
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_c, store.clone()).await;
    assert_eq!(state_c, RunState::Completed);
    assert_eq!(results_c.len(), 2);
    assert!(results_c.iter().all(|r| r.status == StepStatus::Success));

    // Sub-case D: expected_status: 404 receives unexpected 200 OK -> Step & Run Failed
    let yaml_d = yaml_c
        .replace(
            "real_http.expected_404_then_rhai",
            "real_http.expected_404_got_200",
        )
        .replace("x-test-mode: ok_404", "x-test-mode: unexpected_200");
    let (_id_d, state_d, results_d) = execute_yaml(&yaml_d, store.clone()).await;
    assert!(matches!(state_d, RunState::Failed(_)));
    assert_eq!(results_d.len(), 1);
    match &results_d[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("Unexpected status 200")),
        other => panic!("Expected Unexpected status 200, got {other:?}"),
    }

    // Sub-case E: expected_status: 404 receives HTML 404 body -> extracts responseBody without panic, json validation fails cleanly
    let yaml_e = format!(
        r#"
test: real_http.html_404_body
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: check_html_404
    protocol: http
    endpoint: "http://127.0.0.1:{port}/missing"
    method: GET
    headers:
      x-test-mode: html_404
    expected_status: 404
    extract:
      responseBody: response.body
      httpStatus: response.status
    validate:
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_e, state_e, results_e) = execute_yaml(&yaml_e, store.clone()).await;
    assert!(matches!(state_e, RunState::Failed(_)));
    assert_eq!(
        results_e[0]
            .context_after
            .get("responseBody")
            .map(String::as_str),
        Some("<html><body>Not Found</body></html>")
    );
    assert!(matches!(results_e[0].status, StepStatus::Failed(_)));

    // Sub-case F1: retry_on: [503] with expected_status: [404] recovers from 503 -> 404 in 2 attempts
    captured.lock().await.clear();
    flaky_counter.store(0, Ordering::SeqCst);
    let yaml_f1 = format!(
        r#"
test: real_http.retry_on_503_then_404
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: resilient_lookup
    protocol: http
    endpoint: "http://127.0.0.1:{port}/api/v1/accounts"
    method: GET
    headers:
      x-test-mode: flaky_503_then_404
    expected_status: [404]
    retry:
      max_attempts: 3
      backoff: constant
      delay: 10ms
      retry_on: [503]
    validate:
      - json.errorCode == "ACCT_NOT_FOUND"
"#
    );
    let (_id_f1, state_f1, results_f1) = execute_yaml(&yaml_f1, store.clone()).await;
    assert_eq!(state_f1, RunState::Completed);
    assert_eq!(captured.lock().await.len(), 2);
    assert!(
        results_f1
            .iter()
            .any(|r| r.retry_attempt == 2 && r.status == StepStatus::Success)
    );

    // Sub-case F2: 400 is NOT in retry_on [503] -> fails immediately on attempt 1 (no extra retries)
    captured.lock().await.clear();
    let yaml_f2 = yaml_f1
        .replace(
            "real_http.retry_on_503_then_404",
            "real_http.no_retry_on_400",
        )
        .replace("x-test-mode: flaky_503_then_404", "x-test-mode: hard_400");
    let (_id_f2, state_f2, results_f2) = execute_yaml(&yaml_f2, store).await;
    assert!(matches!(state_f2, RunState::Failed(_)));
    assert_eq!(captured.lock().await.len(), 1);
    assert_eq!(results_f2.len(), 1);

    server_handle.abort();
}

#[tokio::test]
async fn test_real_grpc_proto_reflection_metadata_and_error_status() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    let proto_dir = tempdir().unwrap();
    let proto_path = proto_dir.path().join("echo.proto");
    std::fs::write(
        &proto_path,
        r#"syntax = "proto3";
package evento.test.v1;

service EchoService {
  rpc CheckOrder (CheckOrderRequest) returns (CheckOrderReply);
}

message CheckOrderRequest {
  string order_id = 1;
}

message CheckOrderReply {
  string order_id = 1;
  string status = 2;
  string shipping_address = 3;
}
"#,
    )
    .unwrap();

    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool
        .get_service_by_name("evento.test.v1.EchoService")
        .unwrap();
    let method_desc = svc_desc
        .methods()
        .find(|m| m.name() == "CheckOrder")
        .unwrap();

    #[derive(Clone)]
    struct TestCodec(MethodDescriptor);
    impl Codec for TestCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = TestEnc;
        type Decoder = TestDec;
        fn encoder(&mut self) -> Self::Encoder {
            TestEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            TestDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct TestEnc;
    impl Encoder for TestEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct TestDec(prost_reflect::MessageDescriptor);
    impl Decoder for TestDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    type CapturedCalls = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let captured: CapturedCalls = Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct CheckOrderHandler {
        output_desc: prost_reflect::MessageDescriptor,
        captured: CapturedCalls,
    }

    impl tonic::server::UnaryService<DynamicMessage> for CheckOrderHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let captured = self.captured.clone();
            Box::pin(async move {
                let mut meta_map = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        meta_map.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                let msg = req.into_inner();
                let order_id = msg
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();
                captured.lock().await.push((order_id.clone(), meta_map));

                if order_id == "999" {
                    return Err(Status::not_found("Order 999 missing"));
                }

                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("order_id", ReflectValue::String(order_id));
                reply.set_field_by_name("status", ReflectValue::String("SHIPPED".to_string()));
                reply.set_field_by_name(
                    "shipping_address",
                    ReflectValue::String("456 Oak Ave, Boston, MA 02101".to_string()),
                );
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct DynamicEchoService {
        method_desc: MethodDescriptor,
        captured: CapturedCalls,
    }

    impl tonic::server::NamedService for DynamicEchoService {
        const NAME: &'static str = "evento.test.v1.EchoService";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for DynamicEchoService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let mut grpc = tonic::server::Grpc::new(TestCodec(self.method_desc.clone()));
            let handler = CheckOrderHandler {
                output_desc: self.method_desc.output(),
                captured: self.captured.clone(),
            };
            Box::pin(async move { Ok(grpc.unary(handler, req).await) })
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    let reflection_svc = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(&fds_bytes)
        .build_v1()
        .unwrap();

    let echo_svc = DynamicEchoService {
        method_desc,
        captured: captured.clone(),
    };

    let server_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(reflection_svc)
            .add_service(echo_svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let (store, _tmp) = make_temp_store();
    let proto_str = proto_path.to_str().unwrap();

    // Sub-case A: Explicit .proto file + metadata redaction + context interpolation
    let yaml_proto = format!(
        r#"
test: real_grpc.proto_and_metadata
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: seed_order
    protocol: script
    script: |
      context.orderId = "00123";
  - name: call_grpc_proto
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: evento.test.v1.EchoService/CheckOrder
    proto: "{proto_str}"
    metadata:
      authorization: "Bearer grpc-secret"
      x-trace-id: "tr-01"
    message:
      orderId: "${{$context.orderId}}"
    extract:
      shippingAddress: json.shippingAddress
      grpcStatus: response.status
    validate:
      - response.status == 0
      - json.orderId == "00123"
      - json.status == "SHIPPED"
"#
    );
    let (_id_a, state_a, results_a) = execute_yaml(&yaml_proto, store.clone()).await;
    assert_eq!(state_a, RunState::Completed);
    let grpc_step_a = results_a
        .iter()
        .find(|r| r.step_name == "call_grpc_proto")
        .unwrap();
    assert_eq!(grpc_step_a.status, StepStatus::Success);
    assert_eq!(
        grpc_step_a
            .context_after
            .get("shippingAddress")
            .map(String::as_str),
        Some("456 Oak Ave, Boston, MA 02101")
    );
    assert_eq!(
        grpc_step_a
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("[REDACTED]")
    );

    // Sub-case B: gRPC Server Reflection (no proto or descriptor_set)
    let yaml_reflect = format!(
        r#"
test: real_grpc.server_reflection
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_grpc_reflect
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: evento.test.v1.EchoService/CheckOrder
    message:
      orderId: "ord-77"
    extract:
      shippingAddress: json.shippingAddress
    validate:
      - response.status == 0
      - json.shippingAddress == "456 Oak Ave, Boston, MA 02101"
"#
    );
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_reflect, store.clone()).await;
    assert_eq!(state_b, RunState::Completed);
    assert_eq!(results_b[0].status, StepStatus::Success);

    // Sub-case C: Non-zero gRPC error (NOT_FOUND = 5) fails by default
    let yaml_err = format!(
        r#"
test: real_grpc.not_found_fails_default
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_missing_order
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: evento.test.v1.EchoService/CheckOrder
    message:
      orderId: "999"
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_err, store.clone()).await;
    assert!(matches!(state_c, RunState::Failed(_)));
    match &results_c[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("gRPC Error 5")),
        other => panic!("Expected gRPC Error 5, got {other:?}"),
    }

    // Sub-case D: expected_status: 5 accepts gRPC NOT_FOUND
    let yaml_expected = format!(
        r#"
test: real_grpc.expected_not_found
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: call_missing_order_expected
    protocol: grpc
    endpoint: "http://127.0.0.1:{port}"
    service: evento.test.v1.EchoService/CheckOrder
    message:
      orderId: "999"
    expected_status: 5
    validate:
      - response.status == 5
      - json.grpc_status == "NotFound"
"#
    );
    let (_id_d, state_d, results_d) = execute_yaml(&yaml_expected, store).await;
    assert_eq!(state_d, RunState::Completed);
    assert_eq!(results_d[0].status, StepStatus::Success);

    let wire = captured.lock().await;
    assert_eq!(wire.len(), 4);
    assert_eq!(wire[0].0, "00123");
    assert_eq!(
        wire[0].1.get("authorization").map(String::as_str),
        Some("Bearer grpc-secret")
    );
    assert_eq!(wire[1].0, "ord-77");
    assert_eq!(wire[2].0, "999");
    assert_eq!(wire[3].0, "999");

    server_handle.abort();
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn test_real_grpc_streaming_config_defaults_cache_details_and_tls_validation() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    #[derive(prost::Message)]
    struct TestGoogleRpcStatus {
        #[prost(int32, tag = "1")]
        code: i32,
        #[prost(string, tag = "2")]
        message: String,
        #[prost(message, repeated, tag = "3")]
        details: Vec<prost_reflect::prost_types::Any>,
    }

    let proto_dir = tempfile::tempdir().unwrap();
    let proto_path = proto_dir.path().join("stream_orders.proto");
    let desc_path = proto_dir.path().join("stream_orders.bin");

    std::fs::write(
        &proto_path,
        r#"
syntax = "proto3";
package evento.test.v2;

service StreamService {
  rpc CheckOrder (OrderRequest) returns (OrderReply);
  rpc StreamOrderEvents (OrderRequest) returns (stream OrderEvent);
  rpc UploadEvents (stream OrderEvent) returns (OrderReply);
}

message OrderRequest {
  string order_id = 1;
}

message OrderReply {
  string order_id = 1;
  string status = 2;
}

message OrderEvent {
  string order_id = 1;
  string event_type = 2;
  int32 sequence = 3;
}

message OrderErrorDetail {
  string error_code = 1;
  bool retryable = 2;
}
"#,
    )
    .unwrap();

    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    std::fs::write(&desc_path, &fds_bytes).unwrap();

    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let svc_desc = pool
        .get_service_by_name("evento.test.v2.StreamService")
        .unwrap();
    let check_method = svc_desc
        .methods()
        .find(|m| m.name() == "CheckOrder")
        .unwrap();
    let stream_method = svc_desc
        .methods()
        .find(|m| m.name() == "StreamOrderEvents")
        .unwrap();
    let detail_desc = pool
        .get_message_by_name("evento.test.v2.OrderErrorDetail")
        .unwrap();

    #[derive(Clone)]
    struct DynCodec(MethodDescriptor);
    impl Codec for DynCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = DynEnc;
        type Decoder = DynDec;
        fn encoder(&mut self) -> Self::Encoder {
            DynEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            DynDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct DynEnc;
    impl Encoder for DynEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct DynDec(prost_reflect::MessageDescriptor);
    impl Decoder for DynDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    type WireLog = Arc<tokio::sync::Mutex<Vec<(String, HashMap<String, String>)>>>;
    let wire_log: WireLog = Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct UnaryOrderHandler {
        output_desc: prost_reflect::MessageDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
        wire_log: WireLog,
    }

    impl tonic::server::UnaryService<DynamicMessage> for UnaryOrderHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let detail_desc = self.detail_desc.clone();
            let wire_log = self.wire_log.clone();
            Box::pin(async move {
                let mut meta = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        meta.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                let msg = req.into_inner();
                let order_id = msg
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();
                wire_log.lock().await.push((order_id.clone(), meta));

                if order_id == "detail-err" {
                    let mut detail_msg = DynamicMessage::new(detail_desc);
                    detail_msg.set_field_by_name(
                        "error_code",
                        ReflectValue::String("INSUFFICIENT_STOCK".to_string()),
                    );
                    detail_msg.set_field_by_name("retryable", ReflectValue::Bool(true));

                    let rpc_status = TestGoogleRpcStatus {
                        code: 9,
                        message: "Order cannot ship".to_string(),
                        details: vec![prost_reflect::prost_types::Any {
                            type_url: "type.googleapis.com/evento.test.v2.OrderErrorDetail"
                                .to_string(),
                            value: detail_msg.encode_to_vec(),
                        }],
                    };
                    return Err(Status::with_details(
                        tonic::Code::FailedPrecondition,
                        "Order cannot ship",
                        rpc_status.encode_to_vec().into(),
                    ));
                }

                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("order_id", ReflectValue::String(order_id));
                reply.set_field_by_name("status", ReflectValue::String("READY".to_string()));
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct StreamEventsHandler {
        output_desc: prost_reflect::MessageDescriptor,
    }

    type OrderEventStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<DynamicMessage, Status>> + Send>>;

    impl tonic::server::ServerStreamingService<DynamicMessage> for StreamEventsHandler {
        type Response = DynamicMessage;
        type ResponseStream = OrderEventStream;
        type Future = Pin<
            Box<dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>> + Send>,
        >;

        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            Box::pin(async move {
                let order_id = req
                    .into_inner()
                    .get_field_by_name("order_id")
                    .and_then(|v| v.as_str().map(str::to_string))
                    .unwrap_or_default();

                let events = ["CREATED", "PAID", "SHIPPED"]
                    .into_iter()
                    .enumerate()
                    .map(move |(idx, ev)| {
                        let mut msg = DynamicMessage::new(output_desc.clone());
                        msg.set_field_by_name("order_id", ReflectValue::String(order_id.clone()));
                        msg.set_field_by_name("event_type", ReflectValue::String(ev.to_string()));
                        msg.set_field_by_name("sequence", ReflectValue::I32((idx + 1) as i32));
                        Ok(msg)
                    })
                    .collect::<Vec<_>>();

                let stream: OrderEventStream = Box::pin(tokio_stream::iter(events));
                Ok(tonic::Response::new(stream))
            })
        }
    }

    #[derive(Clone)]
    struct DynamicStreamService {
        check_method: MethodDescriptor,
        stream_method: MethodDescriptor,
        detail_desc: prost_reflect::MessageDescriptor,
        wire_log: WireLog,
    }

    impl tonic::server::NamedService for DynamicStreamService {
        const NAME: &'static str = "evento.test.v2.StreamService";
    }

    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for DynamicStreamService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let path = req.uri().path().to_string();
            if path.ends_with("/StreamOrderEvents") {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.stream_method.clone()));
                let handler = StreamEventsHandler {
                    output_desc: self.stream_method.output(),
                };
                Box::pin(async move { Ok(grpc.server_streaming(handler, req).await) })
            } else {
                let mut grpc = tonic::server::Grpc::new(DynCodec(self.check_method.clone()));
                let handler = UnaryOrderHandler {
                    output_desc: self.check_method.output(),
                    detail_desc: self.detail_desc.clone(),
                    wire_log: self.wire_log.clone(),
                };
                Box::pin(async move { Ok(grpc.unary(handler, req).await) })
            }
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);

    let svc = DynamicStreamService {
        check_method,
        stream_method,
        detail_desc,
        wire_log: wire_log.clone(),
    };
    let server_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let (store, _tmp) = make_temp_store();
    let proto_str = proto_path.to_str().unwrap();
    let desc_str = desc_path.to_str().unwrap();

    // Sub-case A: config.grpc defaults (endpoint + descriptor_set + metadata merge) & DescriptorPool cache reuse across a loop
    let yaml_defaults_loop = format!(
        r#"
test: real_grpc.config_defaults_and_cache
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    descriptor_set: "{desc_str}"
    metadata:
      x-global-client: "evento-suite"
      authorization: "Bearer default-secret"
scenario:
  - name: seed_orders
    protocol: script
    script: |
      context.order_ids = ["A1", "B2", "C3"];

  - name: check_order_loop
    loop:
      over: current_order
      from: "${{$context.order_ids}}"
    do:
      - name: call_check
        protocol: grpc
        service: evento.test.v2.StreamService/CheckOrder
        metadata:
          authorization: "Bearer step-secret"
        message:
          orderId: "${{$current_order}}"
        validate:
          - response.status == 0
          - json.status == "READY"
"#
    );

    let (_id_a1, state_a1, results_a1) = execute_yaml(&yaml_defaults_loop, store.clone()).await;
    assert_eq!(state_a1, RunState::Completed);
    assert!(results_a1.iter().all(|r| r.status == StepStatus::Success));
    let cache_after_first = evento::engine::grpc::descriptor_cache_len();
    assert!(cache_after_first >= 1);

    // Delete descriptor file on disk; second run (and Sub-case C) must succeed solely from DESCRIPTOR_CACHE.
    std::fs::remove_file(&desc_path).unwrap();

    let (_id_a2, state_a2, _) = execute_yaml(&yaml_defaults_loop, store.clone()).await;
    assert_eq!(state_a2, RunState::Completed);

    {
        let log = wire_log.lock().await;
        assert_eq!(log.len(), 6);
        assert_eq!(log[0].0, "A1");
        assert_eq!(
            log[0].1.get("x-global-client").map(String::as_str),
            Some("evento-suite")
        );
        assert_eq!(
            log[0].1.get("authorization").map(String::as_str),
            Some("Bearer step-secret")
        );
    }

    // Check redaction in request trace of step-level metadata override
    let call_check_trace = results_a1
        .iter()
        .find(|r| r.step_name == "call_check")
        .unwrap();
    assert_eq!(
        call_check_trace
            .request
            .as_ref()
            .unwrap()
            .headers
            .get("authorization")
            .map(String::as_str),
        Some("[REDACTED]")
    );

    // Sub-case B: Server-streaming (`grpc.server_streaming`), `grpc.server_streaming` on unary mismatch, & unsupported client-streaming
    let yaml_stream = format!(
        r#"
test: real_grpc.server_streaming
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
scenario:
  - name: stream_events
    protocol: grpc.server_streaming
    service: evento.test.v2.StreamService/StreamOrderEvents
    message:
      orderId: "ORD-STREAM-77"
    extract:
      eventCount: json.count
      thirdEvent: json.messages[2].eventType
    validate:
      - response.status == 0
      - json.count == 3
      - json.messages[0].eventType == "CREATED"
      - json.messages[1].sequence == 2
      - json.messages[2].eventType == "SHIPPED"
"#
    );
    let (_id_b, state_b, results_b) = execute_yaml(&yaml_stream, store.clone()).await;
    assert_eq!(state_b, RunState::Completed);
    assert_eq!(results_b[0].status, StepStatus::Success);
    assert_eq!(
        results_b[0]
            .context_after
            .get("eventCount")
            .map(String::as_str),
        Some("3")
    );
    assert_eq!(
        results_b[0]
            .context_after
            .get("thirdEvent")
            .map(String::as_str),
        Some("SHIPPED")
    );

    // Sub-case B2: Client-streaming RPC must fail loudly
    let yaml_client_stream = format!(
        r#"
test: real_grpc.client_stream_unsupported
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    proto: "{proto_str}"
scenario:
  - name: upload_events
    protocol: grpc
    service: evento.test.v2.StreamService/UploadEvents
    message:
      orderId: "ORD-1"
"#
    );
    let (_id_cs, state_cs, results_cs) = execute_yaml(&yaml_client_stream, store.clone()).await;
    assert!(matches!(state_cs, RunState::Failed(_)));
    match &results_cs[0].status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("Client-streaming and bidirectional gRPC RPCs are not yet supported"),
            "Unexpected error: {msg}"
        ),
        other => panic!("Expected explicit client-streaming error, got {other:?}"),
    }

    // Sub-case C: Rich error details (`grpc-status-details-bin`) decoded into `json.details`
    let yaml_details = format!(
        r#"
test: real_grpc.status_details_bin
config:
  mock_strategy: disabled
  virtual_users: 1
  grpc:
    endpoint: "http://127.0.0.1:{port}"
    descriptor_set: "{desc_str}"
scenario:
  - name: check_detail_err
    protocol: grpc
    service: evento.test.v2.StreamService/CheckOrder
    message:
      orderId: "detail-err"
    expected_status: 9
    extract:
      errCode: json.details[0].errorCode
    validate:
      - response.status == 9
      - json.grpc_status == "FailedPrecondition"
      - json.details[0].errorCode == "INSUFFICIENT_STOCK"
      - json.details[0].retryable == true
      - json.details[0]["@type"] == "type.googleapis.com/evento.test.v2.OrderErrorDetail"
"#
    );
    let (_id_c, state_c, results_c) = execute_yaml(&yaml_details, store.clone()).await;
    assert_eq!(state_c, RunState::Completed);
    assert_eq!(results_c[0].status, StepStatus::Success);
    assert_eq!(
        results_c[0]
            .context_after
            .get("errCode")
            .map(String::as_str),
        Some("INSUFFICIENT_STOCK")
    );

    // Sub-case D: Invalid TLS / partial mTLS configuration must fail loudly
    let yaml_bad_ca = format!(
        r#"
test: real_grpc.bad_ca
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: missing_ca
    protocol: grpc
    endpoint: "https://127.0.0.1:{port}"
    service: evento.test.v2.StreamService/CheckOrder
    descriptor_set: "{desc_str}"
    tls:
      ca_cert: "/nonexistent/path/ca.pem"
    message:
      orderId: "1"
"#
    );
    let (_id_d1, state_d1, results_d1) = execute_yaml(&yaml_bad_ca, store.clone()).await;
    assert!(matches!(state_d1, RunState::Failed(_)));
    match &results_d1[0].status {
        StepStatus::Failed(msg) => {
            assert!(msg.contains("Failed to read gRPC tls.ca_cert"), "{msg}")
        }
        other => panic!("Expected tls.ca_cert read failure, got {other:?}"),
    }

    let yaml_partial_mtls = format!(
        r#"
test: real_grpc.partial_mtls
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: half_mtls
    protocol: grpc
    endpoint: "https://127.0.0.1:{port}"
    service: evento.test.v2.StreamService/CheckOrder
    descriptor_set: "{desc_str}"
    tls:
      client_cert: "{proto_str}"
    message:
      orderId: "1"
"#
    );
    let (_id_d2, state_d2, results_d2) = execute_yaml(&yaml_partial_mtls, store).await;
    assert!(matches!(state_d2, RunState::Failed(_)));
    match &results_d2[0].status {
        StepStatus::Failed(msg) => assert!(
            msg.contains("gRPC mTLS requires both tls.client_cert and tls.client_key"),
            "{msg}"
        ),
        other => panic!("Expected partial mTLS failure, got {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test]
#[allow(clippy::result_large_err)]
async fn test_real_opentelemetry_traceparent_propagation_http_and_grpc() {
    use prost::Message;
    use prost_reflect::{DescriptorPool, DynamicMessage, MethodDescriptor, Value as ReflectValue};
    use std::collections::HashMap;
    use std::convert::Infallible;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tonic::Status;
    use tonic::codec::{Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};

    evento::telemetry::init_test_telemetry();

    // 1. Start minimal HTTP/1.1 server capturing incoming headers
    let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_port = http_listener.local_addr().unwrap().port();
    let http_headers_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));
    let http_log_clone = http_headers_log.clone();
    let http_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = http_listener.accept().await else {
                break;
            };
            let log = http_log_clone.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                if let Ok(n) = sock.read(&mut buf).await
                    && n > 0
                {
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let mut hdrs = HashMap::new();
                    for line in req_str.lines().skip(1) {
                        if line.trim().is_empty() {
                            break;
                        }
                        if let Some((k, v)) = line.split_once(':') {
                            hdrs.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
                        }
                    }
                    log.lock().await.push(hdrs);
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });
        }
    });

    // 2. Start minimal Tonic gRPC server capturing incoming metadata
    let proto_dir = tempfile::tempdir().unwrap();
    let proto_path = proto_dir.path().join("trace_echo.proto");
    std::fs::write(
        &proto_path,
        r#"
syntax = "proto3";
package evento.trace.v1;

service TraceEcho {
  rpc Ping (PingReq) returns (PingResp);
}

message PingReq { string msg = 1; }
message PingResp { string reply = 1; }
"#,
    )
    .unwrap();
    let fds = protox::compile([&proto_path], [proto_dir.path()]).unwrap();
    let fds_bytes = fds.encode_to_vec();
    let pool = DescriptorPool::decode(fds_bytes.as_slice()).unwrap();
    let method_desc = pool
        .get_service_by_name("evento.trace.v1.TraceEcho")
        .unwrap()
        .methods()
        .find(|m| m.name() == "Ping")
        .unwrap();

    #[derive(Clone)]
    struct TraceCodec(MethodDescriptor);
    impl Codec for TraceCodec {
        type Encode = DynamicMessage;
        type Decode = DynamicMessage;
        type Encoder = TraceEnc;
        type Decoder = TraceDec;
        fn encoder(&mut self) -> Self::Encoder {
            TraceEnc
        }
        fn decoder(&mut self) -> Self::Decoder {
            TraceDec(self.0.input())
        }
    }
    #[derive(Default)]
    struct TraceEnc;
    impl Encoder for TraceEnc {
        type Item = DynamicMessage;
        type Error = Status;
        fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
            item.encode(dst)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }
    struct TraceDec(prost_reflect::MessageDescriptor);
    impl Decoder for TraceDec {
        type Item = DynamicMessage;
        type Error = Status;
        fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
            DynamicMessage::decode(self.0.clone(), src)
                .map(Some)
                .map_err(|e| Status::internal(e.to_string()))
        }
    }

    let grpc_meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>> =
        Arc::new(tokio::sync::Mutex::new(Vec::new()));

    #[derive(Clone)]
    struct PingHandler {
        output_desc: prost_reflect::MessageDescriptor,
        meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    }
    impl tonic::server::UnaryService<DynamicMessage> for PingHandler {
        type Response = DynamicMessage;
        type Future =
            Pin<Box<dyn Future<Output = Result<tonic::Response<Self::Response>, Status>> + Send>>;
        fn call(&mut self, req: tonic::Request<DynamicMessage>) -> Self::Future {
            let output_desc = self.output_desc.clone();
            let meta_log = self.meta_log.clone();
            Box::pin(async move {
                let mut hdrs = HashMap::new();
                for kv in req.metadata().iter() {
                    if let tonic::metadata::KeyAndValueRef::Ascii(k, v) = kv
                        && let Ok(val) = v.to_str()
                    {
                        hdrs.insert(k.as_str().to_string(), val.to_string());
                    }
                }
                meta_log.lock().await.push(hdrs);
                let mut reply = DynamicMessage::new(output_desc);
                reply.set_field_by_name("reply", ReflectValue::String("pong".to_string()));
                Ok(tonic::Response::new(reply))
            })
        }
    }

    #[derive(Clone)]
    struct TraceEchoService {
        method_desc: MethodDescriptor,
        meta_log: Arc<tokio::sync::Mutex<Vec<HashMap<String, String>>>>,
    }
    impl tonic::server::NamedService for TraceEchoService {
        const NAME: &'static str = "evento.trace.v1.TraceEcho";
    }
    impl tonic::codegen::Service<tonic::codegen::http::Request<tonic::body::BoxBody>>
        for TraceEchoService
    {
        type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
        type Error = Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;
        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(
            &mut self,
            req: tonic::codegen::http::Request<tonic::body::BoxBody>,
        ) -> Self::Future {
            let mut grpc = tonic::server::Grpc::new(TraceCodec(self.method_desc.clone()));
            let handler = PingHandler {
                output_desc: self.method_desc.output(),
                meta_log: self.meta_log.clone(),
            };
            Box::pin(async move { Ok(grpc.unary(handler, req).await) })
        }
    }

    let grpc_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_port = grpc_listener.local_addr().unwrap().port();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener);
    let svc = TraceEchoService {
        method_desc,
        meta_log: grpc_meta_log.clone(),
    };
    let grpc_handle = tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await;
    });

    let proto_str = proto_path.to_str().unwrap();
    let explicit_tp = "00-11111111111111111111111111111111-2222222222222222-01";
    let yaml = format!(
        r#"
test: real_otel.traceparent_propagation
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: http_auto_trace
    protocol: http
    endpoint: "http://127.0.0.1:{http_port}/auto"
    method: GET
    validate:
      - response.status == 200
  - name: http_explicit_trace
    protocol: http
    endpoint: "http://127.0.0.1:{http_port}/explicit"
    method: GET
    headers:
      traceparent: "{explicit_tp}"
    validate:
      - response.status == 200
  - name: grpc_auto_trace
    protocol: grpc
    endpoint: "http://127.0.0.1:{grpc_port}"
    service: evento.trace.v1.TraceEcho/Ping
    proto: "{proto_str}"
    message:
      msg: "hello"
    validate:
      - response.status == 0
      - json.reply == "pong"
"#
    );

    let (store, _tmp) = make_temp_store();
    let (_run_id, state, results) = execute_yaml(&yaml, store).await;
    assert_eq!(state, RunState::Completed);
    assert_eq!(results.len(), 3);
    assert!(results.iter().all(|r| r.status == StepStatus::Success));

    let http_hdrs = http_headers_log.lock().await;
    assert_eq!(http_hdrs.len(), 2);
    let auto_http_tp = http_hdrs[0]
        .get("traceparent")
        .expect("HTTP step must inject W3C traceparent by default");
    let http_parts: Vec<&str> = auto_http_tp.split('-').collect();
    assert_eq!(http_parts.len(), 4);
    assert_eq!(http_parts[0], "00");
    assert_eq!(http_parts[1].len(), 32);

    assert_eq!(
        http_hdrs[1].get("traceparent").map(String::as_str),
        Some(explicit_tp),
        "Explicit user traceparent header must not be overwritten"
    );

    let grpc_hdrs = grpc_meta_log.lock().await;
    assert_eq!(grpc_hdrs.len(), 1);
    let auto_grpc_tp = grpc_hdrs[0]
        .get("traceparent")
        .expect("gRPC step must inject W3C traceparent by default");
    let grpc_parts: Vec<&str> = auto_grpc_tp.split('-').collect();
    assert_eq!(grpc_parts.len(), 4);
    assert_eq!(
        grpc_parts[1], http_parts[1],
        "HTTP and gRPC steps in the same RunManager run must share the same OTel trace_id"
    );
    assert_ne!(
        grpc_parts[2], http_parts[2],
        "Distinct protocol spans must have distinct span_ids"
    );

    http_handle.abort();
    grpc_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_ldap_search_authenticate_noop_and_error_codes() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn ber_len(len: usize) -> Vec<u8> {
        if len < 128 {
            vec![len as u8]
        } else if len < 256 {
            vec![0x81, len as u8]
        } else {
            vec![0x82, (len >> 8) as u8, (len & 0xff) as u8]
        }
    }

    fn ber_tlv(tag: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 3 + payload.len());
        out.push(tag);
        out.extend_from_slice(&ber_len(payload.len()));
        out.extend_from_slice(payload);
        out
    }

    fn ber_octet(s: &str) -> Vec<u8> {
        ber_tlv(0x04, s.as_bytes())
    }

    fn ber_enum(val: u8) -> Vec<u8> {
        ber_tlv(0x0A, &[val])
    }

    fn parse_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
        if input.len() < 2 {
            return None;
        }
        let tag = input[0];
        let (len, hdr_len) = if input[1] & 0x80 == 0 {
            (input[1] as usize, 2)
        } else {
            let num_octets = (input[1] & 0x7f) as usize;
            if input.len() < 2 + num_octets {
                return None;
            }
            let mut l = 0usize;
            for &b in &input[2..2 + num_octets] {
                l = (l << 8) | (b as usize);
            }
            (l, 2 + num_octets)
        };
        if input.len() < hdr_len + len {
            return None;
        }
        Some((tag, &input[hdr_len..hdr_len + len], &input[hdr_len + len..]))
    }

    fn wrap_ldap_msg(msg_id_bytes: &[u8], op_tag: u8, op_payload: &[u8]) -> Vec<u8> {
        let mut inner = Vec::new();
        inner.extend_from_slice(&ber_tlv(0x02, msg_id_bytes));
        inner.extend_from_slice(&ber_tlv(op_tag, op_payload));
        ber_tlv(0x30, &inner)
    }

    fn ldap_result_payload(rc: u8, msg: &str) -> Vec<u8> {
        let mut p = Vec::new();
        p.extend_from_slice(&ber_enum(rc));
        p.extend_from_slice(&ber_octet(""));
        p.extend_from_slice(&ber_octet(msg));
        p
    }

    fn search_entry_payload(dn: &str, attrs: &[(&str, &[&str])]) -> Vec<u8> {
        let mut attr_seq = Vec::new();
        for (name, vals) in attrs {
            let mut val_set = Vec::new();
            for v in *vals {
                val_set.extend_from_slice(&ber_octet(v));
            }
            let mut partial = Vec::new();
            partial.extend_from_slice(&ber_octet(name));
            partial.extend_from_slice(&ber_tlv(0x31, &val_set));
            attr_seq.extend_from_slice(&ber_tlv(0x30, &partial));
        }
        let mut p = Vec::new();
        p.extend_from_slice(&ber_octet(dn));
        p.extend_from_slice(&ber_tlv(0x30, &attr_seq));
        p
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let server_handle = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    while let Some((outer_tag, msg_body, rest)) = parse_tlv(&buf) {
                        let consumed = buf.len() - rest.len();
                        if outer_tag != 0x30 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((id_tag, id_bytes, after_id)) = parse_tlv(msg_body) else {
                            buf.drain(..consumed);
                            continue;
                        };
                        let id_copy = id_bytes.to_vec();
                        if id_tag != 0x02 {
                            buf.drain(..consumed);
                            continue;
                        }
                        let Some((op_tag, op_body, _)) = parse_tlv(after_id) else {
                            buf.drain(..consumed);
                            continue;
                        };

                        match op_tag {
                            // BindRequest
                            0x60 => {
                                let (_, _ver, after_ver) = parse_tlv(op_body).unwrap();
                                let (_, dn_bytes, after_dn) = parse_tlv(after_ver).unwrap();
                                let (_, pw_bytes, _) = parse_tlv(after_dn).unwrap();
                                let dn = String::from_utf8_lossy(dn_bytes);
                                let pw = String::from_utf8_lossy(pw_bytes);
                                let (rc, msg) = if (dn == "cn=admin,dc=example,dc=com"
                                    && pw == "admin-pass")
                                    || (dn == "uid=jdoe,ou=users,dc=example,dc=com"
                                        && pw == "jdoe-secret")
                                {
                                    (0u8, "")
                                } else {
                                    (49u8, "Invalid credentials")
                                };
                                let resp =
                                    wrap_ldap_msg(&id_copy, 0x61, &ldap_result_payload(rc, msg));
                                if sock.write_all(&resp).await.is_err() {
                                    return;
                                }
                            }
                            // SearchRequest
                            0x63 => {
                                let (_, base_bytes, _) = parse_tlv(op_body).unwrap();
                                let base_dn = String::from_utf8_lossy(base_bytes);
                                if base_dn == "ou=missing,dc=example,dc=com" {
                                    let done = wrap_ldap_msg(
                                        &id_copy,
                                        0x65,
                                        &ldap_result_payload(32, "No such object"),
                                    );
                                    let _ = sock.write_all(&done).await;
                                } else if op_body.windows(4).any(|w| w == b"jdoe") {
                                    let entry = wrap_ldap_msg(
                                        &id_copy,
                                        0x64,
                                        &search_entry_payload(
                                            "uid=jdoe,ou=users,dc=example,dc=com",
                                            &[
                                                ("uid", &["jdoe"]),
                                                ("cn", &["Jane Doe"]),
                                                ("mail", &["jane@example.com"]),
                                                (
                                                    "memberOf",
                                                    &[
                                                        "cn=devs,dc=example,dc=com",
                                                        "cn=admins,dc=example,dc=com",
                                                    ],
                                                ),
                                            ],
                                        ),
                                    );
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&entry).await;
                                    let _ = sock.write_all(&done).await;
                                } else {
                                    let done =
                                        wrap_ldap_msg(&id_copy, 0x65, &ldap_result_payload(0, ""));
                                    let _ = sock.write_all(&done).await;
                                }
                            }
                            // UnbindRequest
                            0x42 => return,
                            _ => {}
                        }
                        buf.drain(..consumed);
                    }
                    match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buf.extend_from_slice(&tmp[..n]),
                    }
                }
            });
        }
    });

    let (store, _tmp) = make_temp_store();

    // 1. Pooled search (single + multi-valued attributes), 0-match search, direct auth,
    //    filter-based search-then-bind auth, wrong-password with expected_status: 49,
    //    NoSuchObject (32) with expected_status: 32, post-failure pool health, trace redaction, & noop
    let yaml_happy_and_expected = format!(
        r#"
test: real_ldap.search_auth_and_noop
config:
  mock_strategy: disabled
  virtual_users: 1
  ldap:
    endpoint: "ldap://127.0.0.1:{port}"
    bind_dn: "cn=admin,dc=example,dc=com"
    bind_password: "admin-pass"
    base_dn: "dc=example,dc=com"
    pool_size: 4
    timeout: "5s"
scenario:
  - name: search_existing_user
    protocol: ldap
    ldap:
      operation: search
      scope: subtree
      filter: "(uid=jdoe)"
      attributes: ["uid", "cn", "mail", "memberOf"]
    extract:
      foundDn: json.entries[0].dn
      userMail: json.entries[0].mail
    validate:
      - response.status == 0
      - json.count == 1
      - json.entries[0].cn == "Jane Doe"
      - json.entries[0].mail == "jane@example.com"
      - json.entries[0].memberOf[1] == "cn=admins,dc=example,dc=com"

  - name: search_empty_result
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=nobody)"
    validate:
      - response.status == 0
      - json.count == 0

  - name: search_missing_base_expected_32
    protocol: ldap
    ldap:
      operation: search
      base_dn: "ou=missing,dc=example,dc=com"
      filter: "(uid=jdoe)"
    expected_status: 32
    validate:
      - response.status == 32
      - json.result_code == 32

  - name: auth_direct_dn_valid
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${{$context.foundDn}}"
      password: "jdoe-secret"
    validate:
      - response.status == 0
      - json.authenticated == true

  - name: auth_filter_lookup_valid
    protocol: ldap
    ldap:
      operation: authenticate
      filter: "(uid=jdoe)"
      password: "jdoe-secret"
    validate:
      - response.status == 0
      - json.authenticated == true
      - json.user_dn == "uid=jdoe,ou=users,dc=example,dc=com"

  - name: auth_wrong_password_expected_49
    protocol: ldap
    ldap:
      operation: authenticate
      user_dn: "${{$context.foundDn}}"
      password: "wrong-password"
    expected_status: 49
    validate:
      - response.status == 49
      - json.authenticated == false
      - json.result_code == 49

  - name: search_after_failed_user_auth_uses_healthy_pool
    protocol: ldap
    ldap:
      operation: search
      filter: "(uid=jdoe)"
    validate:
      - response.status == 0
      - json.count == 1

  - name: local_noop_step
    protocol: ldap
    endpoint: "ldap://noop"
    ldap:
      operation: search
      filter: "(uid=offline)"
    validate:
      - response.status == 0
      - json.noop == true
      - json.count == 0
"#
    );

    let (_id1, state1, results1) = execute_yaml(&yaml_happy_and_expected, store.clone()).await;
    assert_eq!(state1, RunState::Completed, "results: {results1:?}");
    assert_eq!(results1.len(), 8);
    assert!(results1.iter().all(|r| r.status == StepStatus::Success));
    assert!(evento::engine::ldap::ldap_pool_count() >= 1);

    // Verify secret redaction in StepRequestTrace for password and bind_password
    let auth_trace = results1
        .iter()
        .find(|r| r.step_name == "auth_direct_dn_valid")
        .unwrap()
        .request
        .as_ref()
        .unwrap()
        .body
        .as_ref()
        .unwrap();
    assert_eq!(
        auth_trace.get("password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );
    assert_eq!(
        auth_trace.get("bind_password").and_then(|v| v.as_str()),
        Some("[REDACTED]")
    );

    // 2. Verify non-zero LDAP errors fail by default when expected_status is omitted
    let yaml_unhandled_49 = format!(
        r#"
test: real_ldap.unhandled_invalid_credentials
config:
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: auth_fail_default
    protocol: ldap
    endpoint: "ldap://127.0.0.1:{port}"
    ldap:
      operation: authenticate
      user_dn: "uid=jdoe,ou=users,dc=example,dc=com"
      password: "bad"
"#
    );
    let (_id2, state2, results2) = execute_yaml(&yaml_unhandled_49, store).await;
    assert!(matches!(state2, RunState::Failed(_)));
    match &results2[0].status {
        StepStatus::Failed(msg) => assert!(msg.contains("LDAP Error 49"), "{msg}"),
        other => panic!("Expected LDAP Error 49, got {other:?}"),
    }

    server_handle.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_real_tls_crypto_provider_installed_without_panic() {
    use tokio::net::TcpListener;

    // Bind a TCP socket that immediately drops incoming TLS ClientHello
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let drop_handle = tokio::spawn(async move {
        while let Ok((sock, _)) = listener.accept().await {
            drop(sock);
        }
    });

    let (store, _tmp) = make_temp_store();
    let yaml_ldaps = format!(
        r#"
test: real_tls.ldaps_crypto_provider
config:
  mock_strategy: disabled
  virtual_users: 1
  step_timeout: 3s
scenario:
  - name: connect_ldaps
    protocol: ldaps
    endpoint: "ldaps://127.0.0.1:{port}"
    ldap:
      operation: search
      base_dn: "dc=example,dc=com"
      filter: "(uid=jdoe)"
      no_tls_verify: true
"#
    );

    // Must return a clean TLS/connection failure (StepStatus::Failed), NEVER panic on CryptoProvider::get_default()
    let (_id, state, results) = execute_yaml(&yaml_ldaps, store).await;
    assert!(matches!(state, RunState::Failed(_)));
    assert_eq!(results.len(), 1);
    match &results[0].status {
        StepStatus::Failed(msg) => assert!(
            !msg.contains("CryptoProvider"),
            "Unexpected rustls CryptoProvider failure: {msg}"
        ),
        other => panic!("Expected clean TLS handshake failure, got {other:?}"),
    }
    assert!(rustls::crypto::CryptoProvider::get_default().is_some());

    drop_handle.abort();
}
