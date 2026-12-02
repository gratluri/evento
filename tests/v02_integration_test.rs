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
