use actix_web::{App, http::StatusCode, test, web};
use evento::admin::server::{
    AppState, RunLimiter, SystemMetricSnapshot, SystemStatus, configure_admin_routes,
};
use evento::engine::config::StorageConfig;
use evento::engine::storage::sled_store::SledStore;
use scraper::{Html, Selector};
use serde_json::Value;
use std::collections::VecDeque;
use std::sync::Arc;
use tempfile::{TempDir, tempdir};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};

fn create_mock_state(
    max_concurrent_runs: usize,
    max_active_vus: u32,
) -> (web::Data<AppState>, TempDir) {
    let temp = tempdir().unwrap();
    let config = StorageConfig {
        data_dir: temp.path().to_path_buf(),
        ..Default::default()
    };
    let sled_store = Arc::new(SledStore::new(&config).unwrap());

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            evento_core: "Active".to_string(),
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (Sled-only)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 42,
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        sled: sled_store,
        postgres: Arc::new(RwLock::new(None)),
        limiter: Arc::new(RunLimiter::new(max_concurrent_runs, max_active_vus)),
    });
    (state, temp)
}

#[actix_web::test]
async fn test_admin_ui_html_components() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let req = test::TestRequest::get().uri("/").to_request();
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());

    let body = test::read_body(resp).await;
    let html_str = String::from_utf8(body.to_vec()).expect("Response is not valid UTF-8");
    let document = Html::parse_document(&html_str);

    for selector_str in [
        "#card-evento",
        "#card-sled",
        "#card-postgres",
        "#runs",
        "#run-inspector",
        "#run-duration-card",
        "#run-throughput-card",
        "#run-resources-card",
        "#initial-inputs-panel",
    ] {
        let sel = Selector::parse(selector_str).unwrap();
        assert!(
            document.select(&sel).next().is_some(),
            "Missing DOM selector {}",
            selector_str
        );
    }
    assert!(
        html_str.contains("Context Changes"),
        "Missing Context Changes view in Admin UI"
    );
    assert!(
        html_str.contains("Throughput") && html_str.contains("Resource Usage"),
        "Missing P0 telemetry panels in Admin UI"
    );
}

#[actix_web::test]
async fn test_admin_api_status() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let req = test::TestRequest::get().uri("/api/status").to_request();
    let resp = test::call_service(&app, req).await;
    assert!(resp.status().is_success());

    let body = test::read_body(resp).await;
    let json: Value = serde_json::from_slice(&body).expect("Response is not valid JSON");

    assert!(json.get("evento_core").is_some());
    assert!(json.get("sled_store").is_some());
    assert!(json.get("postgres_store").is_some());
    assert!(json.get("mcp_server").is_some());
}

#[actix_web::test]
async fn test_admin_api_run_lifecycle_and_cancel() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.lifecycle_check
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: step_ok
    protocol: https
    endpoint: /api/ping
    method: POST
    headers:
      X-Trace-Id: "trace-ui-1"
    body:
      hello: "world"
    mock:
      response:
        status: 200
        headers:
          X-Response-Id: "resp-ui-1"
        body:
          ok: true
    extract:
      pingOk: json.ok
    validate:
      - response.status == 200
      - json.ok == true
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    // Poll until completed
    for _ in 0..40 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let get_json: Value = test::read_body_json(get_resp).await;
        if get_json["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    let summary_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let summary_resp = test::call_service(&app, summary_req).await;
    assert!(summary_resp.status().is_success());
    let summary: Value = test::read_body_json(summary_resp).await;
    assert_eq!(summary["total_steps"], 1);
    assert_eq!(summary["passed_steps"], 1);
    assert_eq!(summary["failed_steps"], 0);

    let results_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", run_id))
        .to_request();
    let results_resp = test::call_service(&app, results_req).await;
    assert!(results_resp.status().is_success());
    let results: Value = test::read_body_json(results_resp).await;
    let results_arr = results.as_array().unwrap();
    assert_eq!(results_arr.len(), 1);
    let step_res = &results_arr[0];
    assert_eq!(step_res["request"]["method"], "POST");
    assert_eq!(step_res["request"]["headers"]["X-Trace-Id"], "trace-ui-1");
    assert_eq!(step_res["request"]["body"]["hello"], "world");
    assert_eq!(step_res["response"]["status_code"], 200);
    assert_eq!(
        step_res["response"]["headers"]["X-Response-Id"],
        "resp-ui-1"
    );
    assert_eq!(step_res["response"]["body"]["ok"], true);
    assert_eq!(step_res["context_diff"]["pingOk"]["change"], "added");
    assert_eq!(step_res["context_diff"]["pingOk"]["value"], "true");
    assert_eq!(step_res["validations"].as_array().unwrap().len(), 2);

    let cancel_req = test::TestRequest::delete()
        .uri(&format!("/api/v1/tests/runs/{}", run_id))
        .to_request();
    let cancel_resp = test::call_service(&app, cancel_req).await;
    assert!(cancel_resp.status().is_success());
    let cancel_json: Value = test::read_body_json(cancel_resp).await;
    assert_eq!(cancel_json["status"], "Cancelled");
}

#[actix_web::test]
async fn test_admin_api_returns_429_when_limiter_saturated() {
    let (state, _temp) = create_mock_state(1, 2);
    // Hold the sole permit via limiter directly so the next POST hits 429 deterministically
    let _held = state.limiter.try_acquire(1).unwrap();
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.overloaded
config:
  virtual_users: 1
scenario:
  - name: s1
    protocol: https
    endpoint: /
    mock:
      response:
        status: 200
"#;
    let req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[actix_web::test]
async fn test_admin_api_operational_telemetry_and_vu_stats() {
    let (state, _temp) = create_mock_state(10, 500);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.p0_operational_telemetry
config:
  mock_strategy: required
  virtual_users: 2
scenario:
  - name: fast_pass
    protocol: https
    endpoint: /api/ok
    method: GET
    mock:
      response:
        status: 200
        body:
          ok: true
  - name: retry_recover
    protocol: https
    endpoint: /api/flaky
    method: GET
    retry:
      max_attempts: 2
      backoff: constant
      delay: 25ms
    mock:
      responses:
        - status: 503
          body:
            ok: false
        - status: 200
          body:
            ok: true
    validate:
      - response.status == 200
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" && body["completed_at"].is_string() {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(
        run_json["state"], "Completed",
        "Run did not complete: {run_json}"
    );
    assert!(run_json["started_at"].is_string());
    assert!(run_json["completed_at"].is_string());
    assert!(run_json["elapsed_ms"].as_u64().unwrap() >= 20);
    assert!(run_json["resources"]["samples"].as_u64().unwrap() >= 1);
    assert!(run_json["resources"]["peak_rss_mb"].as_f64().unwrap() > 0.0);

    let vu_stats = run_json["vu_stats"].as_array().unwrap();
    assert_eq!(vu_stats.len(), 2);
    for (idx, vu) in vu_stats.iter().enumerate() {
        assert_eq!(vu["vu_id"].as_u64().unwrap(), idx as u64);
        assert_eq!(vu["state"], "Completed");
        assert_eq!(vu["steps_passed"], 2);
        assert_eq!(vu["steps_failed"], 1);
        assert!(vu["elapsed_ms"].as_u64().unwrap() >= 20);
    }

    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let sum_resp = test::call_service(&app, sum_req).await;
    assert!(sum_resp.status().is_success());
    let summary: Value = test::read_body_json(sum_resp).await;
    assert_eq!(summary["total_steps"], 6);
    assert_eq!(summary["passed_steps"], 4);
    assert_eq!(summary["failed_steps"], 2);
    assert_eq!(summary["unrecovered_failures"], 0);
    assert!(summary["started_at"].is_string());
    assert!(summary["completed_at"].is_string());
    assert!(summary["elapsed_ms"].is_u64());
    assert!(summary["throughput_steps_per_sec"].as_f64().unwrap() > 0.0);
    assert!(summary["resources"]["samples"].as_u64().unwrap() >= 1);
    assert_eq!(summary["vu_stats"].as_array().unwrap().len(), 2);
}

#[actix_web::test]
async fn test_admin_api_rejects_unknown_yaml_keys_and_allows_x_extensions() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let typo_yaml = r#"
test: api.unknown_key_typo
config:
  virtual_user: 4
scenario:
  - name: s1
    protocol: https
    endpoint: /api/ok
    mock:
      response:
        status: 200
"#;
    let bad_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": typo_yaml }))
        .to_request();
    let bad_resp = test::call_service(&app, bad_req).await;
    assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
    let bad_body = String::from_utf8(test::read_body(bad_resp).await.to_vec()).unwrap();
    assert!(bad_body.contains("config.virtual_user"), "{bad_body}");
    assert!(bad_body.contains("virtual_users"), "{bad_body}");

    let ext_yaml = r#"
test: api.x_extension_ok
x-team: platform
config:
  x-tier: smoke
  virtual_users: 1
scenario:
  - name: s1
    x-jira: PLAT-42
    protocol: https
    endpoint: /api/ok
    headers:
      X-Custom-App-Header: "value"
    mock:
      response:
        status: 200
"#;
    let ok_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": ext_yaml }))
        .to_request();
    let ok_resp = test::call_service(&app, ok_req).await;
    assert_eq!(ok_resp.status(), StatusCode::ACCEPTED);
}

#[actix_web::test]
async fn test_admin_api_seeds_and_redacts_initial_vu_variables_from_csv_data_source() {
    let (state, temp_dir) = create_mock_state(10, 100);
    let csv_path = temp_dir.path().join("seed_users.csv");
    std::fs::write(
        &csv_path,
        "id,email,password\n00123,alice@example.com,super_secret_pw\n",
    )
    .unwrap();

    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = format!(
        r#"
test: api.initial_vu_vars_csv
config:
  mock_strategy: required
  virtual_users: 1
data_sources:
  - name: users
    source: csv
    path: "{}"
scenario:
  - name: call_with_seed
    protocol: https
    endpoint: /api/users
    method: POST
    body:
      userId: "${{$users.id}}"
      email: "${{$users.email}}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#,
        csv_path.display()
    );

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(run_json["state"], "Completed", "{run_json}");
    assert_eq!(run_json["plan"]["data_sources"][0]["name"], "users");

    let res_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", run_id))
        .to_request();
    let res_resp = test::call_service(&app, res_req).await;
    assert!(res_resp.status().is_success());
    let results_val: Value = test::read_body_json(res_resp).await;
    let results = results_val.as_array().unwrap();
    assert_eq!(results.len(), 1);
    let ctx_before = &results[0]["context_before"];
    assert_eq!(ctx_before["users.id"], "00123");
    assert_eq!(ctx_before["users.email"], "alice@example.com");
    assert_eq!(ctx_before["users.password"], "[REDACTED]");
    let nested_users: Value = serde_json::from_str(ctx_before["users"].as_str().unwrap()).unwrap();
    assert_eq!(nested_users["password"], "[REDACTED]");
    assert_eq!(nested_users["id"], "00123");
}

#[actix_web::test]
async fn test_admin_api_exposes_custom_metrics_and_business_rules_in_summary() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.business_rules_summary
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: charge_card
    protocol: https
    endpoint: /api/charge
    method: POST
    body:
      method: "card"
      amount: 120
    track_metric:
      name: approval_rate
      value: "json.parse(response.body).status == 'approved'"
      dimensions:
        payment_method: request.body.method
    mock:
      response:
        status: 200
        body:
          status: "approved"
    validate:
      - response.status == 200
validation:
  business_rules:
    - name: min_approval
      operator: ">="
      threshold: 0.90
      actual: "${$metrics.approval_rate}"
    - name: zero_error_rate
      actual: "metrics.error_rate == 0.0"
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut run_json = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", run_id))
            .to_request();
        let get_resp = test::call_service(&app, get_req).await;
        assert!(get_resp.status().is_success());
        let body: Value = test::read_body_json(get_resp).await;
        if body["state"] == "Completed" {
            run_json = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(run_json["state"], "Completed", "{run_json}");
    assert_eq!(run_json["business_rules"].as_array().unwrap().len(), 2);

    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", run_id))
        .to_request();
    let sum_resp = test::call_service(&app, sum_req).await;
    assert!(sum_resp.status().is_success());
    let summary: Value = test::read_body_json(sum_resp).await;

    let cm = &summary["custom_metrics"][0];
    assert_eq!(cm["name"], "approval_rate");
    assert_eq!(cm["count"], 1);
    assert_eq!(cm["avg"], 1.0);
    assert_eq!(
        cm["by_dimension"][0]["dimensions"]["payment_method"],
        "card"
    );

    let br = summary["business_rules"].as_array().unwrap();
    assert_eq!(br.len(), 2);
    assert_eq!(br[0]["name"], "min_approval");
    assert_eq!(br[0]["passed"], true);
    assert_eq!(br[1]["name"], "zero_error_rate");
    assert_eq!(br[1]["passed"], true);
}

#[actix_web::test]
async fn test_admin_api_strict_variables_override() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.strict_variables_override
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: call_with_typo
    protocol: https
    endpoint: /api/orders
    headers:
      Authorization: "Bearer ${MISSING_ADMIN_TOKEN}"
    mock:
      response:
        status: 200
        body:
          ok: true
"#;

    // Default (non-strict) allows unresolved placeholder passthrough and completes
    let permissive_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let permissive_resp = test::call_service(&app, permissive_req).await;
    assert_eq!(permissive_resp.status(), StatusCode::ACCEPTED);
    let permissive_json: Value = test::read_body_json(permissive_resp).await;
    let permissive_id = permissive_json["run_id"].as_str().unwrap().to_string();

    let mut permissive_state = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", permissive_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            permissive_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(permissive_state, "Completed");

    // Enabling strict_variables on POST /api/v1/tests/run fails the run cleanly
    let strict_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": yaml,
            "strict_variables": true
        }))
        .to_request();
    let strict_resp = test::call_service(&app, strict_req).await;
    assert_eq!(strict_resp.status(), StatusCode::ACCEPTED);
    let strict_json: Value = test::read_body_json(strict_resp).await;
    let strict_id = strict_json["run_id"].as_str().unwrap().to_string();

    let mut strict_state = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", strict_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"].is_object() {
            strict_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    let failed_msg = strict_state["Failed"].as_str().unwrap_or("");
    assert!(
        failed_msg.contains("Unresolved variable(s) in strict mode"),
        "{strict_state}"
    );
    assert!(failed_msg.contains("MISSING_ADMIN_TOKEN"), "{strict_state}");
}

#[actix_web::test]
async fn test_admin_api_rejects_invalid_compound_validate_expression() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let bad_yaml = r#"
test: api.invalid_validate_regex
config:
  mock_strategy: required
scenario:
  - name: s1
    protocol: https
    endpoint: /api/orders
    mock:
      response:
        status: 200
    validate:
      - '!(json.id =~ "[unclosed")'
"#;

    let req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": bad_yaml }))
        .to_request();
    let resp = test::call_service(&app, req).await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    let body = String::from_utf8(test::read_body(resp).await.to_vec()).unwrap();
    assert!(body.contains("Compilation failed"), "{body}");
}
