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
    ] {
        let sel = Selector::parse(selector_str).unwrap();
        assert!(
            document.select(&sel).next().is_some(),
            "Missing DOM selector {}",
            selector_str
        );
    }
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
    method: GET
    mock:
      response:
        status: 200
        body:
          ok: true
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
    assert_eq!(results.as_array().unwrap().len(), 1);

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
