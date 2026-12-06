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
    let profile_store =
        Arc::new(evento::profiles::SledProfileStore::new(sled_store.clone()).unwrap());

    let state = web::Data::new(AppState {
        status: Arc::new(RwLock::new(SystemStatus {
            evento_core: "Active".to_string(),
            sled_store: "Green".to_string(),
            postgres_store: "Disabled (Sled-only)".to_string(),
            mcp_server: "Green (:8090)".to_string(),
            uptime_seconds: 42,
            version: env!("CARGO_PKG_VERSION").to_string(),
        })),
        metrics_history: Arc::new(RwLock::new(VecDeque::<SystemMetricSnapshot>::new())),
        sled: sled_store,
        profiles: profile_store,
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
    assert_eq!(resp.status(), StatusCode::OK);
    let content_type = resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        content_type.contains("text/html"),
        "Expected text/html, got {content_type}"
    );
    let cache_control = resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        cache_control.contains("no-cache"),
        "Expected no-cache on index.html, got {cache_control}"
    );

    let body = test::read_body(resp).await;
    let html_str = String::from_utf8(body.to_vec()).expect("Response is not valid UTF-8");
    let document = Html::parse_document(&html_str);

    // Air-gap invariant: zero external CDN scripts or stylesheets
    for forbidden_cdn in ["cdn.jsdelivr.net", "fonts.googleapis.com", "unpkg.com"] {
        assert!(
            !html_str.contains(forbidden_cdn),
            "Admin UI HTML must not reference external CDN {forbidden_cdn}"
        );
    }

    let title_sel = Selector::parse("title").unwrap();
    let title_text = document
        .select(&title_sel)
        .next()
        .map(|el| el.text().collect::<String>())
        .unwrap_or_default();
    assert_eq!(title_text.trim(), "Evento Admin Dashboard");

    let root_sel = Selector::parse("#root").unwrap();
    assert!(
        document.select(&root_sel).next().is_some(),
        "Missing #root mount element in Admin UI HTML"
    );

    let script_sel = Selector::parse("script[type='module'][src]").unwrap();
    let js_src = document
        .select(&script_sel)
        .filter_map(|el| el.value().attr("src"))
        .find(|src| src.starts_with("/assets/"))
        .expect("Missing local /assets/*.js module script")
        .to_string();

    let link_sel = Selector::parse("link[rel='stylesheet'][href]").unwrap();
    let css_href = document
        .select(&link_sel)
        .filter_map(|el| el.value().attr("href"))
        .find(|href| href.starts_with("/assets/"))
        .expect("Missing local /assets/*.css stylesheet")
        .to_string();

    // Verify bundled JS asset serves cleanly with immutable cache header
    let js_req = test::TestRequest::get().uri(&js_src).to_request();
    let js_resp = test::call_service(&app, js_req).await;
    assert_eq!(js_resp.status(), StatusCode::OK);
    let js_ct = js_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(js_ct.contains("javascript"), "Unexpected JS MIME: {js_ct}");
    let js_cc = js_resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        js_cc.contains("immutable"),
        "Expected immutable cache on hashed JS asset, got {js_cc}"
    );

    // Verify bundled CSS asset serves cleanly with immutable cache header
    let css_req = test::TestRequest::get().uri(&css_href).to_request();
    let css_resp = test::call_service(&app, css_req).await;
    assert_eq!(css_resp.status(), StatusCode::OK);
    let css_ct = css_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(css_ct.contains("text/css"), "Unexpected CSS MIME: {css_ct}");
    let css_cc = css_resp
        .headers()
        .get("cache-control")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        css_cc.contains("immutable"),
        "Expected immutable cache on hashed CSS asset, got {css_cc}"
    );

    // Client-side SPA routes resolve to index.html
    let spa_req = test::TestRequest::get().uri("/runs").to_request();
    let spa_resp = test::call_service(&app, spa_req).await;
    assert_eq!(spa_resp.status(), StatusCode::OK);
    let spa_ct = spa_resp
        .headers()
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(spa_ct.contains("text/html"));

    // Unknown API paths and missing static assets return 404 (never SPA HTML fallback)
    let bad_api_req = test::TestRequest::get()
        .uri("/api/v1/does-not-exist")
        .to_request();
    let bad_api_resp = test::call_service(&app, bad_api_req).await;
    assert_eq!(bad_api_resp.status(), StatusCode::NOT_FOUND);

    let missing_asset_req = test::TestRequest::get()
        .uri("/assets/nonexistent.js")
        .to_request();
    let missing_asset_resp = test::call_service(&app, missing_asset_req).await;
    assert_eq!(missing_asset_resp.status(), StatusCode::NOT_FOUND);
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
    assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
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

#[actix_web::test]
async fn test_admin_api_single_run_replay_with_overrides_lineage_and_redaction() {
    let (state, _temp) = create_mock_state(10, 100);
    let app =
        test::init_service(App::new().app_data(state).configure(configure_admin_routes)).await;

    let yaml = r#"
test: api.replay_flow
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: check_env
    protocol: https
    endpoint: /api/env
    method: POST
    headers:
      X-Env: "${$env_label}"
    body:
      env: "${$env_label}"
    mock:
      response:
        status: 200
        body:
          env: "${$request.body.env}"
    validate:
      - response.status == 200
      - json.env == "${$env_label}"
"#;

    let submit_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let submit_resp = test::call_service(&app, submit_req).await;
    assert_eq!(submit_resp.status(), StatusCode::ACCEPTED);
    let submit_json: Value = test::read_body_json(submit_resp).await;
    let orig_run_id = submit_json["run_id"].as_str().unwrap().to_string();

    let mut orig_run = Value::Null;
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", orig_run_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            orig_run = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(orig_run["state"], "Completed", "{orig_run}");
    assert_eq!(orig_run["replayable"], true);

    // Replay with config & variable overrides (including a sensitive key)
    let replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{}/replay", orig_run_id))
        .set_json(serde_json::json!({
            "config": {
                "virtual_users": 2,
                "mock_strategy": "required",
                "trace_mode": "full",
                "strict_variables": true
            },
            "variables": {
                "env_label": "replay-staging",
                "api_token": "super_secret_replay_token"
            }
        }))
        .to_request();
    let replay_resp = test::call_service(&app, replay_req).await;
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_json: Value = test::read_body_json(replay_resp).await;
    let replay_id = replay_json["run_id"].as_str().unwrap().to_string();
    assert_ne!(replay_id, orig_run_id);
    assert_eq!(replay_json["replayed_from_run_id"], orig_run_id);
    assert_eq!(replay_json["status"], "Submitted");

    let mut replayed_run = Value::Null;
    for _ in 0..80 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", replay_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            replayed_run = body;
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(replayed_run["state"], "Completed", "{replayed_run}");
    assert_eq!(replayed_run["replayable"], true);
    assert_eq!(replayed_run["replayed_from_run_id"], orig_run_id);
    assert_eq!(
        replayed_run["plan"]["metadata"]["replayed_from_run_id"],
        orig_run_id
    );
    assert_eq!(replayed_run["plan"]["config"]["virtual_users"], 2);
    assert_eq!(replayed_run["plan"]["config"]["strict_variables"], true);
    assert_eq!(
        replayed_run["plan"]["initial_variables"]["env_label"],
        "replay-staging"
    );
    assert_eq!(
        replayed_run["plan"]["initial_variables"]["api_token"],
        "[REDACTED]"
    );

    // Summary propagates lineage and executed steps across 2 VUs
    let sum_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/summary", replay_id))
        .to_request();
    let sum_json: Value = test::read_body_json(test::call_service(&app, sum_req).await).await;
    assert_eq!(sum_json["total_steps"], 2);
    assert_eq!(sum_json["passed_steps"], 2);
    assert_eq!(sum_json["replayed_from_run_id"], orig_run_id);

    // Step results confirm env_label applied on request and api_token redacted in context
    let res_req = test::TestRequest::get()
        .uri(&format!("/api/v1/tests/runs/{}/results", replay_id))
        .to_request();
    let results: Value = test::read_body_json(test::call_service(&app, res_req).await).await;
    let arr = results.as_array().unwrap();
    assert_eq!(arr.len(), 2);
    for step in arr {
        assert_eq!(step["request"]["headers"]["X-Env"], "replay-staging");
        assert_eq!(step["context_before"]["env_label"], "replay-staging");
        assert_eq!(step["context_before"]["api_token"], "[REDACTED]");
    }

    // Replayed runs are themselves replayable via the /api/runs/{id}/replay alias with empty body
    let gen2_req = test::TestRequest::post()
        .uri(&format!("/api/runs/{}/replay", replay_id))
        .to_request();
    let gen2_resp = test::call_service(&app, gen2_req).await;
    assert_eq!(gen2_resp.status(), StatusCode::ACCEPTED);
    let gen2_json: Value = test::read_body_json(gen2_resp).await;
    let gen2_id = gen2_json["run_id"].as_str().unwrap().to_string();
    assert_eq!(gen2_json["replayed_from_run_id"], replay_id);

    let mut gen2_state = Value::Null;
    for _ in 0..80 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", gen2_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" || body["state"].is_object() {
            gen2_state = body["state"].clone();
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }
    assert_eq!(gen2_state, "Completed");
}

#[actix_web::test]
async fn test_admin_api_replay_failure_states_missing_legacy_invalid_and_limiter() {
    let (state, _temp) = create_mock_state(2, 100);
    // Seed a legacy run directly without calling store_run_yaml
    let legacy_plan = serde_json::json!({
        "run_id": "legacy-run-1",
        "namespace": "legacy/smoke",
        "config": {
            "virtual_users": 1,
            "timeout_ms": 60000,
            "step_timeout_ms": 10000,
            "mock_strategy": "required",
            "trace_mode": "full",
            "fail_on_http_error": true,
            "strict_variables": false
        },
        "tasks": [],
        "metadata": {
            "submitted_at": "2026-12-04T00:00:00Z"
        }
    });
    state
        .sled
        .store_run("legacy-run-1", &legacy_plan.to_string())
        .unwrap();
    state
        .sled
        .set_run_state("legacy-run-1", "\"Completed\"")
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // 1. Missing run_id -> 404
    let missing_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/does-not-exist/replay")
        .to_request();
    let missing_resp = test::call_service(&app, missing_req).await;
    assert_eq!(missing_resp.status(), StatusCode::NOT_FOUND);
    let missing_json: Value = test::read_body_json(missing_resp).await;
    assert_eq!(missing_json["code"], "run_not_found");

    // 2. Legacy run without persisted YAML -> replayable: false & 422
    let get_legacy_req = test::TestRequest::get()
        .uri("/api/v1/tests/runs/legacy-run-1")
        .to_request();
    let get_legacy_json: Value =
        test::read_body_json(test::call_service(&app, get_legacy_req).await).await;
    assert_eq!(get_legacy_json["replayable"], false);

    let legacy_replay_req = test::TestRequest::post()
        .uri("/api/runs/legacy-run-1/replay")
        .to_request();
    let legacy_replay_resp = test::call_service(&app, legacy_replay_req).await;
    assert_eq!(
        legacy_replay_resp.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );
    let legacy_replay_json: Value = test::read_body_json(legacy_replay_resp).await;
    assert_eq!(legacy_replay_json["code"], "missing_persisted_yaml");

    // Submit a valid replayable run for override and limiter checks
    let yaml = r#"
test: api.replay_errors
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: ok
    protocol: https
    endpoint: /api/ok
    mock:
      response:
        status: 200
"#;
    let sub_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({ "yaml_content": yaml }))
        .to_request();
    let sub_json: Value = test::read_body_json(test::call_service(&app, sub_req).await).await;
    let valid_id = sub_json["run_id"].as_str().unwrap().to_string();

    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", valid_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // 3. Invalid config overrides -> 400
    for bad_cfg in [
        serde_json::json!({ "config": { "virtual_users": 0 } }),
        serde_json::json!({ "config": { "mock_strategy": "bogus" } }),
        serde_json::json!({ "config": { "trace_mode": "bogus" } }),
    ] {
        let bad_req = test::TestRequest::post()
            .uri(&format!("/api/v1/tests/runs/{}/replay", valid_id))
            .set_json(bad_cfg)
            .to_request();
        let bad_resp = test::call_service(&app, bad_req).await;
        assert_eq!(bad_resp.status(), StatusCode::BAD_REQUEST);
        let bad_json: Value = test::read_body_json(bad_resp).await;
        assert_eq!(bad_json["code"], "invalid_override");
    }

    // 4. Saturated RunLimiter -> 429 Too Many Requests
    let _p1 = state.limiter.try_acquire(1).unwrap();
    let _p2 = state.limiter.try_acquire(1).unwrap();
    let sat_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{}/replay", valid_id))
        .to_request();
    let sat_resp = test::call_service(&app, sat_req).await;
    assert_eq!(sat_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let sat_json: Value = test::read_body_json(sat_resp).await;
    assert_eq!(sat_json["code"], "concurrency_limit_exceeded");
    assert_eq!(sat_json["active_runs"], 2);
    assert_eq!(sat_json["max_concurrent_runs"], 2);
}

#[actix_web::test]
async fn test_admin_api_batch_replay_success_partial_failure_and_limiter() {
    let (state, _temp) = create_mock_state(3, 100);
    // Seed a legacy run without persisted YAML
    let legacy_plan = serde_json::json!({
        "run_id": "legacy-batch-1",
        "namespace": "legacy/batch",
        "config": {
            "virtual_users": 1,
            "timeout_ms": 60000,
            "step_timeout_ms": 10000,
            "mock_strategy": "required",
            "trace_mode": "full",
            "fail_on_http_error": true,
            "strict_variables": false
        },
        "tasks": [],
        "metadata": { "submitted_at": "2026-12-04T00:00:00Z" }
    });
    state
        .sled
        .store_run("legacy-batch-1", &legacy_plan.to_string())
        .unwrap();
    state
        .sled
        .set_run_state("legacy-batch-1", "\"Completed\"")
        .unwrap();

    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    let yaml = r#"
test: api.batch_replay
config:
  mock_strategy: required
  virtual_users: 1
scenario:
  - name: step_a
    protocol: https
    endpoint: /api/a
    mock:
      response:
        status: 200
"#;
    let mut seed_ids = Vec::new();
    for _ in 0..2 {
        let req = test::TestRequest::post()
            .uri("/api/v1/tests/run")
            .set_json(serde_json::json!({ "yaml_content": yaml }))
            .to_request();
        let json: Value = test::read_body_json(test::call_service(&app, req).await).await;
        seed_ids.push(json["run_id"].as_str().unwrap().to_string());
    }
    for id in &seed_ids {
        for _ in 0..60 {
            let get_req = test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{}", id))
                .to_request();
            let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
            if body["state"] == "Completed" {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    // 1. Empty batch -> 400
    let empty_req = test::TestRequest::post()
        .uri("/api/runs/replay")
        .set_json(serde_json::json!({ "run_ids": [] }))
        .to_request();
    let empty_resp = test::call_service(&app, empty_req).await;
    assert_eq!(empty_resp.status(), StatusCode::BAD_REQUEST);

    // 2. All-succeed batch via /api/runs/replay -> 202 Accepted
    let ok_batch_req = test::TestRequest::post()
        .uri("/api/runs/replay")
        .set_json(serde_json::json!({
            "run_ids": seed_ids,
            "config": { "trace_mode": "full" }
        }))
        .to_request();
    let ok_batch_resp = test::call_service(&app, ok_batch_req).await;
    assert_eq!(ok_batch_resp.status(), StatusCode::ACCEPTED);
    let ok_batch_json: Value = test::read_body_json(ok_batch_resp).await;
    assert_eq!(ok_batch_json["total"], 2);
    assert_eq!(ok_batch_json["succeeded"], 2);
    assert_eq!(ok_batch_json["failed"], 0);

    for item in ok_batch_json["results"].as_array().unwrap() {
        let child_id = item["run_id"].as_str().unwrap();
        for _ in 0..60 {
            let get_req = test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{}", child_id))
                .to_request();
            let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
            if body["state"] == "Completed" {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    }

    // 3. Partial-failure batch -> 207 Multi-Status with per-run details
    let partial_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({
            "run_ids": [seed_ids[0], "missing-batch-id", "legacy-batch-1"]
        }))
        .to_request();
    let partial_resp = test::call_service(&app, partial_req).await;
    assert_eq!(partial_resp.status(), StatusCode::MULTI_STATUS);
    let partial_json: Value = test::read_body_json(partial_resp).await;
    assert_eq!(partial_json["total"], 3);
    assert_eq!(partial_json["succeeded"], 1);
    assert_eq!(partial_json["failed"], 2);
    let items = partial_json["results"].as_array().unwrap();
    assert_eq!(items[0]["http_status"], 202);
    assert_eq!(items[0]["replayed_from_run_id"], seed_ids[0]);
    assert_eq!(items[1]["http_status"], 404);
    assert_eq!(items[1]["code"], "run_not_found");
    assert_eq!(items[2]["http_status"], 422);
    assert_eq!(items[2]["code"], "missing_persisted_yaml");

    // Wait for item[0] to complete before saturating limiter
    let partial_ok_id = items[0]["run_id"].as_str().unwrap();
    for _ in 0..60 {
        let get_req = test::TestRequest::get()
            .uri(&format!("/api/v1/tests/runs/{}", partial_ok_id))
            .to_request();
        let body: Value = test::read_body_json(test::call_service(&app, get_req).await).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // 4. Saturated limiter across entire batch -> 429 Too Many Requests
    for _ in 0..40 {
        if state
            .limiter
            .active_runs
            .load(std::sync::atomic::Ordering::SeqCst)
            == 0
        {
            break;
        }
        sleep(Duration::from_millis(10)).await;
    }
    let _p1 = state.limiter.try_acquire(1).unwrap();
    let _p2 = state.limiter.try_acquire(1).unwrap();
    let _p3 = state.limiter.try_acquire(1).unwrap();
    let sat_batch_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({ "run_ids": seed_ids }))
        .to_request();
    let sat_batch_resp = test::call_service(&app, sat_batch_req).await;
    assert_eq!(sat_batch_resp.status(), StatusCode::TOO_MANY_REQUESTS);
    let sat_batch_json: Value = test::read_body_json(sat_batch_resp).await;
    assert_eq!(sat_batch_json["succeeded"], 0);
    assert_eq!(sat_batch_json["failed"], 2);
    assert_eq!(
        sat_batch_json["results"][0]["code"],
        "concurrency_limit_exceeded"
    );
}

#[actix_web::test]
async fn test_admin_api_and_mcp_profiles_crud_conflict_validate_tls_and_env_replay() {
    use evento::mcp::server::McpBackend;
    use std::collections::HashMap;
    use std::process::Command;

    let (state, _temp) = create_mock_state(10, 100);
    let app = test::init_service(
        App::new()
            .app_data(state.clone())
            .configure(configure_admin_routes),
    )
    .await;

    // Generate ephemeral X.509 v3 cert/key pair in tempdir for validate-tls endpoint
    let pki_dir = tempdir().unwrap();
    let p = pki_dir.path();
    let run_ssl = |args: &[&str]| {
        let out = Command::new("openssl")
            .args(args)
            .current_dir(p)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "openssl failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    };
    run_ssl(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "10",
        "-subj",
        "/CN=Admin API Test CA",
        "-keyout",
        "ca.key",
        "-out",
        "ca.crt",
    ]);
    let ca_pem = std::fs::read_to_string(p.join("ca.crt")).unwrap();

    // 1. Validate TLS endpoint (valid + invalid)
    let val_ok_req = test::TestRequest::post()
        .uri("/api/v1/profiles/validate-tls")
        .set_json(serde_json::json!({ "ca_cert_pem": ca_pem }))
        .to_request();
    let val_ok_resp = test::call_service(&app, val_ok_req).await;
    assert_eq!(val_ok_resp.status(), StatusCode::OK);
    let val_ok_json: Value = test::read_body_json(val_ok_resp).await;
    assert_eq!(val_ok_json["valid"], true);
    assert!(
        val_ok_json["metadata"]["subject"]
            .as_str()
            .unwrap()
            .contains("Admin API Test CA")
    );

    let val_bad_req = test::TestRequest::post()
        .uri("/api/v1/profiles/validate-tls")
        .set_json(serde_json::json!({ "ca_cert_pem": "bad-pem" }))
        .to_request();
    let val_bad_resp = test::call_service(&app, val_bad_req).await;
    assert_eq!(val_bad_resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 2. Create auth + tls + connection in `dev`, verify secret masking and PUT preservation
    let create_auth = test::TestRequest::post()
        .uri("/api/v1/environments/dev/auth")
        .set_json(serde_json::json!({
            "name": "dev_bearer",
            "type": "bearer",
            "token": "secret-token-xyz"
        }))
        .to_request();
    let resp = test::call_service(&app, create_auth).await;
    assert_eq!(resp.status(), StatusCode::CREATED);
    let auth_view: Value = test::read_body_json(resp).await;
    assert_eq!(auth_view["token"], "[REDACTED]");
    assert_eq!(auth_view["has_secret"], true);

    let update_auth = test::TestRequest::put()
        .uri("/api/v1/environments/dev/auth/dev_bearer")
        .set_json(serde_json::json!({
            "type": "bearer",
            "token": "[REDACTED]"
        }))
        .to_request();
    let upd_resp = test::call_service(&app, update_auth).await;
    assert_eq!(upd_resp.status(), StatusCode::OK);
    let upd_json: Value = test::read_body_json(upd_resp).await;
    assert_eq!(upd_json["version"], 2);
    // Secret was preserved in Sled
    let decrypted = state
        .profiles
        .get_auth_decrypted("dev", "dev_bearer")
        .unwrap();
    assert_eq!(
        decrypted.spec,
        evento::profiles::AuthProfile::Bearer {
            token: "secret-token-xyz".to_string()
        }
    );

    // Create connection referencing dev_bearer
    let create_conn = test::TestRequest::post()
        .uri("/api/v1/environments/dev/connections")
        .set_json(serde_json::json!({
            "name": "orders_svc",
            "protocol": "http",
            "base_url": "http://127.0.0.1:9999",
            "auth_profile": "dev_bearer"
        }))
        .to_request();
    assert_eq!(
        test::call_service(&app, create_conn).await.status(),
        StatusCode::CREATED
    );

    // 3. Delete guard returns 409 Conflict unless ?force=true
    let del_conflict = test::TestRequest::delete()
        .uri("/api/v1/environments/dev/auth/dev_bearer")
        .to_request();
    let conflict_resp = test::call_service(&app, del_conflict).await;
    assert_eq!(conflict_resp.status(), StatusCode::CONFLICT);
    let conflict_json: Value = test::read_body_json(conflict_resp).await;
    assert_eq!(conflict_json["code"], "profile_in_use");
    assert_eq!(
        conflict_json["referencing_connections"][0],
        "dev/orders_svc"
    );

    // 4. List environments shows counts
    let envs_resp = test::call_service(
        &app,
        test::TestRequest::get()
            .uri("/api/v1/environments")
            .to_request(),
    )
    .await;
    assert_eq!(envs_resp.status(), StatusCode::OK);
    let envs: Vec<Value> = test::read_body_json(envs_resp).await;
    assert!(
        envs.iter()
            .any(|e| e["name"] == "dev" && e["auth_count"] == 1 && e["connection_count"] == 1)
    );

    // 5. Submit run with unknown env fails loudly (422)
    let bad_run_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": "test: api.env_check\nconfig:\n  connection: orders_svc\n  mock_strategy: required\nscenario:\n  - name: s1\n    protocol: https\n    path: /ok\n    mock:\n      response:\n        status: 200\n",
            "env": "missing_env"
        }))
        .to_request();
    assert_eq!(
        test::call_service(&app, bad_run_req).await.status(),
        StatusCode::UNPROCESSABLE_ENTITY
    );

    // 6. Submit run with env="dev", then replay with config.env="stage" (after creating stage profile)
    let ok_run_req = test::TestRequest::post()
        .uri("/api/v1/tests/run")
        .set_json(serde_json::json!({
            "yaml_content": "test: api.env_check\nconfig:\n  connection: orders_svc\n  mock_strategy: required\nscenario:\n  - name: s1\n    protocol: https\n    path: /ok\n    mock:\n      response:\n        status: 200\n",
            "env": "dev"
        }))
        .to_request();
    let ok_run_resp = test::call_service(&app, ok_run_req).await;
    assert_eq!(ok_run_resp.status(), StatusCode::ACCEPTED);
    let ok_run_json: Value = test::read_body_json(ok_run_resp).await;
    let dev_run_id = ok_run_json["run_id"].as_str().unwrap().to_string();

    for _ in 0..40 {
        let get_r = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{dev_run_id}"))
                .to_request(),
        )
        .await;
        let body: Value = test::read_body_json(get_r).await;
        if body["state"] == "Completed" {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    // Create stage connection via MCP tool and replay into `stage`
    let backend = McpBackend::Embedded {
        sled: state.sled.clone(),
        profiles: state.profiles.clone(),
        postgres: state.postgres.clone(),
        limiter: state.limiter.clone(),
    };
    let mcp_create: HashMap<String, Value> = [
        ("env".to_string(), Value::String("stage".to_string())),
        ("kind".to_string(), Value::String("connections".to_string())),
        ("name".to_string(), Value::String("orders_svc".to_string())),
        (
            "config".to_string(),
            serde_json::json!({
                "protocol": "http",
                "base_url": "http://127.0.0.1:8888"
            }),
        ),
    ]
    .into_iter()
    .collect();
    let mcp_created: Value =
        serde_json::from_str(&backend.handle_tool("create_profile", &mcp_create).await).unwrap();
    assert_eq!(mcp_created["env"], "stage");

    // Replaying with "Keep original" (no config.env) preserves source run's `dev` env
    let keep_replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{dev_run_id}/replay"))
        .set_json(serde_json::json!({}))
        .to_request();
    let keep_replay_resp = test::call_service(&app, keep_replay_req).await;
    assert_eq!(keep_replay_resp.status(), StatusCode::ACCEPTED);
    let keep_replay_json: Value = test::read_body_json(keep_replay_resp).await;
    let keep_run_id = replay_resp_id(&keep_replay_json);
    let keep_get: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{keep_run_id}"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(keep_get["plan"]["config"]["env"], "dev");

    // Batch replay with "Keep original" also preserves `dev` env
    let batch_keep_req = test::TestRequest::post()
        .uri("/api/v1/tests/runs/replay")
        .set_json(serde_json::json!({ "run_ids": [dev_run_id] }))
        .to_request();
    let batch_keep_resp = test::call_service(&app, batch_keep_req).await;
    assert_eq!(batch_keep_resp.status(), StatusCode::ACCEPTED);
    let batch_keep_json: Value = test::read_body_json(batch_keep_resp).await;
    assert_eq!(batch_keep_json["succeeded"], 1);

    let replay_req = test::TestRequest::post()
        .uri(&format!("/api/v1/tests/runs/{dev_run_id}/replay"))
        .set_json(serde_json::json!({
            "config": { "env": "stage" }
        }))
        .to_request();
    let replay_resp = test::call_service(&app, replay_req).await;
    assert_eq!(replay_resp.status(), StatusCode::ACCEPTED);
    let replay_json: Value = test::read_body_json(replay_resp).await;
    let stage_run_id = replay_resp_id(&replay_json);
    let stage_get: Value = test::read_body_json(
        test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!("/api/v1/tests/runs/{stage_run_id}"))
                .to_request(),
        )
        .await,
    )
    .await;
    assert_eq!(stage_get["plan"]["config"]["env"], "stage");

    // Force delete via REST succeeds
    let force_del = test::TestRequest::delete()
        .uri("/api/v1/environments/dev/auth/dev_bearer?force=true")
        .to_request();
    assert_eq!(
        test::call_service(&app, force_del).await.status(),
        StatusCode::OK
    );

    // /profiles SPA route returns 200 HTML
    let spa_resp =
        test::call_service(&app, test::TestRequest::get().uri("/profiles").to_request()).await;
    assert_eq!(spa_resp.status(), StatusCode::OK);
}

fn replay_resp_id(v: &Value) -> String {
    v["run_id"].as_str().unwrap().to_string()
}
