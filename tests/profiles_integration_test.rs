use actix_web::{App, HttpRequest, HttpResponse, HttpServer, web};
use evento::dsl::dsl_parser::TestPlan;
use evento::engine::compiler::Compiler;
use evento::engine::config::StorageConfig;
use evento::engine::manager::RunManager;
use evento::engine::state::{RunState, StepResult};
use evento::engine::storage::SqlStore;
use evento::profiles::{FileProfileLoader, ProfileRegistry, SledProfileStore};
use serde_json::json;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tempfile::tempdir;
use tokio::time::{Duration, sleep};

fn make_store() -> (Arc<SqlStore>, tempfile::TempDir) {
    let dir = tempdir().unwrap();
    let cfg = StorageConfig {
        data_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let store = Arc::new(SqlStore::new(&cfg).unwrap());
    (store, dir)
}

#[tokio::test]
async fn test_same_yaml_across_dev_and_stage_envs_with_oauth_single_flight_and_401_refresh() {
    let idp_hits = Arc::new(AtomicUsize::new(0));
    let expired_once = Arc::new(AtomicUsize::new(0));
    let idp_hits_srv = Arc::clone(&idp_hits);
    let expired_once_srv = Arc::clone(&expired_once);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let idp_c = Arc::clone(&idp_hits_srv);
        let exp_c = Arc::clone(&expired_once_srv);
        App::new()
            .route(
                "/idp/oauth/token",
                web::post().to(move |req: HttpRequest| {
                    let c = Arc::clone(&idp_c);
                    async move {
                        let n = c.fetch_add(1, Ordering::SeqCst) + 1;
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        assert!(auth.starts_with("Basic "), "expected client_secret_basic");
                        HttpResponse::Ok().json(json!({
                            "access_token": format!("dev-jwt-{n}"),
                            "token_type": "Bearer",
                            "expires_in": 3600
                        }))
                    }
                }),
            )
            .route(
                "/dev/v1/orders",
                web::get().to(|req: HttpRequest| async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if !auth.starts_with("Bearer dev-jwt-") {
                        return HttpResponse::Unauthorized().finish();
                    }
                    HttpResponse::Ok().json(json!({ "env": "dev", "orders": 3 }))
                }),
            )
            .route(
                "/dev/v1/expire-once",
                web::get().to(move |req: HttpRequest| {
                    let e = Arc::clone(&exp_c);
                    async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        // First call using dev-jwt-1 returns 401; refreshed dev-jwt-2 succeeds!
                        if auth == "Bearer dev-jwt-1" && e.fetch_add(1, Ordering::SeqCst) == 0 {
                            return HttpResponse::Unauthorized()
                                .json(json!({ "error": "expired" }));
                        }
                        if auth == "Bearer dev-jwt-2" {
                            HttpResponse::Ok().json(json!({ "refreshed": true }))
                        } else {
                            HttpResponse::Unauthorized().finish()
                        }
                    }
                }),
            )
            .route(
                "/stage/v1/orders",
                web::get().to(|req: HttpRequest| async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if auth != "Bearer stage-static-super-secret" {
                        return HttpResponse::Unauthorized().finish();
                    }
                    HttpResponse::Ok().json(json!({ "env": "stage", "orders": 99 }))
                }),
            )
    })
    .workers(4)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);

    let profiles_yaml = format!(
        r#"
environments:
  dev:
    auth_profiles:
      orders_auth:
        type: oauth2_client_credentials
        token_url: http://127.0.0.1:{port}/idp/oauth/token
        client_id: dev-client
        client_secret: super-secret-dev-only
        scope: orders:read
        retry_on_401: true
    connections:
      orders_api:
        protocol: http
        base_url: http://127.0.0.1:{port}/dev
        auth_profile: orders_auth
        pool:
          max_connections: 20
          cookie_mode: per_vu
  stage:
    auth_profiles:
      orders_auth:
        type: bearer
        token: stage-static-super-secret
    connections:
      orders_api:
        protocol: http
        base_url: http://127.0.0.1:{port}/stage
        auth_profile: orders_auth
"#
    );

    let overlay = Arc::new(FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap());

    // Exact same YAML plan used for dev and stage (with --env override simulation)
    let base_plan_yaml = r#"
test: orders.multi_env_smoke
config:
  env: dev
  connection: orders_api
  mock_strategy: disabled
  virtual_users: 20
  trace_mode: full
scenario:
  - name: list_orders
    protocol: https
    path: /v1/orders
    method: GET
    extract:
      env_name: json.env
    validate:
      - response.status == 200
"#;

    // 1. Run 20 concurrent VUs against dev (OAuth2 single-flight => 1 IdP call!)
    let (store_dev, _tmp_dev) = make_store();
    let reg_dev = Arc::new(ProfileRegistry::new(
        Some(Arc::new(SledProfileStore::new(store_dev.clone()).unwrap())),
        Some(Arc::clone(&overlay)),
    ));
    let parsed = TestPlan::from_yaml_str(base_plan_yaml).unwrap();
    let exec_dev = Compiler::compile(&parsed).unwrap();
    let run_id_dev = exec_dev.run_id.clone();
    store_dev
        .store_run(&run_id_dev, &serde_json::to_string(&exec_dev).unwrap())
        .unwrap();
    store_dev
        .store_run_yaml(&run_id_dev, base_plan_yaml)
        .unwrap();

    RunManager::new(exec_dev, store_dev.clone())
        .with_profiles(Arc::clone(&reg_dev))
        .execute()
        .await
        .unwrap();

    let state_dev: RunState =
        serde_json::from_str(&store_dev.get_run_state(&run_id_dev).unwrap().unwrap()).unwrap();
    assert_eq!(state_dev, RunState::Completed);
    let results_dev: Vec<StepResult> = store_dev
        .get_run_results(&run_id_dev)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert_eq!(results_dev.len(), 20);
    assert!(
        results_dev
            .iter()
            .all(|r| r.context_after.get("env_name").map(String::as_str) == Some("dev"))
    );
    assert_eq!(
        idp_hits.load(Ordering::SeqCst),
        1,
        "20 concurrent VUs must trigger only 1 OAuth2 token call"
    );

    // Zero secret leakage in persisted run:<id>:yaml and StepResult traces
    let persisted_yaml = store_dev.get_run_yaml(&run_id_dev).unwrap().unwrap();
    assert!(!persisted_yaml.contains("super-secret-dev-only"));
    assert!(!persisted_yaml.contains("dev-jwt-1"));
    for r in &results_dev {
        let serialized = serde_json::to_string(r).unwrap();
        assert!(!serialized.contains("super-secret-dev-only"));
        assert!(!serialized.contains("dev-jwt-1"));
    }

    // 2. Run exact same YAML overridden to --env stage
    let mut exec_stage = Compiler::compile(&parsed).unwrap();
    exec_stage.config.env = "stage".to_string();
    let run_id_stage = exec_stage.run_id.clone();
    store_dev
        .store_run(&run_id_stage, &serde_json::to_string(&exec_stage).unwrap())
        .unwrap();
    RunManager::new(exec_stage, store_dev.clone())
        .with_profiles(Arc::clone(&reg_dev))
        .execute()
        .await
        .unwrap();
    let state_stage: RunState =
        serde_json::from_str(&store_dev.get_run_state(&run_id_stage).unwrap().unwrap()).unwrap();
    assert_eq!(state_stage, RunState::Completed);
    let results_stage: Vec<StepResult> = store_dev
        .get_run_results(&run_id_stage)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    assert!(
        results_stage
            .iter()
            .all(|r| r.context_after.get("env_name").map(String::as_str) == Some("stage"))
    );
    for r in &results_stage {
        let serialized = serde_json::to_string(r).unwrap();
        assert!(!serialized.contains("stage-static-super-secret"));
    }

    // 3. Test live 401 refresh with single VU hitting /v1/expire-once
    let refresh_yaml = r#"
test: orders.oauth_401_refresh
config:
  env: dev
  connection: orders_api
  mock_strategy: disabled
  virtual_users: 1
scenario:
  - name: prime_orders
    protocol: https
    path: /v1/orders
    method: GET
  - name: hit_expired_endpoint
    protocol: https
    path: /v1/expire-once
    method: GET
    extract:
      refreshed: json.refreshed
    validate:
      - response.status == 200
      - json.refreshed == true
"#;
    let plan_ref = TestPlan::from_yaml_str(refresh_yaml).unwrap();
    let exec_ref = Compiler::compile(&plan_ref).unwrap();
    let run_id_ref = exec_ref.run_id.clone();
    store_dev
        .store_run(&run_id_ref, &serde_json::to_string(&exec_ref).unwrap())
        .unwrap();
    RunManager::new(exec_ref, store_dev.clone())
        .with_profiles(reg_dev)
        .execute()
        .await
        .unwrap();
    let state_ref: RunState =
        serde_json::from_str(&store_dev.get_run_state(&run_id_ref).unwrap().unwrap()).unwrap();
    assert_eq!(state_ref, RunState::Completed);
    assert_eq!(
        idp_hits.load(Ordering::SeqCst),
        2,
        "401 should trigger exactly 1 token refresh"
    );

    handle.stop(true).await;
}

#[tokio::test]
async fn test_http_pool_semaphore_cap_and_cookie_isolation() {
    let current_inflight = Arc::new(AtomicUsize::new(0));
    let peak_inflight = Arc::new(AtomicUsize::new(0));
    let cur_srv = Arc::clone(&current_inflight);
    let peak_srv = Arc::clone(&peak_inflight);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = HttpServer::new(move || {
        let cur = Arc::clone(&cur_srv);
        let peak = Arc::clone(&peak_srv);
        App::new()
            .route(
                "/login",
                web::get().to(|req: HttpRequest| async move {
                    let vu = req
                        .headers()
                        .get("x-vu-id")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("0");
                    HttpResponse::Ok()
                        .insert_header(("Set-Cookie", format!("vu_sess=session-{vu}; Path=/")))
                        .json(json!({ "ok": true }))
                }),
            )
            .route(
                "/slow-check",
                web::get().to(move |req: HttpRequest| {
                    let cur_i = Arc::clone(&cur);
                    let peak_i = Arc::clone(&peak);
                    async move {
                        let active = cur_i.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_i.fetch_max(active, Ordering::SeqCst);
                        sleep(Duration::from_millis(60)).await;
                        cur_i.fetch_sub(1, Ordering::SeqCst);

                        let cookie = req
                            .headers()
                            .get("cookie")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        HttpResponse::Ok().json(json!({ "session": cookie }))
                    }
                }),
            )
    })
    .workers(4)
    .listen(listener)
    .unwrap()
    .run();
    let handle = server.handle();
    tokio::spawn(server);

    let profiles_yaml = format!(
        r#"
environments:
  default:
    connections:
      capped_http:
        protocol: http
        base_url: http://127.0.0.1:{port}
        pool:
          max_connections: 2
          acquire_timeout: 5s
          cookie_mode: per_vu
"#
    );
    let overlay = Arc::new(FileProfileLoader::from_yaml_str(&profiles_yaml).unwrap());

    let plan_yaml = r#"
test: pool.semaphore_and_cookies
config:
  connection: capped_http
  mock_strategy: disabled
  virtual_users: 8
  trace_mode: full
scenario:
  - name: seed_vu
    protocol: script
    script: |
      context.vu_tag = "${$vu_id}";
  - name: set_cookie
    protocol: http
    path: /login
    headers:
      X-Vu-Id: "${$faker.uuid()}"
    extract:
      set_ck: header['set-cookie']
  - name: check_cookie
    protocol: http
    path: /slow-check
    extract:
      echoed_session: json.session
    validate:
      - response.status == 200
      - json.session != ""
"#;
    let plan = TestPlan::from_yaml_str(plan_yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();

    let (store, _tmp) = make_store();
    let reg = Arc::new(ProfileRegistry::new(None, Some(overlay)));
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    RunManager::new(exec, store.clone())
        .with_profiles(reg)
        .execute()
        .await
        .unwrap();

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    assert_eq!(state, RunState::Completed);

    let peak = peak_inflight.load(Ordering::SeqCst);
    assert!(
        peak <= 2,
        "pool.max_connections=2 must cap in-flight HTTP requests <= 2, observed peak={peak}"
    );

    let results: Vec<StepResult> = store
        .get_run_results(&run_id)
        .unwrap()
        .into_iter()
        .map(|s| serde_json::from_str(&s).unwrap())
        .collect();
    let check_cookies: std::collections::HashSet<String> = results
        .iter()
        .filter(|r| r.step_name == "check_cookie")
        .filter_map(|r| r.context_after.get("echoed_session").cloned())
        .collect();
    assert_eq!(
        check_cookies.len(),
        8,
        "each of the 8 VUs must retain its own isolated cookie"
    );

    handle.stop(true).await;
}

#[tokio::test]
async fn test_unknown_profile_reference_fails_loudly_before_launching_vus() {
    let plan_yaml = r#"
test: profiles.missing_ref
config:
  env: prod
  connection: nonexistent_conn
  mock_strategy: disabled
scenario:
  - name: step1
    protocol: https
    path: /v1/health
"#;
    let plan = TestPlan::from_yaml_str(plan_yaml).unwrap();
    let exec = Compiler::compile(&plan).unwrap();
    let run_id = exec.run_id.clone();
    let (store, _tmp) = make_store();
    store
        .store_run(&run_id, &serde_json::to_string(&exec).unwrap())
        .unwrap();

    RunManager::new(exec, store.clone())
        .execute()
        .await
        .unwrap();

    let state: RunState =
        serde_json::from_str(&store.get_run_state(&run_id).unwrap().unwrap()).unwrap();
    match state {
        RunState::Failed(msg) => {
            assert!(
                msg.contains("nonexistent_conn"),
                "expected missing connection name in error, got: {msg}"
            );
        }
        other => panic!("expected RunState::Failed, got {other:?}"),
    }
    assert!(
        store.get_run_results(&run_id).unwrap().is_empty(),
        "no VU steps should execute when profile validation fails"
    );
}
