use crate::admin::server::AppState;
use crate::dsl::dsl_parser::TestPlan;
use crate::engine::compiler::Compiler;
use crate::engine::context::redact_map;
use crate::engine::manager::RunManager;
use crate::engine::state::{RunOperationalStats, RunState, StepResult};
use crate::metrics::summarize_results_with_meta;
use actix_web::{HttpResponse, Responder, delete, get, http::StatusCode, post, web};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use tokio::task;
use tracing::error;

#[derive(Deserialize)]
pub struct RunRequest {
    pub yaml_content: String,
    #[serde(default)]
    pub strict_variables: Option<bool>,
}

#[derive(Serialize)]
pub struct RunResponse {
    pub run_id: String,
    pub namespace: String,
    pub status: String,
}

/// Optional execution configuration overrides accepted by replay endpoints.
#[derive(Debug, Deserialize, Default, Clone)]
pub struct ReplayConfigOverrides {
    #[serde(default)]
    pub virtual_users: Option<u32>,
    #[serde(default)]
    pub mock_strategy: Option<String>,
    #[serde(default)]
    pub trace_mode: Option<String>,
    #[serde(default)]
    pub strict_variables: Option<bool>,
    #[serde(default)]
    pub fail_on_http_error: Option<bool>,
    #[serde(default)]
    pub timeout_ms: Option<u64>,
    #[serde(default)]
    pub step_timeout_ms: Option<u64>,
}

/// Request payload for single-run replay.
#[derive(Debug, Deserialize, Default)]
pub struct ReplayRequest {
    #[serde(default)]
    pub config: Option<ReplayConfigOverrides>,
    #[serde(default)]
    pub variables: Option<HashMap<String, String>>,
}

/// Response payload returned when a single run replay is accepted.
#[derive(Debug, Serialize)]
pub struct ReplayRunResponse {
    pub run_id: String,
    pub replayed_from_run_id: String,
    pub namespace: String,
    pub status: String,
}

/// Request payload for batch run replay.
#[derive(Debug, Deserialize)]
pub struct BatchReplayRequest {
    pub run_ids: Vec<String>,
    #[serde(default)]
    pub config: Option<ReplayConfigOverrides>,
    #[serde(default)]
    pub variables: Option<HashMap<String, String>>,
}

/// Per-run outcome inside a batch replay response.
#[derive(Debug, Serialize)]
pub struct BatchReplayItemResult {
    pub source_run_id: String,
    pub status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replayed_from_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub code: Option<String>,
    pub http_status: u16,
}

/// Aggregated outcome for a batch replay request.
#[derive(Debug, Serialize)]
pub struct BatchReplayResponse {
    pub total: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub results: Vec<BatchReplayItemResult>,
}

struct ReplayError {
    status: StatusCode,
    code: &'static str,
    message: String,
    details: Option<serde_json::Value>,
}

impl ReplayError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            details: None,
        }
    }

    fn to_http_response(&self, source_run_id: &str) -> HttpResponse {
        let mut payload = serde_json::json!({
            "error": self.message,
            "code": self.code,
            "run_id": source_run_id,
        });
        if let (Some(extra), Some(obj)) = (
            self.details.as_ref().and_then(|v| v.as_object()),
            payload.as_object_mut(),
        ) {
            for (k, v) in extra {
                obj.insert(k.clone(), v.clone());
            }
        }
        HttpResponse::build(self.status).json(payload)
    }
}

fn validate_config_overrides(cfg: &ReplayConfigOverrides) -> Result<(), String> {
    if cfg.virtual_users == Some(0) {
        return Err("config.virtual_users must be >= 1".to_string());
    }
    if let Some(strategy) = &cfg.mock_strategy
        && !matches!(strategy.as_str(), "auto" | "disabled" | "required")
    {
        return Err(format!(
            "Invalid config.mock_strategy '{}': expected 'auto', 'disabled', or 'required'",
            strategy
        ));
    }
    if let Some(mode) = &cfg.trace_mode
        && !matches!(mode.as_str(), "full" | "failures_only" | "off")
    {
        return Err(format!(
            "Invalid config.trace_mode '{}': expected 'full', 'failures_only', or 'off'",
            mode
        ));
    }
    if cfg.timeout_ms == Some(0) {
        return Err("config.timeout_ms must be >= 1".to_string());
    }
    if cfg.step_timeout_ms == Some(0) {
        return Err("config.step_timeout_ms must be >= 1".to_string());
    }
    Ok(())
}

#[post("/api/v1/tests/run")]
async fn submit_run(data: web::Data<AppState>, req: web::Json<RunRequest>) -> impl Responder {
    // 1. Parse YAML
    let test_plan = match TestPlan::from_yaml_str(&req.yaml_content) {
        Ok(plan) => plan,
        Err(e) => return HttpResponse::BadRequest().body(format!("Invalid YAML: {}", e)),
    };

    // 2. Compile to ExecutionPlan
    let mut exec_plan = match Compiler::compile(&test_plan) {
        Ok(plan) => plan,
        Err(e) => return HttpResponse::BadRequest().body(format!("Compilation failed: {}", e)),
    };
    if let Some(strict) = req.strict_variables {
        exec_plan.config.strict_variables = strict;
    }

    // 3. Enforce concurrency and active VU limits
    let permit = match data.limiter.try_acquire(exec_plan.config.virtual_users) {
        Ok(permit) => permit,
        Err(limit_err) => {
            return HttpResponse::TooManyRequests().json(serde_json::json!({
                "error": "Concurrency limit exceeded",
                "details": limit_err.to_string(),
                "active_runs": limit_err.active_runs,
                "max_concurrent_runs": limit_err.max_concurrent_runs,
                "active_vus": limit_err.active_vus,
                "max_active_vus": limit_err.max_active_vus,
            }));
        }
    };

    let run_id = exec_plan.run_id.clone();
    let namespace = exec_plan.namespace.clone();

    let plan_json = match serde_json::to_string(&exec_plan) {
        Ok(json) => json,
        Err(e) => {
            return HttpResponse::InternalServerError()
                .body(format!("Plan serialization error: {}", e));
        }
    };

    // 4. Store the plan and source YAML in Sled
    if let Err(e) = data.sled.store_run(&run_id, &plan_json) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }
    if let Err(e) = data.sled.store_run_yaml(&run_id, &req.yaml_content) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }

    // Mark as Submitted
    let submitted_state = match serde_json::to_string(&RunState::Submitted) {
        Ok(s) => s,
        Err(e) => {
            return HttpResponse::InternalServerError()
                .body(format!("State serialization error: {}", e));
        }
    };
    if let Err(e) = data.sled.set_run_state(&run_id, &submitted_state) {
        return HttpResponse::InternalServerError().body(format!("Storage error: {}", e));
    }

    // 5. Spawn background manager holding the RAII RunPermit
    let sled_clone = data.sled.clone();
    let pg_opt = data.postgres.read().await.clone();
    let run_id_clone = run_id.clone();
    task::spawn(async move {
        let _permit = permit;
        let manager = RunManager::with_postgres(exec_plan, sled_clone, pg_opt);
        if let Err(e) = manager.execute().await {
            error!(run_id = %run_id_clone, error = %format!("{e:#}"), "run manager failed");
        }
    });

    HttpResponse::Accepted().json(RunResponse {
        run_id,
        namespace,
        status: "Submitted".to_string(),
    })
}

#[get("/api/v1/tests/runs")]
async fn list_runs(data: web::Data<AppState>) -> impl Responder {
    match data.sled.list_runs() {
        Ok(runs) => HttpResponse::Ok().json(runs),
        Err(e) => HttpResponse::InternalServerError().body(format!("Error listing runs: {}", e)),
    }
}

#[get("/api/v1/tests/runs/{run_id}")]
async fn get_run(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();

    let plan_str = match data.sled.get_run(&run_id) {
        Ok(Some(p)) => p,
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    };

    let state_str = match data.sled.get_run_state(&run_id) {
        Ok(Some(s)) => s,
        Ok(None) => "Unknown".to_string(),
        Err(_) => "Error".to_string(),
    };

    let meta_opt: Option<RunOperationalStats> = data
        .sled
        .get_run_meta(&run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());

    let plan_val =
        serde_json::from_str::<serde_json::Value>(&plan_str).unwrap_or(serde_json::Value::Null);
    let replayable = data.sled.get_run_yaml(&run_id).ok().flatten().is_some();
    let replayed_from_plan = plan_val
        .get("metadata")
        .and_then(|m| m.get("replayed_from_run_id"))
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    let replayed_from_run_id = replayed_from_plan.or_else(|| {
        meta_opt
            .as_ref()
            .and_then(|m| m.replayed_from_run_id.clone())
    });

    let mut response = serde_json::json!({
        "run_id": run_id,
        "plan": plan_val,
        "state": serde_json::from_str::<serde_json::Value>(&state_str).unwrap_or(serde_json::Value::String(state_str)),
        "replayable": replayable
    });
    if let (Some(parent_id), Some(obj)) = (replayed_from_run_id, response.as_object_mut()) {
        obj.insert(
            "replayed_from_run_id".to_string(),
            serde_json::json!(parent_id),
        );
    }
    if let (Some(meta), Some(obj)) = (meta_opt, response.as_object_mut()) {
        obj.insert("started_at".to_string(), serde_json::json!(meta.started_at));
        obj.insert(
            "completed_at".to_string(),
            serde_json::json!(meta.completed_at),
        );
        obj.insert("elapsed_ms".to_string(), serde_json::json!(meta.elapsed_ms));
        obj.insert("resources".to_string(), serde_json::json!(meta.resources));
        obj.insert("vu_stats".to_string(), serde_json::json!(meta.vu_stats));
        if !meta.business_rules.is_empty() {
            obj.insert(
                "business_rules".to_string(),
                serde_json::json!(meta.business_rules),
            );
        }
    }

    HttpResponse::Ok().json(response)
}

#[get("/api/v1/tests/runs/{run_id}/results")]
async fn get_run_results(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.sled.get_run_results(&run_id) {
        Ok(results) => {
            let json_results: Vec<serde_json::Value> = results
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            HttpResponse::Ok().json(json_results)
        }
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

#[get("/api/v1/tests/runs/{run_id}/summary")]
async fn get_run_summary(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.sled.get_run(&run_id) {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    }

    let meta_opt: Option<RunOperationalStats> = data
        .sled
        .get_run_meta(&run_id)
        .ok()
        .flatten()
        .and_then(|raw| serde_json::from_str(&raw).ok());

    match data.sled.get_run_results(&run_id) {
        Ok(raw_results) => {
            let parsed: Vec<StepResult> = raw_results
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            let summary = summarize_results_with_meta(&parsed, meta_opt.as_ref());
            HttpResponse::Ok().json(summary)
        }
        Err(e) => HttpResponse::InternalServerError().body(e.to_string()),
    }
}

#[delete("/api/v1/tests/runs/{run_id}")]
async fn cancel_run(data: web::Data<AppState>, path: web::Path<String>) -> impl Responder {
    let run_id = path.into_inner();
    match data.sled.get_run(&run_id) {
        Ok(Some(_)) => {}
        Ok(None) => return HttpResponse::NotFound().body("Run not found"),
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    }

    let cancelled = match serde_json::to_string(&RunState::Cancelled) {
        Ok(s) => s,
        Err(e) => return HttpResponse::InternalServerError().body(e.to_string()),
    };

    if let Err(e) = data.sled.set_run_state(&run_id, &cancelled) {
        return HttpResponse::InternalServerError().body(e.to_string());
    }

    HttpResponse::Ok().json(serde_json::json!({
        "run_id": run_id,
        "status": "Cancelled"
    }))
}

async fn execute_replay_one(
    data: &AppState,
    source_run_id: &str,
    req: &ReplayRequest,
) -> Result<ReplayRunResponse, ReplayError> {
    if let Some(cfg) = &req.config
        && let Err(msg) = validate_config_overrides(cfg)
    {
        return Err(ReplayError::new(
            StatusCode::BAD_REQUEST,
            "invalid_override",
            msg,
        ));
    }

    match data.sled.get_run(source_run_id) {
        Ok(Some(_)) => {}
        Ok(None) => {
            return Err(ReplayError::new(
                StatusCode::NOT_FOUND,
                "run_not_found",
                "Run not found",
            ));
        }
        Err(e) => {
            return Err(ReplayError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_error",
                format!("Storage error: {}", e),
            ));
        }
    }

    let yaml_content = match data.sled.get_run_yaml(source_run_id) {
        Ok(Some(yaml)) => yaml,
        Ok(None) => {
            return Err(ReplayError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                "missing_persisted_yaml",
                "Legacy run has no persisted YAML script and cannot be replayed",
            ));
        }
        Err(e) => {
            return Err(ReplayError::new(
                StatusCode::INTERNAL_SERVER_ERROR,
                "storage_error",
                format!("Storage error: {}", e),
            ));
        }
    };

    let test_plan = TestPlan::from_yaml_str(&yaml_content).map_err(|e| {
        ReplayError::new(
            StatusCode::BAD_REQUEST,
            "invalid_yaml",
            format!("Invalid YAML: {}", e),
        )
    })?;
    let mut exec_plan = Compiler::compile(&test_plan).map_err(|e| {
        ReplayError::new(
            StatusCode::BAD_REQUEST,
            "compilation_failed",
            format!("Compilation failed: {}", e),
        )
    })?;

    if let Some(cfg) = &req.config {
        if let Some(vus) = cfg.virtual_users {
            exec_plan.config.virtual_users = vus;
        }
        if let Some(strategy) = &cfg.mock_strategy {
            exec_plan.config.mock_strategy = strategy.clone();
        }
        if let Some(mode) = &cfg.trace_mode {
            exec_plan.config.trace_mode = mode.clone();
        }
        if let Some(strict) = cfg.strict_variables {
            exec_plan.config.strict_variables = strict;
        }
        if let Some(fail_http) = cfg.fail_on_http_error {
            exec_plan.config.fail_on_http_error = fail_http;
        }
        if let Some(timeout_ms) = cfg.timeout_ms {
            exec_plan.config.timeout_ms = timeout_ms;
        }
        if let Some(step_timeout_ms) = cfg.step_timeout_ms {
            exec_plan.config.step_timeout_ms = step_timeout_ms;
        }
    }

    exec_plan.metadata.replayed_from_run_id = Some(source_run_id.to_string());
    if let Some(vars) = &req.variables {
        exec_plan.initial_variables = vars.clone();
    }

    let permit = data
        .limiter
        .try_acquire(exec_plan.config.virtual_users)
        .map_err(|limit_err| ReplayError {
            status: StatusCode::TOO_MANY_REQUESTS,
            code: "concurrency_limit_exceeded",
            message: "Concurrency limit exceeded".to_string(),
            details: Some(serde_json::json!({
                "details": limit_err.to_string(),
                "active_runs": limit_err.active_runs,
                "max_concurrent_runs": limit_err.max_concurrent_runs,
                "active_vus": limit_err.active_vus,
                "max_active_vus": limit_err.max_active_vus,
            })),
        })?;

    let new_run_id = exec_plan.run_id.clone();
    let namespace = exec_plan.namespace.clone();

    let mut storage_plan = exec_plan.clone();
    if !storage_plan.initial_variables.is_empty() {
        storage_plan.initial_variables = redact_map(&storage_plan.initial_variables);
    }

    let plan_json = serde_json::to_string(&storage_plan).map_err(|e| {
        ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "serialization_error",
            format!("Plan serialization error: {}", e),
        )
    })?;
    let submitted_state = serde_json::to_string(&RunState::Submitted).map_err(|e| {
        ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "serialization_error",
            format!("State serialization error: {}", e),
        )
    })?;

    if let Err(e) = data.sled.store_run(&new_run_id, &plan_json) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }
    if let Err(e) = data.sled.store_run_yaml(&new_run_id, &yaml_content) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }
    if let Err(e) = data.sled.set_run_state(&new_run_id, &submitted_state) {
        return Err(ReplayError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "storage_error",
            format!("Storage error: {}", e),
        ));
    }

    let sled_clone = data.sled.clone();
    let pg_opt = data.postgres.read().await.clone();
    let run_id_clone = new_run_id.clone();
    task::spawn(async move {
        let _permit = permit;
        let manager = RunManager::with_postgres(exec_plan, sled_clone, pg_opt);
        if let Err(e) = manager.execute().await {
            error!(run_id = %run_id_clone, error = %format!("{e:#}"), "replayed run manager failed");
        }
    });

    Ok(ReplayRunResponse {
        run_id: new_run_id,
        replayed_from_run_id: source_run_id.to_string(),
        namespace,
        status: "Submitted".to_string(),
    })
}

fn parse_optional_replay_body(body: &web::Bytes) -> Result<ReplayRequest, HttpResponse> {
    if body.is_empty() {
        return Ok(ReplayRequest::default());
    }
    serde_json::from_slice::<ReplayRequest>(body).map_err(|e| {
        HttpResponse::BadRequest().json(serde_json::json!({
            "error": format!("Invalid replay request JSON: {}", e),
            "code": "invalid_request"
        }))
    })
}

async fn handle_single_replay(
    data: web::Data<AppState>,
    run_id: String,
    body: web::Bytes,
) -> HttpResponse {
    let req = match parse_optional_replay_body(&body) {
        Ok(r) => r,
        Err(resp) => return resp,
    };

    match execute_replay_one(&data, &run_id, &req).await {
        Ok(resp) => HttpResponse::Accepted().json(resp),
        Err(err) => err.to_http_response(&run_id),
    }
}

async fn handle_batch_replay(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> HttpResponse {
    let req = req.into_inner();
    if req.run_ids.is_empty() {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "run_ids must contain at least one run_id",
            "code": "empty_batch"
        }));
    }
    if req.run_ids.len() > 100 {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": "Batch replay supports at most 100 run_ids per request",
            "code": "batch_too_large"
        }));
    }
    if let Some(cfg) = &req.config
        && let Err(msg) = validate_config_overrides(cfg)
    {
        return HttpResponse::BadRequest().json(serde_json::json!({
            "error": msg,
            "code": "invalid_override"
        }));
    }

    let shared_req = ReplayRequest {
        config: req.config,
        variables: req.variables,
    };

    let mut results = Vec::with_capacity(req.run_ids.len());
    let mut succeeded = 0usize;
    let mut failed = 0usize;
    let mut failure_statuses = Vec::new();

    for source_run_id in req.run_ids {
        match execute_replay_one(&data, &source_run_id, &shared_req).await {
            Ok(ok) => {
                succeeded += 1;
                results.push(BatchReplayItemResult {
                    source_run_id,
                    status: "Submitted".to_string(),
                    run_id: Some(ok.run_id),
                    replayed_from_run_id: Some(ok.replayed_from_run_id),
                    namespace: Some(ok.namespace),
                    error: None,
                    code: None,
                    http_status: StatusCode::ACCEPTED.as_u16(),
                });
            }
            Err(err) => {
                failed += 1;
                failure_statuses.push(err.status);
                results.push(BatchReplayItemResult {
                    source_run_id,
                    status: "Failed".to_string(),
                    run_id: None,
                    replayed_from_run_id: None,
                    namespace: None,
                    error: Some(err.message),
                    code: Some(err.code.to_string()),
                    http_status: err.status.as_u16(),
                });
            }
        }
    }

    let response_status = if failed == 0 {
        StatusCode::ACCEPTED
    } else if succeeded == 0 {
        let first = failure_statuses[0];
        if failure_statuses.iter().all(|s| *s == first) {
            first
        } else {
            StatusCode::MULTI_STATUS
        }
    } else {
        StatusCode::MULTI_STATUS
    };

    HttpResponse::build(response_status).json(BatchReplayResponse {
        total: results.len(),
        succeeded,
        failed,
        results,
    })
}

#[post("/api/v1/tests/runs/{run_id}/replay")]
async fn replay_run_v1(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    handle_single_replay(data, path.into_inner(), body).await
}

#[post("/api/runs/{run_id}/replay")]
async fn replay_run_compat(
    data: web::Data<AppState>,
    path: web::Path<String>,
    body: web::Bytes,
) -> impl Responder {
    handle_single_replay(data, path.into_inner(), body).await
}

#[post("/api/v1/tests/runs/replay")]
async fn batch_replay_v1(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> impl Responder {
    handle_batch_replay(data, req).await
}

#[post("/api/runs/replay")]
async fn batch_replay_compat(
    data: web::Data<AppState>,
    req: web::Json<BatchReplayRequest>,
) -> impl Responder {
    handle_batch_replay(data, req).await
}

#[get("/api/v1/system/metrics/history")]
async fn get_metrics_history(data: web::Data<AppState>) -> impl Responder {
    let metrics = data.metrics_history.read().await;
    let metrics_vec: Vec<_> = metrics.iter().cloned().collect();
    HttpResponse::Ok().json(metrics_vec)
}

pub fn configure_api_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(submit_run)
        .service(list_runs)
        .service(batch_replay_v1)
        .service(batch_replay_compat)
        .service(replay_run_v1)
        .service(replay_run_compat)
        .service(get_run)
        .service(get_run_results)
        .service(get_run_summary)
        .service(cancel_run)
        .service(get_metrics_history);
}
