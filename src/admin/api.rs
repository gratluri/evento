use crate::admin::server::AppState;
use crate::dsl::dsl_parser::TestPlan;
use crate::engine::compiler::Compiler;
use crate::engine::manager::RunManager;
use crate::engine::state::{RunOperationalStats, RunState, StepResult};
use crate::metrics::summarize_results_with_meta;
use actix_web::{HttpResponse, Responder, delete, get, post, web};
use serde::{Deserialize, Serialize};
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

    // 4. Store the plan in Sled
    if let Err(e) = data.sled.store_run(&run_id, &plan_json) {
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

    let mut response = serde_json::json!({
        "run_id": run_id,
        "plan": serde_json::from_str::<serde_json::Value>(&plan_str).unwrap_or(serde_json::Value::Null),
        "state": serde_json::from_str::<serde_json::Value>(&state_str).unwrap_or(serde_json::Value::String(state_str))
    });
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

#[get("/api/v1/system/metrics/history")]
async fn get_metrics_history(data: web::Data<AppState>) -> impl Responder {
    let metrics = data.metrics_history.read().await;
    let metrics_vec: Vec<_> = metrics.iter().cloned().collect();
    HttpResponse::Ok().json(metrics_vec)
}

pub fn configure_api_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(submit_run)
        .service(list_runs)
        .service(get_run)
        .service(get_run_results)
        .service(get_run_summary)
        .service(cancel_run)
        .service(get_metrics_history);
}
