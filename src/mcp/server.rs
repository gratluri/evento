use crate::admin::auth::ServerAuthConfig;
use crate::admin::metrics::PrometheusMetrics;
use crate::admin::server::RunLimiter;
use crate::dsl::dsl_parser::TestPlan;
use crate::dsl::globals::inspect_yaml_header;
use crate::engine::compiler::{
    Compiler, prepare_execution_plan, scrub_plan_for_storage, validate_profile_references_with_vars,
};
use crate::engine::manager::RunManager;
use crate::engine::state::{RunOperationalStats, RunState, StepResult};
use crate::engine::storage::postgres_store::PostgresStore;
use crate::engine::storage::sled_store::{RunListFilter, SledStore};
use crate::metrics::summarize_results_with_meta;
use crate::profiles::{
    AuthProfile, CompositeSecretResolver, ConnectionProfile, ProfileKind, ProfileRegistry,
    SledProfileStore, TlsProfile, VariableProfile, VariableYamlObject, normalize_env,
};
use crate::testcases::store::SledTestCaseStore;
use anyhow::Result;
use mcp_core::{
    server::Server,
    transport::{ServerSseTransport, ServerStdioTransport},
    types::{CallToolRequest, CallToolResponse, ServerCapabilities, Tool},
};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;
use tokio::time::{Duration, sleep};
use tracing::{error, info};

static ACTIVE_MCP_BACKEND: OnceLock<RwLock<Option<Arc<McpBackend>>>> = OnceLock::new();

fn backend_slot() -> &'static RwLock<Option<Arc<McpBackend>>> {
    ACTIVE_MCP_BACKEND.get_or_init(|| RwLock::new(None))
}

pub(crate) fn dispatch_tool(
    tool_name: &'static str,
    request: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    Box::pin(async move {
        let backend_opt = backend_slot().read().await.clone();
        let Some(backend) = backend_opt else {
            return mcp_core::tool_text_response!(
                json!({ "error": "MCP backend not initialized" }).to_string()
            );
        };
        let args = request.arguments.unwrap_or_default();
        let out = backend.handle_tool(tool_name, &args).await;
        mcp_core::tool_text_response!(out)
    })
}

fn tool_get_dsl_specification(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_dsl_specification", req)
}
fn tool_get_test_templates(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_test_templates", req)
}
fn tool_validate_dsl(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("validate_dsl", req)
}
fn tool_run_test(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("run_test", req)
}
fn tool_get_run_results(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("get_run_results", req)
}
fn tool_list_runs(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("list_runs", req)
}
fn tool_cancel_run(req: CallToolRequest) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("cancel_run", req)
}
fn tool_list_profiles(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("list_profiles", req)
}
fn tool_create_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("create_profile", req)
}
fn tool_update_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("update_profile", req)
}
fn tool_delete_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("delete_profile", req)
}
fn tool_validate_tls_profile(
    req: CallToolRequest,
) -> Pin<Box<dyn Future<Output = CallToolResponse> + Send>> {
    dispatch_tool("validate_tls_profile", req)
}

pub const DSL_SPEC: &str = include_str!("../../DSL_SPECIFICATION.md");

#[derive(Clone)]
pub enum McpTransport {
    Sse { host: String, port: u16 },
    Stdio,
}

#[derive(Clone)]
pub enum McpBackend {
    Embedded {
        sled: Arc<SledStore>,
        profiles: Arc<SledProfileStore>,
        testcases: Arc<SledTestCaseStore>,
        postgres: Arc<RwLock<Option<Arc<PostgresStore>>>>,
        limiter: Arc<RunLimiter>,
        prometheus: Option<Arc<PrometheusMetrics>>,
    },
    Remote {
        server_url: String,
        client: reqwest::Client,
    },
}

impl McpBackend {
    pub async fn handle_tool(&self, tool_name: &str, args: &HashMap<String, Value>) -> String {
        match tool_name {
            "get_dsl_specification" => DSL_SPEC.to_string(),
            "get_test_templates" => {
                let category = args
                    .get("category")
                    .and_then(|v| v.as_str())
                    .unwrap_or("all");
                build_templates_payload(category)
            }
            "validate_dsl" => match args.get("yaml_content").and_then(|v| v.as_str()) {
                Some(yaml_str) => {
                    let env_override = args.get("env").and_then(|v| v.as_str());
                    let strict_override = args.get("strict_variables").and_then(|v| v.as_bool());
                    self.validate_dsl(yaml_str, env_override, strict_override)
                        .await
                        .to_string()
                }
                None => json!({
                    "valid": false,
                    "errors": ["Missing required 'yaml_content' string argument."]
                })
                .to_string(),
            },
            "run_test" => {
                let Some(yaml_str) = args.get("yaml_content").and_then(|v| v.as_str()) else {
                    return json!({
                        "error": "Missing required 'yaml_content' string argument."
                    })
                    .to_string();
                };
                let wait = args.get("wait").and_then(|v| v.as_bool()).unwrap_or(true);
                let strict_variables = args.get("strict_variables").and_then(|v| v.as_bool());
                let env_override = args.get("env").and_then(|v| v.as_str());
                match self
                    .run_test(yaml_str, wait, strict_variables, env_override)
                    .await
                {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "get_run_results" => {
                let Some(run_id) = args.get("run_id").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'run_id' string argument." })
                        .to_string();
                };
                match self.get_run_results(run_id).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "list_runs" => {
                let filter = RunListFilter {
                    limit: args
                        .get("limit")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize),
                    offset: args
                        .get("offset")
                        .and_then(|v| v.as_u64())
                        .map(|n| n as usize),
                    namespace: args
                        .get("namespace")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    state: args
                        .get("state")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    env: args.get("env").and_then(|v| v.as_str()).map(str::to_string),
                    ..Default::default()
                };
                match self.list_runs(&filter).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "cancel_run" => {
                let Some(run_id) = args.get("run_id").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'run_id' string argument." })
                        .to_string();
                };
                match self.cancel_run(run_id).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "list_profiles" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let kind = args.get("kind").and_then(|v| v.as_str());
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.list_profiles(env, kind, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "create_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "error": "Missing required 'config' object argument." })
                        .to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.create_profile(env, kind, name, config, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "update_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "error": "Missing required 'config' object argument." })
                        .to_string();
                };
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.update_profile(env, kind, name, config, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "delete_profile" => {
                let env = args.get("env").and_then(|v| v.as_str());
                let Some(kind) = args.get("kind").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'kind' argument ('auth', 'tls', 'connections', or 'variables')." }).to_string();
                };
                let Some(name) = args.get("name").and_then(|v| v.as_str()) else {
                    return json!({ "error": "Missing required 'name' argument." }).to_string();
                };
                let force = args.get("force").and_then(|v| v.as_bool()).unwrap_or(false);
                let scope = args.get("scope").and_then(|v| v.as_str());
                match self.delete_profile(env, kind, name, force, scope).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "error": e.to_string() }).to_string(),
                }
            }
            "validate_tls_profile" => {
                let Some(config) = args.get("config").cloned() else {
                    return json!({ "valid": false, "error": "Missing required 'config' object argument." }).to_string();
                };
                match self.validate_tls_profile(config).await {
                    Ok(val) => val.to_string(),
                    Err(e) => json!({ "valid": false, "error": e.to_string() }).to_string(),
                }
            }
            other => {
                if let Some(out) =
                    crate::mcp::testcases::try_handle_testcase_tool(self, other, args).await
                {
                    return out;
                }
                json!({ "error": format!("Unknown tool: {}", other) }).to_string()
            }
        }
    }

    async fn validate_dsl(
        &self,
        yaml_str: &str,
        env_override: Option<&str>,
        strict_override: Option<bool>,
    ) -> Value {
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let raw = match crate::dsl::schema_check::parse_merged_yaml_value(yaml_str) {
                    Ok(val) => val,
                    Err(e) => {
                        return json!({
                            "valid": false,
                            "errors": [format!("YAML parse error: {}", e)],
                            "unknown_keys": []
                        });
                    }
                };
                let unknown_keys =
                    crate::dsl::schema_check::find_unknown_test_plan_keys_in_value(&raw);
                if !unknown_keys.is_empty() {
                    let errors: Vec<String> =
                        unknown_keys.iter().map(ToString::to_string).collect();
                    return json!({
                        "valid": false,
                        "errors": errors,
                        "unknown_keys": unknown_keys
                    });
                }

                let registry = ProfileRegistry::new(Some(Arc::clone(profiles)), None);
                match prepare_execution_plan(yaml_str, env_override, strict_override, &registry)
                    .await
                {
                    Ok((plan, exec, resolved)) => {
                        let mocked_steps = exec
                            .tasks
                            .iter()
                            .filter(|t| t.step_definition.mock.is_some())
                            .count();
                        let real_steps = exec.tasks.len().saturating_sub(mocked_steps);
                        json!({
                            "valid": true,
                            "test": plan.test,
                            "namespace": exec.namespace,
                            "env": exec.config.env,
                            "virtual_users": exec.config.virtual_users,
                            "mock_strategy": exec.config.mock_strategy,
                            "step_count": exec.tasks.len(),
                            "mocked_steps": mocked_steps,
                            "real_steps": real_steps,
                            "resolved_global_variables": resolved.non_secret_snapshot,
                            "secret_variable_names": resolved.secret_names,
                            "errors": [],
                            "unknown_keys": []
                        })
                    }
                    Err(err) => json!({
                        "valid": false,
                        "errors": [err.to_string()],
                        "unknown_keys": []
                    }),
                }
            }
            McpBackend::Remote { server_url, client } => {
                let mut payload = json!({ "yaml_content": yaml_str });
                if let Some(obj) = payload.as_object_mut() {
                    if let Some(e) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
                        obj.insert("env".to_string(), json!(e));
                    }
                    if let Some(strict) = strict_override {
                        obj.insert("strict_variables".to_string(), json!(strict));
                    }
                }
                match client
                    .post(format!(
                        "{}/api/v1/tests/validate",
                        server_url.trim_end_matches('/')
                    ))
                    .json(&payload)
                    .send()
                    .await
                {
                    Ok(resp) => match resp.json::<Value>().await {
                        Ok(val) => val,
                        Err(e) => json!({ "valid": false, "errors": [e.to_string()] }),
                    },
                    Err(e) => json!({ "valid": false, "errors": [e.to_string()] }),
                }
            }
        }
    }

    async fn run_test(
        &self,
        yaml_content: &str,
        wait: bool,
        strict_variables: Option<bool>,
        env_override: Option<&str>,
    ) -> Result<Value> {
        match self {
            McpBackend::Embedded {
                sled,
                profiles,
                postgres,
                limiter,
                prometheus,
                ..
            } => {
                let profile_registry =
                    Arc::new(ProfileRegistry::new(Some(Arc::clone(profiles)), None));
                let header = inspect_yaml_header(yaml_content)?;
                let effective_env = normalize_env(
                    env_override
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .or(header.env.as_deref()),
                );
                let resolver = CompositeSecretResolver::with_defaults();
                let resolved_vars = profile_registry
                    .resolve_variables(&effective_env, header.test_namespace.as_deref(), &resolver)
                    .await?;

                let test_plan = TestPlan::from_yaml_str_with_globals(
                    yaml_content,
                    &resolved_vars,
                    strict_variables,
                )?;
                let mut exec_plan = Compiler::compile(&test_plan)?;
                if let Some(strict) = strict_variables {
                    exec_plan.config.strict_variables = strict;
                }
                exec_plan.config.env = effective_env;
                validate_profile_references_with_vars(
                    &exec_plan,
                    &profile_registry,
                    Some(&resolved_vars),
                )?;
                let permit = limiter
                    .try_acquire(exec_plan.config.virtual_users)
                    .map_err(|e| anyhow::anyhow!("Concurrency limit exceeded: {}", e))?;

                let run_id = exec_plan.run_id.clone();
                let namespace = exec_plan.namespace.clone();
                let storage_plan = scrub_plan_for_storage(&exec_plan, &resolved_vars.secret_values);
                let plan_json = serde_json::to_string(&storage_plan)?;
                sled.store_run(&run_id, &plan_json)?;
                sled.store_run_yaml(&run_id, yaml_content)?;
                sled.set_run_state(&run_id, &serde_json::to_string(&RunState::Submitted)?)?;

                let pg_opt = postgres.read().await.clone();
                let sled_clone = sled.clone();
                let prom_opt = prometheus.clone();
                let resolved_arc = Arc::new(resolved_vars);

                if wait {
                    let _permit = permit;
                    let mut manager = RunManager::with_postgres(exec_plan, sled_clone, pg_opt)
                        .with_profiles(profile_registry)
                        .with_resolved_variables(resolved_arc);
                    if let Some(prom) = prom_opt {
                        manager = manager.with_prometheus(prom);
                    }
                    manager.execute().await?;
                    self.get_run_results(&run_id).await
                } else {
                    let run_id_bg = run_id.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let mut manager = RunManager::with_postgres(exec_plan, sled_clone, pg_opt)
                            .with_profiles(profile_registry)
                            .with_resolved_variables(resolved_arc);
                        if let Some(prom) = prom_opt {
                            manager = manager.with_prometheus(prom);
                        }
                        if let Err(e) = manager.execute().await {
                            error!(run_id = %run_id_bg, error = %format!("{e:#}"), "mcp background run failed");
                        }
                    });
                    Ok(json!({
                        "run_id": run_id,
                        "namespace": namespace,
                        "state": "Submitted"
                    }))
                }
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let submit_url = format!("{}/api/v1/tests/run", base);
                let mut payload = json!({ "yaml_content": yaml_content });
                if let Some(obj) = payload.as_object_mut() {
                    if let Some(strict) = strict_variables {
                        obj.insert("strict_variables".to_string(), json!(strict));
                    }
                    if let Some(env_name) = env_override.map(str::trim).filter(|s| !s.is_empty()) {
                        obj.insert("env".to_string(), json!(env_name));
                    }
                }
                let resp = client.post(&submit_url).json(&payload).send().await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Server returned {}: {}", status, body);
                }
                let submitted: Value = resp.json().await?;
                let run_id = submitted
                    .get("run_id")
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow::anyhow!("Missing run_id in server response"))?
                    .to_string();

                if !wait {
                    return Ok(submitted);
                }

                let status_url = format!("{}/api/v1/tests/runs/{}", base, run_id);
                let deadline = std::time::Instant::now() + Duration::from_secs(120);
                loop {
                    if std::time::Instant::now() > deadline {
                        anyhow::bail!("Timed out waiting for remote run {}", run_id);
                    }
                    let run_resp = client.get(&status_url).send().await?;
                    if run_resp.status().is_success() {
                        let run_json: Value = run_resp.json().await?;
                        let state_str = run_json
                            .get("state")
                            .map(|s| s.to_string())
                            .unwrap_or_default();
                        if state_str.contains("Completed")
                            || state_str.contains("Failed")
                            || state_str.contains("Cancelled")
                        {
                            break;
                        }
                    }
                    sleep(Duration::from_millis(250)).await;
                }

                self.get_run_results(&run_id).await
            }
        }
    }

    pub async fn get_run_results_public(&self, run_id: &str) -> Result<Value> {
        self.get_run_results(run_id).await
    }

    async fn get_run_results(&self, run_id: &str) -> Result<Value> {
        match self {
            McpBackend::Embedded { sled, .. } => {
                let plan_str = sled
                    .get_run(run_id)?
                    .ok_or_else(|| anyhow::anyhow!("Run '{}' not found", run_id))?;
                let plan_val: Value = serde_json::from_str(&plan_str).unwrap_or(Value::Null);
                let namespace = plan_val
                    .get("namespace")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();

                let state_str = sled
                    .get_run_state(run_id)?
                    .unwrap_or_else(|| "\"Unknown\"".to_string());
                let state_val: Value =
                    serde_json::from_str(&state_str).unwrap_or(Value::String(state_str));

                let meta_opt: Option<RunOperationalStats> = sled
                    .get_run_meta(run_id)?
                    .and_then(|s| serde_json::from_str(&s).ok());
                let raw_results = sled.get_run_results(run_id)?;
                let parsed: Vec<StepResult> = raw_results
                    .iter()
                    .filter_map(|r| serde_json::from_str(r).ok())
                    .collect();
                let summary = summarize_results_with_meta(&parsed, meta_opt.as_ref());

                Ok(json!({
                    "run_id": run_id,
                    "namespace": namespace,
                    "state": state_val,
                    "started_at": summary.started_at,
                    "completed_at": summary.completed_at,
                    "elapsed_ms": summary.elapsed_ms,
                    "resources": summary.resources,
                    "vu_stats": summary.vu_stats,
                    "summary": summary,
                    "results": parsed
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let run_resp = client
                    .get(format!("{}/api/v1/tests/runs/{}", base, run_id))
                    .send()
                    .await?;
                if !run_resp.status().is_success() {
                    anyhow::bail!("Run '{}' not found (HTTP {})", run_id, run_resp.status());
                }
                let run_val: Value = run_resp.json().await?;
                let summary_val: Value = client
                    .get(format!("{}/api/v1/tests/runs/{}/summary", base, run_id))
                    .send()
                    .await?
                    .json()
                    .await?;
                let results_val: Value = client
                    .get(format!("{}/api/v1/tests/runs/{}/results", base, run_id))
                    .send()
                    .await?
                    .json()
                    .await?;

                Ok(json!({
                    "run_id": run_id,
                    "namespace": run_val.get("plan").and_then(|p| p.get("namespace")).cloned().unwrap_or(Value::Null),
                    "state": run_val.get("state").cloned().unwrap_or(Value::Null),
                    "started_at": summary_val.get("started_at").or_else(|| run_val.get("started_at")).cloned().unwrap_or(Value::Null),
                    "completed_at": summary_val.get("completed_at").or_else(|| run_val.get("completed_at")).cloned().unwrap_or(Value::Null),
                    "elapsed_ms": summary_val.get("elapsed_ms").or_else(|| run_val.get("elapsed_ms")).cloned().unwrap_or(Value::Null),
                    "resources": summary_val.get("resources").or_else(|| run_val.get("resources")).cloned().unwrap_or(Value::Null),
                    "vu_stats": summary_val.get("vu_stats").or_else(|| run_val.get("vu_stats")).cloned().unwrap_or_else(|| Value::Array(Vec::new())),
                    "summary": summary_val,
                    "results": results_val
                }))
            }
        }
    }

    async fn list_runs(&self, filter: &RunListFilter) -> Result<Value> {
        let has_filter = filter.limit.is_some()
            || filter.offset.is_some()
            || filter.namespace.is_some()
            || filter.state.is_some()
            || filter.env.is_some();

        match self {
            McpBackend::Embedded { sled, .. } => {
                if has_filter {
                    let page = sled.list_runs_paginated(filter)?;
                    return Ok(json!({
                        "runs": page.items,
                        "items": page.items,
                        "total": page.total,
                        "limit": page.limit,
                        "offset": page.offset
                    }));
                }

                let run_ids = sled.list_runs()?;
                let mut entries = Vec::with_capacity(run_ids.len());
                for id in run_ids {
                    let namespace = sled
                        .get_run(&id)?
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                        .and_then(|v| {
                            v.get("namespace")
                                .and_then(|n| n.as_str())
                                .map(str::to_string)
                        })
                        .unwrap_or_default();
                    let state = sled
                        .get_run_state(&id)?
                        .and_then(|s| serde_json::from_str::<Value>(&s).ok())
                        .unwrap_or(Value::String("Unknown".to_string()));
                    entries.push(json!({
                        "run_id": id,
                        "namespace": namespace,
                        "state": state
                    }));
                }
                Ok(json!({ "runs": entries }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                if has_filter {
                    let mut url = reqwest::Url::parse(&format!("{}/api/v1/tests/runs", base))?;
                    {
                        let mut qp = url.query_pairs_mut();
                        if let Some(lim) = filter.limit {
                            qp.append_pair("limit", &lim.to_string());
                        }
                        if let Some(off) = filter.offset {
                            qp.append_pair("offset", &off.to_string());
                        }
                        if let Some(ref ns) = filter.namespace {
                            qp.append_pair("namespace", ns);
                        }
                        if let Some(ref st) = filter.state {
                            qp.append_pair("state", st);
                        }
                        if let Some(ref env) = filter.env {
                            qp.append_pair("env", env);
                        }
                    }
                    let page: Value = client
                        .get(url)
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    let items = page.get("items").cloned().unwrap_or_else(|| json!([]));
                    return Ok(json!({
                        "runs": items,
                        "items": page.get("items").cloned().unwrap_or_else(|| json!([])),
                        "total": page.get("total").cloned().unwrap_or_else(|| json!(0)),
                        "limit": page.get("limit").cloned().unwrap_or_else(|| json!(50)),
                        "offset": page.get("offset").cloned().unwrap_or_else(|| json!(0))
                    }));
                }

                let ids: Vec<String> = client
                    .get(format!("{}/api/v1/tests/runs", base))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let mut entries = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Ok(resp) = client
                        .get(format!("{}/api/v1/tests/runs/{}", base, id))
                        .send()
                        .await
                        && let Ok(val) = resp.json::<Value>().await
                    {
                        entries.push(json!({
                            "run_id": id,
                            "namespace": val.get("plan").and_then(|p| p.get("namespace")).cloned().unwrap_or(Value::Null),
                            "state": val.get("state").cloned().unwrap_or(Value::Null)
                        }));
                        continue;
                    }
                    entries.push(json!({ "run_id": id }));
                }
                Ok(json!({ "runs": entries }))
            }
        }
    }

    async fn cancel_run(&self, run_id: &str) -> Result<Value> {
        match self {
            McpBackend::Embedded { sled, .. } => {
                if sled.get_run(run_id)?.is_none() {
                    anyhow::bail!("Run '{}' not found", run_id);
                }
                sled.set_run_state(run_id, &serde_json::to_string(&RunState::Cancelled)?)?;
                Ok(json!({
                    "run_id": run_id,
                    "status": "Cancelled"
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let resp = client
                    .delete(format!("{}/api/v1/tests/runs/{}", base, run_id))
                    .send()
                    .await?;
                if !resp.status().is_success() {
                    let status = resp.status();
                    let body = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Failed to cancel run ({}): {}", status, body);
                }
                Ok(resp.json().await?)
            }
        }
    }

    async fn list_profiles(
        &self,
        env: Option<&str>,
        kind: Option<&str>,
        scope: Option<&str>,
    ) -> Result<Value> {
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let k_opt = kind.map(str::parse::<ProfileKind>).transpose()?;
                let mut out = Vec::new();
                if k_opt.is_none() || k_opt == Some(ProfileKind::Auth) {
                    for p in profiles.list_auth(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("auth"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Tls) {
                    for p in profiles.list_tls(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("tls"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Connections) {
                    for p in profiles.list_connections(env)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("connections"));
                        }
                        out.push(v);
                    }
                }
                if k_opt.is_none() || k_opt == Some(ProfileKind::Variables) {
                    for p in profiles.list_variables(env, scope)? {
                        let mut v = serde_json::to_value(p)?;
                        if let Some(obj) = v.as_object_mut() {
                            obj.insert("kind".to_string(), json!("variables"));
                        }
                        out.push(v);
                    }
                }
                Ok(json!({
                    "environments": profiles.list_environments()?,
                    "profiles": out
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let base = server_url.trim_end_matches('/');
                let envs: Vec<Value> = client
                    .get(format!("{base}/api/v1/environments"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                let target_envs: Vec<String> = match env {
                    Some(e) => vec![e.to_string()],
                    None => envs
                        .iter()
                        .filter_map(|e| e.get("name").and_then(|v| v.as_str()).map(str::to_string))
                        .collect(),
                };
                let kinds: Vec<ProfileKind> = match kind {
                    Some(k) => vec![k.parse()?],
                    None => vec![
                        ProfileKind::Auth,
                        ProfileKind::Tls,
                        ProfileKind::Connections,
                        ProfileKind::Variables,
                    ],
                };
                let mut out = Vec::new();
                for env_name in target_envs {
                    for k in &kinds {
                        let mut url =
                            format!("{base}/api/v1/environments/{env_name}/{}", k.as_str());
                        if *k == ProfileKind::Variables
                            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
                        {
                            url.push_str(&format!(
                                "?scope={}",
                                url::form_urlencoded::byte_serialize(sc.as_bytes())
                                    .collect::<String>()
                            ));
                        }
                        let resp = client.get(url).send().await?;
                        if resp.status().is_success() {
                            let arr: Vec<Value> = resp.json().await?;
                            for mut item in arr {
                                if let Some(obj) = item.as_object_mut() {
                                    obj.insert("kind".to_string(), json!(k.as_str()));
                                }
                                out.push(item);
                            }
                        }
                    }
                }
                Ok(json!({
                    "environments": envs,
                    "profiles": out
                }))
            }
        }
    }

    async fn create_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        mut config: Value,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        if kind == ProfileKind::Variables
            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = config.as_object_mut()
            && !obj.contains_key("scope")
        {
            obj.insert("scope".to_string(), json!(sc));
        }
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let view = match kind {
                    ProfileKind::Auth => {
                        let spec: AuthProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_auth(env, name, spec)?)?
                    }
                    ProfileKind::Tls => {
                        let spec: TlsProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_tls(env, name, spec)?)?
                    }
                    ProfileKind::Connections => {
                        let spec: ConnectionProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.create_connection(env, name, spec)?)?
                    }
                    ProfileKind::Variables => {
                        let spec = parse_mcp_variable_profile(config)?;
                        serde_json::to_value(profiles.create_variable(env, name, spec)?)?
                    }
                };
                Ok(view)
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                if let Some(obj) = config.as_object_mut() {
                    obj.insert("name".to_string(), json!(name));
                }
                let resp = client
                    .post(format!(
                        "{}/api/v1/environments/{env_name}/{}",
                        server_url.trim_end_matches('/'),
                        kind.as_str()
                    ))
                    .json(&config)
                    .send()
                    .await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn update_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        mut config: Value,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        if kind == ProfileKind::Variables
            && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
            && let Some(obj) = config.as_object_mut()
            && !obj.contains_key("scope")
        {
            obj.insert("scope".to_string(), json!(sc));
        }
        match self {
            McpBackend::Embedded { profiles, .. } => {
                let view = match kind {
                    ProfileKind::Auth => {
                        let spec: AuthProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_auth(env, name, spec)?)?
                    }
                    ProfileKind::Tls => {
                        let spec: TlsProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_tls(env, name, spec)?)?
                    }
                    ProfileKind::Connections => {
                        let spec: ConnectionProfile = serde_json::from_value(config)?;
                        serde_json::to_value(profiles.update_connection(env, name, spec)?)?
                    }
                    ProfileKind::Variables => {
                        let spec = parse_mcp_variable_profile(config)?;
                        serde_json::to_value(profiles.update_variable(env, scope, name, spec)?)?
                    }
                };
                Ok(view)
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                let mut url = format!(
                    "{}/api/v1/environments/{env_name}/{}/{name}",
                    server_url.trim_end_matches('/'),
                    kind.as_str()
                );
                if kind == ProfileKind::Variables
                    && let Some(sc) = scope
                        .or_else(|| config.get("scope").and_then(|v| v.as_str()))
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "?scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.put(url).json(&config).send().await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn delete_profile(
        &self,
        env: Option<&str>,
        kind_raw: &str,
        name: &str,
        force: bool,
        scope: Option<&str>,
    ) -> Result<Value> {
        let kind: ProfileKind = kind_raw.parse()?;
        match self {
            McpBackend::Embedded { profiles, .. } => {
                if kind == ProfileKind::Variables {
                    profiles.delete_variable(env, scope, name)?;
                } else {
                    profiles.delete(env, kind, name, force)?;
                }
                Ok(json!({
                    "deleted": true,
                    "env": env.unwrap_or("default"),
                    "kind": kind.as_str(),
                    "name": name
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let env_name = env.unwrap_or("default");
                let mut url = format!(
                    "{}/api/v1/environments/{env_name}/{}/{name}?force={force}",
                    server_url.trim_end_matches('/'),
                    kind.as_str()
                );
                if kind == ProfileKind::Variables
                    && let Some(sc) = scope.map(str::trim).filter(|s| !s.is_empty())
                {
                    url.push_str(&format!(
                        "&scope={}",
                        url::form_urlencoded::byte_serialize(sc.as_bytes()).collect::<String>()
                    ));
                }
                let resp = client.delete(url).send().await?;
                let status = resp.status();
                let text = resp.text().await?;
                if !status.is_success() {
                    anyhow::bail!("HTTP {}: {}", status.as_u16(), text);
                }
                Ok(serde_json::from_str(&text)?)
            }
        }
    }

    async fn validate_tls_profile(&self, config: Value) -> Result<Value> {
        match self {
            McpBackend::Embedded { .. } => {
                let tls: TlsProfile = serde_json::from_value(config)?;
                let meta = tls.validate()?;
                Ok(json!({
                    "valid": true,
                    "metadata": meta
                }))
            }
            McpBackend::Remote { server_url, client } => {
                let resp = client
                    .post(format!(
                        "{}/api/v1/profiles/validate-tls",
                        server_url.trim_end_matches('/')
                    ))
                    .json(&config)
                    .send()
                    .await?;
                let text = resp.text().await?;
                Ok(serde_json::from_str(&text)?)
            }
        }
    }
}

fn parse_mcp_variable_profile(val: Value) -> Result<VariableProfile> {
    if let Ok(profile) = serde_json::from_value::<VariableProfile>(val.clone()) {
        return Ok(profile);
    }
    let obj = serde_json::from_value::<VariableYamlObject>(val)?;
    let scope = if obj.scope.trim().is_empty() {
        "*".to_string()
    } else {
        obj.scope
    };
    let value = match obj.value {
        crate::profiles::VariableYamlValueField::Tagged(v) => v,
        crate::profiles::VariableYamlValueField::Scalar(s) => match s {
            crate::profiles::VariableYamlScalar::Bool(b) => crate::profiles::VariableValue::Bool(b),
            crate::profiles::VariableYamlScalar::Integer(n) => {
                crate::profiles::VariableValue::Integer(n)
            }
            crate::profiles::VariableYamlScalar::Float(f) => {
                crate::profiles::VariableValue::Float(f)
            }
            crate::profiles::VariableYamlScalar::String(st) => {
                crate::profiles::VariableValue::String(st)
            }
        },
    };
    Ok(VariableProfile {
        value,
        scope,
        secret: obj.secret,
        description: obj.description,
    })
}

pub fn validate_dsl_payload(yaml_str: &str) -> Value {
    let raw = match crate::dsl::schema_check::parse_merged_yaml_value(yaml_str) {
        Ok(val) => val,
        Err(e) => {
            return json!({
                "valid": false,
                "errors": [format!("YAML parse error: {}", e)],
                "unknown_keys": []
            });
        }
    };

    let unknown_keys = crate::dsl::schema_check::find_unknown_test_plan_keys_in_value(&raw);
    let mut errors: Vec<String> = unknown_keys.iter().map(ToString::to_string).collect();

    match serde_yaml::from_value::<TestPlan>(raw) {
        Ok(plan) => match Compiler::compile(&plan) {
            Ok(exec) if errors.is_empty() => {
                let mocked_steps = exec
                    .tasks
                    .iter()
                    .filter(|t| t.step_definition.mock.is_some())
                    .count();
                let real_steps = exec.tasks.len().saturating_sub(mocked_steps);
                json!({
                    "valid": true,
                    "test": plan.test,
                    "namespace": exec.namespace,
                    "virtual_users": exec.config.virtual_users,
                    "mock_strategy": exec.config.mock_strategy,
                    "step_count": exec.tasks.len(),
                    "mocked_steps": mocked_steps,
                    "real_steps": real_steps,
                    "errors": [],
                    "unknown_keys": []
                })
            }
            Ok(_) => json!({
                "valid": false,
                "test": plan.test,
                "errors": errors,
                "unknown_keys": unknown_keys
            }),
            Err(e) => {
                errors.push(format!("Compilation error: {}", e));
                json!({
                    "valid": false,
                    "test": plan.test,
                    "errors": errors,
                    "unknown_keys": unknown_keys
                })
            }
        },
        Err(e) => {
            errors.push(format!("YAML parse error: {}", e));
            json!({
                "valid": false,
                "errors": errors,
                "unknown_keys": unknown_keys
            })
        }
    }
}

pub fn build_templates_payload(category: &str) -> String {
    let guidance = "Sequence Diagram / Business Case Mapping Guide:\n\
        1. Map each actor-to-service arrow to a step in `scenario:`.\n\
        2. For unimplemented/pre-implementation services, set `config.mock_strategy: required` (or `auto`) and define `mock.response` or stateful `mock.responses`.\n\
        3. Use `extract:` to pass IDs/tokens across arrows (`${var}`) and `validate:` for business assertions.\n\
        4. Use `on_success`/`on_failure` for alternative flows and `mock.behavior.error_rate` + `retry` for resilience/load tests.\n\
        5. Always call `validate_dsl` before `run_test`.";

    let pre_impl_yaml = r#"test: orders.pre_implementation_checkout
description: Pre-implementation checkout sequence with mocked Inventory and Payment services
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 1
  timeout: 30s
scenario:
  - name: reserve_inventory
    protocol: https
    endpoint: /api/inventory/reserve
    method: POST
    body:
      sku: "SKU-100"
      quantity: 2
    mock:
      response:
        status: 200
        body:
          reservationId: "${$faker.uuid()}"
          reservedQuantity: "${$request.body.quantity}"
          available: true
    extract:
      reservationId: response.body.reservationId
    validate:
      - response.status == 200
      - json.available == true
    on_failure: release_inventory

  - name: charge_payment
    protocol: https
    endpoint: /api/payments/charge
    method: POST
    body:
      reservationId: "${reservationId}"
      amount: 149.99
    mock:
      responses:
        - status: 200
          body:
            transactionId: "${$faker.uuid()}"
            status: "approved"
            amount: "${$request.body.amount}"
      on_exhausted: repeat_last
    extract:
      transactionId: response.body.transactionId
    validate:
      - response.status == 200
      - json.status == "approved"
    on_failure: release_inventory

  - name: release_inventory
    protocol: script
    script: |
      context.compensated = "true";
"#;

    let functional_yaml = r#"test: orders.functional_flow
description: Functional API verification with Rhai transformation and branching
config:
  mock_strategy: auto
  virtual_users: 1
  timeout: 30s
scenario:
  - name: create_quote
    protocol: http
    endpoint: http://localhost:8081/api/quotes
    method: POST
    body:
      amount: 200
    mock:
      response:
        status: 201
        body:
          quoteId: "${$faker.uuid()}"
          subtotal: "${$request.body.amount}"
    extract:
      quoteId: json.quoteId
      subtotal: json.subtotal
    validate:
      - response.status == 201

  - name: apply_discount
    protocol: script
    script: |
      let sub = parse_int(context.subtotal);
      let final_total = sub - 25;
      context.final_total = final_total.to_string();
    on_success: confirm_order

  - name: confirm_order
    protocol: http
    endpoint: http://localhost:8081/api/orders
    method: POST
    body:
      quoteId: "${quoteId}"
      total: "${final_total}"
    mock:
      response:
        status: 200
        body:
          confirmed: true
          orderId: "${$faker.uuid()}"
    validate:
      - response.status == 200
      - json.confirmed == true
"#;

    let load_chaos_yaml = r#"test: payments.load_chaos_resilience
description: Multi-VU load and chaos test validating retry recovery
config:
  mode: realtime
  mock_strategy: required
  virtual_users: 10
  duration: 30s
  step_timeout: 5s
scenario:
  - name: flaky_gateway
    protocol: https
    endpoint: /api/gateway/authorize
    method: POST
    retry:
      max_attempts: 4
      backoff: exponential
      delay: 20ms
    mock:
      behavior:
        error_rate: 0.25
        error_response:
          status: 503
          body:
            error: "Service Unavailable"
        latency:
          distribution: uniform
          min: 10ms
          max: 40ms
      response:
        status: 200
        body:
          authorized: true
          authCode: "${$faker.uuid()}"
    validate:
      - response.status == 200
      - json.authorized == true
"#;

    let multi_protocol_yaml = r#"test: orders.multi_protocol_e2e
description: End-to-end HTTP -> Postgres -> Kafka -> Cassandra validation
config:
  mock_strategy: auto
  virtual_users: 1
  timeout: 30s
scenario:
  - name: place_order_http
    protocol: http
    endpoint: http://localhost:8082/post
    method: POST
    body:
      orderId: "${$faker.uuid()}"
    extract:
      orderId: json.json.orderId
    validate:
      - response.status == 200

  - name: verify_postgres
    protocol: postgres
    connection: "postgres://user:pass@localhost:5432/evento_db"
    query: "SELECT 1 AS ok"
    validate:
      - json.row_count > 0

  - name: emit_kafka_event
    protocol: kafka
    connection: "localhost:9092"
    topic: "orders.placed"
    body:
      orderId: "${orderId}"
"#;

    let payload = match category {
        "pre_implementation_mock" => json!({
            "guidance": guidance,
            "templates": { "pre_implementation_mock": pre_impl_yaml }
        }),
        "functional" => json!({
            "guidance": guidance,
            "templates": { "functional": functional_yaml }
        }),
        "load" | "chaos" => json!({
            "guidance": guidance,
            "templates": { "load_chaos": load_chaos_yaml }
        }),
        "multi_protocol" => json!({
            "guidance": guidance,
            "templates": { "multi_protocol": multi_protocol_yaml }
        }),
        _ => json!({
            "guidance": guidance,
            "templates": {
                "pre_implementation_mock": pre_impl_yaml,
                "functional": functional_yaml,
                "load_chaos": load_chaos_yaml,
                "multi_protocol": multi_protocol_yaml
            }
        }),
    };

    payload.to_string()
}

pub struct McpServer {
    transport: McpTransport,
    backend: Arc<McpBackend>,
    auth: Arc<ServerAuthConfig>,
}

impl McpServer {
    pub fn new(transport: McpTransport, backend: McpBackend) -> Self {
        Self {
            transport,
            backend: Arc::new(backend),
            auth: Arc::new(ServerAuthConfig::disabled()),
        }
    }

    /// Attaches opt-in Bearer / OIDC JWT authentication to MCP SSE transport.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<ServerAuthConfig>) -> Self {
        self.auth = auth;
        self
    }

    pub async fn start(&self) -> Result<()> {
        let get_spec_tool = Tool {
            name: "get_dsl_specification".to_string(),
            description: Some("Retrieve the full Evento eDSL specification (RFC) to generate valid functional, load, and pre-implementation mocked tests.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {}
            }),
            annotations: None,
        };

        let get_templates_tool = Tool {
            name: "get_test_templates".to_string(),
            description: Some("Retrieve starter eDSL templates and sequence-diagram mapping guidance for functional, load, chaos, multi_protocol, or pre_implementation_mock scenarios.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "category": {
                        "type": "string",
                        "enum": ["all", "pre_implementation_mock", "functional", "load", "chaos", "multi_protocol"],
                        "description": "Optional template category filter (defaults to 'all')."
                    }
                }
            }),
            annotations: None,
        };

        let validate_dsl_tool = Tool {
            name: "validate_dsl".to_string(),
            description: Some("Parse and compile an Evento YAML test plan to verify syntax, durations, branch targets, profile references, and mock strategy without executing requests.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "yaml_content": {
                        "type": "string",
                        "description": "Raw YAML string representing the Evento test plan."
                    },
                    "env": {
                        "type": "string",
                        "description": "Optional environment namespace override for validating profile references and global variables."
                    },
                    "strict_variables": {
                        "type": "boolean",
                        "description": "Optional strict variable check override for validation."
                    }
                },
                "required": ["yaml_content"]
            }),
            annotations: None,
        };

        let run_test_tool = Tool {
            name: "run_test".to_string(),
            description: Some("Submit and execute an Evento YAML test plan (functional, load, or pre-implementation mocked) and return run_id, summary metrics, and step-level context telemetry.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "yaml_content": {
                        "type": "string",
                        "description": "Raw YAML string representing the Evento test plan."
                    },
                    "wait": {
                        "type": "boolean",
                        "description": "Whether to wait for completion and return summary/results (default: true)."
                    },
                    "strict_variables": {
                        "type": "boolean",
                        "description": "Fail steps cleanly when any ${...} interpolation expression is unresolved (overrides config.strict_variables)."
                    },
                    "env": {
                        "type": "string",
                        "description": "Optional environment namespace override (e.g. 'dev', 'stage', 'prod')."
                    }
                },
                "required": ["yaml_content"]
            }),
            annotations: None,
        };

        let get_run_results_tool = Tool {
            name: "get_run_results".to_string(),
            description: Some("Fetch state, latency/error summary, and step-level context_before/context_after results for a test run.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "run_id": {
                        "type": "string",
                        "description": "The UUID of the test run."
                    }
                },
                "required": ["run_id"]
            }),
            annotations: None,
        };

        let list_runs_tool = Tool {
            name: "list_runs".to_string(),
            description: Some(
                "List recorded test runs with optional newest-first pagination and filtering (limit, offset, namespace, state, env)."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "limit": { "type": "integer", "description": "Maximum items to return (1..=500, default 50)." },
                    "offset": { "type": "integer", "description": "Zero-based pagination offset." },
                    "namespace": { "type": "string", "description": "Filter by exact or base namespace prefix." },
                    "state": { "type": "string", "description": "Filter by state: submitted, running, completed, failed, cancelled, or active." },
                    "env": { "type": "string", "description": "Filter by profile environment namespace (e.g. default, dev, stage)." }
                }
            }),
            annotations: None,
        };

        let cancel_run_tool = Tool {
            name: "cancel_run".to_string(),
            description: Some("Cancel a running test by run_id.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "run_id": {
                        "type": "string",
                        "description": "The UUID of the test run to cancel."
                    }
                },
                "required": ["run_id"]
            }),
            annotations: None,
        };

        let list_profiles_tool = Tool {
            name: "list_profiles".to_string(),
            description: Some(
                "List environment namespaces and secret-masked auth, TLS, connection, and variable profiles."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "env": { "type": "string", "description": "Optional environment filter (e.g. 'dev', 'stage', 'default')." },
                    "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"], "description": "Optional profile kind filter." },
                    "scope": { "type": "string", "description": "Optional variable scope filter when kind is 'variables' (e.g. '*', 'payments')." }
                }
            }),
            annotations: None,
        };

        let create_profile_tool = Tool {
            name: "create_profile".to_string(),
            description: Some(
                "Create an auth, TLS, connection, or variable profile in an environment namespace."
                    .to_string(),
            ),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                    "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"] },
                    "name": { "type": "string", "description": "Unique profile or variable name." },
                    "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' (defaults to '*')." },
                    "config": { "type": "object", "description": "Profile configuration payload." }
                },
                "required": ["kind", "name", "config"]
            }),
            annotations: None,
        };

        let update_profile_tool = Tool {
            name: "update_profile".to_string(),
            description: Some("Update an existing auth, TLS, connection, or variable profile (preserves existing secrets when omitted or '[REDACTED]').".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                    "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"] },
                    "name": { "type": "string", "description": "Profile or variable name." },
                    "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' (defaults to '*')." },
                    "config": { "type": "object", "description": "Updated profile configuration payload." }
                },
                "required": ["kind", "name", "config"]
            }),
            annotations: None,
        };

        let delete_profile_tool = Tool {
            name: "delete_profile".to_string(),
            description: Some("Delete an auth, TLS, connection, or variable profile. Fails with conflict listing referencers unless force=true.".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "env": { "type": "string", "description": "Environment namespace (defaults to 'default')." },
                    "kind": { "type": "string", "enum": ["auth", "tls", "connections", "variables"] },
                    "name": { "type": "string", "description": "Profile or variable name." },
                    "scope": { "type": "string", "description": "Optional dotted variable scope when kind is 'variables' (defaults to '*')." },
                    "force": { "type": "boolean", "description": "Force delete even if referenced by connections." }
                },
                "required": ["kind", "name"]
            }),
            annotations: None,
        };

        let validate_tls_profile_tool = Tool {
            name: "validate_tls_profile".to_string(),
            description: Some("Validate a TLS/mTLS profile (PEM parsing, private-key-to-cert cryptographic verification, and X.509 subject/expiry inspection).".to_string()),
            input_schema: json!({
                "type": "object",
                "properties": {
                    "config": { "type": "object", "description": "TlsProfile configuration payload." }
                },
                "required": ["config"]
            }),
            annotations: None,
        };

        *backend_slot().write().await = Some(self.backend.clone());

        let mut builder = Server::builder(
            "evento-mcp".to_string(),
            env!("CARGO_PKG_VERSION").to_string(),
            mcp_core::types::LATEST_PROTOCOL_VERSION,
        )
        .set_capabilities(ServerCapabilities {
            tools: Some(mcp_core::types::ToolCapabilities {
                list_changed: Some(false),
            }),
            ..Default::default()
        })
        .register_tool(get_spec_tool, tool_get_dsl_specification)
        .register_tool(get_templates_tool, tool_get_test_templates)
        .register_tool(validate_dsl_tool, tool_validate_dsl)
        .register_tool(run_test_tool, tool_run_test)
        .register_tool(get_run_results_tool, tool_get_run_results)
        .register_tool(list_runs_tool, tool_list_runs)
        .register_tool(cancel_run_tool, tool_cancel_run)
        .register_tool(list_profiles_tool, tool_list_profiles)
        .register_tool(create_profile_tool, tool_create_profile)
        .register_tool(update_profile_tool, tool_update_profile)
        .register_tool(delete_profile_tool, tool_delete_profile)
        .register_tool(validate_tls_profile_tool, tool_validate_tls_profile);
        for (tool, handler) in crate::mcp::testcases::testcase_tool_registrations() {
            builder = builder.register_tool(tool, handler);
        }
        let protocol = builder.build();

        match &self.transport {
            McpTransport::Sse { host, port } => {
                if self.auth.is_enabled() {
                    start_authenticated_sse_proxy(
                        host.clone(),
                        *port,
                        protocol,
                        Arc::clone(&self.auth),
                    )
                    .await?;
                } else {
                    info!(
                        "Starting Evento MCP SSE server on http://{}:{}/sse",
                        host, port
                    );
                    let transport = ServerSseTransport::new(host.clone(), *port, protocol);
                    Server::start(transport).await?;
                }
            }
            McpTransport::Stdio => {
                info!("Starting Evento MCP Stdio server");
                let transport = ServerStdioTransport::new(protocol);
                Server::start(transport).await?;
            }
        }

        Ok(())
    }
}

struct McpProxyState {
    upstream_port: u16,
    auth: Arc<ServerAuthConfig>,
    client: reqwest::Client,
}

async fn proxy_mcp_sse_request(
    req: actix_web::HttpRequest,
    body: actix_web::web::Bytes,
    state: actix_web::web::Data<McpProxyState>,
) -> actix_web::HttpResponse {
    use actix_web::{HttpResponse, http::header};
    use futures_util::StreamExt as _;

    let auth_header = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok());
    if let Err(reason) = state.auth.verify_bearer(auth_header).await {
        return HttpResponse::Unauthorized()
            .insert_header((header::WWW_AUTHENTICATE, "Bearer"))
            .json(json!({
                "error": reason,
                "code": "unauthorized"
            }));
    }

    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or(req.path());
    let target = format!("http://127.0.0.1:{}{}", state.upstream_port, path_and_query);
    let method = reqwest::Method::from_bytes(req.method().as_str().as_bytes())
        .unwrap_or(reqwest::Method::GET);

    let mut builder = state.client.request(method, &target);
    for (name, val) in req.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "host" | "connection" | "content-length" | "transfer-encoding" | "authorization"
        ) {
            continue;
        }
        if let Ok(v) = val.to_str() {
            builder = builder.header(name.as_str(), v);
        }
    }
    if !body.is_empty() {
        builder = builder.body(body.to_vec());
    }

    let upstream = match builder.send().await {
        Ok(resp) => resp,
        Err(e) => {
            return HttpResponse::BadGateway().json(json!({
                "error": format!("MCP upstream proxy error: {e}"),
                "code": "mcp_upstream_error"
            }));
        }
    };

    let status = actix_web::http::StatusCode::from_u16(upstream.status().as_u16())
        .unwrap_or(actix_web::http::StatusCode::BAD_GATEWAY);
    let mut out = HttpResponse::build(status);
    for (name, val) in upstream.headers() {
        let lower = name.as_str().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "connection" | "transfer-encoding" | "content-length"
        ) {
            continue;
        }
        if let Ok(v) = val.to_str() {
            out.insert_header((name.as_str(), v));
        }
    }
    let stream = upstream
        .bytes_stream()
        .map(|chunk| chunk.map_err(actix_web::error::ErrorBadGateway));
    out.streaming(stream)
}

async fn start_authenticated_sse_proxy(
    host: String,
    port: u16,
    protocol: mcp_core::protocol::Protocol,
    auth: Arc<ServerAuthConfig>,
) -> Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let internal_port = listener.local_addr()?.port();
    drop(listener);

    let inner_handle = tokio::spawn(async move {
        let transport = ServerSseTransport::new("127.0.0.1".to_string(), internal_port, protocol);
        if let Err(e) = Server::start(transport).await {
            error!("Internal MCP SSE transport failed: {}", e);
        }
    });

    // Wait briefly until internal ServerSseTransport begins accepting TCP connections
    for _ in 0..40 {
        if tokio::net::TcpStream::connect(("127.0.0.1", internal_port))
            .await
            .is_ok()
        {
            break;
        }
        sleep(Duration::from_millis(25)).await;
    }

    crate::telemetry::ensure_rustls_crypto_provider();
    let client = reqwest::Client::builder()
        .use_rustls_tls()
        .no_proxy()
        .build()?;
    let state = actix_web::web::Data::new(McpProxyState {
        upstream_port: internal_port,
        auth,
        client,
    });

    info!(
        "Starting authenticated Evento MCP SSE proxy on http://{}:{}/sse",
        host, port
    );

    let srv = actix_web::HttpServer::new(move || {
        actix_web::App::new()
            .app_data(state.clone())
            .default_service(actix_web::web::to(proxy_mcp_sse_request))
    })
    .bind((host.as_str(), port))?
    .run();
    let server_res = srv.await;

    inner_handle.abort();
    server_res?;
    Ok(())
}
