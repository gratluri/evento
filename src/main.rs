use anyhow::Result;
use clap::Parser;
use cli::parser::{Cli, Commands, McpTransportArg, OutputFormat};
use dsl::dsl_parser::TestPlan;
use engine::compiler::Compiler;
use engine::config::StorageConfig;
use engine::manager::RunManager;
use engine::state::{RunOperationalStats, RunState, StepResult};
use engine::storage::postgres_store::PostgresStore;
use engine::storage::sled_store::SledStore;
use mcp::server::{McpBackend, McpServer, McpTransport, validate_dsl_payload};
use metrics::summarize_results_with_meta;
use std::fs;
use std::process;
use std::sync::Arc;
use tokio::sync::RwLock;

pub mod admin;
pub mod cli;
pub mod dsl;
pub mod engine;
pub mod mcp;
pub mod metrics;
pub mod protocols;
pub mod simulator;
pub mod telemetry;

struct EphemeralDir(std::path::PathBuf);

impl EphemeralDir {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!("evento-run-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for EphemeralDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    // CRITICAL: When MCP runs over stdio, stdout is reserved strictly for JSON-RPC frames.
    let is_stdio_mcp = matches!(
        cli.command,
        Commands::Mcp {
            transport: McpTransportArg::Stdio,
            ..
        }
    );

    let defaults = telemetry::TelemetryConfig::default();
    let log_format = match cli.log_format {
        Some(cli::parser::LogFormatArg::Json) => telemetry::LogFormat::Json,
        Some(cli::parser::LogFormatArg::Text) => telemetry::LogFormat::Text,
        None => defaults.log_format,
    };
    let telemetry_guard = telemetry::init_telemetry(telemetry::TelemetryConfig {
        service_name: defaults.service_name,
        log_format,
        writer: if is_stdio_mcp {
            telemetry::LogWriter::Stderr
        } else {
            telemetry::LogWriter::Stdout
        },
        otlp_endpoint: cli.otlp_endpoint.clone().or(defaults.otlp_endpoint),
    })?;

    match cli.command {
        Commands::Run {
            plan,
            format,
            data_dir,
            strict_vars,
        } => {
            let raw_yaml = std::fs::read_to_string(&plan)?;
            let test_plan = TestPlan::from_yaml_str(&raw_yaml)?;
            let mut exec_plan = Compiler::compile(&test_plan)?;
            if strict_vars {
                exec_plan.config.strict_variables = true;
            }
            let run_id = exec_plan.run_id.clone();
            let namespace = exec_plan.namespace.clone();

            let _ephemeral_guard;
            let mut config = StorageConfig::default();
            if let Some(dir) = data_dir {
                config.data_dir = dir;
            } else {
                let temp = EphemeralDir::new()?;
                config.data_dir = temp.0.clone();
                _ephemeral_guard = temp;
            }

            let store = Arc::new(SledStore::new(&config)?);
            store.store_run(&run_id, &serde_json::to_string(&exec_plan)?)?;
            store.store_run_yaml(&run_id, &raw_yaml)?;
            store.set_run_state(&run_id, &serde_json::to_string(&RunState::Submitted)?)?;

            let manager = RunManager::new(exec_plan, store.clone());
            manager.execute().await?;

            let raw_state = store
                .get_run_state(&run_id)?
                .unwrap_or_else(|| "\"Unknown\"".to_string());
            let run_state: RunState =
                serde_json::from_str(&raw_state).unwrap_or(RunState::Failed(raw_state));
            let meta_opt: Option<RunOperationalStats> = store
                .get_run_meta(&run_id)?
                .and_then(|raw| serde_json::from_str(&raw).ok());
            let parsed_results: Vec<StepResult> = store
                .get_run_results(&run_id)?
                .into_iter()
                .filter_map(|r| serde_json::from_str(&r).ok())
                .collect();
            let summary = summarize_results_with_meta(&parsed_results, meta_opt.as_ref());

            let failed = matches!(run_state, RunState::Failed(_))
                || summary.business_rules.iter().any(|r| !r.passed)
                || (summary.business_rules.is_empty() && summary.unrecovered_failures > 0);

            match format {
                OutputFormat::Json => {
                    let payload = serde_json::json!({
                        "run_id": run_id,
                        "namespace": namespace,
                        "state": run_state,
                        "started_at": summary.started_at,
                        "completed_at": summary.completed_at,
                        "elapsed_ms": summary.elapsed_ms,
                        "resources": summary.resources,
                        "vu_stats": summary.vu_stats,
                        "summary": summary,
                        "results": parsed_results,
                    });
                    println!("{}", serde_json::to_string_pretty(&payload)?);
                }
                OutputFormat::Pretty => {
                    println!("Run ID:    {}", run_id);
                    println!("Namespace: {}", namespace);
                    println!("State:     {:?}", run_state);
                    if let Some(elapsed) = summary.elapsed_ms {
                        println!(
                            "Duration:  {}ms (throughput={:.2} steps/sec)",
                            elapsed,
                            summary.throughput_steps_per_sec.unwrap_or(0.0)
                        );
                    }
                    println!(
                        "Steps:     {} total | {} passed | {} failed ({} unrecovered, {:.1}% attempt error rate)",
                        summary.total_steps,
                        summary.passed_steps,
                        summary.failed_steps,
                        summary.unrecovered_failures,
                        summary.error_rate * 100.0
                    );
                    println!(
                        "Latency:   min={}ms avg={:.1}ms p50={}ms p95={}ms p99={}ms max={}ms",
                        summary.min_latency_ms,
                        summary.avg_latency_ms,
                        summary.p50_latency_ms,
                        summary.p95_latency_ms,
                        summary.p99_latency_ms,
                        summary.max_latency_ms
                    );
                    if let Some(res) = &summary.resources {
                        println!(
                            "Resources: cpu avg={:.1}% peak={:.1}% | rss avg={:.1}MB peak={:.1}MB | net rx={}B tx={}B",
                            res.avg_cpu_pct,
                            res.peak_cpu_pct,
                            res.avg_rss_mb,
                            res.peak_rss_mb,
                            res.net_rx_bytes,
                            res.net_tx_bytes
                        );
                    }
                    if !summary.custom_metrics.is_empty() {
                        println!("Custom Metrics:");
                        for cm in &summary.custom_metrics {
                            println!(
                                "  - {}: count={} sum={:.2} avg={:.4} min={:.2} max={:.2}",
                                cm.name, cm.count, cm.sum, cm.avg, cm.min, cm.max
                            );
                        }
                    }
                    if !summary.business_rules.is_empty() {
                        println!("Business Rules:");
                        for br in &summary.business_rules {
                            let status = if br.passed { "PASS" } else { "FAIL" };
                            println!(
                                "  - [{}] {} (actual={:?}, op={:?}, threshold={:?}{})",
                                status,
                                br.name,
                                br.actual_value,
                                br.operator,
                                br.threshold,
                                br.error
                                    .as_deref()
                                    .map(|e| format!(", error={e}"))
                                    .unwrap_or_default()
                            );
                        }
                    }
                    if !summary.failures.is_empty() {
                        println!("Failures:");
                        for f in &summary.failures {
                            println!(
                                "  - [VU {}] {} (attempt {}): {}",
                                f.vu_id, f.step_name, f.retry_attempt, f.reason
                            );
                        }
                    }
                }
            }

            if failed {
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Validate { plan } => {
            let content = fs::read_to_string(&plan)?;
            let validation = validate_dsl_payload(&content);
            println!("{}", serde_json::to_string_pretty(&validation)?);
            let valid = validation
                .get("valid")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            if !valid {
                drop(telemetry_guard);
                process::exit(1);
            }
        }
        Commands::Mcp {
            transport,
            host,
            port,
            server,
            data_dir,
        } => {
            let transport_cfg = match transport {
                McpTransportArg::Sse => McpTransport::Sse { host, port },
                McpTransportArg::Stdio => McpTransport::Stdio,
            };

            let backend = if let Some(server_url) = server {
                McpBackend::Remote {
                    server_url,
                    client: engine::context::build_http_client(false),
                }
            } else {
                let mut config = StorageConfig::default();
                if let Some(dir) = data_dir {
                    config.data_dir = dir;
                }
                let sled = Arc::new(SledStore::new(&config)?);
                let pg = if config.postgres_url.is_some() {
                    PostgresStore::new(&config).await.ok().map(Arc::new)
                } else {
                    None
                };
                let limiter = Arc::new(admin::server::RunLimiter::new(
                    config.max_concurrent_runs,
                    config.max_active_vus,
                ));
                McpBackend::Embedded {
                    sled,
                    postgres: Arc::new(RwLock::new(pg)),
                    limiter,
                }
            };

            let mcp_server = McpServer::new(transport_cfg, backend);
            mcp_server.start().await?;
        }
        Commands::Server {
            host,
            port,
            mcp_port,
            no_mcp,
            postgres_url,
            data_dir,
            max_concurrent_runs,
            max_active_vus,
        } => {
            let mut config = StorageConfig::default();
            if let Some(url) = postgres_url {
                let trimmed = url.trim().to_string();
                config.postgres_url = if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                };
            }
            if let Some(dir) = data_dir {
                config.data_dir = dir;
            }
            if let Some(max_runs) = max_concurrent_runs {
                config.max_concurrent_runs = max_runs.max(1);
            }
            if let Some(max_vus) = max_active_vus {
                config.max_active_vus = max_vus.max(1);
            }

            let embedded_mcp = if no_mcp { None } else { Some(mcp_port) };
            admin::server::start_admin_server(host, port, config, embedded_mcp).await?;
        }
    }

    Ok(())
}
