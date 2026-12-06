use crate::engine::config::StorageConfig;
use crate::engine::storage::postgres_store::PostgresStore;
use crate::engine::storage::sled_store::SledStore;
use crate::mcp::server::{McpBackend, McpServer, McpTransport};
use crate::profiles::SledProfileStore;
use actix_web::{App, HttpResponse, HttpServer, Responder, get, http::header, web};
use anyhow::Result;
use rust_embed::Embed;
use serde::Serialize;
use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{error, info, warn};

#[derive(Serialize, Clone)]
pub struct SystemStatus {
    pub evento_core: String,
    pub sled_store: String,
    pub postgres_store: String,
    pub mcp_server: String,
    pub uptime_seconds: u64,
    pub version: String,
}

#[derive(Serialize, Clone)]
pub struct SystemMetricSnapshot {
    pub timestamp: u64,
    pub cpu_usage: f32,
    pub memory_used: u64,
    pub memory_total: u64,
    pub network_rx: u64,
    pub network_tx: u64,
    pub tasks_created: usize,
    pub tasks_completed: usize,
}

#[derive(Debug, Clone)]
pub struct LimitExceeded {
    pub reason: String,
    pub active_runs: usize,
    pub max_concurrent_runs: usize,
    pub active_vus: u32,
    pub max_active_vus: u32,
}

impl fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} (runs: {}/{}, vus: {}/{})",
            self.reason,
            self.active_runs,
            self.max_concurrent_runs,
            self.active_vus,
            self.max_active_vus
        )
    }
}

pub struct RunLimiter {
    pub max_concurrent_runs: usize,
    pub max_active_vus: u32,
    pub active_runs: AtomicUsize,
    pub active_vus: AtomicU32,
    guard: Mutex<()>,
}

impl RunLimiter {
    #[must_use]
    pub fn new(max_concurrent_runs: usize, max_active_vus: u32) -> Self {
        Self {
            max_concurrent_runs,
            max_active_vus,
            active_runs: AtomicUsize::new(0),
            active_vus: AtomicU32::new(0),
            guard: Mutex::new(()),
        }
    }

    pub fn try_acquire(
        self: &Arc<Self>,
        requested_vus: u32,
    ) -> std::result::Result<RunPermit, LimitExceeded> {
        let _lock = self.guard.lock().unwrap_or_else(|e| e.into_inner());
        let cur_runs = self.active_runs.load(Ordering::SeqCst);
        let cur_vus = self.active_vus.load(Ordering::SeqCst);

        if cur_runs >= self.max_concurrent_runs {
            return Err(LimitExceeded {
                reason: "Maximum concurrent runs reached".to_string(),
                active_runs: cur_runs,
                max_concurrent_runs: self.max_concurrent_runs,
                active_vus: cur_vus,
                max_active_vus: self.max_active_vus,
            });
        }

        if cur_vus.saturating_add(requested_vus) > self.max_active_vus {
            return Err(LimitExceeded {
                reason: format!("Requested {} VUs exceeds available capacity", requested_vus),
                active_runs: cur_runs,
                max_concurrent_runs: self.max_concurrent_runs,
                active_vus: cur_vus,
                max_active_vus: self.max_active_vus,
            });
        }

        self.active_runs.fetch_add(1, Ordering::SeqCst);
        self.active_vus.fetch_add(requested_vus, Ordering::SeqCst);

        Ok(RunPermit {
            limiter: Arc::clone(self),
            vus: requested_vus,
        })
    }
}

pub struct RunPermit {
    limiter: Arc<RunLimiter>,
    vus: u32,
}

impl Drop for RunPermit {
    fn drop(&mut self) {
        self.limiter.active_runs.fetch_sub(1, Ordering::SeqCst);
        self.limiter
            .active_vus
            .fetch_sub(self.vus, Ordering::SeqCst);
    }
}

pub struct AppState {
    pub status: Arc<RwLock<SystemStatus>>,
    pub metrics_history: Arc<RwLock<VecDeque<SystemMetricSnapshot>>>,
    pub sled: Arc<SledStore>,
    pub profiles: Arc<SledProfileStore>,
    pub postgres: Arc<RwLock<Option<Arc<PostgresStore>>>>,
    pub limiter: Arc<RunLimiter>,
}

#[get("/api/status")]
async fn status(data: web::Data<AppState>) -> impl Responder {
    let current_status = data.status.read().await.clone();
    HttpResponse::Ok().json(current_status)
}

#[derive(Embed)]
#[folder = "ui/dist"]
struct AdminUiAssets;

fn serve_embedded_index() -> HttpResponse {
    match AdminUiAssets::get("index.html") {
        Some(asset) => HttpResponse::Ok()
            .content_type("text/html; charset=utf-8")
            .insert_header((header::CACHE_CONTROL, "no-cache"))
            .body(asset.data.into_owned()),
        None => HttpResponse::ServiceUnavailable()
            .content_type("text/plain; charset=utf-8")
            .body(
                "Admin UI assets not built. Run: npm --prefix ui ci && npm --prefix ui run build",
            ),
    }
}

#[get("/")]
async fn index() -> impl Responder {
    serve_embedded_index()
}

#[get("/{tail:.*}")]
async fn serve_ui_asset(path: web::Path<String>) -> impl Responder {
    let raw = path.into_inner();
    let tail = raw.trim_start_matches('/');
    if tail.is_empty() {
        return serve_embedded_index();
    }
    if tail == "api" || tail.starts_with("api/") || tail == ".gitkeep" {
        return HttpResponse::NotFound().finish();
    }
    if let Some(asset) = AdminUiAssets::get(tail) {
        let mime = mime_guess::from_path(tail).first_or_octet_stream();
        let cache_control = if tail.starts_with("assets/") {
            "public, max-age=31536000, immutable"
        } else {
            "no-cache"
        };
        return HttpResponse::Ok()
            .content_type(mime.as_ref())
            .insert_header((header::CACHE_CONTROL, cache_control))
            .body(asset.data.into_owned());
    }

    let last_segment = tail.rsplit('/').next().unwrap_or("");
    if tail.starts_with("assets/") || last_segment.contains('.') {
        return HttpResponse::NotFound().finish();
    }

    serve_embedded_index()
}

pub fn configure_admin_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(status);
    crate::admin::api::configure_api_routes(cfg);
    cfg.service(index).service(serve_ui_asset);
}

pub async fn start_admin_server(
    host: String,
    port: u16,
    config: StorageConfig,
    mcp_port: Option<u16>,
) -> Result<()> {
    info!("Starting Evento Admin UI & API on http://{}:{}", host, port);

    let sled_store = Arc::new(SledStore::new(&config)?);
    let profile_store = Arc::new(SledProfileStore::new(sled_store.clone())?);
    let limiter = Arc::new(RunLimiter::new(
        config.max_concurrent_runs,
        config.max_active_vus,
    ));

    // Probe optional Postgres analytics store once at startup
    let (initial_pg, initial_pg_status) = match &config.postgres_url {
        Some(_) => match PostgresStore::new(&config).await {
            Ok(pg) => {
                info!("Connected to Postgres analytics store");
                (Some(Arc::new(pg)), "Green".to_string())
            }
            Err(e) => {
                warn!(
                    "Postgres unavailable at startup ({}); degrading gracefully to Sled-only",
                    e
                );
                (None, "Offline (Sled fallback)".to_string())
            }
        },
        None => {
            info!("No DATABASE_URL configured; running in local Sled-only mode");
            (None, "Disabled (Sled-only)".to_string())
        }
    };

    let postgres_handle = Arc::new(RwLock::new(initial_pg));

    let initial_mcp_status = if let Some(mp) = mcp_port {
        format!("Green (:{})", mp)
    } else {
        "Disabled".to_string()
    };

    let shared_status = Arc::new(RwLock::new(SystemStatus {
        evento_core: "Active".to_string(),
        sled_store: "Green".to_string(),
        postgres_store: initial_pg_status,
        mcp_server: initial_mcp_status,
        uptime_seconds: 0,
        version: env!("CARGO_PKG_VERSION").to_string(),
    }));

    // Spawn Simulator Server on port + 1
    let sim_store = sled_store.clone();
    let sim_port = port + 1;
    tokio::spawn(async move {
        if let Err(e) = crate::simulator::server::run_simulator(sim_port, sim_store).await {
            error!("Simulator server failed: {}", e);
        }
    });

    // Spawn Embedded MCP Server (SSE) if enabled
    if let Some(mp) = mcp_port {
        let mcp_backend = McpBackend::Embedded {
            sled: sled_store.clone(),
            profiles: profile_store.clone(),
            postgres: postgres_handle.clone(),
            limiter: limiter.clone(),
        };
        let mcp_host = host.clone();
        let mcp_status = shared_status.clone();
        tokio::spawn(async move {
            let server = McpServer::new(
                McpTransport::Sse {
                    host: mcp_host,
                    port: mp,
                },
                mcp_backend,
            );
            if let Err(e) = server.start().await {
                error!("Embedded MCP server failed: {}", e);
                let mut lock = mcp_status.write().await;
                lock.mcp_server = "Offline".to_string();
            }
        });
    }

    let metrics_history = Arc::new(RwLock::new(VecDeque::with_capacity(720)));

    let app_state = web::Data::new(AppState {
        status: shared_status.clone(),
        metrics_history: metrics_history.clone(),
        sled: sled_store.clone(),
        profiles: profile_store.clone(),
        postgres: postgres_handle.clone(),
        limiter: limiter.clone(),
    });

    // Spawn Background Health Monitor (reuses Postgres pool, never creates a pool per tick)
    let monitor_status = shared_status.clone();
    let monitor_config = config.clone();
    let monitor_pg = postgres_handle.clone();
    tokio::spawn(async move {
        let start_time = Instant::now();
        let mut interval = tokio::time::interval(Duration::from_millis(
            monitor_config.health_check_interval_ms,
        ));

        loop {
            interval.tick().await;
            let uptime = start_time.elapsed().as_secs();

            let sled_status = if monitor_config.sled_dir().exists() {
                "Green".to_string()
            } else {
                "Offline".to_string()
            };

            let pg_status = if monitor_config.postgres_url.is_some() {
                let existing = monitor_pg.read().await.clone();
                match existing {
                    Some(pg) => match pg.ping().await {
                        Ok(()) => "Green".to_string(),
                        Err(e) => {
                            warn!("Postgres health ping failed: {}", e);
                            *monitor_pg.write().await = None;
                            "Offline (Sled fallback)".to_string()
                        }
                    },
                    None => match PostgresStore::new(&monitor_config).await {
                        Ok(pg) => {
                            info!("Reconnected to Postgres analytics store");
                            *monitor_pg.write().await = Some(Arc::new(pg));
                            "Green".to_string()
                        }
                        Err(_) => "Offline (Sled fallback)".to_string(),
                    },
                }
            } else {
                "Disabled (Sled-only)".to_string()
            };

            let mut write_lock = monitor_status.write().await;
            write_lock.uptime_seconds = uptime;
            write_lock.sled_store = sled_status;
            write_lock.postgres_store = pg_status;
        }
    });

    // Spawn System Metrics Collector
    let monitor_metrics = metrics_history.clone();
    let monitor_store = sled_store.clone();
    tokio::spawn(async move {
        let mut sys = sysinfo::System::new_all();
        let mut networks = sysinfo::Networks::new_with_refreshed_list();
        let mut interval = tokio::time::interval(Duration::from_secs(10));

        loop {
            interval.tick().await;

            sys.refresh_cpu_usage();
            sys.refresh_memory();
            networks.refresh();

            let cpu_usage = sys.global_cpu_info().cpu_usage();
            let memory_used = sys.used_memory();
            let memory_total = sys.total_memory();

            let mut network_rx = 0;
            let mut network_tx = 0;
            for (_interface_name, data) in &networks {
                network_rx += data.received();
                network_tx += data.transmitted();
            }

            let mut tasks_created = 0;
            let mut tasks_completed = 0;
            if let Ok(runs) = monitor_store.list_runs() {
                tasks_created = runs.len();
                for run_id in runs {
                    if let Ok(Some(state)) = monitor_store.get_run_state(&run_id)
                        && (state.contains("Completed")
                            || state.contains("Failed")
                            || state.contains("Cancelled"))
                    {
                        tasks_completed += 1;
                    }
                }
            }

            let timestamp = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or(0);

            let mut metrics_lock = monitor_metrics.write().await;
            if metrics_lock.len() >= 720 {
                metrics_lock.pop_front();
            }
            metrics_lock.push_back(SystemMetricSnapshot {
                timestamp,
                cpu_usage,
                memory_used,
                memory_total,
                network_rx,
                network_tx,
                tasks_created,
                tasks_completed,
            });
        }
    });

    HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .configure(configure_admin_routes)
    })
    .bind((host.as_str(), port))?
    .run()
    .await?;

    if let Err(e) = sled_store.flush() {
        warn!("Failed to flush Sled store on shutdown: {}", e);
    } else {
        info!("Flushed Sled store cleanly on shutdown");
    }

    Ok(())
}
