use crate::engine::state::{ExecutionPlan, RunState, StepResult};
use crate::engine::storage::AnalyticsStore;
use crate::engine::storage::postgres_store::PostgresStore;
use crate::engine::storage::sled_store::SledStore;
use crate::engine::worker::VuWorker;
use anyhow::Result;
use std::sync::Arc;
use tokio::task;
use tracing::{Instrument as _, info, warn};
use uuid::Uuid;

pub struct RunManager {
    pub plan: Arc<ExecutionPlan>,
    pub store: Arc<SledStore>,
    pub postgres: Option<Arc<PostgresStore>>,
}

impl RunManager {
    pub fn new(plan: ExecutionPlan, store: Arc<SledStore>) -> Self {
        Self {
            plan: Arc::new(plan),
            store,
            postgres: None,
        }
    }

    pub fn with_postgres(
        plan: ExecutionPlan,
        store: Arc<SledStore>,
        postgres: Option<Arc<PostgresStore>>,
    ) -> Self {
        Self {
            plan: Arc::new(plan),
            store,
            postgres,
        }
    }

    /// Spawns all virtual users and orchestrates the run
    #[tracing::instrument(
        name = "evento.run",
        skip(self),
        fields(
            run_id = %self.plan.run_id,
            namespace = %self.plan.namespace,
            virtual_users = self.plan.config.virtual_users
        )
    )]
    pub async fn execute(&self) -> Result<()> {
        let run_id = self.plan.run_id.clone();
        let parsed_run_uuid = Uuid::parse_str(&run_id).ok();

        // 1. Mark as Running
        let running_state = serde_json::to_string(&RunState::Running)?;
        self.store.set_run_state(&run_id, &running_state)?;

        info!(
            run_id = %run_id,
            namespace = %self.plan.namespace,
            virtual_users = self.plan.config.virtual_users,
            "starting test run"
        );

        if let (Some(pg), Some(uid)) = (&self.postgres, parsed_run_uuid)
            && let Err(e) = pg.insert_run(uid, &self.plan.namespace, "Running").await
        {
            warn!(
                run_id = %run_id,
                error = %format!("{e:#}"),
                "postgres insert_run failed; continuing with sled only"
            );
        }

        // 2. Spawn VU Workers
        let vus = self.plan.config.virtual_users;
        let mut handles = Vec::new();

        for vu_id in 0..vus {
            let plan_clone = self.plan.clone();
            let store_clone = self.store.clone();
            let parent_span = tracing::Span::current();

            let handle = task::spawn(
                async move {
                    let mut worker = VuWorker::new(vu_id, plan_clone, store_clone);

                    let timeout_duration =
                        std::time::Duration::from_millis(worker.plan.config.duration_ms);

                    let run_future = worker.run();
                    match tokio::time::timeout(timeout_duration, run_future).await {
                        Ok(Ok(None)) => Ok(()),
                        Ok(Ok(Some(failure_msg))) => Err(failure_msg),
                        Ok(Err(e)) => Err(format!("VU {} failed: {:?}", vu_id, e)),
                        Err(_) => Err(format!(
                            "VU {} timed out after {:?}",
                            vu_id, timeout_duration
                        )),
                    }
                }
                .instrument(parent_span),
            );
            handles.push(handle);
        }

        // 3. Wait for all VUs to complete and collect fatal worker errors
        let mut fatal_errors = Vec::new();
        for handle in handles {
            match handle.await {
                Ok(Ok(())) => {}
                Ok(Err(msg)) => fatal_errors.push(msg),
                Err(join_err) => fatal_errors.push(format!("VU task panicked: {}", join_err)),
            }
        }

        // 4. Determine terminal state (preserving Cancelled if already cancelled)
        let current_state = self.store.get_run_state(&run_id)?;
        let is_cancelled = current_state
            .as_deref()
            .map(|s| s.contains("Cancelled"))
            .unwrap_or(false);

        let terminal_status_str = if is_cancelled {
            "Cancelled".to_string()
        } else if !fatal_errors.is_empty() {
            let reason = fatal_errors.join("; ");
            let failed_state = serde_json::to_string(&RunState::Failed(reason.clone()))?;
            self.store.set_run_state(&run_id, &failed_state)?;
            format!("Failed: {}", reason)
        } else {
            let completed_state = serde_json::to_string(&RunState::Completed)?;
            self.store.set_run_state(&run_id, &completed_state)?;
            "Completed".to_string()
        };

        // 5. Export metrics and status to optional Postgres analytics sink
        info!(
            run_id = %run_id,
            status = %terminal_status_str,
            fatal_vu_errors = fatal_errors.len(),
            "test run finished"
        );

        if let (Some(pg), Some(uid)) = (&self.postgres, parsed_run_uuid) {
            if let Err(e) = pg.update_run_status(uid, &terminal_status_str).await {
                warn!(
                    run_id = %run_id,
                    error = %format!("{e:#}"),
                    "postgres update_run_status failed; sled remains authoritative"
                );
            } else if let Ok(raw_results) = self.store.get_run_results(&run_id) {
                for raw in raw_results {
                    if let Ok(step_res) = serde_json::from_str::<StepResult>(&raw) {
                        let name = if step_res.step_name.is_empty() {
                            step_res.task_id.as_str()
                        } else {
                            step_res.step_name.as_str()
                        };
                        if let Err(e) = pg
                            .insert_metric(uid, name, "latency_ms", step_res.latency_ms as f64)
                            .await
                        {
                            warn!(
                                run_id = %run_id,
                                error = %format!("{e:#}"),
                                "postgres insert_metric failed"
                            );
                            break;
                        }
                    }
                }
            }
        }

        Ok(())
    }
}
