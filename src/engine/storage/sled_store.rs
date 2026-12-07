use crate::engine::config::StorageConfig;
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// Normalized summary item returned by paginated `GET /api/v1/tests/runs` and MCP `list_runs`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunListItem {
    pub run_id: String,
    pub namespace: String,
    pub env: String,
    pub state: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elapsed_ms: Option<u64>,
    pub replayable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub test_case_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suite_run_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schedule_id: Option<String>,
}

/// Filter and pagination options for [`SledStore::list_runs_paginated`].
#[derive(Debug, Clone, Default)]
pub struct RunListFilter {
    pub limit: Option<usize>,
    pub offset: Option<usize>,
    pub namespace: Option<String>,
    pub state: Option<String>,
    pub env: Option<String>,
    pub test_case_id: Option<String>,
    pub suite_run_id: Option<String>,
    pub schedule_id: Option<String>,
}

/// Paginated response envelope returned when query parameters are supplied.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PaginatedRuns {
    pub items: Vec<RunListItem>,
    pub total: usize,
    pub limit: usize,
    pub offset: usize,
}

/// Summary report produced by [`SledStore::prune_runs`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetentionPruneReport {
    pub scanned: usize,
    pub deleted: usize,
    pub skipped_active: usize,
}

fn is_active_state_value(state_val: &serde_json::Value) -> bool {
    state_val
        .as_str()
        .is_some_and(|s| s.eq_ignore_ascii_case("submitted") || s.eq_ignore_ascii_case("running"))
}

fn matches_state_filter(state_val: &serde_json::Value, filter_raw: &str) -> bool {
    let target = filter_raw.trim().to_ascii_lowercase();
    if target.is_empty() {
        return true;
    }
    if target == "active" {
        return is_active_state_value(state_val);
    }
    if target == "failed" {
        return state_val
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("failed"))
            || state_val
                .as_object()
                .is_some_and(|m| m.keys().any(|k| k.eq_ignore_ascii_case("failed")));
    }
    state_val
        .as_str()
        .is_some_and(|s| s.eq_ignore_ascii_case(&target))
}

fn matches_namespace_filter(run_ns: &str, filter_raw: &str) -> bool {
    let trimmed = filter_raw.trim();
    if trimmed.is_empty() {
        return true;
    }
    run_ns == trimmed || run_ns.starts_with(&format!("{trimmed}/"))
}

fn parse_optional_datetime(val: Option<&serde_json::Value>) -> Option<DateTime<Utc>> {
    val.and_then(|v| v.as_str())
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

#[derive(Debug)]
pub struct SledStore {
    db: sled::Db,
    data_dir: PathBuf,
}

impl SledStore {
    pub fn new(config: &StorageConfig) -> Result<Self> {
        let dir = config.sled_dir();

        // Ensure directory exists
        if !dir.exists() {
            fs::create_dir_all(&dir)
                .with_context(|| format!("Failed to create sled directory at {:?}", dir))?;
        }

        let db = sled::Config::new()
            .path(&dir)
            .cache_capacity(config.sled_cache_capacity)
            .flush_every_ms(Some(config.sled_flush_interval_ms))
            .open()
            .with_context(|| format!("Failed to open Sled database at {:?}", dir))?;

        Ok(Self {
            db,
            data_dir: config.data_dir.clone(),
        })
    }

    /// Returns the root data directory backing this Sled store.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Inserts raw bytes under `key`.
    pub fn put_raw(&self, key: &str, value: &[u8]) -> Result<()> {
        self.db.insert(key, value)?;
        Ok(())
    }

    /// Retrieves raw bytes stored under `key`.
    pub fn get_raw(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.db.get(key)?.map(|ivec| ivec.to_vec()))
    }

    /// Removes `key`, returning `true` if a value existed.
    pub fn delete_raw(&self, key: &str) -> Result<bool> {
        Ok(self.db.remove(key)?.is_some())
    }

    /// Scans all key-value pairs whose UTF-8 key begins with `prefix`.
    pub fn scan_prefix_raw(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        let mut out = Vec::new();
        for entry in self.db.scan_prefix(prefix) {
            let (k, v) = entry?;
            let key = String::from_utf8(k.to_vec())?;
            out.push((key, v.to_vec()));
        }
        Ok(out)
    }

    /// Store a run state machine entry
    pub fn set_run_state(&self, run_id: &str, state_json: &str) -> Result<()> {
        let key = format!("run:{}:state", run_id);
        self.db.insert(key, state_json.as_bytes())?;
        Ok(())
    }

    /// Retrieve a run state machine entry
    pub fn get_run_state(&self, run_id: &str) -> Result<Option<String>> {
        let key = format!("run:{}:state", run_id);
        if let Some(ivec) = self.db.get(key)? {
            let str_val = String::from_utf8(ivec.to_vec())?;
            Ok(Some(str_val))
        } else {
            Ok(None)
        }
    }

    /// Set a Virtual User context variable (for `extract`)
    pub fn set_vu_context(&self, run_id: &str, vu_id: u32, key: &str, value: &str) -> Result<()> {
        let db_key = format!("run:{}:ctx:{}:{}", run_id, vu_id, key);
        self.db.insert(db_key, value.as_bytes())?;
        Ok(())
    }

    /// Set a Virtual User context variable
    pub fn get_vu_context(&self, run_id: &str, vu_id: u32, key: &str) -> Result<Option<String>> {
        let db_key = format!("run:{}:ctx:{}:{}", run_id, vu_id, key);
        if let Some(ivec) = self.db.get(db_key)? {
            let str_val = String::from_utf8(ivec.to_vec())?;
            Ok(Some(str_val))
        } else {
            Ok(None)
        }
    }

    /// Store a run plan
    pub fn store_run(&self, run_id: &str, plan_json: &str) -> Result<()> {
        let key = format!("plan:{}", run_id);
        self.db.insert(key, plan_json.as_bytes())?;
        Ok(())
    }

    /// Retrieve a run plan
    pub fn get_run(&self, run_id: &str) -> Result<Option<String>> {
        let key = format!("plan:{}", run_id);
        if let Some(ivec) = self.db.get(key)? {
            let str_val = String::from_utf8(ivec.to_vec())?;
            Ok(Some(str_val))
        } else {
            Ok(None)
        }
    }

    /// List all run IDs
    pub fn list_runs(&self) -> Result<Vec<String>> {
        let mut runs = Vec::new();
        // Sled provides a scan prefix method
        for result in self.db.scan_prefix("plan:") {
            let (k, _) = result?;
            let k_str = String::from_utf8(k.to_vec())?;
            if let Some(run_id) = k_str.strip_prefix("plan:") {
                runs.push(run_id.to_string());
            }
        }
        Ok(runs)
    }

    /// Retrieve all step results for a specific run
    pub fn get_run_results(&self, run_id: &str) -> Result<Vec<String>> {
        let mut results = Vec::new();
        let prefix = format!("run:{}:ctx:", run_id);

        for result in self.db.scan_prefix(&prefix) {
            let (_, v) = result?;
            let v_str = String::from_utf8(v.to_vec())?;
            // A simple heuristic: if it deserializes to StepResult (has status, task_id etc)
            if v_str.contains("\"task_id\"") && v_str.contains("\"status\"") {
                results.push(v_str);
            }
        }
        Ok(results)
    }

    /// Store run-level operational telemetry metadata (`run:<id>:meta`)
    pub fn set_run_meta(&self, run_id: &str, meta_json: &str) -> Result<()> {
        let key = format!("run:{}:meta", run_id);
        self.db.insert(key, meta_json.as_bytes())?;
        Ok(())
    }

    /// Retrieve run-level operational telemetry metadata (`run:<id>:meta`)
    pub fn get_run_meta(&self, run_id: &str) -> Result<Option<String>> {
        let key = format!("run:{}:meta", run_id);
        if let Some(ivec) = self.db.get(key)? {
            let str_val = String::from_utf8(ivec.to_vec())?;
            Ok(Some(str_val))
        } else {
            Ok(None)
        }
    }

    /// Persist the raw source YAML script for a run (`run:<id>:yaml`)
    pub fn store_run_yaml(&self, run_id: &str, yaml_content: &str) -> Result<()> {
        let key = format!("run:{}:yaml", run_id);
        self.db.insert(key, yaml_content.as_bytes())?;
        Ok(())
    }

    /// Retrieve the persisted raw source YAML script for a run (`run:<id>:yaml`)
    pub fn get_run_yaml(&self, run_id: &str) -> Result<Option<String>> {
        let key = format!("run:{}:yaml", run_id);
        if let Some(ivec) = self.db.get(key)? {
            let str_val = String::from_utf8(ivec.to_vec())?;
            Ok(Some(str_val))
        } else {
            Ok(None)
        }
    }

    /// Inspects metadata, state, env, timestamps, and YAML replayability for a single run.
    pub fn inspect_run_summary(&self, run_id: &str) -> Result<RunListItem> {
        let plan_json: serde_json::Value = self
            .get_run(run_id)?
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(serde_json::Value::Null);

        let namespace = plan_json
            .get("namespace")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let env = plan_json
            .get("config")
            .and_then(|c| c.get("env"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("default")
            .to_string();

        let state = match self.get_run_state(run_id)? {
            Some(raw) => serde_json::from_str(&raw).unwrap_or(serde_json::Value::String(raw)),
            None => serde_json::Value::String("Unknown".to_string()),
        };

        let meta_json: serde_json::Value = self
            .get_run_meta(run_id)?
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or(serde_json::Value::Null);

        let started_at = parse_optional_datetime(meta_json.get("started_at"))
            .or_else(|| parse_optional_datetime(plan_json.pointer("/metadata/submitted_at")));
        let completed_at = parse_optional_datetime(meta_json.get("completed_at"));
        let elapsed_ms = meta_json.get("elapsed_ms").and_then(|v| v.as_u64());
        let replayable = self.db.contains_key(format!("run:{}:yaml", run_id))?;
        let test_case_id = plan_json
            .pointer("/metadata/test_case_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let test_case_version = plan_json
            .pointer("/metadata/test_case_version")
            .and_then(|v| v.as_u64())
            .and_then(|n| u32::try_from(n).ok());
        let suite_run_id = plan_json
            .pointer("/metadata/suite_run_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);
        let schedule_id = plan_json
            .pointer("/metadata/schedule_id")
            .and_then(|v| v.as_str())
            .map(ToOwned::to_owned);

        Ok(RunListItem {
            run_id: run_id.to_string(),
            namespace,
            env,
            state,
            started_at,
            completed_at,
            elapsed_ms,
            replayable,
            test_case_id,
            test_case_version,
            suite_run_id,
            schedule_id,
        })
    }

    /// Lists runs newest-first with optional filtering and clamped `(limit, offset)` pagination.
    pub fn list_runs_paginated(&self, filter: &RunListFilter) -> Result<PaginatedRuns> {
        let run_ids = self.list_runs()?;
        let mut matched = Vec::with_capacity(run_ids.len());

        for run_id in run_ids {
            let item = self.inspect_run_summary(&run_id)?;
            if let Some(ns_filter) = filter.namespace.as_deref()
                && !matches_namespace_filter(&item.namespace, ns_filter)
            {
                continue;
            }
            if let Some(st_filter) = filter.state.as_deref()
                && !matches_state_filter(&item.state, st_filter)
            {
                continue;
            }
            if let Some(env_filter) = filter
                .env
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && !item.env.eq_ignore_ascii_case(env_filter)
            {
                continue;
            }
            if let Some(tc_filter) = filter
                .test_case_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && item.test_case_id.as_deref() != Some(tc_filter)
            {
                continue;
            }
            if let Some(sr_filter) = filter
                .suite_run_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && item.suite_run_id.as_deref() != Some(sr_filter)
            {
                continue;
            }
            if let Some(sc_filter) = filter
                .schedule_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                && item.schedule_id.as_deref() != Some(sc_filter)
            {
                continue;
            }
            matched.push(item);
        }

        matched.sort_by(|a, b| {
            b.started_at
                .cmp(&a.started_at)
                .then_with(|| b.run_id.cmp(&a.run_id))
        });

        let limit = filter.limit.unwrap_or(50).clamp(1, 500);
        let offset = filter.offset.unwrap_or(0);
        let total = matched.len();
        let items = if offset >= total {
            Vec::new()
        } else {
            let end = offset.saturating_add(limit).min(total);
            matched[offset..end].to_vec()
        };

        Ok(PaginatedRuns {
            items,
            total,
            limit,
            offset,
        })
    }

    /// Deletes only `plan:<run_id>` and `run:<run_id>:*` keys; never touches `profile:*` keys.
    pub fn delete_run(&self, run_id: &str) -> Result<bool> {
        let mut existed = self.db.remove(format!("plan:{}", run_id))?.is_some();
        let prefix = format!("run:{}:", run_id);
        let mut keys_to_remove = Vec::new();
        for entry in self.db.scan_prefix(&prefix) {
            let (k, _) = entry?;
            keys_to_remove.push(k);
        }
        for key in keys_to_remove {
            if self.db.remove(key)?.is_some() {
                existed = true;
            }
        }
        Ok(existed)
    }

    /// Prunes non-active runs older than `ttl` and oldest excess runs beyond `max_runs`.
    /// Runs in `Submitted` or `Running` state are never deleted.
    pub fn prune_runs(
        &self,
        ttl: Option<Duration>,
        max_runs: Option<usize>,
        now: DateTime<Utc>,
    ) -> Result<RetentionPruneReport> {
        let run_ids = self.list_runs()?;
        let scanned = run_ids.len();
        let mut skipped_active = 0usize;
        let ttl_chrono =
            ttl.map(|d| chrono::Duration::from_std(d).unwrap_or(chrono::Duration::MAX));

        let mut kept: Vec<(RunListItem, Option<DateTime<Utc>>)> = Vec::new();
        let mut to_delete: Vec<String> = Vec::new();

        for run_id in run_ids {
            let item = self.inspect_run_summary(&run_id)?;
            if is_active_state_value(&item.state) {
                skipped_active += 1;
                continue;
            }
            let anchor = item.completed_at.or(item.started_at);
            if let (Some(max_age), Some(ts)) = (ttl_chrono, anchor)
                && now - ts >= max_age
            {
                to_delete.push(item.run_id);
                continue;
            }
            kept.push((item, anchor));
        }

        if let Some(max_keep) = max_runs {
            kept.sort_by(|(a, a_ts), (b, b_ts)| {
                b_ts.cmp(a_ts)
                    .then_with(|| b.started_at.cmp(&a.started_at))
                    .then_with(|| b.run_id.cmp(&a.run_id))
            });
            if kept.len() > max_keep {
                for (excess, _) in kept.into_iter().skip(max_keep) {
                    to_delete.push(excess.run_id);
                }
            }
        }

        let mut deleted = 0usize;
        for run_id in to_delete {
            if self.delete_run(&run_id)? {
                deleted += 1;
            }
        }
        if deleted > 0 {
            self.db.flush()?;
        }

        Ok(RetentionPruneReport {
            scanned,
            deleted,
            skipped_active,
        })
    }

    /// Flush buffered writes to disk cleanly
    pub fn flush(&self) -> Result<()> {
        self.db.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_sled_store_lifecycle() {
        let temp = tempdir().unwrap();
        let config = StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        };

        let store = SledStore::new(&config).expect("Failed to initialize SledStore");

        // Test run state
        store
            .set_run_state("test-run-123", r#"{"status":"running"}"#)
            .unwrap();
        let state = store.get_run_state("test-run-123").unwrap();
        assert_eq!(state.unwrap(), r#"{"status":"running"}"#);

        // Test VU context
        store
            .set_vu_context("test-run-123", 42, "auth_token", "secret123")
            .unwrap();
        let ctx = store
            .get_vu_context("test-run-123", 42, "auth_token")
            .unwrap();
        assert_eq!(ctx.unwrap(), "secret123");

        // Test store/list runs
        store
            .store_run("test-run-123", r#"{"run_id":"test-run-123"}"#)
            .unwrap();
        let plan = store.get_run("test-run-123").unwrap();
        assert_eq!(plan.unwrap(), r#"{"run_id":"test-run-123"}"#);

        let runs = store.list_runs().unwrap();
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0], "test-run-123");

        // Test run operational metadata
        store
            .set_run_meta("test-run-123", r#"{"elapsed_ms":42}"#)
            .unwrap();
        let meta = store.get_run_meta("test-run-123").unwrap();
        assert_eq!(meta.unwrap(), r#"{"elapsed_ms":42}"#);
        assert!(store.get_run_meta("missing-run").unwrap().is_none());

        // Test persisted source YAML
        store
            .store_run_yaml("test-run-123", "test: sample.run\n")
            .unwrap();
        let yaml = store.get_run_yaml("test-run-123").unwrap();
        assert_eq!(yaml.unwrap(), "test: sample.run\n");
        assert!(store.get_run_yaml("missing-run").unwrap().is_none());
    }

    fn seed_test_run(
        store: &SledStore,
        run_id: &str,
        namespace: &str,
        env: &str,
        state_json: &str,
        started_at: DateTime<Utc>,
        completed_at: Option<DateTime<Utc>>,
    ) {
        let plan_json = serde_json::json!({
            "run_id": run_id,
            "namespace": namespace,
            "config": { "env": env },
            "metadata": { "submitted_at": started_at.to_rfc3339() }
        })
        .to_string();
        store.store_run(run_id, &plan_json).unwrap();
        store.set_run_state(run_id, state_json).unwrap();
        let meta_json = serde_json::json!({
            "started_at": started_at.to_rfc3339(),
            "completed_at": completed_at.map(|t| t.to_rfc3339()),
            "elapsed_ms": 42
        })
        .to_string();
        store.set_run_meta(run_id, &meta_json).unwrap();
        store.set_vu_context(run_id, 0, "step1", "ok").unwrap();
        store.store_run_yaml(run_id, "test: seeded\n").unwrap();
    }

    #[test]
    fn test_delete_run_key_isolation_preserves_profiles_and_other_runs() {
        let temp = tempdir().unwrap();
        let store = SledStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();

        let now = Utc::now();
        seed_test_run(
            &store,
            "run-a",
            "orders/read",
            "dev",
            "\"Completed\"",
            now,
            Some(now),
        );
        seed_test_run(
            &store,
            "run-b",
            "orders/write",
            "stage",
            "\"Completed\"",
            now,
            Some(now),
        );
        store
            .put_raw("profile:dev:auth:orders_oauth", b"enc:v1:abc")
            .unwrap();

        assert!(store.delete_run("run-a").unwrap());
        assert!(!store.delete_run("nonexistent-run").unwrap());

        assert!(store.get_run("run-a").unwrap().is_none());
        assert!(store.get_run_state("run-a").unwrap().is_none());
        assert!(store.get_run_meta("run-a").unwrap().is_none());
        assert!(store.get_run_yaml("run-a").unwrap().is_none());
        assert!(store.get_vu_context("run-a", 0, "step1").unwrap().is_none());

        assert!(store.get_run("run-b").unwrap().is_some());
        assert_eq!(
            store
                .get_raw("profile:dev:auth:orders_oauth")
                .unwrap()
                .unwrap(),
            b"enc:v1:abc"
        );
    }

    #[test]
    fn test_prune_runs_ttl_max_runs_and_active_run_protection() {
        let temp = tempdir().unwrap();
        let store = SledStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();

        let now = Utc::now();
        let day = chrono::Duration::days(1);

        // Expired (40d old) completed run -> should be deleted by 30d TTL
        seed_test_run(
            &store,
            "run-expired",
            "orders/read",
            "dev",
            "\"Completed\"",
            now - day * 40,
            Some(now - day * 40),
        );
        // Active runs that are 60d old -> MUST NEVER be pruned
        seed_test_run(
            &store,
            "run-active-running",
            "orders/read",
            "dev",
            "\"Running\"",
            now - day * 60,
            None,
        );
        seed_test_run(
            &store,
            "run-active-submitted",
            "orders/read",
            "dev",
            "\"Submitted\"",
            now - day * 60,
            None,
        );
        // Three recent completed runs (5d, 3d, 1d old)
        seed_test_run(
            &store,
            "run-recent-5d",
            "orders/read",
            "dev",
            "\"Completed\"",
            now - day * 5,
            Some(now - day * 5),
        );
        seed_test_run(
            &store,
            "run-recent-3d",
            "orders/read",
            "stage",
            "\"Completed\"",
            now - day * 3,
            Some(now - day * 3),
        );
        seed_test_run(
            &store,
            "run-recent-1d",
            "orders/read",
            "stage",
            r#"{"Failed":"boom"}"#,
            now - day,
            Some(now - day),
        );
        store
            .put_raw("profile:default:tls:internal_mtls", b"keep-me")
            .unwrap();

        // Disabled retention (None, None) deletes nothing and protects active runs
        let noop = store.prune_runs(None, None, now).unwrap();
        assert_eq!(noop.deleted, 0);
        assert_eq!(noop.skipped_active, 2);

        // 30d TTL + max_runs=2: deletes run-expired (TTL) and run-recent-5d (oldest beyond max_runs=2)
        let report = store
            .prune_runs(Some(Duration::from_secs(30 * 86_400)), Some(2), now)
            .unwrap();
        assert_eq!(report.scanned, 6);
        assert_eq!(report.deleted, 2);
        assert_eq!(report.skipped_active, 2);

        assert!(store.get_run("run-expired").unwrap().is_none());
        assert!(store.get_run("run-recent-5d").unwrap().is_none());
        assert!(store.get_run("run-recent-3d").unwrap().is_some());
        assert!(store.get_run("run-recent-1d").unwrap().is_some());
        assert!(store.get_run("run-active-running").unwrap().is_some());
        assert!(store.get_run("run-active-submitted").unwrap().is_some());
        assert!(
            store
                .get_raw("profile:default:tls:internal_mtls")
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn test_list_runs_paginated_sorting_filtering_clamping_and_bounds() {
        let temp = tempdir().unwrap();
        let store = SledStore::new(&StorageConfig {
            data_dir: temp.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();

        let base = Utc::now();
        let sec = chrono::Duration::seconds(1);
        seed_test_run(
            &store,
            "r1",
            "shop/orders/create",
            "dev",
            "\"Completed\"",
            base,
            Some(base),
        );
        seed_test_run(
            &store,
            "r2",
            "shop/orders/cancel",
            "stage",
            r#"{"Failed":"timeout"}"#,
            base + sec * 10,
            Some(base + sec * 10),
        );
        seed_test_run(
            &store,
            "r3",
            "shop/payments/pay",
            "stage",
            "\"Running\"",
            base + sec * 20,
            None,
        );

        // Newest first + limit clamping (0 -> 1, 999 -> 500)
        let page = store
            .list_runs_paginated(&RunListFilter {
                limit: Some(0),
                offset: Some(0),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(page.total, 3);
        assert_eq!(page.limit, 1);
        assert_eq!(page.items[0].run_id, "r3");

        let clamped_hi = store
            .list_runs_paginated(&RunListFilter {
                limit: Some(999),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(clamped_hi.limit, 500);
        assert_eq!(clamped_hi.items.len(), 3);

        // Namespace prefix + state ("failed" matches {"Failed": "timeout"}) + env
        let filtered = store
            .list_runs_paginated(&RunListFilter {
                namespace: Some("shop/orders".to_string()),
                state: Some("failed".to_string()),
                env: Some("stage".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(filtered.total, 1);
        assert_eq!(filtered.items[0].run_id, "r2");

        // Active filter matches Running
        let active = store
            .list_runs_paginated(&RunListFilter {
                state: Some("active".to_string()),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(active.total, 1);
        assert_eq!(active.items[0].run_id, "r3");

        // Offset past total returns empty items cleanly
        let oob = store
            .list_runs_paginated(&RunListFilter {
                offset: Some(10),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(oob.total, 3);
        assert!(oob.items.is_empty());
    }
}
