use crate::dsl::dsl_parser::TestPlan;
use crate::dsl::globals::inspect_yaml_header;
use crate::dsl::schema_check::{find_unknown_test_plan_keys_in_value, parse_merged_yaml_value};
use crate::engine::compiler::{Compiler, validate_profile_references_with_vars};
use crate::engine::storage::sql_store::SqlStore;
use crate::profiles::{CompositeSecretResolver, ProfileRegistry, ResolvedVariables, normalize_env};
use crate::testcases::models::{
    CreateScheduleRequest, CreateSuiteRequest, CreateTestCaseRequest, ScheduleExecutionRecord,
    ScheduleKind, ScheduleRecord, ScheduleTarget, StoryTestStatusItem, SuiteRecord, SuiteRunRecord,
    SuiteRunState, TestCaseError, TestCaseFilter, TestCaseRecord, TestCaseStatus, TestCaseVersion,
    UpdateScheduleRequest, UpdateSuiteRequest, UpdateTestCaseRequest, VerifyStoryTestsReport,
    compute_next_fire_time, normalize_and_parse_cron, normalize_test_namespace, parse_timezone,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

const TC_ITEM_PREFIX: &str = "tc:item:";
const TC_NS_PREFIX: &str = "tc:ns:";
const TC_VER_PREFIX: &str = "tc:ver:";
const SUITE_ITEM_PREFIX: &str = "suite:item:";
const SUITE_NAME_PREFIX: &str = "suite:name:";
const SUITERUN_ITEM_PREFIX: &str = "suiterun:item:";
const SCHED_ITEM_PREFIX: &str = "sched:item:";
const SCHED_HIST_PREFIX: &str = "sched:hist:";
const MAX_SCHEDULE_HISTORY: usize = 100;

fn tc_item_key(id: &str) -> String {
    format!("{TC_ITEM_PREFIX}{id}")
}

fn tc_ns_key(namespace: &str) -> String {
    format!("{TC_NS_PREFIX}{namespace}")
}

fn tc_ver_prefix(id: &str) -> String {
    format!("{TC_VER_PREFIX}{id}:")
}

fn tc_ver_key(id: &str, version: u32) -> String {
    format!("{TC_VER_PREFIX}{id}:{version:08}")
}

fn suite_item_key(id: &str) -> String {
    format!("{SUITE_ITEM_PREFIX}{id}")
}

fn suite_name_key(name: &str) -> String {
    format!("{SUITE_NAME_PREFIX}{name}")
}

fn suite_run_key(id: &str) -> String {
    format!("{SUITERUN_ITEM_PREFIX}{id}")
}

fn sched_item_key(id: &str) -> String {
    format!("{SCHED_ITEM_PREFIX}{id}")
}

fn sched_hist_prefix(schedule_id: &str) -> String {
    format!("{SCHED_HIST_PREFIX}{schedule_id}:")
}

fn sched_hist_key(schedule_id: &str, fired_at: DateTime<Utc>, exec_id: &str) -> String {
    let millis = fired_at.timestamp_millis().max(0);
    format!("{SCHED_HIST_PREFIX}{schedule_id}:{millis:020}:{exec_id}")
}

fn normalize_tags(tags: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(tags.len());
    for t in tags {
        let trimmed = t.trim().to_string();
        if !trimmed.is_empty() && seen.insert(trimmed.clone()) {
            out.push(trimmed);
        }
    }
    out
}

fn normalize_opt_string(v: Option<String>) -> Option<String> {
    v.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Counts summary exported on Prometheus scrapes and status checks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TestCaseCountsSummary {
    pub test_cases_by_status: BTreeMap<String, u64>,
    pub suites_total: u64,
    pub schedules_enabled: u64,
}

/// Persistent SQL-backed repository for managed Test Cases, Versions, Suites, and Schedules.
#[derive(Debug, Clone)]
pub struct TestCaseStore {
    store: Arc<SqlStore>,
}

/// Backward-compatible alias during Sled-to-SQL transition.
pub type SledTestCaseStore = TestCaseStore;

impl TestCaseStore {
    #[must_use]
    pub fn new(store: Arc<SqlStore>) -> Self {
        Self { store }
    }

    fn put_json<T: Serialize>(&self, key: &str, value: &T) -> Result<(), TestCaseError> {
        let bytes = serde_json::to_vec(value)
            .map_err(|e| TestCaseError::Storage(format!("serialization error: {e}")))?;
        self.store
            .put_raw(key, &bytes)
            .map_err(|e| TestCaseError::Storage(e.to_string()))
    }

    fn get_json<T: for<'de> Deserialize<'de>>(
        &self,
        key: &str,
    ) -> Result<Option<T>, TestCaseError> {
        let Some(bytes) = self
            .store
            .get_raw(key)
            .map_err(|e| TestCaseError::Storage(e.to_string()))?
        else {
            return Ok(None);
        };
        let val = serde_json::from_slice(&bytes)
            .map_err(|e| TestCaseError::Storage(format!("corrupt JSON at '{key}': {e}")))?;
        Ok(Some(val))
    }

    fn scan_json_prefix<T: for<'de> Deserialize<'de>>(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, T)>, TestCaseError> {
        let rows = self
            .store
            .scan_prefix_raw(prefix)
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        let mut out = Vec::with_capacity(rows.len());
        for (k, bytes) in rows {
            let val = serde_json::from_slice(&bytes)
                .map_err(|e| TestCaseError::Storage(format!("corrupt JSON at '{k}': {e}")))?;
            out.push((k, val));
        }
        Ok(out)
    }

    /// Validates YAML syntax, compilation, and (when `status == Active`) referenced profiles & globals.
    fn validate_yaml_for_status(
        yaml_content: &str,
        status: TestCaseStatus,
        env_override: Option<&str>,
        profiles: Option<&ProfileRegistry>,
    ) -> Result<(String, Option<String>), TestCaseError> {
        let raw = parse_merged_yaml_value(yaml_content)
            .map_err(|e| TestCaseError::Validation(format!("Invalid YAML: {e}")))?;
        let unknown = find_unknown_test_plan_keys_in_value(&raw);
        if !unknown.is_empty() {
            let messages: Vec<String> = unknown.iter().map(ToString::to_string).collect();
            return Err(TestCaseError::Validation(format!(
                "Invalid YAML: {}",
                messages.join("; ")
            )));
        }

        let header = inspect_yaml_header(yaml_content)
            .map_err(|e| TestCaseError::Validation(format!("Invalid YAML: {e}")))?;
        let effective_env = normalize_env(
            env_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .or(header.env.as_deref()),
        );

        let resolver = CompositeSecretResolver::with_defaults();
        let resolved_vars = if let Some(reg) = profiles {
            reg.resolve_variables_sync(&effective_env, header.test_namespace.as_deref(), &resolver)
                .map_err(|e| TestCaseError::Validation(format!("Global variable error: {e}")))?
        } else {
            ResolvedVariables::default()
        };

        let parse_res = TestPlan::from_yaml_str_with_globals(yaml_content, &resolved_vars, None);
        let test_plan = match parse_res {
            Ok(plan) => plan,
            Err(e) => {
                if status == TestCaseStatus::Draft
                    && let Some(ns) = header.test_namespace.as_deref()
                {
                    let desc = raw
                        .get(serde_yaml::Value::String("description".to_string()))
                        .and_then(serde_yaml::Value::as_str)
                        .map(str::to_string);
                    return Ok((normalize_test_namespace(ns), desc));
                }
                return Err(TestCaseError::Validation(format!("Invalid YAML: {e}")));
            }
        };

        let mut exec_plan = Compiler::compile(&test_plan)
            .map_err(|e| TestCaseError::Validation(format!("Compilation failed: {e}")))?;
        exec_plan.config.env = effective_env;
        if status == TestCaseStatus::Active
            && let Some(reg) = profiles
        {
            validate_profile_references_with_vars(&exec_plan, reg, Some(&resolved_vars)).map_err(
                |e| TestCaseError::Validation(format!("Invalid profile reference: {e}")),
            )?;
        }
        Ok((
            normalize_test_namespace(&test_plan.test),
            test_plan.description,
        ))
    }

    /// Creates a new managed Test Case and persists immutable version `1`.
    pub fn create_test_case(
        &self,
        req: CreateTestCaseRequest,
        profiles: Option<&ProfileRegistry>,
    ) -> Result<TestCaseRecord, TestCaseError> {
        let status = req.status.unwrap_or(TestCaseStatus::Active);
        let env = normalize_opt_string(req.env);
        let (namespace, yaml_desc) =
            Self::validate_yaml_for_status(&req.yaml_content, status, env.as_deref(), profiles)?;
        if namespace.is_empty() {
            return Err(TestCaseError::Validation(
                "YAML 'test' identifier must be non-empty".to_string(),
            ));
        }
        if self
            .store
            .get_raw(&tc_ns_key(&namespace))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?
            .is_some()
        {
            return Err(TestCaseError::AlreadyExists(format!(
                "Test case with namespace '{namespace}' already exists"
            )));
        }

        let now = Utc::now();
        let id = Uuid::new_v4().to_string();
        let name = normalize_opt_string(req.name).unwrap_or_else(|| namespace.clone());
        let description = normalize_opt_string(req.description).or(yaml_desc);
        let tags = normalize_tags(req.tags);
        let owner = normalize_opt_string(req.owner);
        let story_ref = normalize_opt_string(req.story_ref);

        let record = TestCaseRecord {
            id: id.clone(),
            namespace: namespace.clone(),
            name,
            description: description.clone(),
            yaml_content: req.yaml_content.clone(),
            status,
            env: env.clone(),
            tags: tags.clone(),
            owner: owner.clone(),
            story_ref,
            version: 1,
            created_at: now,
            updated_at: now,
            last_run_id: None,
            last_run_state: None,
            last_run_at: None,
        };

        let ver = TestCaseVersion {
            test_case_id: id.clone(),
            version: 1,
            yaml_content: req.yaml_content,
            status,
            env,
            tags,
            description,
            change_note: normalize_opt_string(req.change_note),
            updated_by: owner,
            created_at: now,
        };

        self.put_json(&tc_item_key(&id), &record)?;
        self.put_json(&tc_ver_key(&id, 1), &ver)?;
        self.store
            .put_raw(&tc_ns_key(&namespace), id.as_bytes())
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;

        Ok(record)
    }

    /// Updates an existing managed Test Case and creates an immutable `version + 1` snapshot.
    pub fn update_test_case(
        &self,
        id: &str,
        req: UpdateTestCaseRequest,
        profiles: Option<&ProfileRegistry>,
    ) -> Result<TestCaseRecord, TestCaseError> {
        let mut record = self.get_test_case(id)?;
        let old_ns = record.namespace.clone();

        let next_yaml = req
            .yaml_content
            .unwrap_or_else(|| record.yaml_content.clone());
        let next_status = req.status.unwrap_or(record.status);
        let next_env = match req.env {
            Some(e) => normalize_opt_string(Some(e)),
            None => record.env.clone(),
        };
        let (next_ns, yaml_desc) =
            Self::validate_yaml_for_status(&next_yaml, next_status, next_env.as_deref(), profiles)?;
        if next_ns != old_ns
            && let Some(existing_bytes) = self
                .store
                .get_raw(&tc_ns_key(&next_ns))
                .map_err(|e| TestCaseError::Storage(e.to_string()))?
            && String::from_utf8_lossy(&existing_bytes) != id
        {
            return Err(TestCaseError::AlreadyExists(format!(
                "Test case with namespace '{next_ns}' already exists"
            )));
        }

        let now = Utc::now();
        let next_version = record.version.saturating_add(1);
        record.namespace = next_ns.clone();
        if let Some(name) = normalize_opt_string(req.name) {
            record.name = name;
        }
        if let Some(desc) = req.description {
            record.description = normalize_opt_string(Some(desc)).or(yaml_desc);
        } else if yaml_desc.is_some() && record.description.is_none() {
            record.description = yaml_desc;
        }
        record.yaml_content = next_yaml.clone();
        record.status = next_status;
        record.env = next_env.clone();
        if let Some(tags) = req.tags {
            record.tags = normalize_tags(tags);
        }
        if let Some(owner) = req.owner {
            record.owner = normalize_opt_string(Some(owner));
        }
        if let Some(story_ref) = req.story_ref {
            record.story_ref = normalize_opt_string(Some(story_ref));
        }
        record.version = next_version;
        record.updated_at = now;

        let ver = TestCaseVersion {
            test_case_id: id.to_string(),
            version: next_version,
            yaml_content: next_yaml,
            status: next_status,
            env: next_env,
            tags: record.tags.clone(),
            description: record.description.clone(),
            change_note: normalize_opt_string(req.change_note),
            updated_by: normalize_opt_string(req.updated_by).or_else(|| record.owner.clone()),
            created_at: now,
        };

        self.put_json(&tc_item_key(id), &record)?;
        self.put_json(&tc_ver_key(id, next_version), &ver)?;
        if next_ns != old_ns {
            let _ = self.store.delete_raw(&tc_ns_key(&old_ns));
            self.store
                .put_raw(&tc_ns_key(&next_ns), id.as_bytes())
                .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        }

        Ok(record)
    }

    pub fn get_test_case(&self, id: &str) -> Result<TestCaseRecord, TestCaseError> {
        self.get_json::<TestCaseRecord>(&tc_item_key(id))?
            .ok_or_else(|| TestCaseError::NotFound(format!("Test case '{id}' not found")))
    }

    pub fn get_test_case_by_namespace(
        &self,
        raw_ns: &str,
    ) -> Result<TestCaseRecord, TestCaseError> {
        let ns = normalize_test_namespace(raw_ns);
        let Some(id_bytes) = self
            .store
            .get_raw(&tc_ns_key(&ns))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?
        else {
            return Err(TestCaseError::NotFound(format!(
                "Test case with namespace '{ns}' not found"
            )));
        };
        let id = String::from_utf8(id_bytes.to_vec())
            .map_err(|e| TestCaseError::Storage(format!("corrupt namespace index '{ns}': {e}")))?;
        self.get_test_case(&id)
    }

    pub fn list_test_cases(
        &self,
        filter: &TestCaseFilter,
    ) -> Result<Vec<TestCaseRecord>, TestCaseError> {
        let rows = self.scan_json_prefix::<TestCaseRecord>(TC_ITEM_PREFIX)?;
        let ns_prefix = filter
            .namespace_prefix
            .as_deref()
            .map(normalize_test_namespace)
            .filter(|s| !s.is_empty());
        let tag_filter = filter
            .tag
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let story_filter = filter
            .story_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let owner_filter = filter
            .owner
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);
        let env_filter = filter
            .env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let search_filter = filter
            .search
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let mut items: Vec<TestCaseRecord> = rows
            .into_iter()
            .map(|(_, r)| r)
            .filter(|r| {
                if let Some(status) = filter.status
                    && r.status != status
                {
                    return false;
                }
                if let Some(prefix) = &ns_prefix
                    && !r.namespace.starts_with(prefix)
                {
                    return false;
                }
                if let Some(tag) = &tag_filter
                    && !r.tags.iter().any(|t| t.to_ascii_lowercase() == *tag)
                {
                    return false;
                }
                if let Some(story) = &story_filter
                    && r.story_ref.as_deref() != Some(story.as_str())
                {
                    return false;
                }
                if let Some(owner) = &owner_filter
                    && !r
                        .owner
                        .as_deref()
                        .is_some_and(|o| o.to_ascii_lowercase() == *owner)
                {
                    return false;
                }
                if let Some(env) = &env_filter
                    && r.env.as_deref() != Some(env.as_str())
                {
                    return false;
                }
                if let Some(q) = &search_filter {
                    let haystack = format!(
                        "{} {} {} {}",
                        r.namespace,
                        r.name,
                        r.description.as_deref().unwrap_or(""),
                        r.story_ref.as_deref().unwrap_or("")
                    )
                    .to_ascii_lowercase();
                    if !haystack.contains(q) {
                        return false;
                    }
                }
                true
            })
            .collect();

        items.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
        Ok(items)
    }

    pub fn list_test_case_versions(&self, id: &str) -> Result<Vec<TestCaseVersion>, TestCaseError> {
        let _ = self.get_test_case(id)?;
        let rows = self.scan_json_prefix::<TestCaseVersion>(&tc_ver_prefix(id))?;
        let mut versions: Vec<TestCaseVersion> = rows.into_iter().map(|(_, v)| v).collect();
        versions.sort_by_key(|a| std::cmp::Reverse(a.version));
        Ok(versions)
    }

    pub fn get_test_case_version(
        &self,
        id: &str,
        version: u32,
    ) -> Result<TestCaseVersion, TestCaseError> {
        self.get_json::<TestCaseVersion>(&tc_ver_key(id, version))?
            .ok_or_else(|| {
                TestCaseError::NotFound(format!("Test case '{id}' version {version} not found"))
            })
    }

    pub fn delete_test_case(&self, id: &str, force: bool) -> Result<(), TestCaseError> {
        let existing = self.get_test_case(id)?;
        let suites = self.list_suites()?;
        let schedules = self.list_schedules()?;

        let mut refs = Vec::new();
        for s in &suites {
            if s.test_case_ids.iter().any(|tc_id| tc_id == id) {
                refs.push(format!("suite:{}:{}", s.id, s.name));
            }
        }
        for sc in &schedules {
            if let ScheduleTarget::TestCase { test_case_id } = &sc.target
                && test_case_id == id
            {
                refs.push(format!("schedule:{}:{}", sc.id, sc.name));
            }
        }

        if !refs.is_empty() && !force {
            return Err(TestCaseError::Conflict {
                message: format!(
                    "Test case '{}' is referenced by {}",
                    existing.namespace,
                    refs.join(", ")
                ),
                references: refs,
            });
        }

        if force {
            for mut s in suites {
                let before = s.test_case_ids.len();
                s.test_case_ids.retain(|tc_id| tc_id != id);
                if s.test_case_ids.len() != before {
                    s.updated_at = Utc::now();
                    self.put_json(&suite_item_key(&s.id), &s)?;
                }
            }
            for mut sc in schedules {
                if let ScheduleTarget::TestCase { test_case_id } = &sc.target
                    && test_case_id == id
                {
                    sc.enabled = false;
                    sc.next_run_at = None;
                    sc.updated_at = Utc::now();
                    self.put_json(&sched_item_key(&sc.id), &sc)?;
                }
            }
        }

        let versions = self
            .store
            .scan_prefix_raw(&tc_ver_prefix(id))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        for (k, _) in versions {
            let _ = self.store.delete_raw(&k);
        }
        let _ = self.store.delete_raw(&tc_ns_key(&existing.namespace));
        let _ = self.store.delete_raw(&tc_item_key(id));
        Ok(())
    }

    pub fn record_last_run(
        &self,
        test_case_id: &str,
        run_id: &str,
        state: &str,
        at: DateTime<Utc>,
    ) -> Result<(), TestCaseError> {
        let Some(mut tc) = self.get_json::<TestCaseRecord>(&tc_item_key(test_case_id))? else {
            return Ok(());
        };
        tc.last_run_id = Some(run_id.to_string());
        tc.last_run_state = Some(state.to_string());
        tc.last_run_at = Some(at);
        self.put_json(&tc_item_key(test_case_id), &tc)
    }

    /// Verifies acceptance criteria pass/fail across all active/draft test cases matching `story_ref` and/or `tag`.
    pub fn verify_story_tests(
        &self,
        story_ref: Option<&str>,
        tag: Option<&str>,
    ) -> Result<VerifyStoryTestsReport, TestCaseError> {
        let story_norm = normalize_opt_string(story_ref.map(ToOwned::to_owned));
        let tag_norm = normalize_opt_string(tag.map(ToOwned::to_owned));
        if story_norm.is_none() && tag_norm.is_none() {
            return Err(TestCaseError::Validation(
                "At least one of 'story_ref' or 'tag' must be specified".to_string(),
            ));
        }

        let filter = TestCaseFilter {
            story_ref: story_norm.clone(),
            tag: tag_norm.clone(),
            ..Default::default()
        };
        let cases: Vec<TestCaseRecord> = self
            .list_test_cases(&filter)?
            .into_iter()
            .filter(|c| c.status != TestCaseStatus::Archived)
            .collect();

        let mut passed = 0usize;
        let mut failed = 0usize;
        let mut not_run = 0usize;
        let mut items = Vec::with_capacity(cases.len());

        for c in cases {
            let is_passed = c
                .last_run_state
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case("Completed"));
            if c.last_run_state.is_none() {
                not_run += 1;
            } else if is_passed {
                passed += 1;
            } else {
                failed += 1;
            }
            items.push(StoryTestStatusItem {
                test_case_id: c.id,
                namespace: c.namespace,
                name: c.name,
                version: c.version,
                status: c.status,
                tags: c.tags,
                story_ref: c.story_ref,
                last_run_id: c.last_run_id,
                last_run_state: c.last_run_state,
                last_run_at: c.last_run_at,
                passed: is_passed,
            });
        }

        let total = items.len();
        let all_passed = total > 0 && passed == total;
        Ok(VerifyStoryTestsReport {
            story_ref: story_norm,
            tag: tag_norm,
            total,
            passed,
            failed,
            not_run,
            all_passed,
            items,
        })
    }

    // ---- Suites ----

    pub fn create_suite(&self, req: CreateSuiteRequest) -> Result<SuiteRecord, TestCaseError> {
        let name = req.name.trim().to_string();
        if name.is_empty() {
            return Err(TestCaseError::Validation(
                "Suite name must be non-empty".to_string(),
            ));
        }
        if self
            .store
            .get_raw(&suite_name_key(&name))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?
            .is_some()
        {
            return Err(TestCaseError::AlreadyExists(format!(
                "Suite '{name}' already exists"
            )));
        }

        let tag_filter = req.tag_filter.map(normalize_tags).filter(|t| !t.is_empty());
        if req.test_case_ids.is_empty() && tag_filter.is_none() {
            return Err(TestCaseError::Validation(
                "Suite must define at least one 'test_case_ids' entry or 'tag_filter'".to_string(),
            ));
        }
        for tc_id in &req.test_case_ids {
            let _ = self.get_test_case(tc_id)?;
        }

        let concurrency = req.concurrency.unwrap_or(4).max(1);
        let now = Utc::now();
        let id = Uuid::new_v4().to_string();
        let suite = SuiteRecord {
            id: id.clone(),
            name: name.clone(),
            description: normalize_opt_string(req.description),
            test_case_ids: normalize_tags(req.test_case_ids),
            tag_filter,
            env: normalize_opt_string(req.env),
            concurrency,
            fail_fast: req.fail_fast.unwrap_or(false),
            owner: normalize_opt_string(req.owner),
            created_at: now,
            updated_at: now,
            last_suite_run_id: None,
            last_suite_run_state: None,
        };

        self.put_json(&suite_item_key(&id), &suite)?;
        self.store
            .put_raw(&suite_name_key(&name), id.as_bytes())
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        Ok(suite)
    }

    pub fn update_suite(
        &self,
        id: &str,
        req: UpdateSuiteRequest,
    ) -> Result<SuiteRecord, TestCaseError> {
        let mut suite = self.get_suite(id)?;
        let old_name = suite.name.clone();

        if let Some(new_name_raw) = req.name {
            let new_name = new_name_raw.trim().to_string();
            if new_name.is_empty() {
                return Err(TestCaseError::Validation(
                    "Suite name must be non-empty".to_string(),
                ));
            }
            if new_name != old_name
                && self
                    .store
                    .get_raw(&suite_name_key(&new_name))
                    .map_err(|e| TestCaseError::Storage(e.to_string()))?
                    .is_some()
            {
                return Err(TestCaseError::AlreadyExists(format!(
                    "Suite '{new_name}' already exists"
                )));
            }
            suite.name = new_name;
        }
        if let Some(desc) = req.description {
            suite.description = normalize_opt_string(Some(desc));
        }
        if let Some(ids) = req.test_case_ids {
            for tc_id in &ids {
                let _ = self.get_test_case(tc_id)?;
            }
            suite.test_case_ids = normalize_tags(ids);
        }
        if let Some(tf) = req.tag_filter {
            let clean = normalize_tags(tf);
            suite.tag_filter = if clean.is_empty() { None } else { Some(clean) };
        }
        if let Some(env) = req.env {
            suite.env = normalize_opt_string(Some(env));
        }
        if let Some(conc) = req.concurrency {
            suite.concurrency = conc.max(1);
        }
        if let Some(ff) = req.fail_fast {
            suite.fail_fast = ff;
        }
        if let Some(owner) = req.owner {
            suite.owner = normalize_opt_string(Some(owner));
        }
        if suite.test_case_ids.is_empty() && suite.tag_filter.is_none() {
            return Err(TestCaseError::Validation(
                "Suite must keep at least one 'test_case_ids' entry or 'tag_filter'".to_string(),
            ));
        }
        suite.updated_at = Utc::now();

        self.put_json(&suite_item_key(id), &suite)?;
        if suite.name != old_name {
            let _ = self.store.delete_raw(&suite_name_key(&old_name));
            self.store
                .put_raw(&suite_name_key(&suite.name), id.as_bytes())
                .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        }
        Ok(suite)
    }

    pub fn get_suite(&self, id: &str) -> Result<SuiteRecord, TestCaseError> {
        self.get_json::<SuiteRecord>(&suite_item_key(id))?
            .ok_or_else(|| TestCaseError::NotFound(format!("Suite '{id}' not found")))
    }

    pub fn list_suites(&self) -> Result<Vec<SuiteRecord>, TestCaseError> {
        let mut suites: Vec<SuiteRecord> = self
            .scan_json_prefix::<SuiteRecord>(SUITE_ITEM_PREFIX)?
            .into_iter()
            .map(|(_, s)| s)
            .collect();
        suites.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(suites)
    }

    pub fn delete_suite(&self, id: &str, force: bool) -> Result<(), TestCaseError> {
        let suite = self.get_suite(id)?;
        let schedules = self.list_schedules()?;
        let mut refs = Vec::new();
        for sc in &schedules {
            if let ScheduleTarget::Suite { suite_id } = &sc.target
                && suite_id == id
            {
                refs.push(format!("schedule:{}:{}", sc.id, sc.name));
            }
        }
        if !refs.is_empty() && !force {
            return Err(TestCaseError::Conflict {
                message: format!(
                    "Suite '{}' is referenced by {}",
                    suite.name,
                    refs.join(", ")
                ),
                references: refs,
            });
        }
        if force {
            for mut sc in schedules {
                if let ScheduleTarget::Suite { suite_id } = &sc.target
                    && suite_id == id
                {
                    sc.enabled = false;
                    sc.next_run_at = None;
                    sc.updated_at = Utc::now();
                    self.put_json(&sched_item_key(&sc.id), &sc)?;
                }
            }
        }
        let _ = self.store.delete_raw(&suite_name_key(&suite.name));
        let _ = self.store.delete_raw(&suite_item_key(id));
        Ok(())
    }

    /// Resolves non-archived member test cases for a suite run (explicit IDs + optional tag filter).
    pub fn resolve_suite_members(
        &self,
        suite: &SuiteRecord,
    ) -> Result<Vec<TestCaseRecord>, TestCaseError> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for tc_id in &suite.test_case_ids {
            if let Ok(tc) = self.get_test_case(tc_id)
                && tc.status != TestCaseStatus::Archived
                && seen.insert(tc.id.clone())
            {
                out.push(tc);
            }
        }
        if let Some(tags) = &suite.tag_filter {
            let tag_set: HashSet<String> = tags.iter().map(|t| t.to_ascii_lowercase()).collect();
            for tc in self.list_test_cases(&TestCaseFilter::default())? {
                if tc.status == TestCaseStatus::Archived {
                    continue;
                }
                if tc
                    .tags
                    .iter()
                    .any(|t| tag_set.contains(&t.to_ascii_lowercase()))
                    && seen.insert(tc.id.clone())
                {
                    out.push(tc);
                }
            }
        }
        Ok(out)
    }

    pub fn put_suite_run(&self, run: &SuiteRunRecord) -> Result<(), TestCaseError> {
        self.put_json(&suite_run_key(&run.suite_run_id), run)?;
        if let Some(suite_id) = &run.suite_id
            && let Some(mut suite) = self.get_json::<SuiteRecord>(&suite_item_key(suite_id))?
        {
            suite.last_suite_run_id = Some(run.suite_run_id.clone());
            suite.last_suite_run_state = Some(run.state.as_str().to_string());
            self.put_json(&suite_item_key(suite_id), &suite)?;
        }
        Ok(())
    }

    pub fn get_suite_run(&self, suite_run_id: &str) -> Result<SuiteRunRecord, TestCaseError> {
        self.get_json::<SuiteRunRecord>(&suite_run_key(suite_run_id))?
            .ok_or_else(|| TestCaseError::NotFound(format!("Suite run '{suite_run_id}' not found")))
    }

    pub fn list_suite_runs(
        &self,
        suite_id: Option<&str>,
    ) -> Result<Vec<SuiteRunRecord>, TestCaseError> {
        let mut runs: Vec<SuiteRunRecord> = self
            .scan_json_prefix::<SuiteRunRecord>(SUITERUN_ITEM_PREFIX)?
            .into_iter()
            .map(|(_, r)| r)
            .filter(|r| match suite_id {
                Some(sid) => r.suite_id.as_deref() == Some(sid),
                None => true,
            })
            .collect();
        runs.sort_by_key(|a| std::cmp::Reverse(a.started_at));
        Ok(runs)
    }

    // ---- Schedules ----

    fn validate_schedule_target(&self, target: &ScheduleTarget) -> Result<(), TestCaseError> {
        match target {
            ScheduleTarget::TestCase { test_case_id } => {
                let _ = self.get_test_case(test_case_id)?;
            }
            ScheduleTarget::Suite { suite_id } => {
                let _ = self.get_suite(suite_id)?;
            }
        }
        Ok(())
    }

    fn validate_schedule_kind_and_tz(
        kind: &ScheduleKind,
        timezone: &str,
    ) -> Result<String, TestCaseError> {
        let tz = parse_timezone(timezone)?;
        if let ScheduleKind::Cron { expression } = kind {
            let _ = normalize_and_parse_cron(expression)?;
        }
        Ok(tz.name().to_string())
    }

    pub fn create_schedule(
        &self,
        req: CreateScheduleRequest,
    ) -> Result<ScheduleRecord, TestCaseError> {
        let name = req.name.trim().to_string();
        if name.is_empty() {
            return Err(TestCaseError::Validation(
                "Schedule name must be non-empty".to_string(),
            ));
        }
        self.validate_schedule_target(&req.target)?;
        let tz = Self::validate_schedule_kind_and_tz(
            &req.kind,
            req.timezone.as_deref().unwrap_or("UTC"),
        )?;

        let now = Utc::now();
        let enabled = req.enabled.unwrap_or(true);
        let next_run_at = if enabled {
            let computed = compute_next_fire_time(&req.kind, &tz, now)?;
            if matches!(req.kind, ScheduleKind::Once { .. }) && computed.is_none() {
                return Err(TestCaseError::Validation(
                    "One-time schedule 'run_at' must be in the future".to_string(),
                ));
            }
            computed
        } else {
            None
        };

        let record = ScheduleRecord {
            id: Uuid::new_v4().to_string(),
            name,
            target: req.target,
            kind: req.kind,
            timezone: tz,
            env_override: normalize_opt_string(req.env_override),
            enabled,
            next_run_at,
            last_run_at: None,
            last_outcome: None,
            last_run_id: None,
            last_suite_run_id: None,
            active_run_id: None,
            created_at: now,
            updated_at: now,
        };
        self.put_json(&sched_item_key(&record.id), &record)?;
        Ok(record)
    }

    pub fn update_schedule(
        &self,
        id: &str,
        req: UpdateScheduleRequest,
    ) -> Result<ScheduleRecord, TestCaseError> {
        let mut record = self.get_schedule(id)?;
        if let Some(name) = req.name {
            let trimmed = name.trim().to_string();
            if trimmed.is_empty() {
                return Err(TestCaseError::Validation(
                    "Schedule name must be non-empty".to_string(),
                ));
            }
            record.name = trimmed;
        }
        if let Some(target) = req.target {
            self.validate_schedule_target(&target)?;
            record.target = target;
        }
        if let Some(kind) = req.kind {
            record.kind = kind;
        }
        if let Some(tz_raw) = req.timezone {
            record.timezone = parse_timezone(&tz_raw)?.name().to_string();
        }
        record.timezone = Self::validate_schedule_kind_and_tz(&record.kind, &record.timezone)?;
        if let Some(env_ov) = req.env_override {
            record.env_override = normalize_opt_string(Some(env_ov));
        }
        if let Some(enabled) = req.enabled {
            record.enabled = enabled;
        }
        let now = Utc::now();
        record.next_run_at = if record.enabled {
            let computed = compute_next_fire_time(&record.kind, &record.timezone, now)?;
            if matches!(record.kind, ScheduleKind::Once { .. }) && computed.is_none() {
                return Err(TestCaseError::Validation(
                    "One-time schedule 'run_at' must be in the future".to_string(),
                ));
            }
            computed
        } else {
            None
        };
        record.updated_at = now;
        self.put_json(&sched_item_key(id), &record)?;
        Ok(record)
    }

    pub fn toggle_schedule(
        &self,
        id: &str,
        enabled: Option<bool>,
    ) -> Result<ScheduleRecord, TestCaseError> {
        let mut record = self.get_schedule(id)?;
        let next_enabled = enabled.unwrap_or(!record.enabled);
        record.enabled = next_enabled;
        let now = Utc::now();
        record.next_run_at = if next_enabled {
            compute_next_fire_time(&record.kind, &record.timezone, now)?
        } else {
            None
        };
        record.updated_at = now;
        self.put_json(&sched_item_key(id), &record)?;
        Ok(record)
    }

    pub fn put_schedule(&self, record: &ScheduleRecord) -> Result<(), TestCaseError> {
        self.put_json(&sched_item_key(&record.id), record)
    }

    pub fn get_schedule(&self, id: &str) -> Result<ScheduleRecord, TestCaseError> {
        self.get_json::<ScheduleRecord>(&sched_item_key(id))?
            .ok_or_else(|| TestCaseError::NotFound(format!("Schedule '{id}' not found")))
    }

    pub fn list_schedules(&self) -> Result<Vec<ScheduleRecord>, TestCaseError> {
        let mut out: Vec<ScheduleRecord> = self
            .scan_json_prefix::<ScheduleRecord>(SCHED_ITEM_PREFIX)?
            .into_iter()
            .map(|(_, s)| s)
            .collect();
        out.sort_by_key(|a| std::cmp::Reverse(a.updated_at));
        Ok(out)
    }

    pub fn delete_schedule(&self, id: &str) -> Result<(), TestCaseError> {
        let _ = self.get_schedule(id)?;
        let hist_rows = self
            .store
            .scan_prefix_raw(&sched_hist_prefix(id))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        for (k, _) in hist_rows {
            let _ = self.store.delete_raw(&k);
        }
        let _ = self.store.delete_raw(&sched_item_key(id));
        Ok(())
    }

    pub fn record_schedule_execution(
        &self,
        entry: &ScheduleExecutionRecord,
    ) -> Result<(), TestCaseError> {
        let key = sched_hist_key(&entry.schedule_id, entry.fired_at, &entry.exec_id);
        self.put_json(&key, entry)?;

        // Bound retained audit entries per schedule.
        let mut keys = self
            .store
            .scan_prefix_raw(&sched_hist_prefix(&entry.schedule_id))
            .map_err(|e| TestCaseError::Storage(e.to_string()))?;
        if keys.len() > MAX_SCHEDULE_HISTORY {
            keys.sort_by(|a, b| a.0.cmp(&b.0));
            let excess = keys.len() - MAX_SCHEDULE_HISTORY;
            for (old_key, _) in keys.into_iter().take(excess) {
                let _ = self.store.delete_raw(&old_key);
            }
        }
        Ok(())
    }

    pub fn list_schedule_history(
        &self,
        schedule_id: &str,
    ) -> Result<Vec<ScheduleExecutionRecord>, TestCaseError> {
        let _ = self.get_schedule(schedule_id)?;
        let mut entries: Vec<ScheduleExecutionRecord> = self
            .scan_json_prefix::<ScheduleExecutionRecord>(&sched_hist_prefix(schedule_id))?
            .into_iter()
            .map(|(_, e)| e)
            .collect();
        entries.sort_by_key(|a| std::cmp::Reverse(a.fired_at));
        Ok(entries)
    }

    pub fn is_run_still_active(&self, active_id: &str) -> bool {
        if let Ok(Some(sr)) = self.get_json::<SuiteRunRecord>(&suite_run_key(active_id)) {
            return sr.state == SuiteRunState::Running;
        }
        if let Ok(Some(state_raw)) = self.store.get_run_state(active_id) {
            return state_raw.contains("Submitted")
                || state_raw.contains("Compiling")
                || state_raw.contains("Pending")
                || state_raw.contains("Running");
        }
        false
    }

    pub fn counts_summary(&self) -> Result<TestCaseCountsSummary, TestCaseError> {
        let mut tc_counts = BTreeMap::new();
        tc_counts.insert("draft".to_string(), 0u64);
        tc_counts.insert("active".to_string(), 0u64);
        tc_counts.insert("archived".to_string(), 0u64);
        for (_, tc) in self.scan_json_prefix::<TestCaseRecord>(TC_ITEM_PREFIX)? {
            *tc_counts.entry(tc.status.as_str().to_string()).or_insert(0) += 1;
        }
        let suites_total = self
            .store
            .scan_prefix_raw(SUITE_ITEM_PREFIX)
            .map_err(|e| TestCaseError::Storage(e.to_string()))?
            .len() as u64;
        let schedules_enabled = self
            .list_schedules()?
            .into_iter()
            .filter(|s| s.enabled)
            .count() as u64;
        Ok(TestCaseCountsSummary {
            test_cases_by_status: tc_counts,
            suites_total,
            schedules_enabled,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::config::StorageConfig;
    use crate::profiles::SledProfileStore;
    use tempfile::tempdir;

    const VALID_MOCK_YAML: &str = r#"
test: orders.smoke.health
description: Smoke check
scenario:
  - name: check_ok
    protocol: http
    endpoint: https://example.test/health
    mock:
      response:
        status: 200
"#;

    const PROFILE_DEPENDENT_YAML: &str = r#"
test: orders.profile.required
config:
  env: dev
  connection: missing_conn
scenario:
  - name: call_api
    protocol: https
    path: /v1/orders
    mock:
      response:
        status: 200
"#;

    fn make_store() -> (Arc<SqlStore>, TestCaseStore, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let store = Arc::new(
            SqlStore::new(&StorageConfig {
                data_dir: dir.path().to_path_buf(),
                ..Default::default()
            })
            .unwrap(),
        );
        let tc = TestCaseStore::new(Arc::clone(&store));
        (store, tc, dir)
    }

    #[test]
    fn test_cron_and_timezone_parsing_and_next_fire() {
        assert!(normalize_and_parse_cron("*/5 * * * *").is_ok());
        assert!(normalize_and_parse_cron("0 */5 * * * *").is_ok());
        assert!(normalize_and_parse_cron("bad cron").is_err());
        assert!(parse_timezone("America/Chicago").is_ok());
        assert!(parse_timezone("Mars/Olympus").is_err());

        let base = Utc::now();
        let next = compute_next_fire_time(
            &ScheduleKind::Cron {
                expression: "*/5 * * * *".to_string(),
            },
            "America/Chicago",
            base,
        )
        .unwrap()
        .unwrap();
        assert!(next > base);
    }

    #[test]
    fn test_draft_vs_active_validation_versioning_and_conflict_guards() {
        let (sled, tc_store, _dir) = make_store();
        let profiles_store = Arc::new(SledProfileStore::new(Arc::clone(&sled)).unwrap());
        let reg = ProfileRegistry::new(Some(profiles_store), None);

        // Active test case referencing missing profile fails loudly
        let err = tc_store
            .create_test_case(
                CreateTestCaseRequest {
                    yaml_content: PROFILE_DEPENDENT_YAML.to_string(),
                    name: None,
                    description: None,
                    status: Some(TestCaseStatus::Active),
                    env: None,
                    tags: vec!["smoke".to_string()],
                    owner: Some("agent".to_string()),
                    story_ref: Some("STORY-99".to_string()),
                    change_note: None,
                },
                Some(&reg),
            )
            .unwrap_err();
        assert!(matches!(err, TestCaseError::Validation(_)));

        // Draft allows missing profile reference for TDD authoring
        let draft = tc_store
            .create_test_case(
                CreateTestCaseRequest {
                    yaml_content: PROFILE_DEPENDENT_YAML.to_string(),
                    name: None,
                    description: None,
                    status: Some(TestCaseStatus::Draft),
                    env: None,
                    tags: vec!["smoke".to_string()],
                    owner: Some("agent".to_string()),
                    story_ref: Some("STORY-99".to_string()),
                    change_note: Some("initial draft".to_string()),
                },
                Some(&reg),
            )
            .unwrap();
        assert_eq!(draft.version, 1);
        assert_eq!(draft.namespace, "orders/profile/required");

        // Duplicate namespace rejected
        let dup = tc_store.create_test_case(
            CreateTestCaseRequest {
                yaml_content: PROFILE_DEPENDENT_YAML.to_string(),
                name: None,
                description: None,
                status: Some(TestCaseStatus::Draft),
                env: None,
                tags: vec![],
                owner: None,
                story_ref: None,
                change_note: None,
            },
            Some(&reg),
        );
        assert!(matches!(dup, Err(TestCaseError::AlreadyExists(_))));

        // Update creates v2 snapshot keeping v1 immutable
        let updated = tc_store
            .update_test_case(
                &draft.id,
                UpdateTestCaseRequest {
                    yaml_content: Some(VALID_MOCK_YAML.to_string()),
                    status: Some(TestCaseStatus::Active),
                    change_note: Some("switched to valid mock".to_string()),
                    ..Default::default()
                },
                Some(&reg),
            )
            .unwrap();
        assert_eq!(updated.version, 2);
        let versions = tc_store.list_test_case_versions(&draft.id).unwrap();
        assert_eq!(versions.len(), 2);
        assert_eq!(versions[0].version, 2);
        assert_eq!(versions[1].version, 1);

        // Create referencing suite + schedule -> delete without force returns Conflict
        let suite = tc_store
            .create_suite(CreateSuiteRequest {
                name: "smoke-suite".to_string(),
                description: None,
                test_case_ids: vec![draft.id.clone()],
                tag_filter: None,
                env: None,
                concurrency: Some(2),
                fail_fast: Some(true),
                owner: None,
            })
            .unwrap();
        let sched = tc_store
            .create_schedule(CreateScheduleRequest {
                name: "nightly".to_string(),
                target: ScheduleTarget::TestCase {
                    test_case_id: draft.id.clone(),
                },
                kind: ScheduleKind::Cron {
                    expression: "0 2 * * *".to_string(),
                },
                timezone: Some("UTC".to_string()),
                env_override: None,
                enabled: Some(true),
            })
            .unwrap();

        let conflict = tc_store.delete_test_case(&draft.id, false).unwrap_err();
        assert!(matches!(conflict, TestCaseError::Conflict { .. }));

        // Verify prune_runs never touches tc:/suite:/sched: keys
        let report = sled.prune_runs(None, Some(0), Utc::now()).unwrap();
        assert_eq!(report.deleted, 0);
        assert!(tc_store.get_test_case(&draft.id).is_ok());
        assert!(tc_store.get_suite(&suite.id).is_ok());
        assert!(tc_store.get_schedule(&sched.id).is_ok());

        // Force delete removes test case and disables schedule + cleans suite membership
        tc_store.delete_test_case(&draft.id, true).unwrap();
        assert!(!tc_store.get_schedule(&sched.id).unwrap().enabled);
        assert!(
            tc_store
                .get_suite(&suite.id)
                .unwrap()
                .test_case_ids
                .is_empty()
        );
    }
}
