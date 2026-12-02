use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

fn default_step_timeout_ms() -> u64 {
    10_000
}

fn default_trace_mode() -> String {
    "full".to_string()
}

fn default_fail_on_http_error() -> bool {
    true
}

/// The overall execution plan for a given TestPlan
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionPlan {
    pub run_id: String,
    pub namespace: String,
    pub config: ExecutionConfig,
    #[serde(default)]
    pub data_sources: Vec<crate::dsl::dsl_parser::DataSource>,
    pub tasks: Vec<ExecutionTask>,
    pub metadata: PlanMetadata,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionConfig {
    pub virtual_users: u32,
    pub duration_ms: u64,
    #[serde(default = "default_step_timeout_ms")]
    pub step_timeout_ms: u64,
    pub mock_strategy: String,
    #[serde(default = "default_trace_mode")]
    pub trace_mode: String,
    #[serde(default = "default_fail_on_http_error")]
    pub fail_on_http_error: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc: Option<crate::dsl::dsl_parser::GrpcDefaults>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ldap: Option<crate::dsl::dsl_parser::LdapDefaults>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PlanMetadata {
    pub submitted_at: DateTime<Utc>,
    pub description: Option<String>,
}

/// A single execution unit within the plan (a flattened DAG node)
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct ExecutionTask {
    pub task_id: String,
    pub step_name: String,
    pub dependencies: Vec<String>,
    // The raw DSL step to execute
    pub step_definition: crate::dsl::dsl_parser::Step,
}

/// State of an entire test run
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum RunState {
    Submitted,
    Compiling,
    Pending,
    Running,
    Completed,
    Failed(String),
    Cancelled,
}

/// State of an individual Virtual User instance
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum VuState {
    Spawned,
    Executing(String), // task_id
    WaitingOnDependency,
    Completed,
    Failed { task_id: String, error: String },
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ValidationResult {
    pub rule: String,
    pub passed: bool,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(tag = "change", rename_all = "snake_case")]
pub enum ContextChange {
    Added { value: String },
    Modified { before: String, after: String },
    Removed { before: String },
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepRequestTrace {
    pub protocol: String,
    pub mocked: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepResponseTrace {
    pub status_code: u16,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body: Option<serde_json::Value>,
}

/// The result of executing a single step
#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct StepResult {
    pub run_id: String,
    pub vu_id: u32,
    pub task_id: String,
    #[serde(default)]
    pub step_name: String,
    pub retry_attempt: u32,
    pub status: StepStatus,
    pub latency_ms: u64,
    pub executed_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request: Option<StepRequestTrace>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub response: Option<StepResponseTrace>,
    #[serde(default)]
    pub context_diff: HashMap<String, ContextChange>,
    #[serde(default)]
    pub validations: Vec<ValidationResult>,
    pub context_before: HashMap<String, String>,
    pub context_after: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum StepStatus {
    Success,
    Failed(String),
}
