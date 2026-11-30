use crate::engine::state::{StepResult, StepStatus};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FailureDetail {
    pub step_name: String,
    pub task_id: String,
    pub vu_id: u32,
    pub retry_attempt: u32,
    pub reason: String,
    pub context_before: HashMap<String, String>,
    pub context_after: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSummary {
    pub total_steps: usize,
    pub passed_steps: usize,
    pub failed_steps: usize,
    pub unrecovered_failures: usize,
    pub error_rate: f64,
    pub min_latency_ms: u64,
    pub avg_latency_ms: f64,
    pub p50_latency_ms: u64,
    pub p95_latency_ms: u64,
    pub p99_latency_ms: u64,
    pub max_latency_ms: u64,
    pub failures: Vec<FailureDetail>,
}

#[must_use]
pub fn summarize_results(results: &[StepResult]) -> RunSummary {
    if results.is_empty() {
        return RunSummary {
            total_steps: 0,
            passed_steps: 0,
            failed_steps: 0,
            unrecovered_failures: 0,
            error_rate: 0.0,
            min_latency_ms: 0,
            avg_latency_ms: 0.0,
            p50_latency_ms: 0,
            p95_latency_ms: 0,
            p99_latency_ms: 0,
            max_latency_ms: 0,
            failures: Vec::new(),
        };
    }

    let mut passed_steps = 0usize;
    let mut failed_steps = 0usize;
    let mut latencies = Vec::with_capacity(results.len());
    let mut sum_latency: u128 = 0;
    let mut failures = Vec::new();
    let mut latest_attempts: HashMap<(u32, String), (u32, bool)> = HashMap::new();

    for res in results {
        latencies.push(res.latency_ms);
        sum_latency += u128::from(res.latency_ms);
        let is_failed = match &res.status {
            StepStatus::Success => {
                passed_steps += 1;
                false
            }
            StepStatus::Failed(reason) => {
                failed_steps += 1;
                failures.push(FailureDetail {
                    step_name: if res.step_name.is_empty() {
                        res.task_id.clone()
                    } else {
                        res.step_name.clone()
                    },
                    task_id: res.task_id.clone(),
                    vu_id: res.vu_id,
                    retry_attempt: res.retry_attempt,
                    reason: reason.clone(),
                    context_before: res.context_before.clone(),
                    context_after: res.context_after.clone(),
                });
                true
            }
        };

        let key = (res.vu_id, res.task_id.clone());
        match latest_attempts.get_mut(&key) {
            Some(entry) if res.retry_attempt >= entry.0 => {
                *entry = (res.retry_attempt, is_failed);
            }
            None => {
                latest_attempts.insert(key, (res.retry_attempt, is_failed));
            }
            _ => {}
        }
    }

    let unrecovered_failures = latest_attempts
        .values()
        .filter(|(_, failed)| *failed)
        .count();

    latencies.sort_unstable();
    let total_steps = results.len();
    let min_latency_ms = latencies[0];
    let max_latency_ms = latencies[total_steps - 1];
    let avg_latency_ms = sum_latency as f64 / total_steps as f64;
    let error_rate = failed_steps as f64 / total_steps as f64;

    RunSummary {
        total_steps,
        passed_steps,
        failed_steps,
        unrecovered_failures,
        error_rate,
        min_latency_ms,
        avg_latency_ms,
        p50_latency_ms: percentile(&latencies, 0.50),
        p95_latency_ms: percentile(&latencies, 0.95),
        p99_latency_ms: percentile(&latencies, 0.99),
        max_latency_ms,
        failures,
    }
}

fn percentile(sorted: &[u64], pct: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * pct).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn make_result(
        task_id: &str,
        step_name: &str,
        retry_attempt: u32,
        latency_ms: u64,
        status: StepStatus,
    ) -> StepResult {
        StepResult {
            run_id: "run-1".to_string(),
            vu_id: 0,
            task_id: task_id.to_string(),
            step_name: step_name.to_string(),
            retry_attempt,
            status,
            latency_ms,
            executed_at: Utc::now(),
            request: None,
            response: None,
            context_diff: HashMap::new(),
            validations: Vec::new(),
            context_before: HashMap::new(),
            context_after: HashMap::new(),
        }
    }

    #[test]
    fn test_summarize_results_empty_and_populated() {
        let empty = summarize_results(&[]);
        assert_eq!(empty.total_steps, 0);
        assert_eq!(empty.unrecovered_failures, 0);
        assert_eq!(empty.error_rate, 0.0);

        let data = vec![
            make_result("t-1", "s1", 1, 10, StepStatus::Success),
            make_result("t-2", "s2", 1, 20, StepStatus::Success),
            make_result("t-3", "s3", 1, 50, StepStatus::Success),
            make_result(
                "t-4",
                "s4",
                1,
                100,
                StepStatus::Failed("Timeout".to_string()),
            ),
        ];
        let summary = summarize_results(&data);
        assert_eq!(summary.total_steps, 4);
        assert_eq!(summary.passed_steps, 3);
        assert_eq!(summary.failed_steps, 1);
        assert_eq!(summary.unrecovered_failures, 1);
        assert!((summary.error_rate - 0.25).abs() < f64::EPSILON);
        assert_eq!(summary.min_latency_ms, 10);
        assert_eq!(summary.max_latency_ms, 100);
        assert_eq!(summary.p99_latency_ms, 100);
        assert_eq!(summary.failures.len(), 1);
        assert_eq!(summary.failures[0].step_name, "s4");

        // Retry recovery: attempt 1 fails, attempt 2 succeeds -> failed_steps=1, unrecovered_failures=0
        let recovered_data = vec![
            make_result("t-1", "flaky", 1, 15, StepStatus::Failed("503".to_string())),
            make_result("t-1", "flaky", 2, 12, StepStatus::Success),
        ];
        let recovered_summary = summarize_results(&recovered_data);
        assert_eq!(recovered_summary.total_steps, 2);
        assert_eq!(recovered_summary.failed_steps, 1);
        assert_eq!(recovered_summary.unrecovered_failures, 0);
    }
}
