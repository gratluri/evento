export interface SystemStatus {
  evento_core: string;
  sled_store: string;
  postgres_store: string;
  mcp_server: string;
  uptime_seconds: number;
  version?: string;
}

export interface SystemMetricSnapshot {
  timestamp: number;
  cpu_usage: number;
  memory_used: number;
  memory_total: number;
  network_rx: number;
  network_tx: number;
  tasks_created: number;
  tasks_completed: number;
}

export type RunState =
  | 'Submitted'
  | 'Compiling'
  | 'Pending'
  | 'Running'
  | 'Completed'
  | 'Cancelled'
  | { Failed: string };

export interface PlanMetadata {
  submitted_at: string;
  description?: string | null;
  replayed_from_run_id?: string | null;
}

export interface ExecutionConfig {
  virtual_users: number;
  timeout_ms: number;
  run_duration_ms?: number | null;
  ramp_up?: {
    strategy: string;
    duration_ms: number;
    steps?: number | null;
  } | null;
  step_timeout_ms: number;
  mock_strategy: string;
  trace_mode: string;
  fail_on_http_error: boolean;
  strict_variables: boolean;
  grpc?: Record<string, unknown> | null;
  ldap?: Record<string, unknown> | null;
}

export interface ExecutionTask {
  task_id: string;
  step_name: string;
  dependencies: string[];
  step_definition: Record<string, unknown>;
}

export type DataSource = Record<string, unknown>;

export interface ExecutionPlan {
  run_id: string;
  namespace: string;
  config: ExecutionConfig;
  data_sources?: DataSource[];
  initial_variables?: Record<string, string>;
  tasks?: ExecutionTask[];
  validation?: Record<string, unknown> | null;
  metadata?: PlanMetadata;
}

export interface ResourceUsageStats {
  avg_cpu_pct: number;
  peak_cpu_pct: number;
  avg_rss_mb: number;
  peak_rss_mb: number;
  net_rx_bytes: number;
  net_tx_bytes: number;
  samples: number;
}

export interface VuStats {
  vu_id: number;
  state: string;
  started_at: string;
  completed_at?: string | null;
  elapsed_ms: number;
  steps_passed: number;
  steps_failed: number;
  avg_latency_ms: number;
}

export interface BusinessRuleResult {
  name: string;
  actual_expr: string;
  actual_value?: number | null;
  threshold?: number | null;
  operator?: string | null;
  passed: boolean;
  error?: string | null;
}

export interface CustomMetricDimensionSummary {
  dimensions: Record<string, string>;
  count: number;
  sum: number;
  avg: number;
  rate?: number | null;
  min: number;
  max: number;
}

export interface CustomMetricSummary {
  name: string;
  is_boolean: boolean;
  count: number;
  sum: number;
  avg: number;
  rate?: number | null;
  min: number;
  max: number;
  by_dimension?: CustomMetricDimensionSummary[];
}

export interface FailureDetail {
  step_name: string;
  task_id: string;
  vu_id: number;
  retry_attempt: number;
  reason: string;
  context_before: Record<string, string>;
  context_after: Record<string, string>;
}

export interface RunSummary {
  total_steps: number;
  passed_steps: number;
  failed_steps: number;
  unrecovered_failures: number;
  error_rate: number;
  min_latency_ms: number;
  avg_latency_ms: number;
  p50_latency_ms: number;
  p95_latency_ms: number;
  p99_latency_ms: number;
  max_latency_ms: number;
  failures: FailureDetail[];
  started_at?: string | null;
  completed_at?: string | null;
  elapsed_ms?: number | null;
  throughput_steps_per_sec?: number | null;
  resources?: ResourceUsageStats | null;
  vu_stats?: VuStats[];
  custom_metrics?: CustomMetricSummary[];
  business_rules?: BusinessRuleResult[];
  replayed_from_run_id?: string | null;
}

export type StepStatus = 'Success' | { Failed: string };

export interface StepRequestTrace {
  protocol: string;
  mocked: boolean;
  method?: string | null;
  target?: string | null;
  headers: Record<string, string>;
  body?: unknown;
}

export interface StepResponseTrace {
  status_code: number;
  headers: Record<string, string>;
  body?: unknown;
}

export type ContextChange =
  | { change: 'added'; value: string }
  | { change: 'modified'; before: string; after: string }
  | { change: 'removed'; before: string };

export interface ValidationResult {
  rule: string;
  passed: boolean;
}

export interface TrackedMetricSample {
  name: string;
  value: number;
  is_boolean: boolean;
  dimensions?: Record<string, string>;
}

export interface StepResult {
  run_id: string;
  vu_id: number;
  iteration?: number;
  task_id: string;
  step_name: string;
  retry_attempt: number;
  status: StepStatus;
  latency_ms: number;
  executed_at: string;
  request?: StepRequestTrace | null;
  response?: StepResponseTrace | null;
  context_diff: Record<string, ContextChange>;
  validations: ValidationResult[];
  tracked_metric?: TrackedMetricSample | null;
  context_before: Record<string, string>;
  context_after: Record<string, string>;
}

export interface RunDetail {
  run_id: string;
  plan?: ExecutionPlan | null;
  state: RunState | string;
  started_at?: string | null;
  completed_at?: string | null;
  elapsed_ms?: number | null;
  resources?: ResourceUsageStats | null;
  vu_stats?: VuStats[];
  business_rules?: BusinessRuleResult[];
  replayed_from_run_id?: string | null;
  replayable?: boolean;
}

export interface ReplayConfigOverrides {
  virtual_users?: number;
  mock_strategy?: string;
  trace_mode?: string;
  strict_variables?: boolean;
  fail_on_http_error?: boolean;
  timeout_ms?: number;
  step_timeout_ms?: number;
}

export interface ReplayRequest {
  config?: ReplayConfigOverrides;
  variables?: Record<string, string>;
}

export interface ReplayRunResponse {
  run_id: string;
  replayed_from_run_id: string;
  namespace: string;
  status: string;
}

export interface BatchReplayRequest {
  run_ids: string[];
  config?: ReplayConfigOverrides;
  variables?: Record<string, string>;
}

export interface BatchReplayItemResult {
  source_run_id: string;
  status: string;
  run_id?: string | null;
  replayed_from_run_id?: string | null;
  namespace?: string | null;
  error?: string | null;
  code?: string | null;
  http_status: number;
}

export interface BatchReplayResponse {
  total: number;
  succeeded: number;
  failed: number;
  results: BatchReplayItemResult[];
}
