# evento Product Backlog

## P0 — Run & VU Operational Telemetry (Admin UI + API + MCP) — COMPLETED

### 1. Run-Level Wall-Clock Duration & Lifecycle Timestamps — COMPLETED
- Recorded `started_at`, `completed_at`, and `elapsed_ms` in `RunOperationalStats` / `SledStore` (`run:<id>:meta`), exposed via `GET /api/v1/tests/runs/{run_id}`, `GET /api/v1/tests/runs/{run_id}/summary`, `evento run`, MCP `get_run_results`, and rendered in the Admin UI Run Duration card.

### 2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage) — COMPLETED
- Added background `sysinfo` `ResourceSampler` (`EVENTO_RESOURCE_SAMPLE_MS`, default 1s) tracking `avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, `net_tx_bytes`, and `samples`, rendered in the Admin UI Resource Usage card.

### 3. Real Per-VU Progress & Operational Breakdown — COMPLETED
- Tracked per-VU `VuStats` (`vu_id`, `state`, `started_at`, `completed_at`, `elapsed_ms`, `steps_passed`, `steps_failed`, `avg_latency_ms`) and rendered proportional pass/fail progress bars, duration, step counts, and avg latency in the VU Instances table.

### 4. Run-Level Throughput & Latency Summary Card in Admin UI — COMPLETED
- Added `throughput_steps_per_sec` to `RunSummary` (`summarize_results_with_meta`), fetched `/summary` from `loadRunDetailsData`, and rendered Throughput, Total/Passed/Failed/Unrecovered counts, Error Rate, and `min/avg/p50/p95/p99/max` latency in the Admin UI Run Inspector.

---

## P1 — Load Engine & DSL Completeness

### 5. Duration-Based VU Looping & Ramp-Up Pacing — COMPLETED
- Separated `config.duration` (`run_duration_ms`) from `config.timeout` (`timeout_ms`, auto-extended when omitted for duration/ramp-up runs), rejecting invalid/zero values, `virtual_users == 0`, and `timeout < ramp_up + duration`.
- Added steady-state VU iteration looping until `ramp_up + duration` with immediate mid-iteration stop on duration expiry, continue-on-unrecovered-failure load semantics, per-iteration `ResettableCookieJar` / `VuContext` variable reset (keeping TCP/protocol pools warm), and `iter:{}`-scoped Sled result keys.
- Implemented `linear`, `step`, and `normal_distribution` VU startup pacing in `RunManager::execute` with cancellation-aware ramp-up wait and `failures_only` default `trace_mode` when `duration` is set.

### 6. Strict YAML Unknown-Key Warnings — COMPLETED
- Added recursive YAML schema key validation and Levenshtein typo suggestions in `src/dsl/schema_check.rs` (handling YAML anchors/`<<` merges while allowing `x-` extension keys and arbitrary user-data maps such as `headers`, `params`, `body`, `extract`, `metadata`, `with`, `fields`, `dimensions`, `mock.response.*`, and JSON schemas).
- Enforced strict unknown-key rejection across `TestPlan::from_yaml_str`, `ModuleDefinition::from_yaml_str`, CLI `evento validate`/`evento run`, REST `POST /api/v1/tests/run`, and MCP `validate_dsl`/`run_test`, returning structured `unknown_keys` diagnostics with suggestions.

### 7. Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding — COMPLETED
- Implemented `DataSourceRegistry` in `src/engine/data_source.rs` loading RFC-4180 CSV, JSON/NDJSON, Postgres SQL queries, and `faker` generators (including `from_source(source.col)` referential integrity) with `sequential`, `random`, and `shuffle` wrap-around sampling per VU iteration.
- Added compile-time validation in `Compiler::compile`, fail-loud pre-launch handling in `RunManager::execute` (`RunState::Failed`), namespaced `<source>.<col>` + `<source>` seeding in `VuWorker`, and recursive JSON secret redaction in `redact_map` so Admin UI `Initial VU Variables` renders safely.

### 8. End-of-Run Business Rules (`validation.business_rules`) & `track_metric` — COMPLETED
- Evaluated step-level `track_metric` (`evaluate_track_metric` supporting boolean assertions, numeric paths/interpolations, `request.body.*`/`context.*`/`json.*` dimensions with secret redaction) and persisted `TrackedMetricSample` in `StepResult`.
- Aggregated `RunSummary.custom_metrics` (with per-dimension `by_dimension` breakdowns) and evaluated `validation.business_rules` via sandboxed Rhai (`operator` support `>=`/`<=`/`>`/`<`/`==`/`!=` + boolean-only expressions, smart boolean-rate vs numeric-sum defaults, and duration SLA gating) across `RunManager`, CLI, REST API, and Admin UI.

### 9. Typed Context Values or Rhai Type Helpers — COMPLETED
- Added lossless `typed_values: HashMap<String, serde_json::Value>` alongside `variables` in `VuContext` (`set_typed`, `resolve_typed_expression`, `interpolate_json_value`), updating `extract`, `loop` items, `data_sources`, `parallel` branch merges, HTTP/Kafka JSON bodies, and gRPC Protobuf payloads while keeping `"00123"` strings uncoerced and escaping embedded strings cleanly.
- Exposed native `typed` map in `ScriptExecutor` alongside backward-compatible `context`, and registered `as_int`, `as_float`, `as_bool`, `as_str`, `as_json`, and idempotent `parse_int`/`parse_float` Rhai helpers.

### 10. Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx) — COMPLETED
- Implemented `expected_status`, `fail_on_http_error`, status-aware `validate`, `in [...]` validator operator, always-on `extract` for 4xx/5xx payloads, structured `params`/`query_params`, `retry.retry_on`, and `RunState::Failed` propagation for unrecovered step failures.

### 11. Strict Unresolved-Variable Mode — COMPLETED
- Added opt-in `config.strict_variables` (`false` by default) across the AST, schema validator (`src/dsl/schema_check.rs`), `Compiler`, CLI (`--strict-vars`), REST `POST /api/v1/tests/run` (`strict_variables`), and MCP `run_test` (`strict_variables`).
- Added single-pass `VuContext::interpolate_checked`, `find_unresolved_in_str`, `try_interpolate`, and `find_unresolved_in_json` supporting `$${literal}` escaping and treating defined `""` and JSON `null` values as resolved while failing missing keys, empty `${}`, and invalid generators.
- Enforced fail-fast pre-dispatch strict validation across `data_sources`, `loop.from`/`loop.count`, protocol request fields (including `params` keys/values and active `config.grpc`/`config.ldap` defaults), `mock`, and post-extraction `validate` / `track_metric` expressions (skipping raw Rhai `script` blocks), blocking wire requests and bypassing retries while still honoring `on_failure` transitions.

### 12. Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`) — COMPLETED
- Removed all 13 orphaned `tests/*.yaml` fixtures after migrating their distinct control-flow, Rhai math/error-routing, `async`/`wait_for`, `within` polling, simulator mock, and multi-protocol scenarios into Rust integration tests, and fixed `HttpExecutor` to avoid emitting duplicate `Content-Type` headers when explicitly overridden.
- Added `tests/matrix_integration_test.rs` covering all 6 layers of `TESTING_GUIDELINES.md`: compiler boundary rejections, `async`/`wait_for` & Rhai error recovery, live HTTP verbs/`302` redirects/`step_timeout`/connection-refused/`HTTP_PROXY`+`NO_PROXY` routing, closed-port Postgres/Kafka/Cassandra failures plus `#[ignore]` live broker tests, 1,000-item loops & `> 1 MB` payloads, malformed-JSON/XML/HTML-502/204/form/binary payloads, multi-VU live cookie isolation, end-to-end secret redaction, and CLI smoke tests.

### 13. Compound `validate` Expressions (`&&`, `||`, Regex, and `null` Assertions) — COMPLETED
- Added `src/engine/validate_expr.rs` using `regex` (`RegexBuilder` with 1 MiB size limit) implementing a recursive-descent parser and evaluator for `||`, `&&`, unary `!`, parentheses `(...)`, `=~`/`!~` (quoted patterns and `/pattern/flags`), `!contains`, `!in`, `!exists`, bare boolean paths, and unquoted `null` assertions (matching both explicit JSON `null` and omitted keys while keeping `exists` key-presence strict).
- Wired compile-time rule syntax and static regex validation into `Compiler::compile` (including nested `parallel` and `loop.do` steps) and fail-loud `Result<bool, String>` evaluation into `VuContext::try_evaluate_boolean_rule` and `VuWorker` (preventing `!` from inverting errors and recognizing `response.status` anywhere inside compound rules).

### 14. Non-Blocking `delay` & Conditional `poll` (`until`) Steps — COMPLETED
- Added `delay` (string duration or structured `duration`/`min`/`max` + additive `jitter`) and `poll` (`interval`, `within`, `max_attempts`, optional `backoff`, `max_interval`, `jitter`, and `until`) AST nodes and strict schema keys in `src/dsl/dsl_parser.rs` and `src/dsl/schema_check.rs`.
- Enforced `100ms` `poll.interval` floor, mandatory `within` + `max_attempts >= 1`, `until` syntax/regex checks, backoff/jitter bounds, and mutual-exclusion rules in `Compiler::compile`.
- Implemented cancellable non-blocking sleeps, transient error/status continuation, fail-fast deterministic strict/syntax errors, and final-result-only Sled persistence in `VuWorker` (`src/engine/worker.rs`).

---

## P2 — Enterprise Protocols, Security & Distribution

### 15. Async Observation & Additional Protocols
- Implement Kafka `mode: observe` (consumer/CDC matching with `within` temporal assertions).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Generic `gRPC` unary & server-streaming (`tonic`, `prost-reflect`, `protox`, Server Reflection, `DescriptorPool` cache, `config.grpc` defaults, TLS/mTLS, `grpc-status-details-bin` decoding) is COMPLETED; add client/bidirectional gRPC streaming and `JMS`/`AMQP` protocol executors.

### 16. Security, Auth, API Pagination & Sled Retention
- Add OAuth2 / Bearer token authentication for `evento server` REST API (`:9090`), Admin UI, and SSE MCP endpoint (`:9080`).
- Add pagination (`limit`, `offset`, namespace/state filters) to `GET /api/v1/tests/runs` and configurable TTL / max-run retention cleanup in `SledStore`.
- Bundle Chart.js and fonts locally inside `src/admin/ui/` for air-gapped enterprise deployments.
- Expose `/metrics` in Prometheus exposition format.

### 17. Packaging & Developer Experience
- Add an in-browser YAML editor (`Validate` + `Run Now`) and report export (`JSON` / `JUnit`) to `src/admin/ui/index.html`.
- Publish `evento` to `crates.io` (`cargo install evento`).
- Add `x86_64-apple-darwin` cross-compiled binary target on `ubuntu-latest` or `macos-latest` so Intel Macs also get pre-built Homebrew binaries.
