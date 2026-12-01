# evento Product Backlog

## P0 — Run & VU Operational Telemetry (Admin UI + API + MCP)

### 1. Run-Level Wall-Clock Duration & Lifecycle Timestamps
- **Problem:** The Admin UI shows `submitted_at` and a green badge, but does not record or display when a run started, finished, or how long it took.
- **Scope:**
  - Record `started_at`, `completed_at`, and `elapsed_ms` in `RunMetadata` / `SledStore` (`run:<id>:meta`).
  - Include `started_at`, `completed_at`, and `elapsed_ms` in `GET /api/v1/tests/runs/{run_id}`, `GET /api/v1/tests/runs/{run_id}/summary`, `evento run`, and MCP `get_run_results`.
  - Display a top-level **Run Duration** card in the Admin UI Run Inspector (`src/admin/ui/index.html`).

### 2. Per-Run Resource Utilization Stats (CPU, Memory, Network, Storage)
- **Problem:** Users cannot see how much CPU, RAM, or network I/O a test run consumed.
- **Scope:**
  - Sample `sysinfo` process-level (`evento` PID) and host-level CPU %, RSS memory (MB), and network RX/TX deltas at a configurable interval (e.g. 1s) while a run is active.
  - Compute `avg_cpu_pct`, `peak_cpu_pct`, `avg_rss_mb`, `peak_rss_mb`, `net_rx_bytes`, and `net_tx_bytes` for the run window and persist them in `RunOperationalStats`.
  - Render a **Resource Usage** summary strip (`CPU Avg/Peak`, `Peak Memory`, `Network RX/TX`) inside the Run Inspector.

### 3. Real Per-VU Progress & Operational Breakdown
- **Problem:** The VU Instances table in `src/admin/ui/index.html` currently renders a hardcoded `100%` green bar and run-level state for every VU.
- **Scope:**
  - Track per-VU `VuStats` (`vu_id`, `state`, `started_at`, `completed_at`, `elapsed_ms`, `steps_passed`, `steps_failed`, `avg_latency_ms`).
  - Render accurate proportional green/red progress bars, per-VU duration, and step pass/fail counts in the VU table.

### 4. Run-Level Throughput & Latency Summary Card in Admin UI
- **Problem:** `/api/v1/tests/runs/{run_id}/summary` computes `p50`/`p95`/`p99` and `error_rate`, but the Admin UI does not display them in the Run Inspector.
- **Scope:**
  - Fetch `/summary` when opening a run in `loadRunDetailsData`.
  - Display `Throughput (steps/sec)`, `Total/Passed/Failed/Unrecovered`, `Error Rate`, and `Latency (min/avg/p50/p95/p99/max)` in the Run Inspector header.

---

## P1 — Load Engine & DSL Completeness

### 5. Duration-Based VU Looping & Ramp-Up Pacing
- **Problem:** `config.duration` currently acts only as a run timeout; each VU executes the scenario once and exits.
- **Scope:**
  - Loop each VU over the scenario until `config.duration` expires when `duration` is set (and run once when omitted).
  - Implement `ramp_up` strategies (`linear`, `step`, `normal_distribution`) in `RunManager::execute`.

### 6. Strict YAML Unknown-Key Warnings
- **Problem:** `serde_yaml` silently ignores misspelled keys (such as `virtual_user` instead of `virtual_users`), causing unexpected defaults.
- **Scope:**
  - Validate raw YAML keys against the `eDSL` schema during `validate_dsl` and `evento validate`, returning clear warnings/errors for unknown keys.

### 7. Data Sources (`csv`, `json`, `database`) & Initial Variable Seeding
- **Problem:** `data_sources` are parsed and included in `ExecutionPlan`, but records are not loaded into `VuContext` at runtime.
- **Scope:**
  - Implement `csv`, `json`, and `postgres` data source loaders in `RunManager` with `sequential`, `random`, and `shuffle` sampling.
  - Seed each VU's initial variables from the sampled row so the Admin UI's `Initial Inputs` panel shows exact input rows.

### 8. End-of-Run Business Rules (`validation.business_rules`) & `track_metric`
- **Problem:** `track_metric` and `validation.business_rules` are parsed in the AST but not evaluated at runtime.
- **Scope:**
  - Evaluate `track_metric` expressions per step and aggregate custom business metrics by dimension.
  - Evaluate `validation.business_rules` at run completion and fail the run if thresholds are violated.

### 9. Typed Context Values or Rhai Type Helpers
- **Problem:** `VuContext` flattens every extracted value into `String`, forcing Rhai scripts to know whether numbers/statuses arrived as strings (e.g., `context.responseStatus != "200"` vs `!= 200`).
- **Scope:**
  - Support typed context lookups/helpers (or lossless `serde_json::Value` backing with string-safe interpolation) while preserving string formatting for leading-zero IDs (e.g., `"00123"`).

### 10. Configurable Non-2xx Handling (`extract` & `validate` on 4xx/5xx)
- **Problem:** `VuWorker` immediately returns `Protocol Error <status>` on HTTP status `>= 400`, skipping `extract` and `validate` even when a test expects or inspects a `4xx`/`5xx` payload.
- **Scope:**
  - Always run `extract` before status checks or allow `validate` rules on `response.status >= 400` to govern pass/fail semantics when status rules are present.

### 11. Strict Unresolved-Variable Mode
- **Problem:** `${missing_var}` placeholders pass through as literal strings during URL/header/body interpolation, masking typos until an upstream system rejects the request.
- **Scope:**
  - Add an opt-in config/CLI flag (`strict_variables: true` / `--strict-vars`) that fails a step cleanly if any interpolation expression remains unresolved.

### 12. Comprehensive Test Matrix Expansion (`TESTING_GUIDELINES.md`)
- **Problem:** Legacy standalone `.yaml` files in `tests/` are not executed by `cargo test`, and runtime coverage still lacks live Postgres/Kafka/Cassandra/HTML/form/binary test matrices.
- **Scope:**
  - Convert or wire orphaned `tests/*.yaml` specs into automated Rust integration tests and systematically cover all 6 layers in `TESTING_GUIDELINES.md`.

---

## P2 — Enterprise Protocols, Security & Distribution

### 13. Async Observation & Additional Protocols
- Implement Kafka `mode: observe` (consumer/CDC matching with `within` temporal assertions).
- Extract full rows (`json.rows`) in `CassandraExecutor`.
- Add `gRPC` (`tonic`) and `JMS`/`AMQP` protocol executors.

### 14. Security, Auth & Multi-Environment
- Add OAuth2 / Bearer token authentication for `evento server` REST API, Admin UI, and SSE MCP endpoint.
- Bundle Chart.js and fonts locally inside `src/admin/ui/` for air-gapped enterprise deployments.
- Expose `/metrics` in Prometheus exposition format.

### 15. Packaging & Developer Experience
- Add an in-browser YAML editor (`Validate` + `Run Now`) and report export (`JSON` / `JUnit`) to `src/admin/ui/index.html`.
- Publish `evento` to `crates.io` (`cargo install evento`).
- Add `x86_64-apple-darwin` cross-compiled binary target on `ubuntu-latest` or `macos-latest` so Intel Macs also get pre-built Homebrew binaries.
