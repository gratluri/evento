# <img src="./evento-asset-library/assets/icons/adaptive/evento-mark.svg" width="28" height="28" alt="evento" /> evento

**AI-first, multi-protocol integration, chaos, and load testing platform built in Rust.**

`evento` unifies functional API testing, multi-protocol orchestration (HTTP/HTTPS, gRPC, LDAP/LDAPS, PostgreSQL, Cassandra, Kafka/EventHub, and embedded Rhai scripts), pre-implementation step-level mocking, chaos injection, and AI agent MCP workflows in a single declarative YAML DSL (`eDSL`).

## Features

- <img src="./evento-asset-library/assets/icons/adaptive/mcp-tooling.svg" width="18" height="18" alt="MCP" /> **AI-Agent Native (MCP Server):** Built-in Model Context Protocol (`sse` and `stdio`) server with tools for reading the `eDSL` spec, retrieving sequence-diagram templates, validating YAML, executing tests, and inspecting `context_before`/`context_after` failure telemetry.
- <img src="./evento-asset-library/assets/icons/adaptive/chaos-injection.svg" width="18" height="18" alt="Chaos" /> **Pre-Implementation & Chaos Testing:** Step-level `mock` definitions (`response`, stateful `responses` sequences, `$faker.*`, `$request.body.*`, probabilistic `error_rate` / `timeout_rate`, and latency distributions) allow testing distributed flows before services are built.
- <img src="./evento-asset-library/assets/icons/adaptive/control-flow-dag.svg" width="18" height="18" alt="Control Flow" /> **Multi-Protocol Orchestration:** Combine `http`/`https` (with query `params`, `expected_status`, `fail_on_http_error`, and `retry.retry_on`), dynamic `grpc` (unary & server-streaming, `.proto`/`descriptor_set`/Server Reflection, `config.grpc` defaults, TLS/mTLS, and `grpc-status-details-bin`), `ldap`/`ldaps` (`simple-ldap` + `deadpool` pooled search, isolated bind auth, `config.ldap`, `ldap://noop`), `postgres`, `cassandra`, `kafka`/`eventhub`, and sandboxed `script` (Rhai with native `typed` values and helpers) steps in a single scenario graph with `on_success`/`on_failure` branching, `loop`, `parallel`, `retry`, non-blocking `delay`, bounded `poll`/`until`, `within` polling, and `async`/`wait_for`.
- <img src="./evento-asset-library/assets/icons/adaptive/ramp-up-load.svg" width="18" height="18" alt="Load Pacing" /> **Load Pacing, Data Feeds & Business SLAs:** Configure `duration` steady-state VU looping with `linear`/`step`/`normal_distribution` `ramp_up` pacing, RFC-4180 CSV/JSON/Postgres/`faker` `data_sources` (`sequential`/`random`/`shuffle`), `track_metric` dimensions, `validation.business_rules`, compound `validate` expressions (`&&`, `||`, `!`, `=~`/`!~`, `null`), strict YAML key checks, and `strict_variables` / `--strict-vars` pre-dispatch guards.
- <img src="./evento-asset-library/assets/icons/adaptive/sled-storage.svg" width="18" height="18" alt="Sled" /> **Zero-Dependency Local Operation + Optional Postgres Analytics:** Uses embedded `Sled` by default. If `DATABASE_URL` (or `--postgres-url`) is provided, `evento server` checks Postgres availability and gracefully degrades to `Sled`-only if Postgres is offline.
- <img src="./evento-asset-library/assets/icons/adaptive/admin-api.svg" width="18" height="18" alt="Admin UI" /> **Built-In Air-Gapped Admin UI, Run Replay, REST API & Simulator:** Single-binary server exposing an embedded `shadcn/ui` Admin Dashboard (`:8080`) with single/batch Run Replay, collapsible navigation, step-level failure gradients, HTTP Mock Simulator (`:8081`), and embedded MCP SSE endpoint (`:8090`). See [WIKI_ICON_INDEX.md](./evento-asset-library/WIKI_ICON_INDEX.md) and [wiki/Home.md](./wiki/Home.md) for documentation and visual assets.

## Installation

### Cargo

Build the embedded Admin UI first (requires Node.js 20+), then install `evento`:

```bash
npm --prefix ui ci && npm --prefix ui run build
cargo install --path .
```

For Admin UI development with hot reload against a running `evento server`:

```bash
npm --prefix ui run dev
```

### Homebrew (macOS / Linux)

```bash
brew tap gratluri/evento https://github.com/gratluri/evento
brew trust gratluri/evento
brew install evento
```

### Docker Compose (Local Postgres or External Postgres)

Start `evento` with the bundled local `postgres` container:

```bash
docker compose up -d --build evento postgres
```

Connect `evento` to an **existing external Postgres server** instead of starting the bundled `postgres` container:

```bash
DATABASE_URL="postgres://user:pass@your-postgres-host:5432/evento_db" \
  docker compose up -d --build --no-deps evento
```

## 60-Second Quickstart

Browse the full machine-verified library of **80 runnable recipes across 9 chapters** in [COOKBOOK.md](./COOKBOOK.md).

### 1. Validate and Run Locally (`evento run` / `evento validate`)

```bash
# Offline pre-implementation mocking (zero external services required)
evento validate --plan cookbook/recipes/01_http/07_http_offline_mocking.yaml
evento run --plan cookbook/recipes/01_http/07_http_offline_mocking.yaml
evento run --plan cookbook/recipes/02_rhai/06_state_machine_dynamic_routing.yaml --format json
evento run --plan cookbook/recipes/04_mocking_chaos/09_chaos_load_sla_error_budget.yaml

# Live HTTP, CSV/Rhai loops, expected 4xx, gRPC, and LDAP recipes
evento run --plan cookbook/recipes/01_http/06_http_script_array_loop_single_vu.yaml
evento run --plan cookbook/recipes/01_http/03_http_expected_4xx_error.yaml
evento run --plan cookbook/recipes/06_multi_protocol/03_grpc_unary_metadata_and_expected_errors.yaml --format json
evento run --plan cookbook/recipes/06_multi_protocol/06_ldap_noop_and_http_identity_enrichment.yaml --format json
```

### 2. Start the Persistent Server (`evento server`)

```bash
# Local Sled-only mode (no Postgres required)
evento server --port 8080 --mcp-port 8090

# With an existing Postgres server (auto-falls back to Sled if offline)
DATABASE_URL="postgres://user:pass@localhost:5432/evento_db" evento server --port 8080 --mcp-port 8090
```

Open the Admin UI at `http://localhost:8080` and submit plans via `evento-client`:

```bash
evento-client run --server http://localhost:8080 --plan cookbook/recipes/01_http/07_http_offline_mocking.yaml
evento-client list --server http://localhost:8080
evento-client status --server http://localhost:8080 --run-id <RUN_ID>
```

#### Prometheus `/metrics` & Grafana Observability

`evento server` exposes Prometheus `0.0.4` telemetry at `GET http://localhost:8080/metrics`, updated live as each Virtual User step completes (including `evento_process_cpu_percent`, `evento_process_memory_used_bytes` RSS, `evento_runs_total`, `evento_steps_total`, and `evento_step_duration_seconds` labeled by `protocol`, `namespace`, `step`, and `env` without unbounded `run_id` cardinality). Query moving p95 latency per test case in Grafana:

```promql
histogram_quantile(0.95, sum by (le, namespace) (rate(evento_step_duration_seconds_bucket[1m])))
```

### 3. Connect an AI Agent via MCP

#### Stdio Transport (Claude Code / Cursor / Antigravity)

```json
{
  "mcpServers": {
    "evento": {
      "command": "evento",
      "args": ["mcp", "--transport", "stdio"]
    }
  }
}
```

#### SSE Transport (Embedded inside `evento server` at `:8090/sse`)

```json
{
  "mcpServers": {
    "evento": {
      "url": "http://localhost:8090/sse"
    }
  }
}
```

Available MCP tools:
- `get_dsl_specification` — Returns the full `eDSL` specification.
- `get_test_templates` — Returns starter YAML templates (`pre_implementation_mock`, `functional`, `load`, `chaos`, `multi_protocol`) and sequence-diagram mapping guidance.
- `validate_dsl` — Parses and compiles YAML before execution.
- `run_test` — Executes a test plan and returns `run_id`, latency/error summary, and step telemetry.
- `get_run_results` — Fetches step results and summary for a `run_id`.
- `list_runs` — Lists stored runs and their states.
- `cancel_run` — Cancels an active run.
- `create_test_case`, `update_test_case`, `get_test_case`, `list_test_cases`, `delete_test_case`, `run_test_case` — Manage versioned test cases (`draft`/`active`/`archived`), tags, and `story_ref` metadata.
- `create_suite`, `list_suites`, `run_suite`, `schedule_test_case`, `update_schedule`, `verify_story_tests` — Group suites (`fail_fast`, `concurrency`), create/modify cron and one-time schedules, and gate story acceptance criteria.

### 4. Managed Test Cases, Suites & Schedules (`evento testcases` / `suites` / `schedules`)

```bash
# Import a folder of YAML plans into managed Sled storage
evento testcases --server http://localhost:8080 import cookbook/recipes/04_mocking_chaos --tag smoke --upsert

# Create and run a suite with concurrency and fail-fast options
evento suites --server http://localhost:8080 create --name smoke-gate --tag smoke --concurrency 4
evento suites --server http://localhost:8080 run <SUITE_ID> --wait

# Schedule recurring cron (with IANA timezone) or one-time execution
evento schedules --server http://localhost:8080 create --name nightly-smoke --suite-id <SUITE_ID> --cron "0 2 * * *" --timezone America/Chicago
```

## Supported Protocols

| Protocol | Status | Notes |
| --- | --- | --- |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-http.svg" width="16" height="16" alt="HTTP" /> `http` / `https` | Implemented | `reqwest` with cookies, headers, query `params`, `expected_status`, `retry_on`, JSON/text bodies, timeouts |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-grpc.svg" width="16" height="16" alt="gRPC" /> `grpc` / `grpc.server_streaming` | Implemented | `tonic` + `prost-reflect` + `protox` dynamic unary & server-streaming, Server Reflection, `config.grpc` defaults, TLS/mTLS, descriptor caching, `grpc-status-details-bin` |
| `ldap` / `ldaps` | Implemented | `simple-ldap` + `deadpool` pooled search, isolated bind authentication, StartTLS / `no_tls_verify`, `config.ldap` + `LDAP_*` fallbacks, local `ldap://noop` |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-postgres.svg" width="16" height="16" alt="Postgres" /> `postgres` | Implemented | `sqlx` parameterized queries, row extraction |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-cassandra.svg" width="16" height="16" alt="Cassandra" /> `cassandra` | Implemented | `scylla` CQL execution (`row_count` telemetry) |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-kafka.svg" width="16" height="16" alt="Kafka" /> `kafka` / `eventhub` | Implemented | `rskafka` producer via `step.topic` or `headers.topic` |
| <img src="./evento-asset-library/assets/icons/adaptive/protocol-rhai.svg" width="16" height="16" alt="Rhai" /> `script` (Rhai) | Implemented | Sandboxed embedded Rhai engine with op/memory limits |
| <img src="./evento-asset-library/assets/icons/adaptive/mock-simulator.svg" width="16" height="16" alt="Mock" /> Step-level `mock` | Implemented | Static/sequence responses, `$faker.*`, `$request.body.*`, chaos injection |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
