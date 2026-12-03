# evento

**AI-first, multi-protocol integration, chaos, and load testing platform built in Rust.**

`evento` unifies functional API testing, multi-protocol orchestration (HTTP/HTTPS, gRPC, LDAP/LDAPS, PostgreSQL, Cassandra, Kafka/EventHub, and embedded Rhai scripts), pre-implementation step-level mocking, chaos injection, and AI agent MCP workflows in a single declarative YAML DSL (`eDSL`).

## Features

- **AI-Agent Native (MCP Server):** Built-in Model Context Protocol (`sse` and `stdio`) server with tools for reading the `eDSL` spec, retrieving sequence-diagram templates, validating YAML, executing tests, and inspecting `context_before`/`context_after` failure telemetry.
- **Pre-Implementation & Chaos Testing:** Step-level `mock` definitions (`response`, stateful `responses` sequences, `$faker.*`, `$request.body.*`, probabilistic `error_rate` / `timeout_rate`, and latency distributions) allow testing distributed flows before services are built.
- **Multi-Protocol Orchestration:** Combine `http`/`https` (with query `params`, `expected_status`, `fail_on_http_error`, and `retry.retry_on`), dynamic `grpc` (unary & server-streaming, `.proto`/`descriptor_set`/Server Reflection, `config.grpc` defaults, TLS/mTLS, and `grpc-status-details-bin`), `ldap`/`ldaps` (`simple-ldap` + `deadpool` pooled search, isolated bind auth, `config.ldap`, `ldap://noop`), `postgres`, `cassandra`, `kafka`/`eventhub`, and sandboxed `script` (Rhai with native `typed` values and helpers) steps in a single scenario graph with `on_success`/`on_failure` branching, `loop`, `parallel`, `retry`, non-blocking `delay`, bounded `poll`/`until`, `within` polling, and `async`/`wait_for`.
- **Load Pacing, Data Feeds & Business SLAs:** Configure `duration` steady-state VU looping with `linear`/`step`/`normal_distribution` `ramp_up` pacing, RFC-4180 CSV/JSON/Postgres/`faker` `data_sources` (`sequential`/`random`/`shuffle`), `track_metric` dimensions, `validation.business_rules`, compound `validate` expressions (`&&`, `||`, `!`, `=~`/`!~`, `null`), strict YAML key checks, and `strict_variables` / `--strict-vars` pre-dispatch guards.
- **Zero-Dependency Local Operation + Optional Postgres Analytics:** Uses embedded `Sled` by default. If `DATABASE_URL` (or `--postgres-url`) is provided, `evento server` checks Postgres availability and gracefully degrades to `Sled`-only if Postgres is offline.
- **Built-In Admin UI, REST API & Simulator:** Single-binary server exposing REST API + Admin Dashboard (`:8080`), HTTP Mock Simulator (`:8081`), and embedded MCP SSE endpoint (`:8090`).

## Installation

### Cargo

```bash
cargo install --path .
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

### 1. Validate and Run Locally (`evento run` / `evento validate`)

```bash
evento validate --plan examples/01_pre_implementation_mock.yaml
evento run --plan examples/01_pre_implementation_mock.yaml
evento run --plan examples/02_functional_rhai_branching.yaml --format json
evento run --plan examples/03_load_chaos_resilience.yaml
evento run --plan examples/04_script_loop_substitution.yaml
evento run --plan examples/05_expected_404_error_validation.yaml
evento run --plan examples/06_grpc_client.yaml --format json
evento run --plan examples/07_ldap_client.yaml --format json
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
evento-client run --server http://localhost:8080 --plan examples/01_pre_implementation_mock.yaml
evento-client list --server http://localhost:8080
evento-client status --server http://localhost:8080 --run-id <RUN_ID>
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

## Supported Protocols

| Protocol | Status | Notes |
| --- | --- | --- |
| `http` / `https` | Implemented | `reqwest` with cookies, headers, query `params`, `expected_status`, `retry_on`, JSON/text bodies, timeouts |
| `grpc` / `grpc.server_streaming` | Implemented | `tonic` + `prost-reflect` + `protox` dynamic unary & server-streaming, Server Reflection, `config.grpc` defaults, TLS/mTLS, descriptor caching, `grpc-status-details-bin` |
| `ldap` / `ldaps` | Implemented | `simple-ldap` + `deadpool` pooled search, isolated bind authentication, StartTLS / `no_tls_verify`, `config.ldap` + `LDAP_*` fallbacks, local `ldap://noop` |
| `postgres` | Implemented | `sqlx` parameterized queries, row extraction |
| `cassandra` | Implemented | `scylla` CQL execution (`row_count` telemetry) |
| `kafka` / `eventhub` | Implemented | `rskafka` producer via `step.topic` or `headers.topic` |
| `script` (Rhai) | Implemented | Sandboxed embedded Rhai engine with op/memory limits |
| Step-level `mock` | Implemented | Static/sequence responses, `$faker.*`, `$request.body.*`, chaos injection |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
