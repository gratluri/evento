# evento

**AI-first, multi-protocol integration, chaos, and load testing platform built in Rust.**

`evento` unifies functional API testing, multi-protocol orchestration (HTTP/HTTPS, PostgreSQL, Cassandra, Kafka/EventHub, and embedded Rhai scripts), pre-implementation step-level mocking, chaos injection, and AI agent MCP workflows in a single declarative YAML DSL (`eDSL`).

## Features

- **AI-Agent Native (MCP Server):** Built-in Model Context Protocol (`sse` and `stdio`) server with tools for reading the `eDSL` spec, retrieving sequence-diagram templates, validating YAML, executing tests, and inspecting `context_before`/`context_after` failure telemetry.
- **Pre-Implementation & Chaos Testing:** Step-level `mock` definitions (`response`, stateful `responses` sequences, `$faker.*`, `$request.body.*`, probabilistic `error_rate` / `timeout_rate`, and latency distributions) allow testing distributed flows before services are built.
- **Multi-Protocol Orchestration:** Combine `http`/`https`, `postgres`, `cassandra`, `kafka`/`eventhub`, and sandboxed `script` (Rhai) steps in a single scenario graph with `on_success`/`on_failure` branching, `loop`, `parallel`, `retry`, `within` polling, and `async`/`wait_for`.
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
| `http` / `https` | Implemented | `reqwest` with cookies, headers, JSON/text bodies, timeouts |
| `postgres` | Implemented | `sqlx` parameterized queries, row extraction |
| `cassandra` | Implemented | `scylla` CQL execution (`row_count` telemetry) |
| `kafka` / `eventhub` | Implemented | `rskafka` producer via `step.topic` or `headers.topic` |
| `script` (Rhai) | Implemented | Sandboxed embedded Rhai engine with op/memory limits |
| Step-level `mock` | Implemented | Static/sequence responses, `$faker.*`, `$request.body.*`, chaos injection |

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
