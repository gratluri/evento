# `evento` Engineering & Testing Guidelines

This document captures the architectural postmortem from `v0.2.1`–`v0.2.2` and defines the mandatory testing matrix for all future work on `evento`.

---

## 1. Deep-Study Postmortem: Why the Script → Loop → HTTP Chain Failed in the Field

During real-world validation, a customer scenario (`seed_accounts` in Rhai → `loop` `over`/`from` → real `https` GET with header substitution → `extract` `response.status` & `response.body` → Rhai assertion) exposed **five interlocking blind spots** in how we had tested `evento`:

### 1.1 Parser Tests Masqueraded as Runtime Coverage
- `60` of `71` library unit tests (`src/dsl/tests.rs`) only called `TestPlan::from_yaml_str(yaml)` to verify AST deserialization. They never compiled an `ExecutionPlan` or executed a single step through `RunManager` / `VuWorker`.
- Standalone `.yaml` fixtures in `tests/` (`tests/loop_semantics.yaml`, `tests/real_http_execution.yaml`, `tests/rhai_scripting.yaml`, etc.) were orphaned files that `cargo test` never executed.
- Even `tests/loop_semantics.yaml` only exercised numeric `loop.count`, never `loop.over` / `loop.from` collection iteration.

### 1.2 Cross-Subsystem Boundary Blindness
Individual modules worked in isolation while **every handoff between modules broke**:
1. **Rhai (`ScriptExecutor`) → `VuContext`**: `context.accounts = [...]` stored `Dynamic::to_string()` (`["a", "b"]` or Rhai display format without guaranteed valid JSON quoting for nested maps), breaking `serde_json::from_str` in loops. Fixed via JSON serialization (`rhai_dynamic_to_json`).
2. **DSL Variable Syntax → `VuContext::resolve_expression`**: Real-world scripts wrote `${$context.accounts}`, `${$current_account}`, and `${$item.id}` while interpolation expected bare `${accounts}` / `${current_account}` and had no nested JSON field traversal.
3. **`VuContext` → `VuWorker` Collection Loop**: When `loop.from` failed to parse as a JSON array, `VuWorker` silently skipped the loop and returned `StepStatus::Success`, hiding broken variable substitution behind a green run.
4. **`HttpExecutor` → `ProtocolResponse::extract` → Rhai**: `extract` lacked whole-body shortcuts (`response.body`, `json`, `body`), and `VuContext` injects all values into Rhai as `String` — meaning `response.status == 200` in DSL validator rules differs from `context.responseStatus != "200"` in Rhai scripts.
5. **`reqwest` → macOS Platform / Sandbox**: `reqwest::Client::builder()` (and `Client::new()`) eagerly invoked macOS `SCDynamicStoreCreate` unless `.no_proxy()` was configured, triggering a `system-configuration` `NULL`-object panic inside restricted macOS processes/sandboxes even before any TCP socket opened.

### 1.3 Silent Degradation Masked Real Errors
- Invalid `loop.from` expressions returned `StepStatus::Success`.
- `serde_yaml` silently drops unknown or misspelled keys (e.g., `virtual_user` instead of `virtual_users`, `duration_ms` instead of `duration`), falling back to silent defaults (`virtual_users: 1`).
- Unresolved `${...}` placeholders pass through as literal strings on the wire unless explicitly asserted or checked.
- HTTP responses with `status_code >= 400` currently short-circuit before `extract` and `validate`, preventing scenarios that expect or inspect 4xx/5xx error payloads.

### 1.4 Stringly-Typed `VuContext` (`HashMap<String, String>`)
- Flattening scalars, booleans, numbers, arrays, and JSON objects into strings forces each consumer (`VuWorker` loops, `ScriptExecutor` Rhai scopes, `evaluate_boolean_rule`) to re-parse or coerce strings differently.
- Any comparison or iteration boundary must explicitly test type preservation vs stringification (e.g., `"00123"` leading zeros must remain strings, while arrays/objects must remain valid JSON).

### 1.5 Mock-Only Testing Bias
- Automated integration tests relied almost exclusively on `mock_strategy: required`, so `HttpExecutor`, TLS, `reqwest` client construction, proxy env handling, and real wire serialization/deserialization never executed during `cargo test`.

---

## 2. Comprehensive 6-Layer Testing Matrix

Every new feature, bug fix, or protocol adapter must explicitly design tests across these six layers:

| Layer | What Must Be Tested | Required Assertions |
| :--- | :--- | :--- |
| **1. Parser & Schema Validation** | Canonical YAML, supported aliases, malformed YAML, misspelled/unknown keys, boundary values (`0`, negative, oversized durations, invalid `trace_mode`) | Clear parse errors or validation warnings; zero silent fallback on invalid config |
| **2. Cross-Boundary Runtime Execution** | Full multi-step chains through `RunManager`: `Script -> VuContext -> Loop/Branch/Parallel/Retry -> Protocol -> Extract -> Script/Validate -> SledStore -> API/UI` | Verify actual `StepResult` traces (`request`, `response`, `context_diff`, `validations`) and downstream steps |
| **3. Real Wire Protocol Execution** | Live transport tests with `mock_strategy: disabled` against ephemeral local servers/harnesses (HTTP/HTTPS verbs, headers, query params, cookies, redirects, timeouts, connection refused, 2xx/4xx/5xx, `HTTP_PROXY`/`NO_PROXY`; Postgres, Kafka, Cassandra, future gRPC/JMS) | Inspect bytes/headers received *on the wire*, not only mock responses |
| **4. Data Types & Edge Cases** | Empty arrays `[]`, 1-element, large arrays (`1,000+`), nested objects/arrays, `loop.count` (`0`, `1`, `> len`), ints/floats/bools/`null`, leading-zero IDs (`"00123"`), empty/whitespace strings, Unicode (`café-日本語`), emoji, escaped quotes, newlines, URL reserved chars (`?&#%/`), payloads `> 1 MB` | Exact preservation of leading zeros, Unicode, escaping, and numeric/boolean expectations |
| **5. Diverse Payload Formats** | Valid JSON, malformed JSON with `Content-Type: application/json`, XML/SOAP, plain text, HTML 502/503 error gateway pages, `204 No Content` empty body, `application/x-www-form-urlencoded`, binary/octet-stream, SQL/CQL multi-row results | Verify extraction (`response.body`, `json.*`, `response.status`), tracing, and UI rendering without panics |
| **6. Concurrency, Isolation & Security** | Multi-VU execution (`virtual_users > 1`) with shared loops/extractors/cookies; secret redaction (`Authorization`, tokens, passwords, cookies, API keys) in traces/context/errors; Rhai CPU/memory loop limits; fail-fast negative tests; offline dependency degradation (Postgres/targets down) | Zero cross-VU state leakage; zero plaintext secret leaks; deterministic failure status on bad inputs |

---

## 3. Definition of Done Checklist

Before merging a feature or cutting a release:
1. **End-to-End Runtime Test**: At least one integration test in `tests/` compiles and runs the feature via `RunManager` — not parser-only unit tests and never unexecuted `.yaml` files.
2. **Negative & Boundary Cases**: At least one negative test verifies the feature fails loudly with a clear message on bad input (missing var, bad type, offline target, failed assertion).
3. **Edge-Case & Multi-VU Coverage**: Verify leading-zero strings, Unicode/escaping, non-JSON payloads where applicable, and multi-VU isolation when modifying `VuContext`, loops, or extractors.
4. **Real Wire Verification**: Protocol or HTTP client changes include a `mock_strategy: disabled` live-transport test.
5. **Clean Verification Gate**: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --all-targets`, and release binary smoke checks (`evento --version`, `evento run`) all pass after the final edit.
