# <img src="https://raw.githubusercontent.com/gratluri/evento/master/evento-asset-library/assets/icons/adaptive/admin-api.svg" width="26" height="26" alt="Admin UI" /> Admin UI & Run Replay

The Evento Admin UI (`ui/`) is built with React 19, TypeScript, Vite, Tailwind CSS v4, `shadcn/ui`, Recharts, and `js-yaml`, and is embedded directly into the single `evento` binary via `rust-embed`. Zero external CDNs are required at runtime.

## Key Features

- <img src="https://raw.githubusercontent.com/gratluri/evento/master/evento-asset-library/assets/icons/adaptive/throughput-rps.svg" width="18" height="18" alt="Metrics" /> **System Health & Live Metrics:** Core Engine, Sled, Postgres, and MCP status cards alongside CPU, Memory, Network I/O, and Test Lifecycle charts.
- <img src="https://raw.githubusercontent.com/gratluri/evento/master/evento-asset-library/assets/icons/adaptive/status-verify.svg" width="18" height="18" alt="Status" /> **Gradient Failed Status Pills:** Failed runs display `Failed · {pct}%` with a green-to-rose linear gradient indicating the percentage of steps that succeeded.
- <img src="https://raw.githubusercontent.com/gratluri/evento/master/evento-asset-library/assets/icons/adaptive/replay-traffic.svg" width="18" height="18" alt="Replay" /> **Single & Batch Run Replay:**
  - Click the highlighted **Replay** button on any replayable row or in the detail header to re-run immediately (`POST /api/v1/tests/runs/{run_id}/replay`).
  - Use **Replay with overrides** to customize `virtual_users`, `mock_strategy`, `trace_mode`, `strict_variables`, and initial context variables (`POST /api/runs/{run_id}/replay`).
  - Select multiple rows for batch replay (`POST /api/v1/tests/runs/replay`), with per-run outcomes (`202` / `207 Multi-Status` / `429`).
  - Follow parent (`Replayed from`) and child (`Replays`) lineage links in the Run Inspector.
- <img src="https://raw.githubusercontent.com/gratluri/evento/master/evento-asset-library/assets/icons/adaptive/context-diff.svg" width="18" height="18" alt="Context Diff" /> **VU Step Timeline & Context Diffs:** Inspect per-VU step latency, assertions, added/modified/removed context variables, and redacted request/response traces.
- **Collapsible Sidebar & Product Version:** Collapse the left menu to icon-only mode; the current `Evento v<version>` badge is pinned at bottom-left.
