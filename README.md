# Duragent

**Duragent** is a high-concurrency, crash-recoverable **Durable Agent Execution Runtime** (Durable Execution OS Kernel for AI Agents).

It combines deterministic event-log replay (Temporal), PostgreSQL-native ACID scheduling (DBOS), capability-isolated sandboxing (`wazero` WASM / Docker + Egress Credential Vault), and LLM-aware scheduling into a clean Go kernel + Python SDK runtime.

See [DESIGN.md](./DESIGN.md) for the complete architectural blueprint and roadmap.

## Architecture Overview

```mermaid
flowchart TD
    Client["Client / CLI / Webhook / Web UI"] --> Gateway["ConnectRPC & HTTP Gateway"]

    subgraph Kernel["Go Durable Kernel (duragentd)"]
        Gateway --> SignalRouter["Signal & Timer Router"]
        Gateway --> ForkEngine["CoW Fork & Replay API"]
        SignalRouter --> Scheduler["LLM & Budget-Aware Scheduler"]
        Scheduler --> LeaseMgr["Lease Heartbeat & Reclaimer"]
        Scheduler --> LLMRouter["LLM Proxy (Budget / Retry / Prefix Affinity)"]
        Scheduler --> SandboxMgr["Sandbox Pool (wazero / Docker) + Egress Vault"]
    end

    subgraph Storage["PostgreSQL 16+ (Single Source of Truth)"]
        Runs[("agent_runs (PCB + Queue)")]
        Events[("run_events (Append-Only WAL)")]
        Signals[("run_signals (Actor Mailbox)")]
        Outbox[("tool_outbox (2PC Side Effects)")]
    end

    Kernel <--> Storage
    Workers["Python SDK Worker Pool (Stateless)"] <--> Gateway
```

## Repository Structure

```text
duragent/
├── DESIGN.md                  # Architecture blueprint & milestone plan
├── docker-compose.yml         # PostgreSQL 16 local infrastructure
├── proto/                     # Protobuf v3 + ConnectRPC service contract
├── kernel/                    # Go Durable Execution Kernel (duragentd, duragentctl)
│   ├── cmd/
│   ├── gen/                   # Generated Protobuf & ConnectRPC Go code
│   ├── migrations/            # Idempotent PostgreSQL SQL migrations
│   └── internal/
├── sdk/python/                # Python 3.11+ async durable agent SDK
├── chaos/                     # High-concurrency & kill -9 chaos verification suite
├── ui/                        # React Time-Travel & Human-in-the-Loop console
└── scripts/                   # Cross-platform codegen & migration scripts
```

## Quickstart (Milestone 1 — Durable Replay MVP)

### 1. Start PostgreSQL 16

```bash
docker compose up -d postgres
```

> By default PostgreSQL is exposed on host port `55432` (override via `DURAGENT_PG_PORT`) to avoid conflicting with any local PostgreSQL instance on `5432`.

### 2. Run Database Migrations (Idempotent)

```powershell
# PowerShell
.\scripts\migrate.ps1
```

```bash
# Bash
./scripts/migrate.sh
```

### 3. Regenerate Protobuf / ConnectRPC Code

```powershell
.\scripts\gen-proto.ps1
```

### 4. Build & Test Kernel and Python SDK

```bash
# Go Kernel
cd kernel
go vet ./...
DATABASE_URL=postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable go test -race -v ./...

# Python SDK
cd sdk/python
pip install -e ".[dev]"
pytest -v
```

### 5. Run the `kill -9` Crash-Recovery Verification

Launches a 5-step Agent (3 tools + 2 OpenAI-compatible LLM calls), hard-kills both the Python Worker and `duragentd` right after Step 3 commits to PostgreSQL WAL, restarts both, and asserts every step's external call count is **strictly 1**:

```powershell
$env:DATABASE_URL="postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable"
.\sdk\python\.venv\Scripts\python.exe .\chaos\verify_kill9_replay.py
```

## Roadmap

- **Milestone 0 (`v0.1.0-scaffold`)** ✅: Monorepo scaffold, PostgreSQL schema & idempotent migrations, Protobuf/ConnectRPC contract, CI pipeline.
- **Milestone 1 (`v0.2.0-replay-mvp`)** ✅: Durable WAL kernel + Python deterministic replay loop + `kill -9` zero-duplicate verification.
- **Milestone 2 (`v0.3.0-durable-scheduler`)** ✅: `SKIP LOCKED` scheduler, lease heartbeats & reclaimer, zero-cost sleep/signals, 2PC `tool_outbox`, and `refund_agent`.
- **Milestone 3 (`v0.4.0-fork-multiagent`)** ✅: CoW `ForkRun` with model/prompt/step overrides, workflow version pinning, multi-agent `ctx.spawn`/`ctx.wait_child`, shared budget trees & cascade cancel.
- **Milestone 4 (`v0.5.0-sandbox-llmrouter`)** ✅: `wazero` WASM + Docker sandboxes, Egress Credential Vault Proxy, Prefix-affinity LLM Router with 429 fallback, and parallel `READ_ONLY` tool batching.
- **Milestone 5 (`v1.0.0`)**: `duragentctl` CLI, React Time-Travel Console, 10k-agent chaos benchmark (`BENCHMARK.md`), formal release.

## License

[Apache-2.0](./LICENSE)
