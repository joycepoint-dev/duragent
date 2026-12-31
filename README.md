# Duragent

**Duragent** is a high-concurrency, crash-recoverable **Durable Agent Execution Runtime** (Durable Execution OS Kernel for AI Agents).

It combines **Temporal**-style deterministic WAL replay, **DBOS**-style PostgreSQL ACID scheduling, **E2B/wazero**-style capability-isolated sandboxing + Egress Credential Vault Proxy, and **AIOS**-style LLM KV-Cache prefix-affinity scheduling into a single production-ready Go kernel, Python async SDK, CLI, and React Time-Travel Console.

See [DESIGN.md](./DESIGN.md) for the architectural blueprint and [BENCHMARK.md](./BENCHMARK.md) for full empirical chaos benchmark results.

---

## Core Capabilities

| OS Kernel Concept | Duragent Implementation | Production Guarantee |
| :--- | :--- | :--- |
| **Process (PCB)** | `agent_runs` + `workflow_version` pinning | 10,000+ zero-cost hibernating agents (`+0.01 MiB` RSS), safe hot upgrades |
| **Write-Ahead Log** | `run_events` (Append-Only WAL) | `kill -9` kernel & worker at any step with **0% duplicate execution** |
| **Actor Mailbox** | `run_signals` + Timer Scanner | Sub-second human-in-the-loop approvals & timeouts (`ctx.wait_signal` / `ctx.sleep`) |
| **2PC Side Effects** | `tool_outbox` (`INTENT → EXECUTING → COMMITTED`) | Deterministic `Idempotency-Key` + retries + compensation (**0.00% double charges**) |
| **CoW Time-Travel** | `ForkRun(run_id, from_seq, overrides)` | O(1) branching with model/prompt/step payload overrides; immutable source history |
| **Multi-Agent Tree** | `ctx.spawn()` / `ctx.wait_child()` + `root_run_id` | Shared USD & step budget circuit breaker, cascade cancel, timeout deadlock guard |
| **Ring-0 Sandbox** | `wazero` WASM + Docker + Egress Vault Proxy | Zero host env/FS/network leaks; Vault injects API keys strictly server-side |
| **LLM Scheduler** | Prefix-Hash HRW Router + 429 Fallback | **96.0% KV-Cache hit rate** vs 22.5% random; automatic model fallback + parallel `READ_ONLY` tools |

---

## Architecture Overview

```mermaid
flowchart TD
    Client["Client / duragentctl CLI / Webhook / React UI"] --> Gateway["ConnectRPC & HTTP Gateway"]

    subgraph Kernel["Go Durable Kernel (duragentd)"]
        Gateway --> SignalRouter["Signal & Timer Router"]
        Gateway --> ForkEngine["CoW Fork & Replay Engine"]
        SignalRouter --> Scheduler["Lease Reclaimer & Timer Scanner"]
        Scheduler --> LLMRouter["Prefix-Affinity LLM Router & 429 Fallback"]
        Scheduler --> SandboxMgr["SandboxDriver (wazero / Docker) + Egress Vault"]
    end

    subgraph Storage["PostgreSQL 16+ (Single Source of Truth)"]
        Runs[("agent_runs (PCB + SKIP LOCKED Queue)")]
        Events[("run_events (Append-Only WAL)")]
        Signals[("run_signals (Actor Mailbox)")]
        Outbox[("tool_outbox (2PC Side Effects)")]
    end

    Kernel <--> Storage
    Workers["Python SDK Stateless Worker Pool"] <--> Gateway
    LLMRouter --> Providers["OpenAI-Compatible / vLLM / Mock LLM"]
```

---

## Empirical Chaos Benchmark Highlights

Measured via [`chaos/run_chaos_benchmark.py`](./chaos/run_chaos_benchmark.py) (full table in [BENCHMARK.md](./BENCHMARK.md)):

- **Zero-Cost Hibernation**: **10,000** `SUSPENDED` agents added only **`0.01 MiB`** (`18.0 → 18.01 MiB`) to `duragentd` RSS memory; signal wakeup P50 **`43.7 ms`** / P95 **`69.9 ms`**.
- **Chaos Convergence**: **500 / 500 (100.0%)** active multi-step runs converged under **7 random worker hard-kills** (`SIGKILL` / `TerminateProcess`, `2` expired leases reclaimed) with **0.00% duplicate side effects** (`500 / 500` exact payment ledger charges across `501` HTTP attempts with `1` `Idempotency-Key` dedup hit).
- **LLM Prefix-Affinity**: **96.0%** KV-Cache hit rate (`1.44 ms` avg) vs **22.5%** random (`9.53 ms` avg) across 4 replicas.

---

## Quickstart

### 1. Start PostgreSQL 16 & Run Migrations

```bash
docker compose up -d postgres
./scripts/migrate.sh          # or .\scripts\migrate.ps1 on Windows
```

### 2. Launch the Go Durable Kernel (`duragentd`)

```bash
cd kernel
go run ./cmd/duragentd --listen :8080 --llm-provider mock
# Prometheus metrics: http://localhost:8080/metrics
# Live stats API:     http://localhost:8080/api/stats
```

### 3. Write & Run a Durable Python Agent

```python
from duragent import Runtime, AgentContext
from pydantic import BaseModel

runtime = Runtime(kernel_url="http://localhost:8080")

class RefundDecision(BaseModel):
    need_human_review: bool
    reason: str

@runtime.agent(name="refund_agent", version="v1")
async def refund_agent(ctx: AgentContext, order_id: str):
    order = await ctx.tool("get_order", {"order_id": order_id}, purity="READ_ONLY")
    decision = await ctx.llm(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": f"Assess refund risk: {order}"}],
        response_schema=RefundDecision,
    )
    if decision.need_human_review:
        approval = await ctx.wait_signal("human_approval", timeout="72h")
        if not approval.get("approved"):
            return {"status": "rejected"}
    receipt = await ctx.tool("stripe_refund", {"order_id": order_id, "amount": order["amount"]}, purity="SIDE_EFFECT")
    return {"status": "refunded", "receipt": receipt}
```

See runnable examples in [`sdk/python/examples/refund_agent.py`](./sdk/python/examples/refund_agent.py) and [`sdk/python/examples/five_step_agent.py`](./sdk/python/examples/five_step_agent.py).

### 4. Operate via `duragentctl` CLI

```bash
cd kernel
go build -o ../bin/duragentctl ./cmd/duragentctl

duragentctl stats
duragentctl run submit refund_agent --input '{"order_id":"ord_123"}' --budget-usd 0.5
duragentctl run inspect <run_id> --events
duragentctl run signal <run_id> human_approval --payload '{"approved":true,"comment":"LGTM"}'
duragentctl run fork <run_id> --from-seq 3 --override-model gpt-4o
duragentctl run cancel <run_id> --cascade
```

### 5. Launch the React Time-Travel Console (`ui/`)

```bash
cd ui
npm install
npm run dev   # http://localhost:5173
```

---

## Repository Structure

```text
duragent/
├── DESIGN.md                  # Architecture blueprint & milestone plan
├── BENCHMARK.md               # Real empirical 10k-agent chaos benchmark report
├── docker-compose.yml         # PostgreSQL 16 local infrastructure
├── proto/                     # Protobuf v3 + ConnectRPC service contract
├── kernel/                    # Go Durable Execution Kernel (duragentd, duragentctl)
│   ├── cmd/                   # duragentd server & duragentctl CLI
│   ├── gen/                   # Generated Protobuf & ConnectRPC Go code
│   ├── migrations/            # Idempotent PostgreSQL SQL migrations
│   └── internal/              # store, scheduler, replay, llmrouter, sandbox, server
├── sdk/python/                # Python 3.11+ async durable agent SDK & examples
├── chaos/                     # kill -9 & 10k-hibernating high-concurrency chaos suite
├── ui/                        # React + Vite + TypeScript + Tailwind Time-Travel Console
└── scripts/                   # Cross-platform codegen & migration scripts
```

## Milestones Delivered

- **Milestone 0 (`v0.1.0-scaffold`)** ✅: Monorepo scaffold, PostgreSQL schema & idempotent migrations, Protobuf/ConnectRPC contract, CI pipeline.
- **Milestone 1 (`v0.2.0-replay-mvp`)** ✅: Durable WAL kernel, Mock & OpenAI-compatible LLM router, Python deterministic replay SDK, `kill -9` zero-duplicate verification.
- **Milestone 2 (`v0.3.0-durable-scheduler`)** ✅: `SKIP LOCKED` scheduler, lease heartbeats & reclaimer, zero-cost sleep/signals, 2PC `tool_outbox`, `refund_agent`.
- **Milestone 3 (`v0.4.0-fork-multiagent`)** ✅: CoW `ForkRun` with model/prompt/step overrides, workflow version pinning, multi-agent `ctx.spawn`/`ctx.wait_child`, shared budget trees & cascade cancel.
- **Milestone 4 (`v0.5.0-sandbox-llmrouter`)** ✅: `wazero` WASM + Docker sandboxes, Egress Credential Vault Proxy, Prefix-affinity LLM Router with 429 fallback, parallel `READ_ONLY` tool batching.
- **Milestone 5 (`v1.0.0`)** ✅: Full `duragentctl` CLI, React Time-Travel & Approval Console, Prometheus `/metrics`, 10k-agent chaos benchmark (`BENCHMARK.md`), formal `v1.0.0` release.

## License

[Apache-2.0](./LICENSE)
