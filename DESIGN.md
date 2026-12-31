# Duragent — 高并发、可恢复的 Durable Agent Runtime 设计与实施蓝图

> **定位**：面向 AI Agent 的分布式持久化执行内核（Durable Execution OS Kernel）。  
> **对标融合**：**Temporal**（确定性重放与持久化执行） + **DBOS**（基于 PostgreSQL 的极简强一致底座） + **E2B / Firecracker**（能力隔离沙箱与凭证代理） + **AIOS**（LLM 感知调度与上下文管理）。

---

## 1. 核心心智模型：把 Agent 当成「操作系统进程」

传统 Agent 框架（LangGraph、CrewAI、AutoGen）属于“进程内编排库”，一旦遇到**跨天休眠、宿主机宕机、非幂等外部副作用、万级并发惊群、Prompt Injection 越权**就会崩溃。Duragent 将操作系统内核概念直接映射到 Agent 运行时：

| 传统 OS 概念 | Duragent 内核对应设计 | 解决的核心痛点 |
| :--- | :--- | :--- |
| **进程（Process / PCB）** | `AgentRun`（独立状态机、版本钉扎、父子树） | 万级并发隔离、0 资源休眠（Hibernation）与跨节点迁移 |
| **系统调用（Syscall）** | `ctx.llm` / `ctx.tool` / `ctx.sleep` / `ctx.wait_signal` / `ctx.spawn` | 所有非确定性操作和外部交互统一经内核记账、鉴权、落盘 |
| **预写日志（WAL）** | `run_events`（不可变追加事件日志） | 任意时刻 `kill -9` 宕机后毫秒级确定性重放（Replay），零重复执行 |
| **进程邮箱（IPC Mailbox）** | `run_signals`（持久化信号队列） | 人类审批、外部 Webhook、多 Agent 异步协作 |
| **CPU 调度器（Scheduler）** | LLM & Budget-Aware Scheduler | 优先级抢占、Token/美元预算树、KV-Cache Prefix 亲和路由、背压控制 |
| **写时复制（CoW Fork）** | `fork(run_id, from_seq)` | O(1) 分叉任意历史步，时间旅行调试与多路径并行探索 |
| **权限环与沙箱（Ring 0/3）** | `SandboxDriver`（WASM / Docker）+ Egress Vault Proxy | 凭证永不进沙箱，内核层硬阻断 Prompt Injection 数据外泄 |

---

## 2. 最终实现的完整效果（End-State Deliverables）

项目全部完成后，将具备以下可演示、可压测、可直接上生产的完整能力：

### 2.1 开发者体验（Python SDK）
开发者只需写标准的 Python `async/await` 函数，即可自动获得崩溃恢复、跨天休眠、精确一次副作用和成本护栏：

```python
from duragent import Runtime, AgentContext
from pydantic import BaseModel

runtime = Runtime(kernel_url="http://localhost:8080")

class RefundDecision(BaseModel):
    need_human_review: bool
    reason: str

@runtime.agent(name="refund_agent", version="v1")
async def refund_agent(ctx: AgentContext, order_id: str):
    # 1. 只读工具：结果自动写入 WAL，宕机重放直接读日志，0 重复调用
    order = await ctx.tool("get_order", {"order_id": order_id}, purity="READ_ONLY")

    # 2. LLM 推理：经内核预算树检查 + Prefix 亲和路由 + 结构化输出落盘
    decision = await ctx.llm(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": f"评估退款风险: {order}"}],
        response_schema=RefundDecision,
    )

    # 3. 零成本休眠：等待人工审批最长 72 小时，期间占 0 CPU / 0 内存
    if decision.need_human_review:
        approval = await ctx.wait_signal("human_approval", timeout="72h")
        if not approval.get("approved"):
            return {"status": "rejected", "reason": approval.get("comment")}

    # 4. 副作用工具：内核派生确定性 idempotency_key + Outbox 两阶段提交，绝不重复打款
    receipt = await ctx.tool(
        "stripe_refund",
        {"order_id": order_id, "amount": order["amount"]},
        purity="SIDE_EFFECT",
    )
    return {"status": "refunded", "receipt": receipt}
```

### 2.2 七大核心可演示效果
1. **任意时刻 `kill -9` 崩溃零丢失恢复**：运行 5 步 Agent，在第 3 步强杀内核与 Worker 进程；重启后无缝从第 4 步继续，前 3 步的 LLM 调用和外部工具调用次数严格为 1（0 额外 Token、0 重复副作用）。
2. **万级长生命周期 Agent 零成本休眠**：同时启动 10,000 个进入 `wait_signal` / `sleep` 状态的 Agent，内核与 Worker 内存占用保持平稳低水位；任意时间发送 Webhook/审批信号，目标 Agent 在毫秒级被精准唤醒并完成后续步骤。
3. **外部副作用精确一次（Exactly-Once）**：在模拟支付/发邮件接口注入“调用成功但回报前断网/宕机”故障，验证 `tool_outbox` + `idempotency_key` 机制保证最终一致性，无重复扣款。
4. **时间旅行调试 & 一键 CoW Fork**：在 Web 调试台查看任意 Run 的步级时间线（耗时、Token、美元成本、完整输入输出），点击第 k 步的 **Fork & Replay**，替换模型、Prompt 或篡改某步工具返回，并行生成新分支对比结果。
5. **多 Agent 树与预算熔断**：父 Agent 通过 `ctx.spawn()` 并发拉起多个子 Agent，共享同一棵预算树（如总上限 \$1.00 / 50 步）；任意子分支失控递归或超预算时，内核级联取消整棵子树并释放资源。
6. **沙箱与凭证硬隔离**：代码执行工具跑在纯 Go WASM（`wazero`）或受限 Docker 容器中，沙箱内无法读取真实 API Key；所有外部 HTTP 调用经内核 Egress Proxy 按白名单鉴权并注入凭证，阻断 Prompt Injection 诱导的数据外泄。
7. **自动化混沌压测报告**：内置 `chaos/` 压测套件，自动运行「10,000 休眠 + 500 并发活跃 + 每 5 秒随机杀 Worker」场景，输出 `BENCHMARK.md`（吞吐、P99 恢复延迟、重复执行率 0%、100% 最终收敛证明）。

### 2.3 CLI 与 Web 调试台效果
- **CLI（`duragentctl`）**：
  - `duragentctl run submit refund_agent --input '{"order_id":"ord_123"}' --budget-usd 0.5`
  - `duragentctl run inspect <run_id> --events`
  - `duragentctl run signal <run_id> human_approval --payload '{"approved":true}'`
  - `duragentctl run fork <run_id> --from-seq 3 --override-model gpt-4o`
  - `duragentctl run cancel <run_id> --cascade`
- **Web UI（React Time-Travel Console）**：
  - 实时看板：各状态（`QUEUED` / `RUNNING` / `SUSPENDED` / `COMPLETED` / `FAILED`）数量、实时美元消耗、活跃 Worker 租约状态；
  - 轨迹详情页：步级瀑布流（Step Timeline）、父子 Agent 调用树、单步 JSON Diff 与 **Fork From Here** 按钮；
  - 人工审批箱（Human-in-the-Loop Inbox）：列出所有等待 `human_approval` 的挂起 Agent，支持一键批准/拒绝并填写批注。

---

## 3. 最优技术栈拍板

| 层次 | 选型 | 拍板理由 |
| :--- | :--- | :--- |
| **内核服务（Kernel）** | **Go 1.23+** | 云原生分布式 Infra 黄金语言（Temporal/K8s/Docker 同源），Goroutine 天然适配高并发调度与租约心跳，单二进制部署，开发速度与性能平衡最优 |
| **存储与队列** | **PostgreSQL 16+**（`pgx/v5`） | ACID 强一致事件日志 + `FOR UPDATE SKIP LOCKED` 分布式队列 + `LISTEN/NOTIFY` 唤醒，前期零分布式事务噩梦，Docker 一键起 |
| **通信协议** | **Protobuf v3 + ConnectRPC** | 强类型契约，同时兼容标准 gRPC 与 HTTP/JSON，Web 前端可直连内核无需 Envoy 代理，调试极友好 |
| **Agent SDK** | **Python 3.11+**（`asyncio`, `pydantic v2`） | 契合 AI 生态，支持异步协程确定性重放引擎与结构化 Schema 校验 |
| **安全沙箱** | **`wazero`（纯 Go WASM）+ Docker Engine SDK** | 统一 `SandboxDriver` 接口：`wazero` 无 CGO、Windows/Linux 原生毫秒级冷启动；Docker 容器池处理重型脚本/Shell（可平滑扩展至 Firecracker） |
| **可观测性** | Go `log/slog` + Prometheus Metrics + OpenTelemetry | 工业级结构化日志与指标暴露 |
| **Web UI** | **React + Vite + TypeScript + TailwindCSS** | 轻量时间旅行调试与审批控制台 |
| **CI / 质量保障** | **GitHub Actions**（Go test `-race` + Python pytest + Postgres Service + Lint） | 每个 Milestone 自动跑单测、竞态检测与集成测试 |

---

## 4. 系统整体架构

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
    LLMRouter --> Providers["OpenAI / Anthropic / Local vLLM / Mock LLM"]
```

### 确定性重放（Deterministic Replay）交互流程

```mermaid
sequenceDiagram
    participant W as Python Worker
    participant K as Go Kernel
    participant DB as PostgreSQL WAL
    participant E as External LLM / Tool

    W->>K: PollTask() (SKIP LOCKED + Lease)
    K->>DB: Fetch agent_runs + run_events[1..N]
    K-->>W: Task(run_id, version, history_events)
    Note over W: 从入口重跑函数，维护 replay_cursor
    W->>W: Step 1 ctx.tool() 命中 history[1] -> 直接返回缓存
    W->>W: Step 2 ctx.llm() 命中 history[2] -> 直接返回缓存
    W->>K: ExecuteStep(seq=3, type=TOOL, idempotency_key)
    K->>DB: 写入 tool_outbox (INTENT) & 校验预算
    K->>E: 调用工具 / 沙箱（附带 idempotency_key）
    E-->>K: Result
    K->>DB: 事务写入 run_events(seq=3) + 更新 outbox(COMMITTED) + 扣减预算
    K-->>W: StepResult(seq=3)
    W->>K: WaitSignal("human_approval", timeout=72h)
    K->>DB: agent_runs.status = SUSPENDED, wake_at = now+72h
    Note over W: 释放协程，0 内存占用
```

---

## 5. 核心数据库 Schema 设计（PostgreSQL 16+）

```sql
-- 1. 进程控制块与任务队列
CREATE TABLE agent_runs (
    run_id            UUID PRIMARY KEY,
    parent_run_id     UUID REFERENCES agent_runs(run_id),
    root_run_id       UUID NOT NULL,                 -- 用于整棵多 Agent 树的预算与级联取消
    forked_from_run   UUID REFERENCES agent_runs(run_id),
    forked_from_seq   INT,
    agent_type        TEXT NOT NULL,
    workflow_version  TEXT NOT NULL DEFAULT 'v1',    -- 版本钉扎，防止热更新重放冲突
    status            TEXT NOT NULL,                 -- QUEUED|RUNNING|SUSPENDED|COMPLETED|FAILED|CANCELED
    priority          INT NOT NULL DEFAULT 100,
    input_payload     JSONB NOT NULL,
    output_payload    JSONB,
    error_message     TEXT,
    current_seq       INT NOT NULL DEFAULT 0,
    max_steps         INT NOT NULL DEFAULT 100,
    budget_usd_limit  NUMERIC(12, 6) NOT NULL DEFAULT 1.000000,
    budget_usd_used   NUMERIC(12, 6) NOT NULL DEFAULT 0.000000,
    waiting_signal    TEXT,                          -- 挂起等待的信号名
    wake_at           TIMESTAMPTZ,                   -- 休眠唤醒 / 等待超时时间戳
    lease_owner       TEXT,
    lease_expires_at  TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_agent_runs_poll
    ON agent_runs (priority DESC, created_at ASC)
    WHERE status = 'QUEUED';

CREATE INDEX idx_agent_runs_wake
    ON agent_runs (wake_at ASC)
    WHERE status = 'SUSPENDED' AND wake_at IS NOT NULL;

CREATE INDEX idx_agent_runs_lease
    ON agent_runs (lease_expires_at ASC)
    WHERE status = 'RUNNING';

CREATE INDEX idx_agent_runs_root ON agent_runs (root_run_id);

-- 2. 不可变追加事件日志（WAL）
CREATE TABLE run_events (
    run_id            UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    seq               INT NOT NULL,
    event_type        TEXT NOT NULL,                 -- RUN_STARTED|LLM_COMPLETED|TOOL_COMPLETED|SLEEP_STARTED|TIMER_FIRED|SIGNAL_RECEIVED|CHILD_SPAWNED|RUN_COMPLETED|RUN_FAILED
    step_name         TEXT NOT NULL DEFAULT '',
    idempotency_key   TEXT UNIQUE,                   -- 确定性幂等键: hash(run_id, seq, step_name)
    payload           JSONB NOT NULL,
    cost_usd          NUMERIC(12, 6) NOT NULL DEFAULT 0,
    prompt_tokens     INT NOT NULL DEFAULT 0,
    completion_tokens INT NOT NULL DEFAULT 0,
    latency_ms        INT NOT NULL DEFAULT 0,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, seq)
);

-- 3. 进程邮箱（Actor Mailbox）
CREATE TABLE run_signals (
    signal_id         UUID PRIMARY KEY,
    target_run_id     UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    signal_name       TEXT NOT NULL,
    payload           JSONB NOT NULL,
    consumed_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_run_signals_pending
    ON run_signals (target_run_id, signal_name, created_at ASC)
    WHERE consumed_at IS NULL;

-- 4. 外部副作用两阶段提交表（Outbox）
CREATE TABLE tool_outbox (
    idempotency_key   TEXT PRIMARY KEY,
    run_id            UUID NOT NULL REFERENCES agent_runs(run_id) ON DELETE CASCADE,
    seq               INT NOT NULL,
    tool_name         TEXT NOT NULL,
    purity            TEXT NOT NULL,                 -- READ_ONLY|IDEMPOTENT|SIDE_EFFECT
    request_payload   JSONB NOT NULL,
    response_payload  JSONB,
    status            TEXT NOT NULL,                 -- INTENT|EXECUTING|COMMITTED|FAILED|COMPENSATED
    attempt_count     INT NOT NULL DEFAULT 0,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
```

---

## 6. Monorepo 目录结构

```text
duragent/
├── DESIGN.md                        # 本设计文档
├── README.md                        # 项目介绍、架构图、Quickstart、演示 GIF/日志
├── BENCHMARK.md                     # 混沌测试与高并发压测报告
├── docker-compose.yml               # PostgreSQL 16 + duragentd 一键编排
├── Makefile / scripts/              # 跨平台（PowerShell/Bash）构建、测试、代码生成脚本
├── .github/workflows/ci.yml         # Go (-race) + Python + Postgres 自动化 CI
├── proto/
│   ├── buf.yaml
│   ├── buf.gen.yaml
│   └── duragent/v1/runtime.proto    # 内核与 SDK/CLI/UI 唯一协议契约
├── kernel/                          # Go 内核
│   ├── cmd/duragentd/main.go        # 内核服务入口
│   ├── cmd/duragentctl/main.go      # CLI 管理工具
│   ├── migrations/                  # SQL Schema 迁移文件
│   └── internal/
│       ├── store/                   # pgx 数据访问、事务 WAL、SKIP LOCKED 队列
│       ├── scheduler/               # 租约心跳、定时唤醒、预算树与级联取消
│       ├── replay/                  # CoW Fork、事件校验、版本路由
│       ├── llmrouter/               # LLM 网关（OpenAI 兼容 + Mock + Prefix 亲和路由 + 退避）
│       ├── sandbox/                 # SandboxDriver（wazero WASM + Docker）+ Egress Vault Proxy
│       └── server/                  # ConnectRPC / HTTP Handlers + Prometheus Metrics
├── sdk/python/                      # Python SDK
│   ├── pyproject.toml
│   ├── duragent/
│   │   ├── runtime.py               # Worker 轮询、注册表、优雅退出
│   │   ├── context.py               # AgentContext & 确定性重放状态机（Replay Cursor）
│   │   ├── client.py                # ConnectRPC / HTTP 客户端
│   │   └── exceptions.py            # SuspendSignal / NonDeterminismError / BudgetExceededError
│   ├── examples/                    # 端到端示例（退款审批、多 Agent 协作、kill-9 崩溃恢复）
│   └── tests/                       # 单元测试与端到端集成测试
├── chaos/                           # 高并发压测与随机 kill -9 混沌验证套件
└── ui/                              # React + Vite + Tailwind 时间旅行调试与审批台
```

---

## 7. 分步实施里程碑与每步验收/发布规范

每个 Milestone 必须严格遵守：**实现 → 自动化测试与端到端验收 → 更新文档 → 提交 Git 并推送 GitHub（带清晰 Commit / Tag，确保 CI 全绿）**，验收不通过绝不进入下一步。

### Milestone 0：工程脚手架、Protobuf 契约与 CI 基建
- **实现内容**：初始化 Git 仓库与 Monorepo 目录、`docker-compose.yml`（Postgres 16）、SQL 迁移脚本、核心 `runtime.proto` 定义与代码生成、`.github/workflows/ci.yml`、基础 `README.md`。
- **检查标准**：
  - `docker compose up -d postgres` 正常启动，迁移脚本幂等执行成功；
  - Go 模块与 Python 包均可正常构建/导入，Protobuf 代码生成脚本无报错；
  - 推送到 GitHub 后 CI Workflow 运行变绿。
- **GitHub 发布**：创建仓库并推送 `main`，打标签 `v0.1.0-scaffold`。

### Milestone 1：单机 Durable 核心 + Deterministic Replay 闭环
- **实现内容**：
  - Go 内核：Run 提交、查询、事件日志追加（`AppendEvent`）、任务拉取（`PollTask`）、完成/失败回写；
  - Python SDK：`@runtime.agent`、`AgentContext`（`ctx.tool`、`ctx.llm`）、确定性重放状态机（检测 `NonDeterminismError`）；
  - 内置 Mock LLM 与可配置真实 OpenAI-Compatible Provider。
- **检查标准**：
  - Go 单元测试（含 `go test -race ./...`）+ Python `pytest` 全通过；
  - **关键验收脚本**：启动一个 5 步 Agent，在第 3 步触发 `kill -9` 强杀 Worker 和内核，重启后自动跑完第 4、5 步，断言第 1~3 步的 Tool 和 LLM 调用计数器**严格等于 1**。
- **GitHub 发布**：推送提交，确保 CI 全绿，打标签 `v0.2.0-replay-mvp`。

### Milestone 2：高并发调度、零成本休眠、人工审批与精确一次副作用
- **实现内容**：
  - 分布式 `SKIP LOCKED` 任务队列 + Worker 租约心跳（Lease Renewal）+ 僵尸任务自动回收（Reclaimer）；
  - `ctx.sleep(duration)` 与 `ctx.wait_signal(name, timeout)` 休眠挂起 + 后台 Timer Scanner + `SendSignal` 事务唤醒；
  - `tool_outbox` 两阶段提交（`INTENT → EXECUTING → COMMITTED`）+ 确定性 `idempotency_key` + 指数退避重试与故障补偿；
  - 完整 `refund_agent` 端到端示例。
- **检查标准**：
  - 自动化测试覆盖：Worker 断连超租约后被另一 Worker 接管；休眠超时触发超时异常；审批信号到达后精准唤醒；模拟支付接口“成功但写盘前崩溃”不产生重复扣款；
  - CI 全绿。
- **GitHub 发布**：推送提交，打标签 `v0.3.0-durable-scheduler`。

### Milestone 3：时间旅行 CoW Fork、热更新版本钉扎与多 Agent 治理
- **实现内容**：
  - `ForkRun(run_id, from_seq, overrides)`：在单个 DB 事务内复制 `1..from_seq` 事件前缀，生成新 Run 并支持覆盖模型/Prompt/单步事件返回值；
  - `workflow_version` 钉扎机制与版本不兼容保护；
  - 多 Agent 协作：`ctx.spawn(child_agent)`、`ctx.wait_child()`、基于 `root_run_id` 的**共享美元/步数预算树**、级联取消（Cascade Cancel）与超时防死锁。
- **检查标准**：
  - 自动化测试覆盖：从失败 Run 第 3 步 Fork 并修改参数后成功跑通，原 Run 历史不可变；子 Agent 递归派生触发预算熔断后整棵树被级联取消且不再产生新调用；
  - CI 全绿。
- **GitHub 发布**：推送提交，打标签 `v0.4.0-fork-multiagent`。

### Milestone 4：能力隔离沙箱与 LLM 感知调度引擎
- **实现内容**：
  - 抽象 `SandboxDriver` 接口，实现 **WASM 沙箱（`wazero`）** 与 **Docker 受限容器沙箱**（CPU/内存/超时/断网限制）；
  - **Egress Credential Vault Proxy**：沙箱无真实凭证，白名单出站请求由内核代理注入密钥并记录审计日志；
  - **LLM Router**：多后端路由、Prefix Hash 亲和性调度（提升 KV-Cache 命中率，提供模拟延迟基准）、429 限流自适应退避与模型降级、同批次 `READ_ONLY` 工具并发执行。
- **检查标准**：
  - 安全测试验证：沙箱内代码无法读取宿主机环境变量/任意文件、无法访问非白名单外网；
  - 性能测试验证：Prefix 亲和路由命中率对比随机路由显著提升，只读多工具并发耗时接近单次最大值而非累加值；
  - CI 全绿。
- **GitHub 发布**：推送提交，打标签 `v0.5.0-sandbox-llmrouter`。

### Milestone 5：CLI、Web 时间旅行调试台、混沌压测与正式发布
- **实现内容**：
  - `duragentctl` CLI 工具（submit / inspect / signal / fork / cancel / stats）；
  - `ui/` React 时间旅行控制台（实时看板、步级 Timeline 瀑布流、父子调用树、一键 Fork、人工审批箱）；
  - `chaos/` 压测与混沌工程脚本（10,000 休眠 Agent + 500 活跃并发 + 随机强杀 Worker）并生成 `BENCHMARK.md`；
  - 完善 `README.md`（架构图、Quickstart、核心特性、压测数据、开源 License）。
- **检查标准**：
  - 前端 `npm run build` 无错误，联调所有核心页面功能通过；
  - 完整运行混沌压测脚本并记录真实数据到 `BENCHMARK.md`，验证 0 重复副作用、100% 最终收敛；
  - CI 全绿。
- **GitHub 发布**：推送最终代码，发布 GitHub Release **`v1.0.0`**（附完整 Release Notes 与架构/压测亮点）。
