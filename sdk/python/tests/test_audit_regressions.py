"""Regression tests covering all Python SDK audit findings (P0 #2, #6; P1 #7; P2 #18)."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import httpx
import pytest

from duragent import (
    AgentContext,
    BudgetExceededError,
    ChildCanceledError,
    DuragentError,
    KernelClient,
    LeaseLostError,
    RunCanceledError,
    Runtime,
    TransientKernelError,
)
from duragent.context import parse_duration_ms


async def test_child_canceled_raises_child_canceled_error_and_fails_parent_not_zombie_loop() -> None:
    """Audit P0 #2: Canceling a child must NOT be swallowed as RunCanceledError on the parent."""

    class FakeClient:
        def __init__(self) -> None:
            self.failed_errors: list[str] = []
            self.completed = False

        async def poll_task(self, **_: Any) -> dict[str, Any]:
            return {
                "hasTask": True,
                "run": {
                    "runId": "parent-1",
                    "agentType": "parent_agent",
                    "workflowVersion": "v1",
                    "inputJson": "{}",
                },
                "events": [
                    {
                        "runId": "parent-1",
                        "seq": 1,
                        "eventType": "EVENT_TYPE_CHILD_SPAWNED",
                        "stepName": "child_agent",
                        "payloadJson": json.dumps({"child_run_id": "child-1"}),
                    },
                    {
                        "runId": "parent-1",
                        "seq": 2,
                        "eventType": "EVENT_TYPE_SIGNAL_RECEIVED",
                        "stepName": "child_completed:child-1",
                        "payloadJson": json.dumps(
                            {"payload": {"child_run_id": "child-1", "status": "CANCELED", "error": "manual"}}
                        ),
                    },
                ],
            }

        async def heartbeat_task(self, **_: Any) -> dict[str, Any]:
            return {"leaseValid": True}

        async def complete_run(self, **_: Any) -> dict[str, Any]:
            self.completed = True
            return {}

        async def fail_run(self, *, error_message: str, **_: Any) -> dict[str, Any]:
            self.failed_errors.append(error_message)
            return {}

    assert not issubclass(ChildCanceledError, RunCanceledError)

    fake = FakeClient()
    rt = Runtime(client=fake)

    @rt.agent(name="parent_agent", version="v1")
    async def parent_agent(ctx: AgentContext) -> dict[str, Any]:
        cid = await ctx.spawn("child_agent", {})
        return await ctx.wait_child(cid)

    assert await rt.run_once(worker_id="w-1") is True
    assert fake.completed is False
    assert len(fake.failed_errors) == 1
    assert "ChildCanceledError" in fake.failed_errors[0]


async def test_empty_runtime_never_polls_global_queue() -> None:
    """Audit P0 #6: Runtime with zero registered agents must return False without calling poll_task."""

    class SpyClient:
        def __init__(self) -> None:
            self.poll_calls = 0

        async def poll_task(self, **_: Any) -> dict[str, Any]:
            self.poll_calls += 1
            return {"hasTask": False}

    spy = SpyClient()
    rt = Runtime(client=spy)
    assert await rt.run_once(worker_id="empty-w") is False
    assert spy.poll_calls == 0


async def test_heartbeat_lease_loss_immediately_aborts_local_agent_task() -> None:
    """Audit P1 #7.1: When heartbeat returns leaseValid=False, running coroutine must be canceled."""
    aborted = False

    class LeaseLosingClient:
        def __init__(self) -> None:
            self.failed = False
            self.completed = False

        async def poll_task(self, **_: Any) -> dict[str, Any]:
            return {
                "hasTask": True,
                "run": {
                    "runId": "run-lease-1",
                    "agentType": "slow_agent",
                    "workflowVersion": "v1",
                    "inputJson": "{}",
                },
                "events": [],
            }

        async def heartbeat_task(self, **_: Any) -> dict[str, Any]:
            return {"leaseValid": False}

        async def complete_run(self, **_: Any) -> dict[str, Any]:
            self.completed = True
            return {}

        async def fail_run(self, **_: Any) -> dict[str, Any]:
            self.failed = True
            return {}

    fake = LeaseLosingClient()
    rt = Runtime(client=fake)

    @rt.agent(name="slow_agent", version="v1")
    async def slow_agent(ctx: AgentContext) -> dict[str, Any]:
        nonlocal aborted
        try:
            await asyncio.sleep(5.0)
        except asyncio.CancelledError:
            aborted = True
            raise
        return {"ok": True}

    t0 = time.perf_counter()
    assert await rt.run_once(worker_id="stale-w", lease_seconds=1) is True
    elapsed = time.perf_counter() - t0
    assert aborted is True
    assert elapsed < 1.5
    assert fake.completed is False
    assert fake.failed is False


async def test_transient_kernel_error_does_not_permanently_fail_run() -> None:
    """Audit P1 #7.2: Transient 503/network errors must NOT call fail_run."""

    class TransientClient:
        def __init__(self) -> None:
            self.failed = False

        async def poll_task(self, **_: Any) -> dict[str, Any]:
            return {
                "hasTask": True,
                "run": {
                    "runId": "run-tr-1",
                    "agentType": "llm_agent",
                    "workflowVersion": "v1",
                    "inputJson": "{}",
                },
                "events": [],
            }

        async def heartbeat_task(self, **_: Any) -> dict[str, Any]:
            return {"leaseValid": True}

        async def invoke_llm(self, **_: Any) -> dict[str, Any]:
            raise TransientKernelError("503 upstream llm unavailable")

        async def fail_run(self, **_: Any) -> dict[str, Any]:
            self.failed = True
            return {}

    fake = TransientClient()
    rt = Runtime(client=fake)

    @rt.agent(name="llm_agent", version="v1")
    async def llm_agent(ctx: AgentContext) -> dict[str, Any]:
        return await ctx.llm(model="gpt-4o-mini", messages=[{"role": "user", "content": "hi"}])

    assert await rt.run_once(worker_id="w-tr") is True
    assert fake.failed is False


def test_connect_error_mapping_uses_canonical_codes_not_substrings() -> None:
    """Audit P1 #7.3: Arbitrary internal errors mentioning 'budget' or 'canceled' must not be misclassified."""
    req = httpx.Request("POST", "http://localhost:8080/duragent.v1.DuragentService/InvokeLLM")

    resp_internal = httpx.Response(
        500,
        json={"code": "internal", "message": "upstream canceled request while checking budget field"},
        request=req,
    )
    with pytest.raises(DuragentError) as exc_info:
        KernelClient._raise_connect_error("InvokeLLM", resp_internal)
    assert type(exc_info.value) is DuragentError

    resp_canceled = httpx.Response(499, json={"code": "canceled", "message": "run canceled"}, request=req)
    with pytest.raises(RunCanceledError):
        KernelClient._raise_connect_error("AppendEvent", resp_canceled)

    resp_budget = httpx.Response(429, json={"code": "resource_exhausted", "message": "limit"}, request=req)
    with pytest.raises(BudgetExceededError):
        KernelClient._raise_connect_error("AppendEvent", resp_budget)

    resp_lease = httpx.Response(412, json={"code": "failed_precondition", "message": "worker lease lost"}, request=req)
    with pytest.raises(LeaseLostError):
        KernelClient._raise_connect_error("AppendEvent", resp_lease)


async def test_sdk_edge_cases_empty_dict_binding_comp_failure_none_and_sync_parallel() -> None:
    """Audit P2 #18: empty dict payload binding, failing compensate still commits outbox,
    negative duration rejected, and synchronous tools run truly in parallel via threads."""
    # 18.5 Negative duration rejected
    with pytest.raises(ValueError, match="positive"):
        parse_duration_ms(-5)
    with pytest.raises(ValueError, match="positive"):
        parse_duration_ms("0s")

    # 18.1 Empty dict input binds to single `payload` param instead of raising TypeError
    async def payload_agent(ctx: AgentContext, payload: dict[str, Any]) -> dict[str, Any]:
        return {"got": payload}

    ctx_dummy = AgentContext(run_id="r", agent_type="a")
    res = await Runtime._invoke_handler(payload_agent, ctx_dummy, {})
    assert res == {"got": {}}

    # 18.2 Compensation exception still commits tool_outbox FAILED (not stuck EXECUTING)
    commits: list[dict[str, Any]] = []

    class OutboxSpy:
        async def begin_tool_execution(self, **kw: Any) -> dict[str, Any]:
            return {"idempotencyKey": kw["idempotency_key"], "alreadyCommitted": False}

        async def commit_tool_execution(self, **kw: Any) -> dict[str, Any]:
            commits.append(kw)
            return {"outboxStatus": "FAILED"}

    def failing_tool(_: dict[str, Any]) -> None:
        raise RuntimeError("boom")

    def broken_compensate(_: dict[str, Any], _key: str) -> None:
        raise RuntimeError("compensate also crashed")

    ctx_comp = AgentContext(run_id="r-c", agent_type="a", client=OutboxSpy(), tools={"t": failing_tool})
    with pytest.raises(RuntimeError, match="boom"):
        await ctx_comp.tool("t", {}, purity="SIDE_EFFECT", max_retries=1, compensate=broken_compensate)
    assert len(commits) == 1
    assert commits[0]["success"] is False
    assert commits[0]["compensated"] is False
    assert "compensation failed" in commits[0]["error_message"]

    # 18.5 Sync tools in tools_parallel run concurrently via asyncio.to_thread (4 x 120ms < 350ms)
    def blocking_sync_tool(args: dict[str, Any]) -> dict[str, Any]:
        time.sleep(0.12)
        return {"idx": args["idx"]}

    ctx_sync = AgentContext(
        run_id="r-sync",
        agent_type="a",
        tools={f"s{i}": blocking_sync_tool for i in range(4)},
    )
    t0 = time.perf_counter()
    sync_results = await ctx_sync.tools_parallel([(f"s{i}", {"idx": i}) for i in range(4)])
    elapsed = time.perf_counter() - t0
    assert sync_results == [{"idx": i} for i in range(4)]
    assert elapsed < 0.35, f"Sync tools did not run concurrently in threads: {elapsed*1000:.1f}ms"
