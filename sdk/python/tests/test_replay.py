"""Unit tests for AgentContext deterministic replay and Runtime worker execution."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pydantic import BaseModel

from duragent import AgentContext, NonDeterminismError, Runtime


class RiskDecision(BaseModel):
    need_human_review: bool
    reason: str


class FakeKernelClient:
    """In-memory fake KernelClient for deterministic unit testing."""

    def __init__(self, initial_events: list[dict[str, Any]] | None = None) -> None:
        self.events: list[dict[str, Any]] = list(initial_events or [])
        self.llm_calls: int = 0
        self.completed_output: Any = None
        self.failed_error: str | None = None
        self.heartbeats: int = 0
        self._task_dispatched = False

    async def poll_task(
        self,
        *,
        worker_id: str,
        agent_types: list[str] | None = None,
        lease_seconds: int = 30,
    ) -> dict[str, Any]:
        if self._task_dispatched:
            return {"hasTask": False}
        self._task_dispatched = True
        return {
            "hasTask": True,
            "run": {
                "runId": "run-test-1",
                "agentType": "order_agent",
                "workflowVersion": "v1",
                "inputJson": json.dumps({"order_id": "ord_99"}),
            },
            "events": list(self.events),
        }

    async def heartbeat_task(self, **_: Any) -> dict[str, Any]:
        self.heartbeats += 1
        return {"leaseValid": True}

    async def append_event(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        event_type: str,
        step_name: str,
        idempotency_key: str,
        payload: dict[str, Any],
        **_: Any,
    ) -> dict[str, Any]:
        ev = {
            "runId": run_id,
            "seq": seq,
            "eventType": event_type,
            "stepName": step_name,
            "idempotencyKey": idempotency_key,
            "payloadJson": json.dumps(payload),
        }
        self.events.append(ev)
        return {"event": ev, "deduplicated": False}

    async def invoke_llm(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        model: str,
        messages: list[dict[str, Any]],
        response_schema: dict[str, Any] | None = None,
        prefix_hash: str = "",
    ) -> dict[str, Any]:
        self.llm_calls += 1
        content = {"need_human_review": False, "reason": f"approved by {model}"}
        ev = {
            "runId": run_id,
            "seq": seq,
            "eventType": "EVENT_TYPE_LLM_COMPLETED",
            "stepName": model,
            "payloadJson": json.dumps({"model": model, "content": content}),
        }
        self.events.append(ev)
        return {"event": ev, "contentJson": json.dumps(content), "deduplicated": False}

    async def complete_run(self, *, run_id: str, worker_id: str, output: Any) -> dict[str, Any]:
        self.completed_output = output
        return {"run": {"runId": run_id, "status": "RUN_STATUS_COMPLETED"}}

    async def fail_run(self, *, run_id: str, worker_id: str, error_message: str) -> dict[str, Any]:
        self.failed_error = error_message
        return {"run": {"runId": run_id, "status": "RUN_STATUS_FAILED"}}


async def test_replay_skips_committed_steps_with_zero_reexecution() -> None:
    tool_calls = 0

    def get_order(args: dict[str, Any]) -> dict[str, Any]:
        nonlocal tool_calls
        tool_calls += 1
        return {"order_id": args["order_id"], "amount": 150}

    def send_receipt(args: dict[str, Any]) -> dict[str, Any]:
        nonlocal tool_calls
        tool_calls += 1
        return {"receipt": f"rcpt_{args['order_id']}"}

    history = [
        {
            "runId": "run-1",
            "seq": 1,
            "eventType": "EVENT_TYPE_TOOL_COMPLETED",
            "stepName": "get_order",
            "payloadJson": json.dumps({"output": {"order_id": "ord_1", "amount": 150}}),
        },
        {
            "runId": "run-1",
            "seq": 2,
            "eventType": "EVENT_TYPE_LLM_COMPLETED",
            "stepName": "gpt-4o-mini",
            "payloadJson": json.dumps(
                {"content": {"need_human_review": False, "reason": "low risk"}}
            ),
        },
    ]

    fake_client = FakeKernelClient(initial_events=history)
    ctx = AgentContext(
        run_id="run-1",
        agent_type="refund_agent",
        client=fake_client,
        tools={"get_order": get_order, "send_receipt": send_receipt},
        history=history,
    )

    order = await ctx.tool("get_order", {"order_id": "ord_1"})
    decision = await ctx.llm(
        model="gpt-4o-mini",
        messages=[{"role": "user", "content": f"check {order}"}],
        response_schema=RiskDecision,
    )
    receipt = await ctx.tool("send_receipt", {"order_id": order["order_id"]})

    assert order == {"order_id": "ord_1", "amount": 150}
    assert isinstance(decision, RiskDecision)
    assert decision.need_human_review is False
    assert decision.reason == "low risk"
    assert receipt == {"receipt": "rcpt_ord_1"}
    assert ctx.replayed_steps == 2
    assert tool_calls == 1  # only step 3 executed!
    assert fake_client.llm_calls == 0  # step 2 replayed from WAL!


async def test_nondeterminism_detected_on_tool_name_mismatch() -> None:
    history = [
        {
            "runId": "run-2",
            "seq": 1,
            "eventType": "EVENT_TYPE_TOOL_COMPLETED",
            "stepName": "get_order",
            "payloadJson": json.dumps({"output": {"id": 1}}),
        }
    ]
    ctx = AgentContext(run_id="run-2", agent_type="a", history=history)

    with pytest.raises(NonDeterminismError, match="Replay mismatch at seq=1"):
        await ctx.tool("charge_card", {"id": 1})


async def test_nondeterminism_detected_on_tool_vs_llm_swap() -> None:
    history = [
        {
            "runId": "run-3",
            "seq": 1,
            "eventType": "EVENT_TYPE_TOOL_COMPLETED",
            "stepName": "get_order",
            "payloadJson": json.dumps({"output": {}}),
        }
    ]
    ctx = AgentContext(run_id="run-3", agent_type="a", history=history)

    with pytest.raises(NonDeterminismError, match="Replay mismatch at seq=1"):
        await ctx.llm(model="gpt-4o-mini", messages=[{"role": "user", "content": "hi"}])


async def test_runtime_run_once_completes_and_validates_schema() -> None:
    fake_client = FakeKernelClient()
    rt = Runtime(client=fake_client)

    @rt.tool("fetch_order")
    async def fetch_order(args: dict[str, Any]) -> dict[str, Any]:
        return {"order_id": args["order_id"], "amount": 88}

    @rt.agent(name="order_agent", version="v1")
    async def order_agent(ctx: AgentContext, order_id: str) -> dict[str, Any]:
        order = await ctx.tool("fetch_order", {"order_id": order_id})
        decision = await ctx.llm(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": f"Evaluate {order}"}],
            response_schema=RiskDecision,
        )
        return {"order": order, "reason": decision.reason}

    handled = await rt.run_once(worker_id="w-unit")
    assert handled is True
    assert fake_client.failed_error is None
    assert fake_client.completed_output == {
        "order": {"order_id": "ord_99", "amount": 88},
        "reason": "approved by gpt-4o-mini",
    }
    assert fake_client.llm_calls == 1
    assert len(fake_client.events) == 2


async def test_runtime_run_once_records_nondeterminism_failure() -> None:
    bad_history = [
        {
            "runId": "run-test-1",
            "seq": 1,
            "eventType": "EVENT_TYPE_TOOL_COMPLETED",
            "stepName": "legacy_step",
            "payloadJson": json.dumps({"output": {}}),
        }
    ]
    fake_client = FakeKernelClient(initial_events=bad_history)
    rt = Runtime(client=fake_client)

    @rt.agent(name="order_agent", version="v1")
    async def order_agent(ctx: AgentContext, order_id: str) -> dict[str, Any]:
        await ctx.tool("renamed_step", {"order_id": order_id})
        return {}

    handled = await rt.run_once(worker_id="w-unit")
    assert handled is True
    assert fake_client.completed_output is None
    assert fake_client.failed_error is not None
    assert "NonDeterminismError" in fake_client.failed_error
