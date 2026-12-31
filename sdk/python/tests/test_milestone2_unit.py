"""Unit tests for Milestone 2 SDK features: sleep, wait_signal, 2PC retry & compensation."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import Any

import pytest

from duragent import AgentContext, NonDeterminismError, SignalTimeoutError, SuspendSignal
from duragent.context import parse_duration_ms


def test_parse_duration_ms() -> None:
    assert parse_duration_ms("500ms") == 500
    assert parse_duration_ms("2s") == 2000
    assert parse_duration_ms("5m") == 300_000
    assert parse_duration_ms("72h") == 72 * 3_600_000
    assert parse_duration_ms("1d") == 86_400_000
    assert parse_duration_ms(timedelta(seconds=3.5)) == 3500
    assert parse_duration_ms(1.25) == 1250
    with pytest.raises(ValueError, match="Invalid duration"):
        parse_duration_ms("forever")


class FakeOutboxClient:
    """In-memory fake client supporting suspend_run and 2PC tool_outbox RPCs."""

    def __init__(self, *, pre_signal: dict[str, Any] | None = None) -> None:
        self.pre_signal = pre_signal
        self.suspend_calls: list[dict[str, Any]] = []
        self.begins: list[dict[str, Any]] = []
        self.commits: list[dict[str, Any]] = []

    async def suspend_run(self, **kwargs: Any) -> dict[str, Any]:
        self.suspend_calls.append(kwargs)
        if self.pre_signal is not None:
            return {
                "run": {"runId": kwargs["run_id"], "status": "RUN_STATUS_RUNNING"},
                "alreadySignaled": True,
                "signal": {"payloadJson": json.dumps(self.pre_signal)},
            }
        return {
            "run": {"runId": kwargs["run_id"], "status": "RUN_STATUS_SUSPENDED"},
            "alreadySignaled": False,
        }

    async def begin_tool_execution(self, **kwargs: Any) -> dict[str, Any]:
        self.begins.append(kwargs)
        return {
            "idempotencyKey": kwargs["idempotency_key"],
            "outboxStatus": "EXECUTING",
            "alreadyCommitted": False,
            "attemptCount": len(self.begins),
        }

    async def commit_tool_execution(self, **kwargs: Any) -> dict[str, Any]:
        self.commits.append(kwargs)
        return {
            "outboxStatus": "COMMITTED" if kwargs["success"] else ("COMPENSATED" if kwargs["compensated"] else "FAILED"),
            "deduplicated": False,
        }


async def test_sleep_suspends_and_replays() -> None:
    client = FakeOutboxClient()
    ctx = AgentContext(run_id="r-sleep", agent_type="a", client=client)

    with pytest.raises(SuspendSignal) as exc_info:
        await ctx.sleep("250ms")
    assert exc_info.value.timeout_ms == 250
    assert client.suspend_calls[0]["waiting_signal"] == ""
    assert client.suspend_calls[0]["timeout_ms"] == 250

    # On replay with TIMER_FIRED, sleep returns immediately with no RPC
    ctx_replay = AgentContext(
        run_id="r-sleep",
        agent_type="a",
        client=client,
        history=[
            {
                "runId": "r-sleep",
                "seq": 1,
                "eventType": "EVENT_TYPE_TIMER_FIRED",
                "stepName": "sleep",
                "payloadJson": json.dumps({"timed_out": False}),
            }
        ],
    )
    await ctx_replay.sleep("250ms")
    assert ctx_replay.replayed_steps == 1
    assert len(client.suspend_calls) == 1


async def test_wait_signal_pre_arrived_timeout_and_replay() -> None:
    # Pre-arrived signal returns immediately without suspending
    client_pre = FakeOutboxClient(pre_signal={"approved": True, "reviewer": "alice"})
    ctx_pre = AgentContext(run_id="r-sig", agent_type="a", client=client_pre)
    res = await ctx_pre.wait_signal("human_approval", timeout="1h")
    assert res == {"approved": True, "reviewer": "alice"}

    # Replay of SIGNAL_RECEIVED
    ctx_sig_replay = AgentContext(
        run_id="r-sig",
        agent_type="a",
        history=[
            {
                "runId": "r-sig",
                "seq": 1,
                "eventType": "EVENT_TYPE_SIGNAL_RECEIVED",
                "stepName": "human_approval",
                "payloadJson": json.dumps({"payload": {"approved": False, "comment": "nope"}}),
            }
        ],
    )
    assert await ctx_sig_replay.wait_signal("human_approval") == {"approved": False, "comment": "nope"}

    # Replay of timed-out TIMER_FIRED raises SignalTimeoutError
    ctx_timeout = AgentContext(
        run_id="r-sig",
        agent_type="a",
        history=[
            {
                "runId": "r-sig",
                "seq": 1,
                "eventType": "EVENT_TYPE_TIMER_FIRED",
                "stepName": "human_approval",
                "payloadJson": json.dumps({"waiting_signal": "human_approval", "timed_out": True}),
            }
        ],
    )
    with pytest.raises(SignalTimeoutError, match="human_approval"):
        await ctx_timeout.wait_signal("human_approval", timeout="1s")

    # Wrong signal name on replay raises NonDeterminismError
    with pytest.raises(NonDeterminismError):
        ctx_bad = AgentContext(
            run_id="r-sig",
            agent_type="a",
            history=[
                {
                    "runId": "r-sig",
                    "seq": 1,
                    "eventType": "EVENT_TYPE_SIGNAL_RECEIVED",
                    "stepName": "other_signal",
                    "payloadJson": "{}",
                }
            ],
        )
        await ctx_bad.wait_signal("human_approval")


async def test_side_effect_tool_retries_with_backoff_and_compensates_on_failure() -> None:
    client = FakeOutboxClient()
    attempts = 0

    async def flaky_refund(args: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise ConnectionError("transient stripe 503")
        return {"refund_id": "re_ok", "key": idempotency_key, "amount": args["amount"]}

    ctx = AgentContext(
        run_id="r-retry",
        agent_type="refund_agent",
        client=client,
        tools={"stripe_refund": flaky_refund},
    )
    res = await ctx.tool(
        "stripe_refund",
        {"amount": 500},
        purity="SIDE_EFFECT",
        max_retries=3,
        retry_base_delay=0.01,
    )
    assert attempts == 3
    assert res["refund_id"] == "re_ok"
    assert len(client.begins) == 1
    assert len(client.commits) == 1
    assert client.commits[0]["success"] is True

    # Always-failing tool triggers compensation and marks outbox COMPENSATED
    comp_called_with: list[str] = []

    async def broken_tool(args: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        raise RuntimeError("card declined permanently")

    async def compensate_fn(args: dict[str, Any], idempotency_key: str) -> None:
        comp_called_with.append(idempotency_key)

    client2 = FakeOutboxClient()
    ctx2 = AgentContext(
        run_id="r-comp",
        agent_type="refund_agent",
        client=client2,
        tools={"broken_tool": broken_tool},
    )
    with pytest.raises(RuntimeError, match="card declined permanently"):
        await ctx2.tool(
            "broken_tool",
            {"amount": 500},
            purity="SIDE_EFFECT",
            max_retries=2,
            retry_base_delay=0.01,
            compensate=compensate_fn,
        )
    assert len(comp_called_with) == 1
    assert client2.commits[0]["success"] is False
    assert client2.commits[0]["compensated"] is True
