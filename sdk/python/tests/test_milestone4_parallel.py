"""Milestone 4 Performance & Determinism Tests for concurrent READ_ONLY tool batching."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

import pytest

from duragent import AgentContext, DuragentError


class RecordingClient:
    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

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
        latency_ms: int = 0,
        **_: Any,
    ) -> dict[str, Any]:
        ev = {
            "runId": run_id,
            "seq": seq,
            "eventType": event_type,
            "stepName": step_name,
            "idempotencyKey": idempotency_key,
            "payloadJson": json.dumps(payload),
            "latencyMs": latency_ms,
        }
        self.events.append(ev)
        return {"event": ev, "deduplicated": False}


async def test_read_only_tools_parallel_speedup_and_deterministic_replay() -> None:
    calls = 0

    async def slow_lookup(args: dict[str, Any]) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.15)
        return {"source": args["source"], "ok": True}

    client = RecordingClient()
    ctx = AgentContext(
        run_id="run-par-1",
        agent_type="research_agent",
        client=client,
        tools={
            "lookup_a": slow_lookup,
            "lookup_b": slow_lookup,
            "lookup_c": slow_lookup,
            "lookup_d": slow_lookup,
        },
    )

    # 4 tools x 150ms each -> sequential would be >= 600ms; concurrent must be close to ~150ms!
    t0 = time.perf_counter()
    results = await ctx.tools_parallel(
        [
            ("lookup_a", {"source": "db"}),
            ("lookup_b", {"source": "crm"}),
            ("lookup_c", {"source": "billing"}),
            ("lookup_d", {"source": "risk"}),
        ]
    )
    elapsed = time.perf_counter() - t0

    assert calls == 4
    assert elapsed < 0.38, f"Expected concurrent speedup (<380ms vs 600ms sequential), took {elapsed*1000:.1f}ms"
    assert results == [
        {"source": "db", "ok": True},
        {"source": "crm", "ok": True},
        {"source": "billing", "ok": True},
        {"source": "risk", "ok": True},
    ]
    assert [ev["seq"] for ev in client.events] == [1, 2, 3, 4]

    # Deterministic replay must return identical results with ZERO new tool executions!
    ctx_replay = AgentContext(
        run_id="run-par-1",
        agent_type="research_agent",
        client=client,
        tools={
            "lookup_a": slow_lookup,
            "lookup_b": slow_lookup,
            "lookup_c": slow_lookup,
            "lookup_d": slow_lookup,
        },
        history=client.events,
    )
    replayed = await ctx_replay.tools_parallel(
        [
            ("lookup_a", {"source": "db"}),
            ("lookup_b", {"source": "crm"}),
            ("lookup_c", {"source": "billing"}),
            ("lookup_d", {"source": "risk"}),
        ]
    )
    assert replayed == results
    assert calls == 4  # ZERO re-executions!
    assert ctx_replay.replayed_steps == 4


async def test_tools_parallel_rejects_side_effect_tools() -> None:
    ctx = AgentContext(run_id="run-par-2", agent_type="a")
    with pytest.raises(DuragentError, match="only permits READ_ONLY"):
        await ctx.tools_parallel([{"name": "stripe_refund", "args": {}, "purity": "SIDE_EFFECT"}])
