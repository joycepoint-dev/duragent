"""Milestone 3 Live E2E Integration Tests against real duragentd + PostgreSQL.

Covers all acceptance criteria from DESIGN.md Milestone 3:
  1. Time-travel CoW Fork from a failed run at step 3 with overridden step payload & model:
     fork succeeds with zero re-execution of steps 1..3 while source run stays immutable.
  2. Workflow version pinning: v2-only worker never claims v1 runs.
  3. Multi-agent collaboration (ctx.spawn + ctx.wait_child) with automatic parent wake-up.
  4. Recursive child spawning trips the shared root_run_id budget/step circuit breaker,
     cascade-canceling the entire tree so zero further calls occur.
  5. wait_child timeout deadlock protection automatically cascade-cancels stalled children.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import pytest

from duragent import AgentContext, Runtime, SignalTimeoutError

REPO_ROOT = Path(__file__).resolve().parents[3]


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _ensure_duragentd() -> Path:
    env_bin = os.environ.get("DURAGENTD_BIN")
    if env_bin and Path(env_bin).exists():
        return Path(env_bin)
    suffix = ".exe" if os.name == "nt" else ""
    out_dir = REPO_ROOT / "tmp"
    out_dir.mkdir(exist_ok=True)
    bin_path = out_dir / f"duragentd-m3{suffix}"
    subprocess.run(
        ["go", "build", "-o", str(bin_path), "./cmd/duragentd"],
        cwd=REPO_ROOT / "kernel",
        check=True,
    )
    return bin_path


def _spawn_kernel_proc(bin_path: Path, port: int, database_url: str) -> subprocess.Popen[Any]:
    return subprocess.Popen(
        [
            str(bin_path),
            "--listen",
            f"127.0.0.1:{port}",
            "--database-url",
            database_url,
            "--llm-provider",
            "mock",
            "--reclaim-interval",
            "100ms",
            "--timer-interval",
            "100ms",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def _start_kernel_for_test() -> tuple[subprocess.Popen[Any], str]:
    database_url = os.environ.get(
        "DATABASE_URL",
        "postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable",
    )
    bin_path = _ensure_duragentd()
    port = _find_free_port()
    kernel_url = f"http://127.0.0.1:{port}"
    proc = _spawn_kernel_proc(bin_path, port, database_url)

    deadline = time.monotonic() + 15.0
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.monotonic() < deadline:
            try:
                r = await client.get(f"{kernel_url}/healthz")
                if r.status_code == 200:
                    return proc, kernel_url
            except httpx.HTTPError:
                await asyncio.sleep(0.1)
    proc.kill()
    raise TimeoutError("duragentd did not start in time")


def _skip_unless_e2e() -> None:
    if not os.environ.get("RUN_E2E_M3"):
        pytest.skip("Set RUN_E2E_M3=1 (with PostgreSQL running) to execute Milestone 3 E2E tests")


@pytest.mark.asyncio
async def test_m3_time_travel_fork_and_version_pinning() -> None:
    _skip_unless_e2e()
    proc, kernel_url = await _start_kernel_for_test()
    rt = Runtime(kernel_url=kernel_url)
    rt_v2 = Runtime(kernel_url=kernel_url)
    suffix = uuid.uuid4().hex[:8]
    fork_agent_name = f"fork_pipeline_{suffix}"
    pin_agent_name = f"pinned_agent_{suffix}"

    try:
        # --- Scenario 1: CoW Fork from FAILED run at step 3 with overrides ---
        tool_calls = {"step1_fetch": 0, "step3_validate": 0}

        @rt.tool("step1_fetch")
        async def step1_fetch(args: dict[str, Any]) -> dict[str, Any]:
            tool_calls["step1_fetch"] += 1
            return {"order_id": args["order_id"], "amount": 250}

        @rt.tool("step3_validate")
        async def step3_validate(args: dict[str, Any]) -> dict[str, Any]:
            tool_calls["step3_validate"] += 1
            # Original execution returns invalid=False, causing step 4 to fail!
            return {"valid": False, "reason": "corrupted_upstream_data"}

        @rt.agent(name=fork_agent_name, version="v1")
        async def fork_pipeline(ctx: AgentContext, order_id: str) -> dict[str, Any]:
            order = await ctx.tool("step1_fetch", {"order_id": order_id})
            _ = await ctx.llm(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": f"analyze {order}"}],
            )
            check = await ctx.tool("step3_validate", {"order_id": order_id})
            if not check.get("valid"):
                raise ValueError(f"Validation failed: {check.get('reason')}")
            final_llm = await ctx.llm(
                model="gpt-4o-mini",
                messages=[{"role": "user", "content": f"finalize {order_id} fixed={check.get('fixed_by')}"}],
            )
            return {
                "order_id": order_id,
                "fixed_by": check.get("fixed_by"),
                "final_model": final_llm.get("model"),
            }

        orig_run = await rt.submit(fork_agent_name, {"order_id": "ord_fork_1"})
        orig_id = orig_run["runId"]
        assert await rt.run_once(worker_id="w-orig") is True

        orig_state = await rt.get_run(orig_id, include_events=True)
        assert orig_state["run"]["status"] == "RUN_STATUS_FAILED"
        assert len(orig_state["events"]) == 4  # steps 1..3 + RUN_FAILED
        assert tool_calls == {"step1_fetch": 1, "step3_validate": 1}

        # Time-travel Fork from seq=3: fix step 3 output & upgrade model to gpt-4o!
        forked = await rt.fork_run(
            orig_id,
            from_seq=3,
            override_model="gpt-4o",
            override_event_payloads={3: {"valid": True, "fixed_by": "time_travel_debugger"}},
        )
        forked_id = forked["runId"]
        assert forked["forkedFromRun"] == orig_id
        assert forked["forkedFromSeq"] == 3

        # Run forked branch -> steps 1..3 replay from copied WAL (0 extra tool calls!), step 4 uses gpt-4o!
        assert await rt.run_once(worker_id="w-fork") is True
        forked_state = await rt.get_run(forked_id, include_events=True)
        assert forked_state["run"]["status"] == "RUN_STATUS_COMPLETED"
        forked_out = json.loads(forked_state["run"]["outputJson"])
        assert forked_out == {
            "order_id": "ord_fork_1",
            "fixed_by": "time_travel_debugger",
            "final_model": "gpt-4o",
        }
        assert tool_calls == {"step1_fetch": 1, "step3_validate": 1}

        # Source run history MUST remain 100% immutable!
        orig_after = await rt.get_run(orig_id, include_events=True)
        assert orig_after["run"]["status"] == "RUN_STATUS_FAILED"
        assert len(orig_after["events"]) == 4

        # --- Scenario 2: Hot-Upgrade Workflow Version Pinning ---
        @rt.agent(name=pin_agent_name, version="v1")
        async def pinned_v1(ctx: AgentContext) -> dict[str, str]:
            return {"executed_by": "v1"}

        @rt_v2.agent(name=pin_agent_name, version="v2")
        async def pinned_v2(ctx: AgentContext) -> dict[str, str]:
            return {"executed_by": "v2"}

        run_v1 = await rt.submit(pin_agent_name, {}, workflow_version="v1")
        # v2-only worker MUST NOT claim the v1 run
        assert await rt_v2.run_once(worker_id="w-v2-only") is False
        # v1 worker claims & completes it
        assert await rt.run_once(worker_id="w-v1-only") is True
        st_v1 = await rt.get_run(run_v1["runId"], include_events=False)
        assert st_v1["run"]["status"] == "RUN_STATUS_COMPLETED"
        assert json.loads(st_v1["run"]["outputJson"]) == {"executed_by": "v1"}

        # v2 run goes to v2 worker cleanly
        run_v2 = await rt_v2.submit(pin_agent_name, {}, workflow_version="v2")
        assert await rt_v2.run_once(worker_id="w-v2-only") is True
        st_v2 = await rt_v2.get_run(run_v2["runId"], include_events=False)
        assert st_v2["run"]["status"] == "RUN_STATUS_COMPLETED"
        assert json.loads(st_v2["run"]["outputJson"]) == {"executed_by": "v2"}
    finally:
        await rt.aclose()
        await rt_v2.aclose()
        proc.kill()
        proc.wait(timeout=5)


@pytest.mark.asyncio
async def test_m3_multiagent_spawn_budget_circuit_breaker_and_deadlock_timeout() -> None:
    _skip_unless_e2e()
    proc, kernel_url = await _start_kernel_for_test()
    rt = Runtime(kernel_url=kernel_url)
    suffix = uuid.uuid4().hex[:8]
    parent_name = f"parent_agg_{suffix}"
    child_name = f"child_worker_{suffix}"
    recursive_name = f"recursive_bomb_{suffix}"
    sleeper_name = f"slow_child_{suffix}"
    timeout_parent_name = f"timeout_parent_{suffix}"

    try:
        # --- Scenario 1: Happy-path Multi-Agent Spawn + Wait + Aggregate ---
        @rt.agent(name=child_name, version="v1")
        async def child_worker(ctx: AgentContext, x: int) -> dict[str, int]:
            return {"doubled": x * 2}

        @rt.agent(name=parent_name, version="v1")
        async def parent_agg(ctx: AgentContext) -> dict[str, int]:
            c1 = await ctx.spawn(child_name, {"x": 10})
            c2 = await ctx.spawn(child_name, {"x": 25})
            r1 = await ctx.wait_child(c1, timeout="30s")
            r2 = await ctx.wait_child(c2, timeout="30s")
            return {"total": r1["doubled"] + r2["doubled"]}

        p_run = await rt.submit(parent_name, {}, max_steps=20, budget_usd_limit=1.0)
        p_id = p_run["runId"]

        # Drain worker turns until parent completes
        for i in range(10):
            await rt.run_once(worker_id=f"w-ma-{i}")
            st = await rt.get_run(p_id, include_events=False)
            if st["run"]["status"] == "RUN_STATUS_COMPLETED":
                break
        final_parent = await rt.get_run(p_id, include_events=False)
        assert final_parent["run"]["status"] == "RUN_STATUS_COMPLETED"
        assert json.loads(final_parent["run"]["outputJson"]) == {"total": 70}

        # --- Scenario 2: Runaway Recursive Spawn -> Shared Tree Budget Circuit Breaker ---
        recursive_executions = 0

        @rt.agent(name=recursive_name, version="v1")
        async def recursive_bomb(ctx: AgentContext, depth: int) -> dict[str, Any]:
            nonlocal recursive_executions
            recursive_executions += 1
            child_id = await ctx.spawn(recursive_name, {"depth": depth + 1})
            return await ctx.wait_child(child_id, timeout="30s")

        # Tree max_steps=3: root spawns child 1 (runs=2), child 1 spawns child 2 (runs=3),
        # child 2 attempts to spawn child 3 (projected=4 > 3) -> ENTIRE TREE CASCADE-CANCELED!
        bomb_root = await rt.submit(recursive_name, {"depth": 0}, max_steps=3, budget_usd_limit=1.0)
        bomb_root_id = bomb_root["runId"]

        for i in range(12):
            handled = await rt.run_once(worker_id=f"w-bomb-{i}")
            if not handled:
                break

        # Verify root is CANCELED and NO further runnable tasks remain in the queue!
        bomb_state = await rt.get_run(bomb_root_id, include_events=False)
        assert bomb_state["run"]["status"] == "RUN_STATUS_CANCELED"
        assert recursive_executions <= 3
        # Calling run_once again must find ZERO tasks and produce ZERO new calls
        before_calls = recursive_executions
        assert await rt.run_once(worker_id="w-bomb-after") is False
        assert recursive_executions == before_calls

        # --- Scenario 3: wait_child Timeout Deadlock Guard Cascade-Cancels Stalled Child ---
        @rt.agent(name=sleeper_name, version="v1")
        async def slow_child(ctx: AgentContext) -> dict[str, str]:
            await ctx.sleep("60s")
            return {"done": "too_late"}

        @rt.agent(name=timeout_parent_name, version="v1")
        async def timeout_parent(ctx: AgentContext) -> dict[str, Any]:
            cid = await ctx.spawn(sleeper_name, {})
            try:
                await ctx.wait_child(cid, timeout="300ms", cancel_on_timeout=True)
                return {"timed_out": False, "child_id": cid}
            except SignalTimeoutError:
                return {"timed_out": True, "child_id": cid}

        tp_run = await rt.submit(timeout_parent_name, {}, max_steps=10)
        tp_id = tp_run["runId"]

        # Parent spawns slow_child and suspends on wait_child(timeout=300ms); child sleeps 60s.
        assert await rt.run_once(worker_id="w-tp-1") is True
        assert await rt.run_once(worker_id="w-tp-2") is True

        # Wait for parent's 300ms wait_child timeout to fire via Timer Scanner
        await asyncio.sleep(0.6)
        assert await rt.run_once(worker_id="w-tp-3") is True

        tp_final = await rt.get_run(tp_id, include_events=False)
        assert tp_final["run"]["status"] == "RUN_STATUS_COMPLETED"
        tp_out = json.loads(tp_final["run"]["outputJson"])
        assert tp_out["timed_out"] is True

        # Child MUST have been automatically cascade-canceled by parent on timeout!
        child_state = await rt.get_run(tp_out["child_id"], include_events=False)
        assert child_state["run"]["status"] == "RUN_STATUS_CANCELED"
    finally:
        await rt.aclose()
        proc.kill()
        proc.wait(timeout=5)
