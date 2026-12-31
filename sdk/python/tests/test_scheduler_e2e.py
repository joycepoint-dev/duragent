"""Milestone 2 Live E2E Integration Tests against real duragentd + PostgreSQL.

Covers all 4 acceptance criteria from DESIGN.md Milestone 2:
  1. Worker disconnect / lease expiry takeover by another worker.
  2. Sleep wake-up and wait_signal timeout raising SignalTimeoutError.
  3. Human-in-the-loop signal wake on full refund_agent example.
  4. Simulated payment API "external charge succeeded, crashed BEFORE DB commit"
     proving 2PC tool_outbox + deterministic idempotency_key causes ZERO double charges.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest

from duragent import AgentContext, Runtime, SignalTimeoutError

REPO_ROOT = Path(__file__).resolve().parents[3]
EXAMPLES_DIR = REPO_ROOT / "sdk" / "python" / "examples"
if str(EXAMPLES_DIR) not in sys.path:
    sys.path.insert(0, str(EXAMPLES_DIR))

from refund_agent import build_refund_runtime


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
    bin_path = out_dir / f"duragentd-m2{suffix}"
    subprocess.run(
        ["go", "build", "-o", str(bin_path), "./cmd/duragentd"],
        cwd=REPO_ROOT / "kernel",
        check=True,
    )
    return bin_path


class IdempotentPaymentMockServer:
    """Simulates Stripe's Idempotency-Key deduplicating /v1/refunds endpoint."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.http_requests: int = 0
        self.actual_charges: int = 0
        self.ledger_by_key: dict[str, dict[str, Any]] = {}
        self.port = _find_free_port()
        self._httpd = ThreadingHTTPServer(("127.0.0.1", self.port), self._make_handler())
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = json.loads(self.rfile.read(length).decode("utf-8")) if length else {}
                idem_key = self.headers.get("Idempotency-Key", "")
                with outer._lock:
                    outer.http_requests += 1
                    if idem_key and idem_key in outer.ledger_by_key:
                        resp = outer.ledger_by_key[idem_key]
                    else:
                        outer.actual_charges += 1
                        resp = {
                            "refund_id": f"re_{outer.actual_charges:04d}",
                            "order_id": body.get("order_id"),
                            "amount": body.get("amount"),
                            "idempotency_key": idem_key,
                            "status": "succeeded",
                        }
                        if idem_key:
                            outer.ledger_by_key[idem_key] = resp

                raw = json.dumps(resp).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

        return Handler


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
    if not os.environ.get("RUN_E2E_M2"):
        pytest.skip("Set RUN_E2E_M2=1 (with PostgreSQL running) to execute Milestone 2 E2E tests")


@pytest.mark.asyncio
async def test_m2_lease_reclaim_takeover_and_timeouts() -> None:
    _skip_unless_e2e()
    proc, kernel_url = await _start_kernel_for_test()
    rt = Runtime(kernel_url=kernel_url)
    suffix = uuid.uuid4().hex[:8]
    takeover_type = f"takeover_agent_m2_{suffix}"
    sleep_type = f"sleep_and_timeout_agent_m2_{suffix}"
    try:
        # --- Scenario 1: Worker disconnect -> lease expires -> Reclaimer -> Worker 2 takes over ---
        step1_calls = 0

        @rt.tool("fetch_item")
        async def fetch_item(args: dict[str, Any]) -> dict[str, Any]:
            nonlocal step1_calls
            step1_calls += 1
            return {"item": args["item"]}

        @rt.agent(name=takeover_type, version="v1")
        async def takeover_agent(ctx: AgentContext, item: str) -> dict[str, Any]:
            res = await ctx.tool("fetch_item", {"item": item})
            return {"ok": True, "item": res["item"]}

        run = await rt.submit(takeover_type, {"item": "laptop"})
        run_id = run["runId"]

        # Worker 1 claims with 1s lease, records step 1, then vanishes without completing!
        poll1 = await rt.client.poll_task(
            worker_id="dead-worker-1",
            agent_types=[takeover_type],
            lease_seconds=1,
        )
        assert poll1["hasTask"] is True
        ctx_dead = AgentContext(
            run_id=run_id,
            agent_type=takeover_type,
            worker_id="dead-worker-1",
            client=rt.client,
            tools={"fetch_item": fetch_item},
            history=poll1.get("events", []),
        )
        await ctx_dead.tool("fetch_item", {"item": "laptop"})
        assert step1_calls == 1

        # Wait for 1s lease to expire and background Reclaimer to reset to QUEUED
        await asyncio.sleep(1.5)
        reclaimed_state = await rt.get_run(run_id, include_events=False)
        assert reclaimed_state["run"]["status"] == "RUN_STATUS_QUEUED"

        # Worker 2 takes over, replays step 1 from WAL (0 extra calls), completes!
        handled = await rt.run_once(worker_id="alive-worker-2", lease_seconds=10)
        assert handled is True
        done_state = await rt.get_run(run_id)
        assert done_state["run"]["status"] == "RUN_STATUS_COMPLETED"
        assert step1_calls == 1

        # --- Scenario 2: ctx.sleep wakes cleanly & ctx.wait_signal timeout raises SignalTimeoutError ---
        @rt.agent(name=sleep_type, version="v1")
        async def sleep_and_timeout_agent(ctx: AgentContext) -> dict[str, Any]:
            await ctx.sleep("250ms")
            try:
                await ctx.wait_signal("never_arrives", timeout="250ms")
                return {"timed_out": False}
            except SignalTimeoutError:
                return {"slept": True, "timed_out": True}

        run2 = await rt.submit(sleep_type, {})
        run2_id = run2["runId"]

        # Pass 1: hits ctx.sleep -> SUSPENDED
        assert await rt.run_once(worker_id="w-timer-1") is True
        st1 = await rt.get_run(run2_id, include_events=False)
        assert st1["run"]["status"] == "RUN_STATUS_SUSPENDED"

        # Wait for timer scanner to wake sleep
        await asyncio.sleep(0.55)
        # Pass 2: replays sleep, hits wait_signal("never_arrives") -> SUSPENDED
        assert await rt.run_once(worker_id="w-timer-2") is True
        st2 = await rt.get_run(run2_id, include_events=False)
        assert st2["run"]["status"] == "RUN_STATUS_SUSPENDED"
        assert st2["run"]["waitingSignal"] == "never_arrives"

        # Wait for wait_signal timeout to fire
        await asyncio.sleep(0.55)
        # Pass 3: replays sleep + TIMER_FIRED(timed_out=True) -> SignalTimeoutError caught -> COMPLETED
        assert await rt.run_once(worker_id="w-timer-3") is True
        st3 = await rt.get_run(run2_id)
        assert st3["run"]["status"] == "RUN_STATUS_COMPLETED"
        assert json.loads(st3["run"]["outputJson"]) == {"slept": True, "timed_out": True}
    finally:
        await rt.aclose()
        proc.kill()
        proc.wait(timeout=5)


@pytest.mark.asyncio
async def test_m2_refund_agent_signal_wake_and_crash_before_commit_exactly_once() -> None:
    _skip_unless_e2e()
    proc, kernel_url = await _start_kernel_for_test()
    stripe = IdempotentPaymentMockServer()
    stripe.start()
    agent_name = f"refund_agent_e2e_{uuid.uuid4().hex[:8]}"
    rt = build_refund_runtime(
        kernel_url,
        payment_api_url=stripe.base_url,
        approval_timeout="1h",
        agent_name=agent_name,
    )
    try:
        # Submit refund_agent run
        run = await rt.submit(agent_name, {"order_id": "ord_stripe_777"}, budget_usd_limit=1.0)
        run_id = run["runId"]

        # Pass 1: runs get_order (seq=1) + llm risk review (seq=2) -> suspends at wait_signal("human_approval")
        assert await rt.run_once(worker_id="w-refund-1") is True
        mid = await rt.get_run(run_id)
        assert mid["run"]["status"] == "RUN_STATUS_SUSPENDED"
        assert mid["run"]["waitingSignal"] == "human_approval"
        assert stripe.actual_charges == 0

        # Human approves! SendSignal atomically consumes & wakes run to QUEUED
        sig_resp = await rt.send_signal(
            run_id,
            "human_approval",
            {"approved": True, "comment": "Verified receipt"},
        )
        assert sig_resp["runWoken"] is True

        # Pass 2 (FAULT INJECTION): Worker 2 claims with 1s lease, executes Phase 1 (BeginToolExecution)
        # AND actually charges Stripe API (actual_charges becomes 1), then CRASHES BEFORE Phase 2 (CommitToolExecution)!
        poll2 = await rt.client.poll_task(
            worker_id="w-crash-before-commit",
            agent_types=[agent_name],
            lease_seconds=1,
        )
        assert poll2["hasTask"] is True
        # Deterministic key for seq=4 stripe_refund
        from duragent.context import make_idempotency_key

        idem_key = make_idempotency_key(run_id, 4, "tool", "stripe_refund")
        begin1 = await rt.client.begin_tool_execution(
            run_id=run_id,
            worker_id="w-crash-before-commit",
            seq=4,
            tool_name="stripe_refund",
            purity="SIDE_EFFECT",
            request_data={"order_id": "ord_stripe_777", "amount": 19900},
            idempotency_key=idem_key,
        )
        assert begin1.get("alreadyCommitted", False) is False
        assert begin1["attemptCount"] == 1

        # External payment gateway succeeds and charges ONCE!
        async with httpx.AsyncClient(timeout=10.0) as http_client:
            pay_resp = await http_client.post(
                f"{stripe.base_url}/v1/refunds",
                json={"order_id": "ord_stripe_777", "amount": 19900},
                headers={"Idempotency-Key": idem_key},
            )
            pay_resp.raise_for_status()
            first_receipt = pay_resp.json()
        assert stripe.actual_charges == 1
        # Simulate sudden worker crash BEFORE CommitToolExecution writes to PostgreSQL!

        # Wait for 1s lease to expire and background Reclaimer to reset to QUEUED
        await asyncio.sleep(1.5)

        # Pass 3: Healthy Worker 3 takes over, replays steps 1..3 from WAL, runs 2PC stripe_refund
        # with the EXACT SAME deterministic idempotency_key -> Stripe deduplicates -> 0 double charges!
        assert await rt.run_once(worker_id="w-recover-3", lease_seconds=10) is True

        final_state = await rt.get_run(run_id)
        assert final_state["run"]["status"] == "RUN_STATUS_COMPLETED"
        final_output = json.loads(final_state["run"]["outputJson"])
        assert final_output["status"] == "refunded"
        assert final_output["receipt"]["refund_id"] == first_receipt["refund_id"]

        # CRITICAL EXACTLY-ONCE ASSERTION:
        # Payment server received 2 HTTP attempts (before crash + after recovery),
        # yet actual_charges is STRICTLY 1 thanks to deterministic idempotency_key + 2PC tool_outbox!
        assert stripe.http_requests == 2
        assert stripe.actual_charges == 1
    finally:
        await rt.aclose()
        stripe.stop()
        proc.kill()
        proc.wait(timeout=5)
