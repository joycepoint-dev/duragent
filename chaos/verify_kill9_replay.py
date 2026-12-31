"""Milestone 1 Chaos Acceptance Script: Hard-kill (kill -9) Kernel + Worker Crash Recovery.

Verifies that when a 5-step Agent (3 tools + 2 LLM calls) is hard-killed together with
duragentd right after Step 3 commits to PostgreSQL WAL:
  1. Restarting duragentd and a fresh Worker automatically reclaims the expired lease.
  2. Steps 1, 2, 3 are replayed deterministically from PostgreSQL WAL with ZERO extra calls.
  3. Steps 4, 5 execute once and complete the run.
  4. Every external Tool and LLM call counter across all 5 steps is STRICTLY equal to 1.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKER_SCRIPT = REPO_ROOT / "sdk" / "python" / "examples" / "five_step_agent.py"


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def hard_kill(proc: subprocess.Popen[Any]) -> None:
    """Terminate a process abruptly (SIGKILL on POSIX, TerminateProcess on Windows)."""
    if proc.poll() is not None:
        return
    if hasattr(signal, "SIGKILL"):
        os.kill(proc.pid, signal.SIGKILL)
    else:
        proc.kill()
    proc.wait(timeout=10)


class ExternalCounterServer:
    """External Tool + OpenAI-compatible Mock LLM HTTP server surviving kernel/worker crashes."""

    def __init__(self) -> None:
        self.tool_counts: Counter[str] = Counter()
        self.llm_counts: Counter[str] = Counter()
        self.step3_hook_hit = threading.Event()
        self.release_hook = threading.Event()
        self._lock = threading.Lock()
        self.port = find_free_port()
        self._httpd = ThreadingHTTPServer(("127.0.0.1", self.port), self._make_handler())
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self.release_hook.set()
        self._httpd.shutdown()
        self._httpd.server_close()

    def _make_handler(self) -> type[BaseHTTPRequestHandler]:
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length > 0 else b"{}"
                return json.loads(raw.decode("utf-8"))

            def _write_json(self, data: dict[str, Any], status: int = 200) -> None:
                body = json.dumps(data).encode("utf-8")
                try:
                    self.send_response(status)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    return

            def do_POST(self) -> None:
                body = self._read_json()

                if self.path.startswith("/tools/"):
                    step_name = self.path.removeprefix("/tools/")
                    with outer._lock:
                        outer.tool_counts[step_name] += 1
                        call_num = outer.tool_counts[step_name]
                    order_id = body.get("order_id", "unknown")
                    resp: dict[str, Any] = {
                        "step": step_name,
                        "order_id": order_id,
                        "call_num": call_num,
                    }
                    if step_name == "step3_reserve_inventory":
                        resp["reservation_id"] = f"res_{order_id}"
                    elif step_name == "step5_finalize_receipt":
                        resp["receipt_id"] = f"rcpt_{order_id}"
                    self._write_json(resp)
                    return

                if self.path == "/v1/chat/completions":
                    messages = body.get("messages", [])
                    prompt = messages[-1]["content"] if messages else ""
                    if "step2_risk_check" in prompt:
                        tag = "step2_risk_check"
                        content_obj = {"risk_level": "low", "approved": True}
                    elif "step4_draft_notice" in prompt:
                        tag = "step4_draft_notice"
                        content_obj = {"notice": f"Order confirmed ({prompt})"}
                    else:
                        tag = "unknown_llm"
                        content_obj = {"text": prompt}

                    with outer._lock:
                        outer.llm_counts[tag] += 1

                    self._write_json(
                        {
                            "choices": [
                                {"message": {"content": json.dumps(content_obj)}}
                            ],
                            "usage": {"prompt_tokens": 25, "completion_tokens": 12},
                        }
                    )
                    return

                if self.path == "/hook/after_step3":
                    outer.step3_hook_hit.set()
                    # Block briefly so orchestrator can SIGKILL worker & kernel cleanly.
                    outer.release_hook.wait(timeout=15.0)
                    self._write_json({"ok": True})
                    return

                self._write_json({"error": "not found"}, status=404)

        return Handler


def ensure_duragentd_binary() -> Path:
    env_bin = os.environ.get("DURAGENTD_BIN")
    if env_bin and Path(env_bin).exists():
        return Path(env_bin)

    suffix = ".exe" if os.name == "nt" else ""
    out_dir = REPO_ROOT / "tmp"
    out_dir.mkdir(exist_ok=True)
    bin_path = out_dir / f"duragentd-chaos{suffix}"
    subprocess.run(
        ["go", "build", "-o", str(bin_path), "./cmd/duragentd"],
        cwd=REPO_ROOT / "kernel",
        check=True,
    )
    return bin_path


async def wait_for_health(kernel_url: str, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    async with httpx.AsyncClient(timeout=2.0) as client:
        while time.monotonic() < deadline:
            try:
                resp = await client.get(f"{kernel_url}/healthz")
                if resp.status_code == 200:
                    return
            except httpx.HTTPError:
                await asyncio.sleep(0.15)
                continue
            await asyncio.sleep(0.15)
    raise TimeoutError(f"duragentd at {kernel_url} did not become healthy within {timeout}s")


def start_kernel(bin_path: Path, port: int, database_url: str, external_url: str) -> subprocess.Popen[Any]:
    return subprocess.Popen(
        [
            str(bin_path),
            "--listen",
            f"127.0.0.1:{port}",
            "--database-url",
            database_url,
            "--llm-provider",
            "openai",
            "--llm-base-url",
            f"{external_url}/v1",
            "--llm-api-key",
            "chaos-test-key",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def start_worker(kernel_url: str, external_url: str, worker_id: str, crash_after_step3: bool) -> subprocess.Popen[Any]:
    env = os.environ.copy()
    env.update(
        {
            "DURAGENT_KERNEL_URL": kernel_url,
            "EXTERNAL_SERVER_URL": external_url,
            "DURAGENT_WORKER_ID": worker_id,
            "DURAGENT_LEASE_SECONDS": "2",
            "CRASH_AFTER_STEP3": "1" if crash_after_step3 else "0",
        }
    )
    return subprocess.Popen(
        [sys.executable, str(WORKER_SCRIPT)],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


async def run_kill9_verification() -> dict[str, Any]:
    database_url = os.environ.get(
        "DATABASE_URL",
        "postgres://duragent:duragent@localhost:55432/duragent?sslmode=disable",
    )
    bin_path = ensure_duragentd_binary()
    kernel_port = find_free_port()
    kernel_url = f"http://127.0.0.1:{kernel_port}"

    ext = ExternalCounterServer()
    ext.start()

    kernel_p1: subprocess.Popen[Any] | None = None
    worker_p1: subprocess.Popen[Any] | None = None
    kernel_p2: subprocess.Popen[Any] | None = None
    worker_p2: subprocess.Popen[Any] | None = None

    try:
        # Phase 1: Start kernel #1 and submit 5-step run
        kernel_p1 = start_kernel(bin_path, kernel_port, database_url, ext.base_url)
        await wait_for_health(kernel_url)

        async with httpx.AsyncClient(base_url=kernel_url, timeout=15.0) as client:
            sub = await client.post(
                "/duragent.v1.DuragentService/SubmitRun",
                json={
                    "agentType": "five_step_order_agent",
                    "workflowVersion": "v1",
                    "inputJson": json.dumps({"order_id": "ord_kill9_001"}),
                    "budgetUsdLimit": 1.0,
                },
            )
            sub.raise_for_status()
            run_id = sub.json()["run"]["runId"]

        # Start worker #1 (will hit Step 3 commit then notify hook)
        worker_p1 = start_worker(kernel_url, ext.base_url, "worker-before-crash", crash_after_step3=True)

        hit = await asyncio.to_thread(ext.step3_hook_hit.wait, 20.0)
        if not hit:
            w_out = worker_p1.communicate(timeout=3)[0].decode(errors="replace") if worker_p1.poll() is not None else ""
            raise RuntimeError(f"Worker #1 did not reach post-Step-3 crash point in time. output={w_out}")

        # Verify steps 1..3 executed exactly once BEFORE crash
        assert ext.tool_counts["step1_fetch_order"] == 1, dict(ext.tool_counts)
        assert ext.llm_counts["step2_risk_check"] == 1, dict(ext.llm_counts)
        assert ext.tool_counts["step3_reserve_inventory"] == 1, dict(ext.tool_counts)

        # Phase 2: HARD KILL (SIGKILL / TerminateProcess) BOTH Worker #1 AND Kernel #1!
        hard_kill(worker_p1)
        hard_kill(kernel_p1)
        assert worker_p1.poll() is not None
        assert kernel_p1.poll() is not None

        # Wait for the 2s lease to expire so the restarted worker can reclaim it cleanly
        await asyncio.sleep(2.3)

        # Phase 3: Restart Kernel #2 and fresh Worker #2
        kernel_p2 = start_kernel(bin_path, kernel_port, database_url, ext.base_url)
        await wait_for_health(kernel_url)
        worker_p2 = start_worker(kernel_url, ext.base_url, "worker-after-crash", crash_after_step3=False)

        # Wait for run completion
        final_run: dict[str, Any] = {}
        final_events: list[dict[str, Any]] = []
        deadline = time.monotonic() + 20.0
        async with httpx.AsyncClient(base_url=kernel_url, timeout=15.0) as client:
            while time.monotonic() < deadline:
                res = await client.post(
                    "/duragent.v1.DuragentService/GetRun",
                    json={"runId": run_id, "includeEvents": True},
                )
                res.raise_for_status()
                body = res.json()
                final_run = body["run"]
                final_events = body.get("events", [])
                if final_run["status"] in ("RUN_STATUS_COMPLETED", "RUN_STATUS_FAILED"):
                    break
                await asyncio.sleep(0.2)

        assert final_run.get("status") == "RUN_STATUS_COMPLETED", f"Unexpected final run: {final_run}"

        # Phase 4: Strict Zero-Duplicate Assertions across all 5 steps!
        expected_tools = {
            "step1_fetch_order": 1,
            "step3_reserve_inventory": 1,
            "step5_finalize_receipt": 1,
        }
        expected_llms = {
            "step2_risk_check": 1,
            "step4_draft_notice": 1,
        }
        assert dict(ext.tool_counts) == expected_tools, f"Duplicate tool execution detected! got={dict(ext.tool_counts)}"
        assert dict(ext.llm_counts) == expected_llms, f"Duplicate LLM execution detected! got={dict(ext.llm_counts)}"
        assert len(final_events) == 6, f"Expected 5 step events + RUN_COMPLETED, got {len(final_events)}"

        output = json.loads(final_run["outputJson"])
        assert output["order_id"] == "ord_kill9_001"
        assert output["risk_level"] == "low"
        assert output["reservation_id"] == "res_ord_kill9_001"
        assert output["receipt_id"] == "rcpt_ord_kill9_001"

        return {
            "run_id": run_id,
            "status": final_run["status"],
            "tool_counts": dict(ext.tool_counts),
            "llm_counts": dict(ext.llm_counts),
            "event_count": len(final_events),
            "output": output,
        }
    finally:
        for proc in (worker_p1, kernel_p1, worker_p2, kernel_p2):
            if proc is not None and proc.poll() is None:
                hard_kill(proc)
        ext.stop()


def main() -> None:
    report = asyncio.run(run_kill9_verification())
    print("=== MILESTONE 1 KILL -9 CRASH RECOVERY VERIFICATION PASSED ===")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
