"""Five-step durable agent worker used by the Milestone 1 kill -9 recovery test.

Steps:
  1. ctx.tool("step1_fetch_order")      -> external HTTP counter endpoint
  2. ctx.llm(model="gpt-4o-mini")       -> external OpenAI-compatible LLM endpoint via kernel
  3. ctx.tool("step3_reserve_inventory")-> external HTTP counter endpoint
  [optional crash hook right after Step 3 commits to PostgreSQL WAL]
  4. ctx.llm(model="gpt-4o-mini")       -> external OpenAI-compatible LLM endpoint via kernel
  5. ctx.tool("step5_finalize_receipt") -> external HTTP counter endpoint
"""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

import httpx
from pydantic import BaseModel

from duragent import AgentContext, Runtime


class Step2RiskOutput(BaseModel):
    risk_level: str
    approved: bool


class Step4NoticeOutput(BaseModel):
    notice: str


def build_runtime(kernel_url: str, external_url: str, crash_after_step3: bool) -> Runtime:
    rt = Runtime(kernel_url=kernel_url)

    async def call_external_tool(step_name: str, args: dict[str, Any]) -> dict[str, Any]:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.post(f"{external_url}/tools/{step_name}", json=args)
            resp.raise_for_status()
            return resp.json()

    @rt.tool("step1_fetch_order")
    async def step1_fetch_order(args: dict[str, Any]) -> dict[str, Any]:
        return await call_external_tool("step1_fetch_order", args)

    @rt.tool("step3_reserve_inventory")
    async def step3_reserve_inventory(args: dict[str, Any]) -> dict[str, Any]:
        return await call_external_tool("step3_reserve_inventory", args)

    @rt.tool("step5_finalize_receipt")
    async def step5_finalize_receipt(args: dict[str, Any]) -> dict[str, Any]:
        return await call_external_tool("step5_finalize_receipt", args)

    @rt.agent(name="five_step_order_agent", version="v1")
    async def five_step_order_agent(ctx: AgentContext, order_id: str) -> dict[str, Any]:
        # Step 1: Tool
        order = await ctx.tool("step1_fetch_order", {"order_id": order_id}, purity="READ_ONLY")

        # Step 2: LLM
        risk = await ctx.llm(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": f"step2_risk_check order={order['order_id']}"}],
            response_schema=Step2RiskOutput,
        )

        # Step 3: Tool
        reservation = await ctx.tool(
            "step3_reserve_inventory",
            {"order_id": order["order_id"], "risk": risk.risk_level},
            purity="IDEMPOTENT",
        )

        # Crash injection point: Step 3 is already committed in PostgreSQL WAL!
        if crash_after_step3:
            async with httpx.AsyncClient(timeout=30.0) as client:
                # Notify orchestrator to SIGKILL both this worker AND duragentd.
                await client.post(
                    f"{external_url}/hook/after_step3",
                    json={"run_id": ctx.run_id, "worker_pid": os.getpid()},
                )
            # Should never reach here if SIGKILL fires cleanly.
            await asyncio.sleep(30)

        # Step 4: LLM
        notice = await ctx.llm(
            model="gpt-4o-mini",
            messages=[
                {
                    "role": "user",
                    "content": f"step4_draft_notice reservation={reservation['reservation_id']}",
                }
            ],
            response_schema=Step4NoticeOutput,
        )

        # Step 5: Tool
        receipt = await ctx.tool(
            "step5_finalize_receipt",
            {"order_id": order["order_id"], "notice": notice.notice},
            purity="SIDE_EFFECT",
        )

        return {
            "order_id": order["order_id"],
            "risk_level": risk.risk_level,
            "reservation_id": reservation["reservation_id"],
            "notice": notice.notice,
            "receipt_id": receipt["receipt_id"],
        }

    return rt


async def main() -> None:
    kernel_url = os.environ["DURAGENT_KERNEL_URL"]
    external_url = os.environ["EXTERNAL_SERVER_URL"]
    worker_id = os.environ.get("DURAGENT_WORKER_ID", "worker-1")
    lease_seconds = int(os.environ.get("DURAGENT_LEASE_SECONDS", "2"))
    crash_after_step3 = os.environ.get("CRASH_AFTER_STEP3", "0") == "1"

    rt = build_runtime(kernel_url, external_url, crash_after_step3)
    try:
        while True:
            handled = await rt.run_once(worker_id=worker_id, lease_seconds=lease_seconds)
            if handled:
                break
            await asyncio.sleep(0.1)
    finally:
        await rt.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
