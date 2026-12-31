"""Stateless Python Worker subprocess for the Milestone 5 high-concurrency chaos benchmark."""

from __future__ import annotations

import asyncio
import os
import sys
from typing import Any

import httpx

from duragent import AgentContext, Runtime


async def run_worker_pool() -> None:
    kernel_url = os.environ["DURAGENT_KERNEL_URL"]
    ledger_url = os.environ["CHAOS_LEDGER_URL"]
    agent_type = os.environ["CHAOS_AGENT_TYPE"]
    hib_agent_type = os.environ["CHAOS_HIB_AGENT_TYPE"]
    worker_prefix = os.environ.get("CHAOS_WORKER_PREFIX", f"cw-{os.getpid()}")
    concurrency = int(os.environ.get("CHAOS_WORKER_CONCURRENCY", "4"))
    lease_seconds = int(os.environ.get("CHAOS_LEASE_SECONDS", "2"))

    http_client = httpx.AsyncClient(base_url=ledger_url, timeout=15.0)
    rt = Runtime(kernel_url=kernel_url)

    @rt.tool("fetch_order")
    async def fetch_order(args: dict[str, Any]) -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"order_id": args["order_id"], "amount": 4900}

    @rt.tool("charge_ledger")
    async def charge_ledger(args: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        resp = await http_client.post(
            "/v1/charge",
            json=args,
            headers={"Idempotency-Key": idempotency_key},
        )
        resp.raise_for_status()
        return resp.json()

    @rt.agent(name=agent_type, version="v1")
    async def chaos_order_agent(ctx: AgentContext, order_id: str) -> dict[str, Any]:
        order = await ctx.tool("fetch_order", {"order_id": order_id}, purity="READ_ONLY")
        decision = await ctx.llm(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": f"approve order {order['order_id']}"}],
        )
        receipt = await ctx.tool(
            "charge_ledger",
            {"order_id": order["order_id"], "amount": order["amount"]},
            purity="SIDE_EFFECT",
        )
        return {
            "order_id": order["order_id"],
            "decision": decision.get("text", "ok"),
            "charge_id": receipt["charge_id"],
        }

    @rt.agent(name=hib_agent_type, version="v1")
    async def chaos_hibernating_agent(ctx: AgentContext, slot: int) -> dict[str, Any]:
        sig = await ctx.wait_signal("webhook_wake", timeout="72h")
        return {"slot": slot, "woken_by": sig.get("source", "webhook")}

    async def worker_loop(idx: int) -> None:
        wid = f"{worker_prefix}-{idx}"
        while True:
            try:
                handled = await rt.run_once(worker_id=wid, lease_seconds=lease_seconds)
                if not handled:
                    await asyncio.sleep(0.05)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001
                await asyncio.sleep(0.05)

    try:
        tasks = [asyncio.create_task(worker_loop(i)) for i in range(concurrency)]
        await asyncio.gather(*tasks)
    finally:
        await rt.aclose()
        await http_client.aclose()


if __name__ == "__main__":
    try:
        asyncio.run(run_worker_pool())
    except KeyboardInterrupt:
        sys.exit(0)
