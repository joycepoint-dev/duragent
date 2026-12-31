"""Complete end-to-end refund_agent example matching DESIGN.md Section 2.1.

Demonstrates:
  1. READ_ONLY tool (`get_order`) cached in WAL
  2. Structured LLM decision (`RefundDecision` Pydantic model)
  3. Zero-cost hibernation (`ctx.wait_signal("human_approval", timeout="72h")`)
  4. SIDE_EFFECT tool (`stripe_refund`) protected by 2PC tool_outbox + Idempotency-Key
"""

from __future__ import annotations

import asyncio
import os
from typing import Any

import httpx
from pydantic import BaseModel

from duragent import AgentContext, Runtime


class RefundDecision(BaseModel):
    need_human_review: bool
    reason: str


def build_refund_runtime(
    kernel_url: str,
    payment_api_url: str | None = None,
    *,
    approval_timeout: str = "72h",
    agent_name: str = "refund_agent",
) -> Runtime:
    """Create a Runtime with refund_agent and its tools registered."""
    runtime = Runtime(kernel_url=kernel_url)

    @runtime.tool("get_order")
    async def get_order(args: dict[str, Any]) -> dict[str, Any]:
        order_id = args["order_id"]
        return {
            "order_id": order_id,
            "amount": args.get("amount", 19900),
            "currency": "USD",
            "customer_tier": "vip",
            "risk_flag": True,
        }

    @runtime.tool("stripe_refund")
    async def stripe_refund(args: dict[str, Any], idempotency_key: str) -> dict[str, Any]:
        if payment_api_url:
            async with httpx.AsyncClient(timeout=15.0) as client:
                resp = await client.post(
                    f"{payment_api_url}/v1/refunds",
                    json=args,
                    headers={"Idempotency-Key": idempotency_key},
                )
                resp.raise_for_status()
                return resp.json()
        return {
            "refund_id": f"re_{idempotency_key[:12]}",
            "order_id": args["order_id"],
            "amount": args["amount"],
            "idempotency_key": idempotency_key,
            "status": "succeeded",
        }

    @runtime.agent(name=agent_name, version="v1")
    async def refund_agent(ctx: AgentContext, order_id: str) -> dict[str, Any]:
        # 1. READ_ONLY tool: result committed to WAL, zero replay re-execution.
        order = await ctx.tool("get_order", {"order_id": order_id}, purity="READ_ONLY")

        # 2. LLM decision: structured output validated by Pydantic and logged in WAL.
        decision = await ctx.llm(
            model="gpt-4o-mini",
            messages=[{"role": "user", "content": f"Assess refund risk for review: {order}"}],
            response_schema=RefundDecision,
        )

        # 3. Zero-cost hibernation waiting for human approval signal.
        if decision.need_human_review:
            approval = await ctx.wait_signal("human_approval", timeout=approval_timeout)
            if not approval.get("approved"):
                return {
                    "status": "rejected",
                    "order_id": order_id,
                    "reason": approval.get("comment", "rejected by reviewer"),
                }

        # 4. SIDE_EFFECT tool: 2PC tool_outbox + deterministic Idempotency-Key.
        receipt = await ctx.tool(
            "stripe_refund",
            {"order_id": order_id, "amount": order["amount"]},
            purity="SIDE_EFFECT",
        )
        return {"status": "refunded", "order_id": order_id, "receipt": receipt}

    return runtime


async def demo() -> None:
    kernel_url = os.environ.get("DURAGENT_KERNEL_URL", "http://localhost:8080")
    rt = build_refund_runtime(kernel_url)
    try:
        run = await rt.submit("refund_agent", {"order_id": "ord_demo_123"}, budget_usd_limit=0.5)
        run_id = run["runId"]
        print(f"Submitted refund_agent run_id={run_id}")

        # Pass 1: executes steps 1..2 and suspends at wait_signal("human_approval")
        await rt.run_once(worker_id="demo-worker-1")
        state = await rt.get_run(run_id)
        print(f"After pass 1: status={state['run']['status']} waiting={state['run'].get('waitingSignal')}")

        # Human approves via SendSignal
        await rt.send_signal(run_id, "human_approval", {"approved": True, "comment": "Approved by finance"})
        print("Sent human_approval signal")

        # Pass 2: wakes, replays steps 1..3 from WAL, executes stripe_refund, completes
        await rt.run_once(worker_id="demo-worker-2")
        final_state = await rt.get_run(run_id)
        print(f"Final state: status={final_state['run']['status']} output={final_state['run'].get('outputJson')}")
    finally:
        await rt.aclose()


if __name__ == "__main__":
    asyncio.run(demo())
