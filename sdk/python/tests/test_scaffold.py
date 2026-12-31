"""Scaffold verification tests for the Duragent Python SDK."""

from duragent import (
    AgentContext,
    BudgetExceededError,
    DuragentError,
    KernelClient,
    NonDeterminismError,
    Runtime,
    SuspendSignal,
    __version__,
)


def test_sdk_imports_and_version() -> None:
    assert __version__ == "0.5.0"
    assert issubclass(NonDeterminismError, DuragentError)
    assert issubclass(BudgetExceededError, DuragentError)
    sig = SuspendSignal("waiting", waiting_signal="human_approval", timeout_ms=5000)
    assert sig.waiting_signal == "human_approval"
    assert sig.timeout_ms == 5000


def test_runtime_agent_registration() -> None:
    rt = Runtime(kernel_url="http://localhost:8080")

    @rt.agent(name="refund_agent", version="v1")
    async def refund_agent(ctx: AgentContext, order_id: str) -> dict[str, str]:
        return {"run_id": ctx.run_id, "order_id": order_id}

    registered = rt.get_agent("refund_agent", "v1")
    assert registered is not None
    assert registered.name == "refund_agent"
    assert registered.version == "v1"
    assert registered.handler is refund_agent
    assert isinstance(rt.client, KernelClient)
