"""Runtime registry, task poller, lease-aborting heartbeats, and deterministic worker execution."""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx

from duragent.client import KernelClient
from duragent.context import AgentContext
from duragent.exceptions import (
    BudgetExceededError,
    DuragentError,
    LeaseLostError,
    RunCanceledError,
    SuspendSignal,
    TransientKernelError,
)

logger = logging.getLogger("duragent")
AgentFunc = Callable[..., Awaitable[Any]]
ToolFunc = Callable[..., Any]


@dataclass(frozen=True)
class RegisteredAgent:
    name: str
    version: str
    handler: AgentFunc


class Runtime:
    """Entry point for registering, submitting, and executing durable Python agents."""

    def __init__(
        self,
        kernel_url: str = "http://localhost:8080",
        *,
        client: KernelClient | Any | None = None,
        api_token: str | None = None,
    ) -> None:
        self.kernel_url = kernel_url.rstrip("/")
        self.client = (
            client
            if client is not None
            else KernelClient(base_url=self.kernel_url, api_token=api_token)
        )
        self._agents: dict[tuple[str, str], RegisteredAgent] = {}
        self._tools: dict[str, ToolFunc] = {}

    def agent(self, *, name: str, version: str = "v1") -> Callable[[AgentFunc], AgentFunc]:
        """Decorator that registers an async function as a durable agent."""

        def decorator(fn: AgentFunc) -> AgentFunc:
            self._agents[(name, version)] = RegisteredAgent(name=name, version=version, handler=fn)
            return fn

        return decorator

    def tool(self, name: str | None = None) -> Callable[[ToolFunc], ToolFunc]:
        """Decorator that registers a tool callable by ctx.tool(name, args)."""

        def decorator(fn: ToolFunc) -> ToolFunc:
            tool_name = name or fn.__name__
            self._tools[tool_name] = fn
            return fn

        return decorator

    def register_tool(self, name: str, fn: ToolFunc) -> None:
        """Register a tool handler imperatively."""
        self._tools[name] = fn

    def get_agent(self, name: str, version: str = "v1") -> RegisteredAgent | None:
        return self._agents.get((name, version))

    @property
    def registered_agents(self) -> list[RegisteredAgent]:
        return list(self._agents.values())

    @property
    def registered_agent_types(self) -> list[str]:
        return sorted({a.name for a in self._agents.values()})

    @property
    def registered_agent_versions(self) -> list[str]:
        return sorted({f"{a.name}@{a.version}" for a in self._agents.values()})

    async def submit(
        self,
        agent_type: str,
        input_data: dict[str, Any] | None = None,
        *,
        workflow_version: str = "v1",
        priority: int = 100,
        max_steps: int = 100,
        budget_usd_limit: float = 1.0,
    ) -> dict[str, Any]:
        """Submit a new durable agent run to the kernel."""
        resp = await self.client.submit_run(
            agent_type=agent_type,
            input_data=input_data,
            workflow_version=workflow_version,
            priority=priority,
            max_steps=max_steps,
            budget_usd_limit=budget_usd_limit,
        )
        return resp["run"]

    async def get_run(self, run_id: str, *, include_events: bool = True) -> dict[str, Any]:
        return await self.client.get_run(run_id, include_events=include_events)

    async def send_signal(
        self,
        run_id: str,
        signal_name: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Deliver a signal to a target run's durable mailbox."""
        return await self.client.send_signal(
            target_run_id=run_id,
            signal_name=signal_name,
            payload=payload,
        )

    async def fork_run(
        self,
        source_run_id: str,
        *,
        from_seq: int,
        override_model: str = "",
        override_prompt: str = "",
        override_input: dict[str, Any] | None = None,
        override_event_payloads: dict[int, Any] | None = None,
    ) -> dict[str, Any]:
        """Create a Copy-on-Write time-travel fork from source_run_id at from_seq."""
        resp = await self.client.fork_run(
            source_run_id=source_run_id,
            from_seq=from_seq,
            override_model=override_model,
            override_prompt=override_prompt,
            override_input=override_input,
            override_event_payloads=override_event_payloads,
        )
        return resp["run"]

    async def cancel_run(
        self,
        run_id: str,
        *,
        cascade: bool = True,
        reason: str = "",
    ) -> int:
        """Cancel a run (and optionally its entire child subtree)."""
        resp = await self.client.cancel_run(run_id=run_id, cascade=cascade, reason=reason)
        return int(resp.get("canceledCount", 0))

    async def run_once(
        self,
        *,
        worker_id: str | None = None,
        lease_seconds: int = 30,
    ) -> bool:
        """Poll a single version-pinned task from the kernel and execute it with deterministic replay."""
        # Guard: an empty worker must NEVER poll and fail unrelated tasks in the global queue!
        if not self._agents:
            return False

        wid = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        poll_kwargs: dict[str, Any] = {
            "worker_id": wid,
            "agent_types": self.registered_agent_types,
            "lease_seconds": lease_seconds,
        }
        sig = inspect.signature(self.client.poll_task)
        if "agent_versions" in sig.parameters:
            poll_kwargs["agent_versions"] = self.registered_agent_versions
        poll = await self.client.poll_task(**poll_kwargs)
        if not poll.get("hasTask"):
            return False

        run = poll["run"]
        events = poll.get("events", [])
        await self._execute_claimed_task(
            run=run, events=events, worker_id=wid, lease_seconds=lease_seconds
        )
        return True

    async def serve(
        self,
        *,
        worker_id: str | None = None,
        poll_interval: float = 0.2,
        lease_seconds: int = 30,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Continuously poll and execute tasks until stop_event is set or cancelled."""
        wid = worker_id or f"worker-{uuid.uuid4().hex[:8]}"
        stop = stop_event or asyncio.Event()
        while not stop.is_set():
            try:
                handled = await self.run_once(worker_id=wid, lease_seconds=lease_seconds)
                if not handled:
                    try:
                        await asyncio.wait_for(stop.wait(), timeout=poll_interval)
                    except TimeoutError:
                        pass
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                logger.warning("worker %s poll/exec error (will retry): %s", wid, exc)
                try:
                    await asyncio.wait_for(stop.wait(), timeout=poll_interval)
                except TimeoutError:
                    pass

    async def _execute_claimed_task(
        self,
        *,
        run: dict[str, Any],
        events: list[dict[str, Any]],
        worker_id: str,
        lease_seconds: int,
    ) -> None:
        run_id = run["runId"]
        agent_type = run["agentType"]
        version = run.get("workflowVersion", "v1")

        registered = self.get_agent(agent_type, version)
        if registered is None:
            # Never permanently FAIL a run due to worker registration/version mismatch;
            # abandon the lease so a compatible worker safely reclaims it!
            logger.warning(
                "worker %s has no handler for %s@%s (run=%s); abandoning lease for compatible worker",
                worker_id,
                agent_type,
                version,
                run_id,
            )
            return

        input_raw = run.get("inputJson", "{}")
        input_data = json.loads(input_raw) if isinstance(input_raw, str) and input_raw else {}

        ctx = AgentContext(
            run_id=run_id,
            agent_type=agent_type,
            workflow_version=version,
            worker_id=worker_id,
            client=self.client,
            tools=self._tools,
            history=events,
        )

        lease_lost = asyncio.Event()
        hb_stop = asyncio.Event()
        agent_task = asyncio.create_task(self._invoke_handler(registered.handler, ctx, input_data))
        hb_task = asyncio.create_task(
            self._heartbeat_loop(
                run_id=run_id,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                stop=hb_stop,
                agent_task=agent_task,
                lease_lost=lease_lost,
            )
        )
        try:
            output = await agent_task
            if not lease_lost.is_set():
                await self.client.complete_run(run_id=run_id, worker_id=worker_id, output=output)
        except asyncio.CancelledError:
            if lease_lost.is_set():
                logger.warning("worker %s aborted run %s after losing lease", worker_id, run_id)
                return
            raise
        except SuspendSignal:
            # Kernel already transitioned the run to SUSPENDED; release coroutine cleanly.
            return
        except (BudgetExceededError, RunCanceledError):
            # Kernel circuit breaker or CancelRun already transitioned the run tree to CANCELED.
            return
        except (TransientKernelError, LeaseLostError, httpx.HTTPError) as exc:
            # Transient infrastructure or lease error: do NOT permanently FAIL the run;
            # let the kernel lease reclaimer safely schedule a retry on a healthy worker!
            logger.warning(
                "transient/lease error on run %s (worker=%s), deferring to lease reclaimer: %s",
                run_id,
                worker_id,
                exc,
            )
            return
        except Exception as exc:  # noqa: BLE001
            with contextlib.suppress(DuragentError):
                await self.client.fail_run(
                    run_id=run_id,
                    worker_id=worker_id,
                    error_message=f"{type(exc).__name__}: {exc}",
                )
        finally:
            hb_stop.set()
            hb_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await hb_task

    async def _heartbeat_loop(
        self,
        *,
        run_id: str,
        worker_id: str,
        lease_seconds: int,
        stop: asyncio.Event,
        agent_task: asyncio.Task[Any],
        lease_lost: asyncio.Event,
    ) -> None:
        interval = max(0.25, lease_seconds / 3.0)
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
                return
            except TimeoutError:
                try:
                    resp = await self.client.heartbeat_task(
                        run_id=run_id,
                        worker_id=worker_id,
                        lease_seconds=lease_seconds,
                    )
                    if not resp.get("leaseValid", False):
                        lease_lost.set()
                        if not agent_task.done():
                            agent_task.cancel()
                        return
                except Exception as exc:  # noqa: BLE001
                    logger.debug("heartbeat transient error for run %s: %s", run_id, exc)

    @staticmethod
    async def _invoke_handler(handler: AgentFunc, ctx: AgentContext, input_data: Any) -> Any:
        sig = inspect.signature(handler)
        params = list(sig.parameters.values())
        if len(params) <= 1:
            return await handler(ctx)
        if isinstance(input_data, dict):
            # Only unpack **input_data when it cleanly satisfies the handler's signature!
            # Prevents `async def agent(ctx, payload: dict)` with `{}` from crashing with TypeError.
            try:
                sig.bind(ctx, **input_data)
            except TypeError:
                pass
            else:
                return await handler(ctx, **input_data)
        return await handler(ctx, input_data)

    async def aclose(self) -> None:
        if hasattr(self.client, "aclose"):
            await self.client.aclose()
