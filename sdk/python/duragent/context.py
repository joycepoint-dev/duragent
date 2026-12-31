"""AgentContext & Deterministic Replay Engine (sleep, signals, 2PC outbox, parallel tools, multi-agent)."""

from __future__ import annotations

import asyncio
import hashlib
import inspect
import json
import logging
import re
import time
from collections.abc import Callable
from datetime import timedelta
from typing import Any, TypeVar, overload

from pydantic import BaseModel

from duragent.exceptions import (
    ChildCanceledError,
    ChildRunError,
    DuragentError,
    NonDeterminismError,
    SignalTimeoutError,
    SuspendSignal,
)

logger = logging.getLogger("duragent")
TModel = TypeVar("TModel", bound=BaseModel)

TERMINAL_EVENTS = frozenset(
    {
        "EVENT_TYPE_RUN_COMPLETED",
        "EVENT_TYPE_RUN_FAILED",
        "EVENT_TYPE_RUN_CANCELED",
    }
)

_DURATION_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(ms|s|m|h|d)\s*$", re.IGNORECASE)


def parse_duration_ms(duration: str | float | timedelta) -> int:
    """Parse positive human-friendly duration ('500ms', '2s', '72h', timedelta, or seconds) to ms."""
    if isinstance(duration, timedelta):
        ms = int(duration.total_seconds() * 1000)
        if ms <= 0:
            raise ValueError(f"Duration must be positive, got {duration!r}")
        return ms
    if isinstance(duration, (int, float)) and not isinstance(duration, bool):
        if duration <= 0:
            raise ValueError(f"Duration must be positive, got {duration!r}")
        return max(1, int(duration * 1000))
    if isinstance(duration, str):
        m = _DURATION_RE.match(duration)
        if not m:
            raise ValueError(f"Invalid duration string: {duration!r}")
        value = float(m.group(1))
        if value <= 0:
            raise ValueError(f"Duration must be positive, got {duration!r}")
        unit = m.group(2).lower()
        multipliers = {
            "ms": 1.0,
            "s": 1000.0,
            "m": 60_000.0,
            "h": 3_600_000.0,
            "d": 86_400_000.0,
        }
        return max(1, int(value * multipliers[unit]))
    raise TypeError(f"Unsupported duration type: {type(duration).__name__}")


def make_idempotency_key(run_id: str, seq: int, kind: str, step_name: str) -> str:
    """Compute a deterministic idempotency key for a step."""
    raw = f"{run_id}:{seq}:{kind}:{step_name}".encode()
    return hashlib.sha256(raw).hexdigest()


def compute_prefix_hash(messages: list[dict[str, Any]]) -> str:
    """Hash the leading system/prefix messages for KV-cache affinity routing."""
    if not messages:
        return ""
    prefix_parts: list[str] = []
    for msg in messages:
        role = str(msg.get("role", ""))
        content = str(msg.get("content", ""))
        prefix_parts.append(f"{role}:{content[:256]}")
        if role != "system":
            break
    return hashlib.sha256("\n".join(prefix_parts).encode()).hexdigest()[:16]


class AgentContext:
    """Execution context with WAL-backed deterministic replay cursor."""

    def __init__(
        self,
        *,
        run_id: str,
        agent_type: str,
        workflow_version: str = "v1",
        worker_id: str = "local-worker",
        client: Any | None = None,
        tools: dict[str, Callable[..., Any]] | None = None,
        history: list[dict[str, Any]] | None = None,
    ) -> None:
        self.run_id = run_id
        self.agent_type = agent_type
        self.workflow_version = workflow_version
        self.worker_id = worker_id
        self._client = client
        self._tools: dict[str, Callable[..., Any]] = dict(tools or {})
        self.history: list[dict[str, Any]] = list(history or [])
        self.replay_cursor: int = 0
        self._replayed_steps: int = 0
        self.current_idempotency_key: str | None = None

        self._history_by_seq: dict[int, dict[str, Any]] = {}
        for ev in self.history:
            if ev.get("eventType") in TERMINAL_EVENTS:
                continue
            seq = int(ev.get("seq", 0))
            if seq > 0:
                self._history_by_seq[seq] = ev
        self._max_history_seq: int = max(self._history_by_seq.keys(), default=0)

    @property
    def replayed_steps(self) -> int:
        """Number of steps satisfied from WAL history without re-executing."""
        return self._replayed_steps

    def _next_seq(self) -> int:
        self.replay_cursor += 1
        return self.replay_cursor

    def _parse_event_payload(self, ev: dict[str, Any]) -> dict[str, Any]:
        raw = ev.get("payloadJson", "{}")
        if isinstance(raw, dict):
            return raw
        if not raw:
            return {}
        return json.loads(raw)

    @staticmethod
    async def _invoke_tool_callable(
        fn: Callable[..., Any],
        args: dict[str, Any],
        idempotency_key: str,
        *,
        offload_sync: bool = False,
    ) -> Any:
        sig = inspect.signature(fn)
        params = list(sig.parameters.values())
        accepts_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params)
        has_idem_param = any(p.name == "idempotency_key" for p in params)

        def _call() -> Any:
            if has_idem_param or accepts_kw:
                return fn(args, idempotency_key=idempotency_key)
            if len(params) >= 2:
                return fn(args, idempotency_key)
            return fn(args)

        if inspect.iscoroutinefunction(fn):
            return await _call()
        if offload_sync:
            res = await asyncio.to_thread(_call)
            if inspect.isawaitable(res):
                return await res
            return res
        res = _call()
        if inspect.isawaitable(res):
            return await res
        return res

    async def tool(
        self,
        name: str,
        args: dict[str, Any] | None = None,
        *,
        purity: str = "READ_ONLY",
        max_retries: int = 3,
        retry_base_delay: float = 0.1,
        compensate: Callable[..., Any] | None = None,
    ) -> Any:
        """Execute a registered tool or replay its committed output from WAL.

        For SIDE_EFFECT / IDEMPOTENT tools, executes the 2PC tool_outbox protocol
        (INTENT -> EXECUTING -> COMMITTED) with deterministic idempotency_key,
        exponential backoff retries, and resilient compensation on terminal failure.
        """
        seq = self._next_seq()
        tool_args = args or {}

        existing = self._history_by_seq.get(seq)
        if existing is not None:
            ev_type = existing.get("eventType", "")
            ev_step = existing.get("stepName", "")
            if ev_type != "EVENT_TYPE_TOOL_COMPLETED" or ev_step != name:
                raise NonDeterminismError(
                    f"Replay mismatch at seq={seq}: history has ({ev_type}, {ev_step!r}), "
                    f"but code invoked tool {name!r}"
                )
            self._replayed_steps += 1
            payload = self._parse_event_payload(existing)
            return payload.get("output")

        fn = self._tools.get(name)
        if fn is None:
            raise DuragentError(f"Tool {name!r} is not registered on this Runtime")

        idem_key = make_idempotency_key(self.run_id, seq, "tool", name)
        use_outbox = (
            purity.upper() in ("SIDE_EFFECT", "IDEMPOTENT")
            and self._client is not None
            and hasattr(self._client, "begin_tool_execution")
        )

        if use_outbox:
            begin = await self._client.begin_tool_execution(
                run_id=self.run_id,
                worker_id=self.worker_id,
                seq=seq,
                tool_name=name,
                purity=purity,
                request_data=tool_args,
                idempotency_key=idem_key,
            )
            idem_key = begin.get("idempotencyKey", idem_key)
            if begin.get("alreadyCommitted"):
                raw_resp = begin.get("responseJson", "null")
                return json.loads(raw_resp) if isinstance(raw_resp, str) and raw_resp else raw_resp

        self.current_idempotency_key = idem_key
        start = time.perf_counter()
        last_exc: Exception | None = None
        result: Any = None
        attempts = max(1, max_retries if use_outbox else 1)

        try:
            for attempt in range(attempts):
                try:
                    result = await self._invoke_tool_callable(fn, tool_args, idem_key)
                    last_exc = None
                    break
                except Exception as exc:  # noqa: BLE001
                    last_exc = exc
                    if attempt + 1 < attempts:
                        await asyncio.sleep(retry_base_delay * (2**attempt))

            latency_ms = max(1, int((time.perf_counter() - start) * 1000))

            if last_exc is not None:
                compensated = False
                err_msg = f"{type(last_exc).__name__}: {last_exc}"
                if compensate is not None:
                    try:
                        await self._invoke_tool_callable(compensate, tool_args, idem_key)
                        compensated = True
                    except Exception as comp_exc:  # noqa: BLE001
                        logger.warning(
                            "tool compensation failed for %s (run=%s seq=%d): %s",
                            name,
                            self.run_id,
                            seq,
                            comp_exc,
                        )
                        err_msg = f"{err_msg}; compensation failed: {type(comp_exc).__name__}: {comp_exc}"
                if use_outbox:
                    await self._client.commit_tool_execution(
                        run_id=self.run_id,
                        worker_id=self.worker_id,
                        seq=seq,
                        tool_name=name,
                        idempotency_key=idem_key,
                        success=False,
                        error_message=err_msg,
                        compensated=compensated,
                        latency_ms=latency_ms,
                    )
                raise last_exc

            if use_outbox:
                commit_resp = await self._client.commit_tool_execution(
                    run_id=self.run_id,
                    worker_id=self.worker_id,
                    seq=seq,
                    tool_name=name,
                    idempotency_key=idem_key,
                    success=True,
                    response_data=result,
                    latency_ms=latency_ms,
                )
                if commit_resp.get("deduplicated") and commit_resp.get("event"):
                    dedup_payload = self._parse_event_payload(commit_resp["event"])
                    return dedup_payload.get("output")
                return result

            event_payload = {
                "tool": name,
                "purity": purity,
                "input": tool_args,
                "output": result,
            }
            if self._client is not None:
                resp = await self._client.append_event(
                    run_id=self.run_id,
                    worker_id=self.worker_id,
                    seq=seq,
                    event_type="EVENT_TYPE_TOOL_COMPLETED",
                    step_name=name,
                    idempotency_key=idem_key,
                    payload=event_payload,
                    latency_ms=latency_ms,
                )
                if resp.get("deduplicated") and resp.get("event"):
                    dedup_payload = self._parse_event_payload(resp["event"])
                    return dedup_payload.get("output")
            return result
        finally:
            self.current_idempotency_key = None

    async def tools_parallel(
        self,
        calls: list[tuple[str, dict[str, Any]] | dict[str, Any]],
    ) -> list[Any]:
        """Execute a batch of READ_ONLY tools concurrently with deterministic WAL replay.

        Synchronous tools are offloaded to worker threads via asyncio.to_thread so they
        run concurrently without blocking the event loop or lease heartbeats.
        """
        normalized: list[tuple[int, str, dict[str, Any]]] = []
        for item in calls:
            if isinstance(item, dict):
                name = str(item["name"])
                args = dict(item.get("args") or {})
                purity = str(item.get("purity", "READ_ONLY")).upper()
                if purity != "READ_ONLY":
                    raise DuragentError(
                        f"tools_parallel only permits READ_ONLY tools (got {name!r} with purity={purity})"
                    )
            else:
                name, args = item[0], dict(item[1] or {})
            seq = self._next_seq()
            normalized.append((seq, name, args))

        async def _run_one(
            seq: int, name: str, args: dict[str, Any]
        ) -> tuple[int, str, dict[str, Any], Any, int, bool]:
            existing = self._history_by_seq.get(seq)
            if existing is not None:
                ev_type = existing.get("eventType", "")
                ev_step = existing.get("stepName", "")
                if ev_type != "EVENT_TYPE_TOOL_COMPLETED" or ev_step != name:
                    raise NonDeterminismError(
                        f"Replay mismatch at seq={seq}: history has ({ev_type}, {ev_step!r}), "
                        f"but parallel batch invoked tool {name!r}"
                    )
                self._replayed_steps += 1
                payload = self._parse_event_payload(existing)
                return (seq, name, args, payload.get("output"), 0, True)

            fn = self._tools.get(name)
            if fn is None:
                raise DuragentError(f"Tool {name!r} is not registered on this Runtime")
            idem_key = make_idempotency_key(self.run_id, seq, "tool", name)
            start = time.perf_counter()
            res = await self._invoke_tool_callable(fn, args, idem_key, offload_sync=True)
            latency_ms = max(1, int((time.perf_counter() - start) * 1000))
            return (seq, name, args, res, latency_ms, False)

        batch_results = await asyncio.gather(
            *[_run_one(seq, name, args) for seq, name, args in normalized]
        )

        outputs: list[Any] = []
        for seq, name, args, res, latency_ms, was_replayed in batch_results:
            if not was_replayed and self._client is not None:
                idem_key = make_idempotency_key(self.run_id, seq, "tool", name)
                resp = await self._client.append_event(
                    run_id=self.run_id,
                    worker_id=self.worker_id,
                    seq=seq,
                    event_type="EVENT_TYPE_TOOL_COMPLETED",
                    step_name=name,
                    idempotency_key=idem_key,
                    payload={"tool": name, "purity": "READ_ONLY", "input": args, "output": res},
                    latency_ms=latency_ms,
                )
                if resp.get("deduplicated") and resp.get("event"):
                    res = self._parse_event_payload(resp["event"]).get("output")
            outputs.append(res)
        return outputs

    async def sleep(self, duration: str | float | timedelta) -> None:
        """Suspend the agent with zero worker memory until duration elapses."""
        seq = self._next_seq()
        existing = self._history_by_seq.get(seq)
        if existing is not None:
            ev_type = existing.get("eventType", "")
            ev_step = existing.get("stepName", "")
            if ev_type != "EVENT_TYPE_TIMER_FIRED" or ev_step != "sleep":
                raise NonDeterminismError(
                    f"Replay mismatch at seq={seq}: history has ({ev_type}, {ev_step!r}), "
                    f"but code called ctx.sleep"
                )
            self._replayed_steps += 1
            return

        if self._client is None:
            raise DuragentError("AgentContext requires a KernelClient to invoke ctx.sleep")

        timeout_ms = parse_duration_ms(duration)
        await self._client.suspend_run(
            run_id=self.run_id,
            worker_id=self.worker_id,
            seq=seq,
            waiting_signal="",
            timeout_ms=timeout_ms,
        )
        raise SuspendSignal(f"sleeping for {timeout_ms}ms", timeout_ms=timeout_ms)

    async def wait_signal(
        self,
        name: str,
        *,
        timeout: str | float | timedelta | None = None,
    ) -> dict[str, Any]:
        """Suspend until a named signal arrives (or timeout expires)."""
        seq = self._next_seq()
        existing = self._history_by_seq.get(seq)
        if existing is not None:
            ev_type = existing.get("eventType", "")
            ev_step = existing.get("stepName", "")
            payload = self._parse_event_payload(existing)
            if ev_type == "EVENT_TYPE_SIGNAL_RECEIVED" and ev_step == name:
                self._replayed_steps += 1
                return payload.get("payload", {})
            if ev_type == "EVENT_TYPE_TIMER_FIRED" and ev_step == name and payload.get("timed_out"):
                self._replayed_steps += 1
                raise SignalTimeoutError(f"Timed out waiting for signal {name!r} at seq={seq}")
            raise NonDeterminismError(
                f"Replay mismatch at seq={seq}: history has ({ev_type}, {ev_step!r}), "
                f"but code called ctx.wait_signal({name!r})"
            )

        if self._client is None:
            raise DuragentError("AgentContext requires a KernelClient to invoke ctx.wait_signal")

        timeout_ms = parse_duration_ms(timeout) if timeout is not None else 0
        resp = await self._client.suspend_run(
            run_id=self.run_id,
            worker_id=self.worker_id,
            seq=seq,
            waiting_signal=name,
            timeout_ms=timeout_ms,
        )
        if resp.get("alreadySignaled") and resp.get("signal"):
            sig_payload_raw = resp["signal"].get("payloadJson", "{}")
            return json.loads(sig_payload_raw) if isinstance(sig_payload_raw, str) else sig_payload_raw

        raise SuspendSignal(
            f"waiting for signal {name!r}",
            waiting_signal=name,
            timeout_ms=timeout_ms,
        )

    async def spawn(
        self,
        agent_type: str,
        input_data: dict[str, Any] | None = None,
        *,
        version: str = "v1",
    ) -> str:
        """Spawn a durable child agent sharing this run's root budget tree."""
        seq = self._next_seq()
        existing = self._history_by_seq.get(seq)
        if existing is not None:
            ev_type = existing.get("eventType", "")
            ev_step = existing.get("stepName", "")
            if ev_type != "EVENT_TYPE_CHILD_SPAWNED" or ev_step != agent_type:
                raise NonDeterminismError(
                    f"Replay mismatch at seq={seq}: history has ({ev_type}, {ev_step!r}), "
                    f"but code called ctx.spawn({agent_type!r})"
                )
            self._replayed_steps += 1
            payload = self._parse_event_payload(existing)
            return str(payload["child_run_id"])

        if self._client is None:
            raise DuragentError("AgentContext requires a KernelClient to invoke ctx.spawn")

        resp = await self._client.spawn_child(
            parent_run_id=self.run_id,
            worker_id=self.worker_id,
            seq=seq,
            child_agent_type=agent_type,
            input_data=input_data,
            workflow_version=version,
        )
        return str(resp["childRun"]["runId"])

    async def wait_child(
        self,
        child_run_id: str,
        *,
        timeout: str | float | timedelta | None = "5m",
        cancel_on_timeout: bool = True,
    ) -> Any:
        """Suspend until child_run_id reaches a terminal state (with timeout deadlock guard)."""
        signal_name = f"child_completed:{child_run_id}"
        expected_seq = self.replay_cursor + 1
        try:
            res = await self.wait_signal(signal_name, timeout=timeout)
        except SignalTimeoutError:
            # Only trigger CancelRun on the initial wake after timeout (seq == max_history_seq),
            # never re-issuing redundant CancelRun RPCs when replaying historical steps later.
            if (
                cancel_on_timeout
                and expected_seq >= self._max_history_seq
                and self._client is not None
                and hasattr(self._client, "cancel_run")
            ):
                await self._client.cancel_run(
                    run_id=child_run_id,
                    cascade=True,
                    reason="parent wait_child timed out",
                )
            raise

        status = str(res.get("status", ""))
        if status == "COMPLETED":
            return res.get("output")
        if status == "CANCELED":
            # Raise ChildCanceledError (NOT RunCanceledError) so an uncaught child cancellation
            # properly fails the parent instead of triggering an infinite zombie replay loop!
            raise ChildCanceledError(
                f"Child run {child_run_id} was canceled: {res.get('error', '')}"
            )
        raise ChildRunError(
            f"Child run {child_run_id} failed (status={status}): {res.get('error', '')}"
        )

    @overload
    async def llm(
        self,
        *,
        model: str,
        messages: list[dict[str, Any]],
        response_schema: type[TModel],
    ) -> TModel: ...

    @overload
    async def llm(
        self,
        *,
        model: str,
        messages: list[dict[str, Any]],
        response_schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...

    async def llm(
        self,
        *,
        model: str,
        messages: list[dict[str, Any]],
        response_schema: type[BaseModel] | dict[str, Any] | None = None,
    ) -> Any:
        """Invoke an LLM through the kernel proxy or replay its committed output from WAL."""
        seq = self._next_seq()

        existing = self._history_by_seq.get(seq)
        if existing is not None:
            ev_type = existing.get("eventType", "")
            if ev_type != "EVENT_TYPE_LLM_COMPLETED":
                raise NonDeterminismError(
                    f"Replay mismatch at seq={seq}: history has ({ev_type}, {existing.get('stepName')!r}), "
                    f"but code invoked llm(model={model!r})"
                )
            self._replayed_steps += 1
            payload = self._parse_event_payload(existing)
            content = payload.get("content", payload)
            return self._validate_llm_output(content, response_schema)

        if self._client is None:
            raise DuragentError("AgentContext requires a KernelClient to invoke ctx.llm")

        schema_dict: dict[str, Any] | None = None
        if isinstance(response_schema, type) and issubclass(response_schema, BaseModel):
            schema_dict = response_schema.model_json_schema()
        elif isinstance(response_schema, dict):
            schema_dict = response_schema

        resp = await self._client.invoke_llm(
            run_id=self.run_id,
            worker_id=self.worker_id,
            seq=seq,
            model=model,
            messages=messages,
            response_schema=schema_dict,
            prefix_hash=compute_prefix_hash(messages),
        )
        raw_content = resp.get("contentJson", "{}")
        parsed = json.loads(raw_content) if isinstance(raw_content, str) else raw_content
        return self._validate_llm_output(parsed, response_schema)

    @staticmethod
    def _validate_llm_output(
        content: Any,
        response_schema: type[BaseModel] | dict[str, Any] | None,
    ) -> Any:
        if isinstance(response_schema, type) and issubclass(response_schema, BaseModel):
            return response_schema.model_validate(content)
        return content
