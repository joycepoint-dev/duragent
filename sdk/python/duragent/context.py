"""AgentContext & Deterministic Replay Engine."""

from __future__ import annotations

import hashlib
import inspect
import json
import time
from collections.abc import Callable
from typing import Any, TypeVar, overload

from pydantic import BaseModel

from duragent.exceptions import DuragentError, NonDeterminismError

TModel = TypeVar("TModel", bound=BaseModel)

TERMINAL_EVENTS = frozenset(
    {
        "EVENT_TYPE_RUN_COMPLETED",
        "EVENT_TYPE_RUN_FAILED",
        "EVENT_TYPE_RUN_CANCELED",
    }
)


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

        self._history_by_seq: dict[int, dict[str, Any]] = {}
        for ev in self.history:
            if ev.get("eventType") in TERMINAL_EVENTS:
                continue
            seq = int(ev.get("seq", 0))
            if seq > 0:
                self._history_by_seq[seq] = ev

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

    async def tool(
        self,
        name: str,
        args: dict[str, Any] | None = None,
        *,
        purity: str = "READ_ONLY",
    ) -> Any:
        """Execute a registered tool or replay its committed output from WAL."""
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

        start = time.perf_counter()
        result = fn(tool_args)
        if inspect.isawaitable(result):
            result = await result
        latency_ms = max(1, int((time.perf_counter() - start) * 1000))

        idem_key = make_idempotency_key(self.run_id, seq, "tool", name)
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
