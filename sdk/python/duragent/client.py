"""ConnectRPC / HTTP JSON client for talking to duragentd."""

from __future__ import annotations

import contextlib
import json
from typing import Any, Self

import httpx

from duragent.exceptions import (
    BudgetExceededError,
    DuragentError,
    LeaseLostError,
    NonDeterminismError,
    RunCanceledError,
    TransientKernelError,
)


class KernelClient:
    """Async client for the Duragent Go kernel ConnectRPC HTTP/JSON gateway."""

    SERVICE_PREFIX = "/duragent.v1.DuragentService"

    def __init__(
        self,
        base_url: str = "http://localhost:8080",
        timeout: float = 30.0,
        api_token: str | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        headers: dict[str, str] = {"Content-Type": "application/json"}
        if api_token:
            headers["Authorization"] = f"Bearer {api_token}"
        self._client = httpx.AsyncClient(base_url=self.base_url, timeout=timeout, headers=headers)

    async def call(self, method: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Invoke a unary ConnectRPC method using JSON encoding."""
        try:
            resp = await self._client.post(
                f"{self.SERVICE_PREFIX}/{method}",
                json=payload or {},
            )
        except httpx.HTTPError as exc:
            raise TransientKernelError(f"{method} transport error: {exc}") from exc
        if resp.status_code >= 400:
            self._raise_connect_error(method, resp)
        return resp.json()

    @staticmethod
    def _raise_connect_error(method: str, resp: httpx.Response) -> None:
        code = "unknown"
        message = resp.text
        with contextlib.suppress(ValueError):
            body = resp.json()
            code = str(body.get("code", code))
            message = str(body.get("message", message))

        lower = message.lower()
        # Map strictly by ConnectRPC canonical error code rather than fragile substring heuristics!
        if code == "canceled":
            raise RunCanceledError(f"{method} failed ({code}): {message}")
        if code == "resource_exhausted":
            raise BudgetExceededError(f"{method} failed ({code}): {message}")
        if code in ("unavailable", "deadline_exceeded") or resp.status_code in (502, 503, 504):
            raise TransientKernelError(f"{method} failed ({resp.status_code}/{code}): {message}")
        if code == "failed_precondition":
            if "non-deterministic" in lower:
                raise NonDeterminismError(f"{method} failed ({code}): {message}")
            if "lease" in lower:
                raise LeaseLostError(f"{method} failed ({code}): {message}")
        raise DuragentError(f"{method} failed ({resp.status_code}/{code}): {message}")

    async def health_check(self) -> dict[str, Any]:
        return await self.call("HealthCheck", {})

    async def submit_run(
        self,
        *,
        agent_type: str,
        input_data: dict[str, Any] | None = None,
        workflow_version: str = "v1",
        priority: int = 100,
        max_steps: int = 100,
        budget_usd_limit: float = 1.0,
        parent_run_id: str | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "agentType": agent_type,
            "workflowVersion": workflow_version,
            "inputJson": json.dumps(input_data if input_data is not None else {}),
            "priority": priority,
            "maxSteps": max_steps,
            "budgetUsdLimit": budget_usd_limit,
        }
        if parent_run_id:
            payload["parentRunId"] = parent_run_id
        return await self.call("SubmitRun", payload)

    async def get_run(self, run_id: str, *, include_events: bool = True) -> dict[str, Any]:
        return await self.call("GetRun", {"runId": run_id, "includeEvents": include_events})

    async def list_runs(
        self,
        *,
        status_filter: str | None = None,
        agent_type: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {"limit": limit, "offset": offset}
        if status_filter:
            payload["statusFilter"] = status_filter
        if agent_type:
            payload["agentType"] = agent_type
        return await self.call("ListRuns", payload)

    async def poll_task(
        self,
        *,
        worker_id: str,
        agent_types: list[str] | None = None,
        agent_versions: list[str] | None = None,
        lease_seconds: int = 30,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "workerId": worker_id,
            "leaseSeconds": lease_seconds,
        }
        if agent_types:
            payload["agentTypes"] = agent_types
        if agent_versions:
            payload["agentVersions"] = agent_versions
        return await self.call("PollTask", payload)

    async def heartbeat_task(
        self,
        *,
        run_id: str,
        worker_id: str,
        lease_seconds: int = 30,
    ) -> dict[str, Any]:
        return await self.call(
            "HeartbeatTask",
            {
                "runId": run_id,
                "workerId": worker_id,
                "leaseSeconds": lease_seconds,
            },
        )

    async def append_event(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        event_type: str,
        step_name: str,
        idempotency_key: str,
        payload: dict[str, Any],
        cost_usd: float = 0.0,
        prompt_tokens: int = 0,
        completion_tokens: int = 0,
        latency_ms: int = 0,
    ) -> dict[str, Any]:
        return await self.call(
            "AppendEvent",
            {
                "runId": run_id,
                "workerId": worker_id,
                "seq": seq,
                "eventType": event_type,
                "stepName": step_name,
                "idempotencyKey": idempotency_key,
                "payloadJson": json.dumps(payload),
                "costUsd": cost_usd,
                "promptTokens": prompt_tokens,
                "completionTokens": completion_tokens,
                "latencyMs": latency_ms,
            },
        )

    async def invoke_llm(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        model: str,
        messages: list[dict[str, Any]],
        response_schema: dict[str, Any] | None = None,
        prefix_hash: str = "",
    ) -> dict[str, Any]:
        req: dict[str, Any] = {
            "runId": run_id,
            "workerId": worker_id,
            "seq": seq,
            "model": model,
            "messagesJson": json.dumps(messages),
            "prefixHash": prefix_hash,
        }
        if response_schema is not None:
            req["responseSchemaJson"] = json.dumps(response_schema)
        return await self.call("InvokeLLM", req)

    async def complete_run(
        self,
        *,
        run_id: str,
        worker_id: str,
        output: Any,
    ) -> dict[str, Any]:
        return await self.call(
            "CompleteRun",
            {
                "runId": run_id,
                "workerId": worker_id,
                "outputJson": json.dumps(output),
            },
        )

    async def fail_run(
        self,
        *,
        run_id: str,
        worker_id: str,
        error_message: str,
    ) -> dict[str, Any]:
        return await self.call(
            "FailRun",
            {
                "runId": run_id,
                "workerId": worker_id,
                "errorMessage": error_message,
            },
        )

    async def suspend_run(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        waiting_signal: str = "",
        timeout_ms: int = 0,
    ) -> dict[str, Any]:
        return await self.call(
            "SuspendRun",
            {
                "runId": run_id,
                "workerId": worker_id,
                "seq": seq,
                "waitingSignal": waiting_signal,
                "timeoutMs": timeout_ms,
            },
        )

    async def send_signal(
        self,
        *,
        target_run_id: str,
        signal_name: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        return await self.call(
            "SendSignal",
            {
                "targetRunId": target_run_id,
                "signalName": signal_name,
                "payloadJson": json.dumps(payload or {}),
            },
        )

    async def begin_tool_execution(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        tool_name: str,
        purity: str,
        request_data: dict[str, Any],
        idempotency_key: str,
    ) -> dict[str, Any]:
        purity_enum = f"TOOL_PURITY_{purity.upper()}"
        return await self.call(
            "BeginToolExecution",
            {
                "runId": run_id,
                "workerId": worker_id,
                "seq": seq,
                "toolName": tool_name,
                "purity": purity_enum,
                "requestJson": json.dumps(request_data),
                "idempotencyKey": idempotency_key,
            },
        )

    async def commit_tool_execution(
        self,
        *,
        run_id: str,
        worker_id: str,
        seq: int,
        tool_name: str,
        idempotency_key: str,
        success: bool,
        response_data: Any = None,
        error_message: str = "",
        compensated: bool = False,
        latency_ms: int = 0,
    ) -> dict[str, Any]:
        return await self.call(
            "CommitToolExecution",
            {
                "runId": run_id,
                "workerId": worker_id,
                "seq": seq,
                "toolName": tool_name,
                "idempotencyKey": idempotency_key,
                "success": success,
                "responseJson": json.dumps(response_data),
                "errorMessage": error_message,
                "compensated": compensated,
                "latencyMs": latency_ms,
            },
        )

    async def fork_run(
        self,
        *,
        source_run_id: str,
        from_seq: int,
        override_model: str = "",
        override_prompt: str = "",
        override_input: dict[str, Any] | None = None,
        override_event_payloads: dict[int, Any] | None = None,
    ) -> dict[str, Any]:
        req: dict[str, Any] = {
            "sourceRunId": source_run_id,
            "fromSeq": from_seq,
        }
        if override_model:
            req["overrideModel"] = override_model
        if override_prompt:
            req["overridePrompt"] = override_prompt
        if override_input is not None:
            req["overrideInputJson"] = json.dumps(override_input)
        if override_event_payloads:
            req["overrideEventPayloads"] = {
                str(k): (v if isinstance(v, str) else json.dumps(v))
                for k, v in override_event_payloads.items()
            }
        return await self.call("ForkRun", req)

    async def cancel_run(
        self,
        *,
        run_id: str,
        cascade: bool = True,
        reason: str = "",
    ) -> dict[str, Any]:
        return await self.call(
            "CancelRun",
            {
                "runId": run_id,
                "cascade": cascade,
                "reason": reason,
            },
        )

    async def spawn_child(
        self,
        *,
        parent_run_id: str,
        worker_id: str,
        seq: int,
        child_agent_type: str,
        input_data: dict[str, Any] | None = None,
        workflow_version: str = "v1",
    ) -> dict[str, Any]:
        return await self.call(
            "SpawnChild",
            {
                "parentRunId": parent_run_id,
                "workerId": worker_id,
                "seq": seq,
                "childAgentType": child_agent_type,
                "workflowVersion": workflow_version,
                "inputJson": json.dumps(input_data or {}),
            },
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
