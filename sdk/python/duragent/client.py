"""ConnectRPC / HTTP JSON client for talking to duragentd."""

from __future__ import annotations

from typing import Any, Self

import httpx


class KernelClient:
    """Async client for the Duragent Go kernel ConnectRPC HTTP/JSON gateway."""

    SERVICE_PREFIX = "/duragent.v1.DuragentService"

    def __init__(self, base_url: str = "http://localhost:8080", timeout: float = 30.0) -> None:
        self.base_url = base_url.rstrip("/")
        self._client = httpx.AsyncClient(base_url=self.base_url, timeout=timeout)

    async def call(self, method: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Invoke a unary ConnectRPC method using JSON encoding."""
        resp = await self._client.post(
            f"{self.SERVICE_PREFIX}/{method}",
            json=payload or {},
            headers={"Content-Type": "application/json"},
        )
        resp.raise_for_status()
        return resp.json()

    async def health_check(self) -> dict[str, Any]:
        """Call HealthCheck on the kernel."""
        return await self.call("HealthCheck", {})

    async def aclose(self) -> None:
        await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()
