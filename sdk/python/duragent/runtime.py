"""Runtime registry & worker scaffold (worker loop implemented in Milestone 1)."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from duragent.client import KernelClient

AgentFunc = Callable[..., Awaitable[Any]]


@dataclass(frozen=True)
class RegisteredAgent:
    name: str
    version: str
    handler: AgentFunc


class Runtime:
    """Entry point for registering and running durable Python agents."""

    def __init__(self, kernel_url: str = "http://localhost:8080") -> None:
        self.kernel_url = kernel_url.rstrip("/")
        self.client = KernelClient(base_url=self.kernel_url)
        self._agents: dict[tuple[str, str], RegisteredAgent] = {}

    def agent(self, *, name: str, version: str = "v1") -> Callable[[AgentFunc], AgentFunc]:
        """Decorator that registers an async function as a durable agent."""

        def decorator(fn: AgentFunc) -> AgentFunc:
            self._agents[(name, version)] = RegisteredAgent(name=name, version=version, handler=fn)
            return fn

        return decorator

    def get_agent(self, name: str, version: str = "v1") -> RegisteredAgent | None:
        return self._agents.get((name, version))

    @property
    def registered_agents(self) -> list[RegisteredAgent]:
        return list(self._agents.values())
