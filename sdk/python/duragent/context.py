"""AgentContext scaffold (deterministic replay engine implemented in Milestone 1)."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class AgentContext:
    """Execution context injected into every @runtime.agent coroutine."""

    run_id: str
    agent_type: str
    workflow_version: str = "v1"
    replay_cursor: int = 0
    history: list[dict[str, Any]] = field(default_factory=list)
