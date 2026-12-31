"""Exception hierarchy for the Duragent Python SDK."""

from __future__ import annotations


class DuragentError(Exception):
    """Base exception for all Duragent SDK errors."""


class NonDeterminismError(DuragentError):
    """Raised when replay history diverges from current agent execution."""


class BudgetExceededError(DuragentError):
    """Raised when a run tree exceeds its USD or step budget."""


class SignalTimeoutError(DuragentError):
    """Raised when ctx.wait_signal exceeds its configured timeout."""


class SuspendSignal(BaseException):
    """Internal control-flow signal raised when an agent suspends (sleep/wait_signal)."""

    def __init__(
        self,
        reason: str,
        waiting_signal: str | None = None,
        timeout_ms: int | None = None,
    ) -> None:
        super().__init__(reason)
        self.reason = reason
        self.waiting_signal = waiting_signal
        self.timeout_ms = timeout_ms
