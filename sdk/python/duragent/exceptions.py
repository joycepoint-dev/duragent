"""Exception hierarchy for the Duragent Python SDK."""

from __future__ import annotations


class DuragentError(Exception):
    """Base exception for all Duragent SDK errors."""


class NonDeterminismError(DuragentError):
    """Raised when replay history diverges from current agent execution."""


class BudgetExceededError(DuragentError):
    """Raised when a run tree exceeds its USD or step budget."""


class SignalTimeoutError(DuragentError):
    """Raised when ctx.wait_signal or ctx.wait_child exceeds its configured timeout."""


class VersionMismatchError(DuragentError):
    """Raised when a worker encounters an incompatible workflow_version."""


class RunCanceledError(DuragentError):
    """Raised ONLY when the current run itself has been canceled by the kernel."""


class LeaseLostError(DuragentError):
    """Raised when the worker loses its active lease on the current run."""


class TransientKernelError(DuragentError):
    """Raised on transient kernel/upstream unavailability (run should be retried, not failed)."""


class ChildRunError(DuragentError):
    """Raised when a spawned child agent terminates unsuccessfully."""


class ChildCanceledError(ChildRunError):
    """Raised when a spawned child agent was canceled (distinct from RunCanceledError)."""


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
