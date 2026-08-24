"""Deterministic retry timing and execution-error classification."""

import hashlib
from dataclasses import dataclass
from uuid import UUID

from resilio.worker.handlers import (
    PermanentTaskError,
    RetryableTaskError,
    UnknownHandlerError,
)


@dataclass(frozen=True)
class FailureClassification:
    """Stable policy decision for a handler failure."""

    retryable: bool
    timed_out: bool = False


def classify_failure(error: BaseException) -> FailureClassification:
    """Classify known permanent failures and retry all other handler errors."""

    if isinstance(error, TimeoutError):
        return FailureClassification(retryable=True, timed_out=True)
    if isinstance(error, RetryableTaskError):
        return FailureClassification(retryable=True)
    if isinstance(error, (PermanentTaskError, UnknownHandlerError, ValueError)):
        return FailureClassification(retryable=False)
    return FailureClassification(retryable=True)


def retry_delay_seconds(
    *,
    task_run_id: UUID,
    attempt_number: int,
    base_seconds: int,
    max_seconds: int,
    jitter_ratio: float,
) -> float:
    """Return capped exponential backoff with repeatable per-attempt jitter."""

    if attempt_number < 1:
        raise ValueError("attempt_number must be positive")
    if base_seconds <= 0 or max_seconds < base_seconds:
        raise ValueError("retry bounds are invalid")
    if not 0 <= jitter_ratio <= 1:
        raise ValueError("jitter_ratio must be between zero and one")

    delay = base_seconds
    for _ in range(attempt_number - 1):
        if delay >= max_seconds:
            break
        delay = min(delay * 2, max_seconds)

    digest = hashlib.sha256(f"{task_run_id}:{attempt_number}".encode()).digest()
    unit_interval = int.from_bytes(digest[:8], "big") / ((1 << 64) - 1)
    jitter_factor = 1 + jitter_ratio * ((2 * unit_interval) - 1)
    return min(float(max_seconds), delay * jitter_factor)
