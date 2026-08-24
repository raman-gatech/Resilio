from uuid import UUID, uuid4

import pytest
from hypothesis import given
from hypothesis import strategies as st

from resilio.worker.handlers import (
    PermanentTaskError,
    RetryableTaskError,
    UnknownHandlerError,
)
from resilio.workflow.retry import classify_failure, retry_delay_seconds


@given(
    attempt=st.integers(min_value=1, max_value=1_000),
    base=st.integers(min_value=1, max_value=1_000),
    multiplier=st.integers(min_value=1, max_value=1_000),
    jitter=st.floats(min_value=0, max_value=1, allow_nan=False),
)
def test_backoff_is_deterministic_positive_and_capped(
    attempt: int,
    base: int,
    multiplier: int,
    jitter: float,
) -> None:
    task_run_id = UUID("11111111-1111-1111-1111-111111111111")
    maximum = base * multiplier

    first = retry_delay_seconds(
        task_run_id=task_run_id,
        attempt_number=attempt,
        base_seconds=base,
        max_seconds=maximum,
        jitter_ratio=jitter,
    )
    second = retry_delay_seconds(
        task_run_id=task_run_id,
        attempt_number=attempt,
        base_seconds=base,
        max_seconds=maximum,
        jitter_ratio=jitter,
    )

    assert first == second
    assert first >= 0
    assert first <= maximum


def test_backoff_doubles_without_jitter_until_cap() -> None:
    task_run_id = uuid4()

    delays = [
        retry_delay_seconds(
            task_run_id=task_run_id,
            attempt_number=attempt,
            base_seconds=2,
            max_seconds=10,
            jitter_ratio=0,
        )
        for attempt in range(1, 6)
    ]

    assert delays == [2, 4, 8, 10, 10]


@pytest.mark.parametrize(
    ("error", "retryable", "timed_out"),
    [
        (RetryableTaskError("later"), True, False),
        (RuntimeError("transient"), True, False),
        (TimeoutError(), True, True),
        (PermanentTaskError("invalid"), False, False),
        (UnknownHandlerError("missing"), False, False),
        (ValueError("invalid input"), False, False),
    ],
)
def test_failure_taxonomy(
    error: BaseException,
    retryable: bool,
    timed_out: bool,
) -> None:
    classification = classify_failure(error)

    assert classification.retryable is retryable
    assert classification.timed_out is timed_out


@pytest.mark.parametrize(
    "arguments",
    [
        {"attempt_number": 0, "base_seconds": 1, "max_seconds": 1, "jitter_ratio": 0},
        {"attempt_number": 1, "base_seconds": 0, "max_seconds": 1, "jitter_ratio": 0},
        {"attempt_number": 1, "base_seconds": 2, "max_seconds": 1, "jitter_ratio": 0},
        {"attempt_number": 1, "base_seconds": 1, "max_seconds": 1, "jitter_ratio": 2},
    ],
)
def test_invalid_backoff_policy_is_rejected(arguments: dict[str, int]) -> None:
    with pytest.raises(ValueError):
        retry_delay_seconds(task_run_id=uuid4(), **arguments)  # type: ignore[arg-type]
