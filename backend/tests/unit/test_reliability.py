import json
from pathlib import Path

import pytest

from resilio.reliability.runner import (
    CampaignReport,
    Compose,
    ReliabilityFailure,
    ScenarioResult,
    assert_contiguous_sequences,
    assert_exactly_once_success,
    event_counts,
    parse_args,
)


def events_for(task_id: str = "task-1") -> list[dict[str, object]]:
    return [
        {"sequence": 0, "event_type": "WORKFLOW_STARTED", "task_run_id": None},
        {"sequence": 1, "event_type": "TASK_READY", "task_run_id": task_id},
        {"sequence": 2, "event_type": "TASK_QUEUED", "task_run_id": task_id},
        {"sequence": 3, "event_type": "TASK_CLAIMED", "task_run_id": task_id},
        {"sequence": 4, "event_type": "TASK_SUCCEEDED", "task_run_id": task_id},
        {"sequence": 5, "event_type": "WORKFLOW_SUCCEEDED", "task_run_id": None},
    ]


def test_reliability_assertions_accept_one_contiguous_execution() -> None:
    events = events_for()
    tasks = [{"task_run_id": "task-1", "status": "SUCCEEDED"}]

    assert_contiguous_sequences(events)
    assert_exactly_once_success(tasks, events)
    assert event_counts(events)["TASK_SUCCEEDED"] == 1


def test_reliability_assertions_reject_duplicate_claims() -> None:
    events = events_for()
    events.insert(
        4,
        {"sequence": 4, "event_type": "TASK_CLAIMED", "task_run_id": "task-1"},
    )
    for sequence, event in enumerate(events):
        event["sequence"] = sequence

    with pytest.raises(ReliabilityFailure, match="exactly-once"):
        assert_exactly_once_success(
            [{"task_run_id": "task-1", "status": "SUCCEEDED"}],
            events,
        )


def test_reliability_assertions_reject_event_gaps() -> None:
    events = events_for()
    events[3]["sequence"] = 7

    with pytest.raises(ReliabilityFailure, match="not contiguous"):
        assert_contiguous_sequences(events)


def test_campaign_report_is_stable_machine_readable_json() -> None:
    report = CampaignReport(
        schema_version=1,
        started_at="2026-08-23T00:00:00+00:00",
        finished_at="2026-08-23T00:00:01+00:00",
        duration_seconds=1.0,
        status="passed",
        scenarios=[
            ScenarioResult(
                name="duplicate_delivery",
                status="passed",
                started_at="2026-08-23T00:00:00+00:00",
                duration_seconds=1.0,
                evidence={"claimed_events": 1},
            )
        ],
        environment={"scenario_count": 1},
    )

    payload = json.loads(report.to_json())
    assert payload["schema_version"] == 1
    assert payload["scenarios"][0]["evidence"]["claimed_events"] == 1


def test_compose_and_cli_use_explicit_repository_files(tmp_path: Path) -> None:
    compose = Compose(tmp_path)
    command = compose.command("config", "--quiet")
    arguments = parse_args(
        [
            "--project-directory",
            str(tmp_path),
            "--scenario",
            "worker_termination",
            "--skip-build",
        ]
    )

    assert command[:2] == ["docker", "compose"]
    assert str(tmp_path / "compose.yaml") in command
    assert str(tmp_path / "reliability" / "compose.yaml") in command
    assert arguments.scenario == ["worker_termination"]
    assert arguments.skip_build is True
