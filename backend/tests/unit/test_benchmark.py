from dataclasses import replace

import pytest

from resilio.benchmark.runner import (
    BenchmarkFailure,
    BenchmarkReport,
    BenchmarkSample,
    QueueDepthPoint,
    RecoveryBenchmark,
    aggregate_samples,
    analyze_scaling,
    extract_queue_depth_series,
    extract_run_timings,
    parse_memory_mb,
    percentile,
    report_charts,
    report_csv,
    report_markdown,
    summarize,
)


def timing_events() -> list[dict[str, object]]:
    return [
        {
            "event_type": "WORKFLOW_STARTED",
            "task_run_id": None,
            "timestamp": "2026-08-23T00:00:00+00:00",
        },
        {
            "event_type": "TASK_READY",
            "task_run_id": "task-1",
            "timestamp": "2026-08-23T00:00:00.010000+00:00",
        },
        {
            "event_type": "TASK_QUEUED",
            "task_run_id": "task-1",
            "timestamp": "2026-08-23T00:00:00.020000+00:00",
        },
        {
            "event_type": "TASK_CLAIMED",
            "task_run_id": "task-1",
            "timestamp": "2026-08-23T00:00:00.050000+00:00",
        },
        {
            "event_type": "TASK_SUCCEEDED",
            "task_run_id": "task-1",
            "timestamp": "2026-08-23T00:00:00.090000+00:00",
        },
        {
            "event_type": "WORKFLOW_SUCCEEDED",
            "task_run_id": None,
            "timestamp": "2026-08-23T00:00:00.100000+00:00",
        },
    ]


def sample(worker_count: int, throughput: float) -> BenchmarkSample:
    raw = {
        "scheduling": [10.0, 20.0],
        "queue": [30.0, 40.0],
        "execution": [5.0, 10.0],
        "end_to_end": [45.0, 70.0],
    }
    return BenchmarkSample(
        worker_count=worker_count,
        repetition=1,
        task_count=2,
        client_wall_seconds=1,
        server_wall_seconds=1,
        throughput_tasks_per_second=throughput,
        latencies={name: summarize(values) for name, values in raw.items()},
        raw_latencies_ms=raw,
        workflow_run_id=f"run-{worker_count}",
        queue_depth_series=[
            QueueDepthPoint(elapsed_ms=0, depth=0),
            QueueDepthPoint(elapsed_ms=10, depth=1),
            QueueDepthPoint(elapsed_ms=20, depth=0),
        ],
    )


def test_percentile_interpolates_and_summary_exposes_tail() -> None:
    values = [0.0, 10.0, 20.0, 30.0, 40.0]

    assert percentile(values, 50) == 20
    assert percentile(values, 95) == pytest.approx(38)
    assert summarize(values).p99_ms == 39.6


def test_extract_run_timings_pairs_durable_events() -> None:
    server_seconds, raw = extract_run_timings(timing_events())

    assert server_seconds == 0.1
    assert raw == {
        "scheduling": [10.0],
        "queue": [30.0],
        "execution": [40.0],
        "end_to_end": [80.0],
    }


def test_extract_run_timings_rejects_incomplete_history() -> None:
    events = [event for event in timing_events() if event["event_type"] != "TASK_CLAIMED"]

    with pytest.raises(BenchmarkFailure, match="TASK_CLAIMED"):
        extract_run_timings(events)


def test_queue_depth_is_derived_from_durable_events() -> None:
    assert extract_queue_depth_series(timing_events()) == [
        QueueDepthPoint(elapsed_ms=0, depth=0),
        QueueDepthPoint(elapsed_ms=20, depth=1),
        QueueDepthPoint(elapsed_ms=50, depth=0),
    ]


def test_docker_memory_parser_normalizes_binary_units() -> None:
    assert parse_memory_mb("64MiB / 8GiB") == pytest.approx(67.108864)


def test_scale_aggregation_calculates_speedup_and_saturation() -> None:
    one = sample(1, 100)
    two = sample(2, 180)
    four = sample(4, 185)
    aggregates = aggregate_samples([one, replace(one, repetition=2), two, four])
    analysis = analyze_scaling(aggregates)

    assert aggregates[1].speedup_vs_one_worker == 1.8
    assert aggregates[1].scaling_efficiency == 0.9
    assert analysis["peak_workers"] == 4
    assert analysis["first_sub_10_percent_gain_at_workers"] == 4


def test_reports_include_summary_and_raw_result_pointer() -> None:
    aggregates = aggregate_samples([sample(1, 100), sample(2, 180)])
    report = BenchmarkReport(
        schema_version=1,
        started_at="2026-08-23T00:00:00+00:00",
        finished_at="2026-08-23T00:00:01+00:00",
        duration_seconds=1,
        status="passed",
        configuration={"worker_counts": [1, 2]},
        environment={"cpus": 4},
        samples=[sample(1, 100), sample(2, 180)],
        aggregates=aggregates,
        recovery=RecoveryBenchmark(
            workflow_run_id="recovery-run",
            kill_to_success_seconds=5,
            lease_expired_to_reclaim_ms=1_000,
            attempt_statuses=["ABANDONED", "SUCCEEDED"],
            recovered=True,
        ),
        analysis=analyze_scaling(aggregates),
    )

    assert "throughput_mean_tasks_s" in report_csv(report)
    markdown = report_markdown(report)
    assert "| 2 | 180.000" in markdown
    assert "ABANDONED -> SUCCEEDED" in markdown
    assert "Raw per-task samples" in markdown
    charts = report_charts(report)
    assert set(charts) == {"throughput", "latency", "queue-depth", "recovery"}
    assert all('<svg xmlns="http://www.w3.org/2000/svg"' in chart for chart in charts.values())
