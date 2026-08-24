"""Measured worker-scaling and crash-recovery benchmark campaign."""

from __future__ import annotations

import argparse
import csv
import html
import io
import json
import math
import platform
import statistics
import subprocess
import sys
import threading
import time
from dataclasses import asdict, dataclass
from datetime import datetime
from itertools import pairwise
from pathlib import Path
from typing import cast
from uuid import uuid4

from resilio.reliability.runner import Compose, HttpClient, JsonObject, wait_for


class BenchmarkFailure(AssertionError):
    """Benchmark execution or durable timing data was incomplete."""


@dataclass(frozen=True)
class LatencySummary:
    count: int
    minimum_ms: float
    mean_ms: float
    p50_ms: float
    p95_ms: float
    p99_ms: float
    maximum_ms: float


@dataclass(frozen=True)
class QueueDepthPoint:
    elapsed_ms: float
    depth: int


@dataclass(frozen=True)
class ResourceUsageSummary:
    observations: int
    postgres_cpu_mean_percent: float
    postgres_cpu_max_percent: float
    redis_cpu_mean_percent: float
    redis_cpu_max_percent: float
    worker_cpu_mean_per_container_percent: float
    worker_cpu_max_per_container_percent: float
    worker_memory_peak_mb: float


@dataclass(frozen=True)
class BenchmarkSample:
    worker_count: int
    repetition: int
    task_count: int
    client_wall_seconds: float
    server_wall_seconds: float
    throughput_tasks_per_second: float
    latencies: dict[str, LatencySummary]
    raw_latencies_ms: dict[str, list[float]]
    workflow_run_id: str
    queue_depth_series: list[QueueDepthPoint] | None = None
    resource_usage: ResourceUsageSummary | None = None


@dataclass(frozen=True)
class ScaleAggregate:
    worker_count: int
    sample_count: int
    task_count_per_sample: int
    mean_throughput_tasks_per_second: float
    mean_throughput_workflows_per_second: float
    minimum_throughput_tasks_per_second: float
    maximum_throughput_tasks_per_second: float
    throughput_stddev: float
    postgres_cpu_mean_percent: float
    redis_cpu_mean_percent: float
    worker_cpu_mean_per_container_percent: float
    worker_memory_peak_mb: float
    speedup_vs_one_worker: float
    scaling_efficiency: float
    scheduling_latency: LatencySummary
    queue_latency: LatencySummary
    execution_latency: LatencySummary
    end_to_end_latency: LatencySummary


@dataclass(frozen=True)
class RecoveryBenchmark:
    workflow_run_id: str
    kill_to_success_seconds: float
    lease_expired_to_reclaim_ms: float
    attempt_statuses: list[str]
    recovered: bool


@dataclass(frozen=True)
class BenchmarkReport:
    schema_version: int
    started_at: str
    finished_at: str
    duration_seconds: float
    status: str
    configuration: JsonObject
    environment: JsonObject
    samples: list[BenchmarkSample]
    aggregates: list[ScaleAggregate]
    recovery: RecoveryBenchmark | None
    analysis: JsonObject

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, sort_keys=True) + "\n"


def percentile(values: list[float], percentile_value: float) -> float:
    """Return a linearly interpolated percentile for deterministic reports."""

    if not values:
        raise BenchmarkFailure("Cannot calculate a percentile from no values")
    if percentile_value < 0 or percentile_value > 100:
        raise ValueError("Percentile must be between 0 and 100")
    ordered = sorted(values)
    position = (len(ordered) - 1) * percentile_value / 100
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return ordered[lower]
    fraction = position - lower
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def summarize(values: list[float]) -> LatencySummary:
    if not values:
        raise BenchmarkFailure("Cannot summarize an empty latency series")
    return LatencySummary(
        count=len(values),
        minimum_ms=round(min(values), 3),
        mean_ms=round(statistics.fmean(values), 3),
        p50_ms=round(percentile(values, 50), 3),
        p95_ms=round(percentile(values, 95), 3),
        p99_ms=round(percentile(values, 99), 3),
        maximum_ms=round(max(values), 3),
    )


def parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str):
        raise BenchmarkFailure(f"Expected ISO timestamp, received {value!r}")
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def duration_ms(start: datetime, finish: datetime) -> float:
    duration = (finish - start).total_seconds() * 1_000
    if duration < 0:
        raise BenchmarkFailure(f"Negative event duration: {duration} ms")
    return duration


def extract_run_timings(events: list[JsonObject]) -> tuple[float, dict[str, list[float]]]:
    """Pair durable task events and return server duration plus raw latencies."""

    workflow_started: datetime | None = None
    workflow_finished: datetime | None = None
    task_events: dict[str, dict[str, datetime]] = {}
    for event in events:
        event_type = str(event["event_type"])
        timestamp = parse_timestamp(event["timestamp"])
        if event_type == "WORKFLOW_STARTED":
            workflow_started = timestamp
        elif event_type == "WORKFLOW_SUCCEEDED":
            workflow_finished = timestamp
        task_run_id = event.get("task_run_id")
        if task_run_id is not None:
            task_events.setdefault(str(task_run_id), {})[event_type] = timestamp

    if workflow_started is None or workflow_finished is None:
        raise BenchmarkFailure("Workflow start/success timing events are missing")

    raw: dict[str, list[float]] = {
        "scheduling": [],
        "queue": [],
        "execution": [],
        "end_to_end": [],
    }
    required = ("TASK_READY", "TASK_QUEUED", "TASK_CLAIMED", "TASK_SUCCEEDED")
    for task_run_id, timings in task_events.items():
        missing = [event_type for event_type in required if event_type not in timings]
        if missing:
            raise BenchmarkFailure(f"Task {task_run_id} is missing timing events {missing}")
        ready = timings["TASK_READY"]
        queued = timings["TASK_QUEUED"]
        claimed = timings["TASK_CLAIMED"]
        succeeded = timings["TASK_SUCCEEDED"]
        raw["scheduling"].append(duration_ms(ready, queued))
        raw["queue"].append(duration_ms(queued, claimed))
        raw["execution"].append(duration_ms(claimed, succeeded))
        raw["end_to_end"].append(duration_ms(ready, succeeded))

    return (workflow_finished - workflow_started).total_seconds(), raw


def extract_queue_depth_series(events: list[JsonObject]) -> list[QueueDepthPoint]:
    """Derive queue depth over time from durable queue and claim events."""

    workflow_started = next(
        (
            parse_timestamp(event["timestamp"])
            for event in events
            if event["event_type"] == "WORKFLOW_STARTED"
        ),
        None,
    )
    if workflow_started is None:
        raise BenchmarkFailure("Workflow start timing event is missing")
    changes = [
        (
            parse_timestamp(event["timestamp"]),
            1 if event["event_type"] == "TASK_QUEUED" else -1,
        )
        for event in events
        if event["event_type"] in {"TASK_QUEUED", "TASK_CLAIMED"}
    ]
    changes.sort(key=lambda change: change[0])
    depth = 0
    series = [QueueDepthPoint(elapsed_ms=0, depth=0)]
    for timestamp, change in changes:
        depth += change
        if depth < 0:
            raise BenchmarkFailure("Durable queue history produced a negative depth")
        series.append(
            QueueDepthPoint(
                elapsed_ms=round(duration_ms(workflow_started, timestamp), 3),
                depth=depth,
            )
        )
    if depth != 0:
        raise BenchmarkFailure(f"Durable queue history ended at depth {depth}")
    return series


def parse_memory_mb(value: str) -> float:
    """Parse the used side of Docker's human-readable memory value."""

    raw = value.split("/", 1)[0].strip()
    units = {
        "B": 1 / 1_000_000,
        "KiB": 1.024 / 1_000,
        "MiB": 1.048576,
        "GiB": 1_073.741824,
        "kB": 1 / 1_000,
        "MB": 1,
        "GB": 1_000,
    }
    for unit in sorted(units, key=len, reverse=True):
        if raw.endswith(unit):
            return float(raw[: -len(unit)].strip()) * units[unit]
    raise ValueError(f"Unsupported Docker memory value: {value}")


class DockerResourceSampler:
    """Collect low-overhead Docker CPU and memory observations during a sample."""

    def __init__(self, project_directory: Path) -> None:
        self._project_directory = project_directory
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._process: subprocess.Popen[str] | None = None
        self._values: dict[str, list[float]] = {
            "postgres_cpu": [],
            "redis_cpu": [],
            "worker_cpu": [],
            "worker_memory": [],
        }

    def start(self) -> None:
        self._thread = threading.Thread(target=self._collect, daemon=True)
        self._thread.start()

    def stop(self) -> ResourceUsageSummary:
        self._stop.set()
        if self._process is not None:
            self._process.terminate()
        if self._thread is not None:
            self._thread.join(timeout=5)
        return ResourceUsageSummary(
            observations=sum(len(values) for values in self._values.values()),
            postgres_cpu_mean_percent=self._mean("postgres_cpu"),
            postgres_cpu_max_percent=self._maximum("postgres_cpu"),
            redis_cpu_mean_percent=self._mean("redis_cpu"),
            redis_cpu_max_percent=self._maximum("redis_cpu"),
            worker_cpu_mean_per_container_percent=self._mean("worker_cpu"),
            worker_cpu_max_per_container_percent=self._maximum("worker_cpu"),
            worker_memory_peak_mb=self._maximum("worker_memory"),
        )

    def _collect(self) -> None:
        process = subprocess.Popen(
            ["docker", "stats", "--format", "{{json .}}"],
            cwd=self._project_directory,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        self._process = process
        if process.stdout is None:
            return
        try:
            for line in process.stdout:
                if self._stop.is_set():
                    break
                try:
                    record = json.loads(line)
                    name = str(record["Name"])
                    cpu = float(str(record["CPUPerc"]).rstrip("%"))
                    if name == "resilio-postgres-1":
                        self._values["postgres_cpu"].append(cpu)
                    elif name == "resilio-redis-1":
                        self._values["redis_cpu"].append(cpu)
                    elif "resilio-benchmark-worker-" in name:
                        self._values["worker_cpu"].append(cpu)
                        self._values["worker_memory"].append(
                            parse_memory_mb(str(record["MemUsage"]))
                        )
                except (KeyError, TypeError, ValueError, json.JSONDecodeError):
                    continue
        finally:
            if process.poll() is None:
                process.terminate()

    def _mean(self, key: str) -> float:
        values = self._values[key]
        return round(statistics.fmean(values), 3) if values else 0

    def _maximum(self, key: str) -> float:
        values = self._values[key]
        return round(max(values), 3) if values else 0


def aggregate_samples(samples: list[BenchmarkSample]) -> list[ScaleAggregate]:
    if not samples:
        raise BenchmarkFailure("No benchmark samples were recorded")
    grouped: dict[int, list[BenchmarkSample]] = {}
    for sample in samples:
        grouped.setdefault(sample.worker_count, []).append(sample)
    if 1 not in grouped:
        raise BenchmarkFailure("A one-worker baseline is required for scale analysis")

    baseline = statistics.fmean(sample.throughput_tasks_per_second for sample in grouped[1])
    aggregates: list[ScaleAggregate] = []
    for worker_count in sorted(grouped):
        group = grouped[worker_count]
        throughputs = [sample.throughput_tasks_per_second for sample in group]
        merged = {
            name: [value for sample in group for value in sample.raw_latencies_ms[name]]
            for name in ("scheduling", "queue", "execution", "end_to_end")
        }
        mean_throughput = statistics.fmean(throughputs)
        speedup = mean_throughput / baseline
        resource_samples = [
            sample.resource_usage for sample in group if sample.resource_usage is not None
        ]
        aggregates.append(
            ScaleAggregate(
                worker_count=worker_count,
                sample_count=len(group),
                task_count_per_sample=group[0].task_count,
                mean_throughput_tasks_per_second=round(mean_throughput, 3),
                mean_throughput_workflows_per_second=round(
                    statistics.fmean(1 / sample.server_wall_seconds for sample in group),
                    3,
                ),
                minimum_throughput_tasks_per_second=round(min(throughputs), 3),
                maximum_throughput_tasks_per_second=round(max(throughputs), 3),
                throughput_stddev=round(
                    statistics.stdev(throughputs) if len(throughputs) > 1 else 0,
                    3,
                ),
                postgres_cpu_mean_percent=round(
                    statistics.fmean(usage.postgres_cpu_mean_percent for usage in resource_samples),
                    3,
                )
                if resource_samples
                else 0,
                redis_cpu_mean_percent=round(
                    statistics.fmean(usage.redis_cpu_mean_percent for usage in resource_samples),
                    3,
                )
                if resource_samples
                else 0,
                worker_cpu_mean_per_container_percent=round(
                    statistics.fmean(
                        usage.worker_cpu_mean_per_container_percent for usage in resource_samples
                    ),
                    3,
                )
                if resource_samples
                else 0,
                worker_memory_peak_mb=round(
                    max(usage.worker_memory_peak_mb for usage in resource_samples),
                    3,
                )
                if resource_samples
                else 0,
                speedup_vs_one_worker=round(speedup, 3),
                scaling_efficiency=round(speedup / worker_count, 3),
                scheduling_latency=summarize(merged["scheduling"]),
                queue_latency=summarize(merged["queue"]),
                execution_latency=summarize(merged["execution"]),
                end_to_end_latency=summarize(merged["end_to_end"]),
            )
        )
    return aggregates


def analyze_scaling(aggregates: list[ScaleAggregate]) -> JsonObject:
    peak = max(aggregates, key=lambda aggregate: aggregate.mean_throughput_tasks_per_second)
    first = aggregates[0]
    saturation: int | None = None
    for previous, current in pairwise(aggregates):
        gain = (
            current.mean_throughput_tasks_per_second / previous.mean_throughput_tasks_per_second - 1
        )
        if gain < 0.10:
            saturation = current.worker_count
            break
    return {
        "baseline_workers": first.worker_count,
        "baseline_throughput_tasks_per_second": first.mean_throughput_tasks_per_second,
        "peak_workers": peak.worker_count,
        "peak_throughput_tasks_per_second": peak.mean_throughput_tasks_per_second,
        "peak_speedup": peak.speedup_vs_one_worker,
        "first_sub_10_percent_gain_at_workers": saturation,
        "interpretation": (
            "worker scaling is saturated at the measured control-plane/database boundary"
            if saturation is not None
            else "throughput continued to improve by at least 10% at every measured step"
        ),
    }


class BenchmarkCampaign:
    """Run isolated scale samples and one process-kill recovery measurement."""

    def __init__(
        self,
        project_directory: Path,
        *,
        worker_counts: list[int],
        task_count: int,
        repeats: int,
        warmup_tasks: int,
        build: bool = True,
        include_recovery: bool = True,
    ) -> None:
        if not worker_counts or worker_counts[0] != 1:
            raise ValueError("Worker counts must start with a one-worker baseline")
        if any(count < 1 for count in worker_counts) or worker_counts != sorted(set(worker_counts)):
            raise ValueError("Worker counts must be unique, sorted positive integers")
        if task_count < 1 or repeats < 1 or warmup_tasks < 1:
            raise ValueError("Task count, repeats, and warmup size must be positive")
        self.project_directory = project_directory.resolve()
        self.base_compose = Compose(self.project_directory, reliability=False)
        self.compose = Compose(
            self.project_directory,
            reliability=False,
            additional_files=[self.project_directory / "benchmarks" / "compose.yaml"],
        )
        self.api = HttpClient("http://localhost:8000", timeout=30)
        self.worker_counts = worker_counts
        self.task_count = task_count
        self.repeats = repeats
        self.warmup_tasks = warmup_tasks
        self.build = build
        self.include_recovery = include_recovery

    def run(self) -> BenchmarkReport:
        started_at = datetime.now().astimezone().isoformat()
        started = time.monotonic()
        samples: list[BenchmarkSample] = []
        recovery: RecoveryBenchmark | None = None
        try:
            self.setup()
            measured_definition = self._create_definition("scale", self.task_count)
            warmup_definition = self._create_definition("warmup", self.warmup_tasks)
            for worker_count in self.worker_counts:
                self._scale_workers(worker_count)
                self._run_workflow(warmup_definition, self.warmup_tasks)
                for repetition in range(1, self.repeats + 1):
                    print(
                        f"[benchmark] workers={worker_count} "
                        f"repetition={repetition}/{self.repeats}",
                        flush=True,
                    )
                    samples.append(
                        self._measure_sample(
                            measured_definition,
                            worker_count=worker_count,
                            repetition=repetition,
                        )
                    )
            if self.include_recovery:
                recovery = self._measure_recovery()
        finally:
            self.cleanup()

        aggregates = aggregate_samples(samples)
        return BenchmarkReport(
            schema_version=2,
            started_at=started_at,
            finished_at=datetime.now().astimezone().isoformat(),
            duration_seconds=round(time.monotonic() - started, 3),
            status="passed",
            configuration={
                "worker_counts": self.worker_counts,
                "worker_capacity": 4,
                "task_count_per_sample": self.task_count,
                "repeats": self.repeats,
                "warmup_tasks": self.warmup_tasks,
                "handler": "noop",
                "workflow_shape": "independent_roots",
                "poll_interval_seconds": 0.05,
            },
            environment=self._environment(),
            samples=samples,
            aggregates=aggregates,
            recovery=recovery,
            analysis=analyze_scaling(aggregates),
        )

    def setup(self) -> None:
        self.compose.run("config", "--quiet")
        services = [
            "api",
            "scheduler",
            "dispatcher",
            "reaper",
            "retry-scheduler",
            "benchmark-worker",
        ]
        arguments = ["up"]
        if self.build:
            arguments.append("--build")
        arguments.extend(["-d", *services])
        self.compose.run(*arguments, timeout=600)
        self.base_compose.run("stop", "worker-1", "worker-2", timeout=90, check=False)
        self._wait_ready()
        self._scale_workers(1)

    def cleanup(self) -> None:
        self.compose.run("stop", "benchmark-worker", timeout=90, check=False)
        self.base_compose.run("start", "worker-1", "worker-2", timeout=120, check=False)

    def _create_definition(self, label: str, task_count: int) -> str:
        _, raw = self.api.post(
            "/v1/workflow-definitions",
            {
                "name": f"benchmark_{label}_{uuid4().hex[:10]}",
                "description": "Generated reproducible performance workload",
                "tasks": [
                    {"id": f"task_{index:05d}", "handler": "noop"} for index in range(task_count)
                ],
            },
            expected={201},
        )
        return str(cast(JsonObject, raw)["id"])

    def _run_workflow(
        self, definition_id: str, expected_tasks: int
    ) -> tuple[str, list[JsonObject]]:
        _, raw = self.api.post(
            "/v1/workflow-runs",
            {
                "workflow_definition_id": definition_id,
                "tenant_id": str(uuid4()),
                "input": {"benchmark": True},
            },
            expected={201},
        )
        run_id = str(cast(JsonObject, raw)["workflow_run_id"])

        def terminal() -> JsonObject | None:
            _, body = self.api.get(f"/v1/workflow-runs/{run_id}")
            run = cast(JsonObject, body)
            if run["status"] == "SUCCEEDED":
                return run
            if run["status"] in {"FAILED", "CANCELLED"}:
                raise BenchmarkFailure(f"Benchmark workflow {run_id} failed: {run}")
            return None

        wait_for(
            f"benchmark workflow {run_id}",
            terminal,
            timeout=max(60, expected_tasks / 2),
            interval=0.05,
        )
        _, raw_events = self.api.get(f"/v1/workflow-runs/{run_id}/events")
        events = cast(list[JsonObject], raw_events)
        succeeded = sum(event["event_type"] == "TASK_SUCCEEDED" for event in events)
        if succeeded != expected_tasks:
            raise BenchmarkFailure(
                f"Workflow {run_id} expected {expected_tasks} successes, found {succeeded}"
            )
        return run_id, events

    def _measure_sample(
        self,
        definition_id: str,
        *,
        worker_count: int,
        repetition: int,
    ) -> BenchmarkSample:
        sampler = DockerResourceSampler(self.project_directory)
        sampler.start()
        started = time.monotonic()
        try:
            run_id, events = self._run_workflow(definition_id, self.task_count)
            client_wall = time.monotonic() - started
        finally:
            resource_usage = sampler.stop()
        server_wall, raw = extract_run_timings(events)
        if server_wall <= 0:
            raise BenchmarkFailure("Server-side workflow duration was not positive")
        return BenchmarkSample(
            worker_count=worker_count,
            repetition=repetition,
            task_count=self.task_count,
            client_wall_seconds=round(client_wall, 6),
            server_wall_seconds=round(server_wall, 6),
            throughput_tasks_per_second=round(self.task_count / server_wall, 3),
            latencies={name: summarize(values) for name, values in raw.items()},
            raw_latencies_ms={
                name: [round(value, 3) for value in values] for name, values in raw.items()
            },
            workflow_run_id=run_id,
            queue_depth_series=extract_queue_depth_series(events),
            resource_usage=resource_usage,
        )

    def _measure_recovery(self) -> RecoveryBenchmark:
        self._scale_workers(1)
        _, raw_definition = self.api.post(
            "/v1/workflow-definitions",
            {
                "name": f"benchmark_recovery_{uuid4().hex[:10]}",
                "tasks": [
                    {
                        "id": "interrupted",
                        "handler": "sleep",
                        "timeout_seconds": 30,
                        "max_attempts": 3,
                        "retry_base_seconds": 1,
                        "retry_max_seconds": 1,
                        "retry_jitter_ratio": 0,
                        "configuration": {"seconds": 6},
                    }
                ],
            },
            expected={201},
        )
        definition_id = str(cast(JsonObject, raw_definition)["id"])
        _, raw_run = self.api.post(
            "/v1/workflow-runs",
            {
                "workflow_definition_id": definition_id,
                "tenant_id": str(uuid4()),
                "input": {"benchmark": "recovery"},
            },
            expected={201},
        )
        run_id = str(cast(JsonObject, raw_run)["workflow_run_id"])

        def running_task() -> JsonObject | None:
            _, body = self.api.get(f"/v1/workflow-runs/{run_id}/tasks")
            tasks = cast(list[JsonObject], body)
            return tasks[0] if tasks and tasks[0]["status"] == "RUNNING" else None

        task = wait_for("recovery task claim", running_task, timeout=20, interval=0.05)
        task_run_id = str(task["task_run_id"])
        kill_started = time.monotonic()
        self.compose.run("kill", "-s", "SIGKILL", "benchmark-worker", timeout=30)
        self.compose.run("start", "benchmark-worker", timeout=60)
        run_id_result, events = self._wait_existing_workflow(run_id, expected_tasks=1, timeout=45)
        kill_to_success = time.monotonic() - kill_started
        _, raw_attempts = self.api.get(f"/v1/task-runs/{task_run_id}/attempts")
        attempts = cast(list[JsonObject], raw_attempts)
        statuses = [str(attempt["status"]) for attempt in attempts]
        expired = next(
            parse_timestamp(event["timestamp"])
            for event in events
            if event["event_type"] == "TASK_LEASE_EXPIRED"
        )
        claims = [
            parse_timestamp(event["timestamp"])
            for event in events
            if event["event_type"] == "TASK_CLAIMED"
        ]
        if statuses != ["ABANDONED", "SUCCEEDED"] or len(claims) != 2:
            raise BenchmarkFailure(f"Recovery attempts were not fenced and retried: {statuses}")
        return RecoveryBenchmark(
            workflow_run_id=run_id_result,
            kill_to_success_seconds=round(kill_to_success, 3),
            lease_expired_to_reclaim_ms=round(duration_ms(expired, claims[1]), 3),
            attempt_statuses=statuses,
            recovered=True,
        )

    def _wait_existing_workflow(
        self,
        run_id: str,
        *,
        expected_tasks: int,
        timeout: float,
    ) -> tuple[str, list[JsonObject]]:
        def terminal() -> JsonObject | None:
            _, body = self.api.get(f"/v1/workflow-runs/{run_id}")
            run = cast(JsonObject, body)
            if run["status"] == "SUCCEEDED":
                return run
            if run["status"] in {"FAILED", "CANCELLED"}:
                raise BenchmarkFailure(f"Recovery workflow failed: {run}")
            return None

        wait_for(f"recovery workflow {run_id}", terminal, timeout=timeout, interval=0.1)
        _, raw_events = self.api.get(f"/v1/workflow-runs/{run_id}/events")
        events = cast(list[JsonObject], raw_events)
        if sum(event["event_type"] == "TASK_SUCCEEDED" for event in events) != expected_tasks:
            raise BenchmarkFailure("Recovery workflow has an invalid terminal history")
        return run_id, events

    def _scale_workers(self, worker_count: int) -> None:
        self.compose.run(
            "up",
            "-d",
            "--scale",
            f"benchmark-worker={worker_count}",
            "benchmark-worker",
            timeout=240,
        )

        def scaled() -> bool | None:
            output = self.compose.run(
                "ps", "-q", "--status", "running", "benchmark-worker", check=False
            )
            return True if len(output.splitlines()) == worker_count else None

        wait_for(f"{worker_count} benchmark workers", scaled, timeout=45)

    def _wait_ready(self) -> None:
        def ready() -> bool | None:
            status, body = self.api.get("/ready", expected={200, 503})
            return True if status == 200 and cast(JsonObject, body)["status"] == "ready" else None

        wait_for("API readiness", ready, timeout=45)

    def _environment(self) -> JsonObject:
        docker_version = self._json_command(["docker", "version", "--format", "{{json .Server}}"])
        docker_info = self._json_command(["docker", "info", "--format", "{{json .}}"])
        revision = self._text_command(["git", "rev-parse", "HEAD"]) or "uncommitted"
        return {
            "platform": platform.platform(),
            "machine": platform.machine(),
            "python": sys.version.split()[0],
            "git_revision": revision,
            "docker_server": docker_version,
            "docker_resources": {
                "cpus": docker_info.get("NCPU"),
                "memory_bytes": docker_info.get("MemTotal"),
                "operating_system": docker_info.get("OperatingSystem"),
                "architecture": docker_info.get("Architecture"),
            },
            "postgres_image": "postgres:17-alpine",
            "redis_image": "redis:7.4-alpine",
        }

    def _json_command(self, command: list[str]) -> JsonObject:
        output = self._text_command(command)
        return cast(JsonObject, json.loads(output)) if output else {}

    def _text_command(self, command: list[str]) -> str:
        result = subprocess.run(
            command,
            cwd=self.project_directory,
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
        return result.stdout.strip() if result.returncode == 0 else ""


def report_csv(report: BenchmarkReport) -> str:
    output = io.StringIO()
    writer = csv.writer(output, lineterminator="\n")
    writer.writerow(
        [
            "workers",
            "samples",
            "tasks_per_sample",
            "throughput_mean_tasks_s",
            "throughput_mean_workflows_s",
            "throughput_min_tasks_s",
            "throughput_max_tasks_s",
            "speedup",
            "efficiency",
            "postgres_cpu_mean_percent",
            "redis_cpu_mean_percent",
            "worker_cpu_mean_per_container_percent",
            "worker_memory_peak_mb",
            "scheduling_p95_ms",
            "queue_p95_ms",
            "execution_p95_ms",
            "end_to_end_p95_ms",
        ]
    )
    for aggregate in report.aggregates:
        writer.writerow(
            [
                aggregate.worker_count,
                aggregate.sample_count,
                aggregate.task_count_per_sample,
                aggregate.mean_throughput_tasks_per_second,
                aggregate.mean_throughput_workflows_per_second,
                aggregate.minimum_throughput_tasks_per_second,
                aggregate.maximum_throughput_tasks_per_second,
                aggregate.speedup_vs_one_worker,
                aggregate.scaling_efficiency,
                aggregate.postgres_cpu_mean_percent,
                aggregate.redis_cpu_mean_percent,
                aggregate.worker_cpu_mean_per_container_percent,
                aggregate.worker_memory_peak_mb,
                aggregate.scheduling_latency.p95_ms,
                aggregate.queue_latency.p95_ms,
                aggregate.execution_latency.p95_ms,
                aggregate.end_to_end_latency.p95_ms,
            ]
        )
    return output.getvalue()


def report_markdown(report: BenchmarkReport) -> str:
    lines = [
        "# Resilio benchmark result",
        "",
        f"Generated: `{report.finished_at}`",
        "",
        "| Workers | Mean tasks/s | Workflows/s | Speedup | Efficiency | Scheduling p95 | "
        "Queue p95 | Execution p95 | End-to-end p95 |",
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for aggregate in report.aggregates:
        lines.append(
            "| "
            f"{aggregate.worker_count} | "
            f"{aggregate.mean_throughput_tasks_per_second:.3f} | "
            f"{aggregate.mean_throughput_workflows_per_second:.3f} | "
            f"{aggregate.speedup_vs_one_worker:.3f}x | "
            f"{aggregate.scaling_efficiency:.3f} | "
            f"{aggregate.scheduling_latency.p95_ms:.3f} ms | "
            f"{aggregate.queue_latency.p95_ms:.3f} ms | "
            f"{aggregate.execution_latency.p95_ms:.3f} ms | "
            f"{aggregate.end_to_end_latency.p95_ms:.3f} ms |"
        )
    lines.extend(
        [
            "",
            f"Analysis: {report.analysis['interpretation']}.",
            "",
            "## Mean sampled resources",
            "",
            "| Workers | PostgreSQL CPU | Redis CPU | Worker CPU/container | "
            "Worker peak memory/container |",
            "|---:|---:|---:|---:|---:|",
        ]
    )
    for aggregate in report.aggregates:
        lines.append(
            "| "
            f"{aggregate.worker_count} | "
            f"{aggregate.postgres_cpu_mean_percent:.3f}% | "
            f"{aggregate.redis_cpu_mean_percent:.3f}% | "
            f"{aggregate.worker_cpu_mean_per_container_percent:.3f}% | "
            f"{aggregate.worker_memory_peak_mb:.3f} MB |"
        )
    lines.append("")
    if report.recovery is not None:
        lines.extend(
            [
                "## Crash recovery",
                "",
                f"- Kill-to-success: `{report.recovery.kill_to_success_seconds:.3f} s`",
                "- Lease-expiry-to-reclaim: "
                f"`{report.recovery.lease_expired_to_reclaim_ms:.3f} ms`",
                f"- Attempts: `{' -> '.join(report.recovery.attempt_statuses)}`",
                "",
            ]
        )
    lines.extend(
        [
            "Raw per-task samples and queue-depth time series are retained in the "
            "adjacent JSON report.",
            "Adjacent SVG charts show worker throughput, p95 latency, queue depth, "
            "and crash recovery.",
        ]
    )
    return "\n".join(lines) + "\n"


def line_chart_svg(
    title: str,
    x_label: str,
    y_label: str,
    points: list[tuple[float, float]],
) -> str:
    """Render a dependency-free SVG line chart from measured points."""

    if not points:
        raise BenchmarkFailure("Cannot render a chart without points")
    width, height = 720, 400
    left, right, top, bottom = 82, 28, 52, 64
    plot_width = width - left - right
    plot_height = height - top - bottom
    x_values = [point[0] for point in points]
    y_values = [point[1] for point in points]
    x_min, x_max = min(x_values), max(x_values)
    y_min, y_max = min(0.0, min(y_values)), max(y_values)
    if x_min == x_max:
        x_max = x_min + 1
    if y_min == y_max:
        y_max = y_min + 1

    def x_position(value: float) -> float:
        return left + (value - x_min) / (x_max - x_min) * plot_width

    def y_position(value: float) -> float:
        return top + (y_max - value) / (y_max - y_min) * plot_height

    coordinates = " ".join(f"{x_position(x):.2f},{y_position(y):.2f}" for x, y in points)
    circles = "".join(
        f'<circle cx="{x_position(x):.2f}" cy="{y_position(y):.2f}" r="3.5" />' for x, y in points
    )
    label_step = max(1, len(points) // 6)
    labelled_points = [
        point
        for index, point in enumerate(points)
        if index % label_step == 0 or index == len(points) - 1
    ]
    labels = "".join(
        f'<text x="{x_position(x):.2f}" y="{height - 38}" text-anchor="middle">{x:g}</text>'
        for x, _ in labelled_points
    )
    return (
        '<svg xmlns="http://www.w3.org/2000/svg" role="img" '
        f'aria-label="{html.escape(title)}" viewBox="0 0 {width} {height}">'
        "<style>text{font:14px system-ui;fill:#263238}.title{font-size:20px;font-weight:700}"
        ".axis{stroke:#607d8b;stroke-width:1}.series{fill:none;stroke:#1565c0;"
        "stroke-width:3}circle{fill:#ff8f00}</style>"
        f'<text class="title" x="{width / 2}" y="28" text-anchor="middle">'
        f"{html.escape(title)}</text>"
        f'<line class="axis" x1="{left}" y1="{top}" x2="{left}" y2="{height - bottom}" />'
        f'<line class="axis" x1="{left}" y1="{height - bottom}" x2="{width - right}" '
        f'y2="{height - bottom}" />'
        f'<polyline class="series" points="{coordinates}" />{circles}{labels}'
        f'<text x="{width / 2}" y="{height - 8}" text-anchor="middle">'
        f"{html.escape(x_label)}</text>"
        f'<text transform="translate(18 {height / 2}) rotate(-90)" text-anchor="middle">'
        f"{html.escape(y_label)}</text>"
        f'<text x="{left - 8}" y="{top + 5}" text-anchor="end">{y_max:.1f}</text>'
        f'<text x="{left - 8}" y="{height - bottom + 5}" text-anchor="end">'
        f"{y_min:.1f}</text></svg>\n"
    )


def report_charts(report: BenchmarkReport) -> dict[str, str]:
    """Build the four required benchmark visualizations."""

    throughput = [
        (float(aggregate.worker_count), aggregate.mean_throughput_tasks_per_second)
        for aggregate in report.aggregates
    ]
    latency = [
        (float(aggregate.worker_count), aggregate.end_to_end_latency.p95_ms)
        for aggregate in report.aggregates
    ]
    representative = next(
        (
            sample
            for sample in report.samples
            if sample.worker_count == 1 and sample.queue_depth_series
        ),
        None,
    )
    if representative is None or representative.queue_depth_series is None:
        raise BenchmarkFailure("A one-worker queue-depth series is required for charts")
    queue_points = [
        (point.elapsed_ms / 1_000, float(point.depth))
        for point in representative.queue_depth_series
    ]
    charts = {
        "throughput": line_chart_svg(
            "Workers vs throughput", "Worker containers", "Tasks / second", throughput
        ),
        "latency": line_chart_svg(
            "Workers vs p95 task latency",
            "Worker containers",
            "End-to-end p95 (ms)",
            latency,
        ),
        "queue-depth": line_chart_svg(
            "Queue depth over time (one-worker sample)",
            "Elapsed seconds",
            "Queued tasks",
            queue_points,
        ),
    }
    if report.recovery is not None:
        charts["recovery"] = line_chart_svg(
            "Worker failure recovery",
            "Recovery phase",
            "Elapsed milliseconds",
            [
                (1, report.recovery.lease_expired_to_reclaim_ms),
                (2, report.recovery.kill_to_success_seconds * 1_000),
            ],
        )
    return charts


def parse_args(arguments: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Resilio scale and recovery benchmarks")
    parser.add_argument("--project-directory", type=Path, default=Path.cwd())
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("benchmarks/results/latest.json"),
    )
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8, 16])
    parser.add_argument("--task-count", type=int, default=400)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--warmup-tasks", type=int, default=16)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--skip-recovery", action="store_true")
    return parser.parse_args(arguments)


def main(arguments: list[str] | None = None) -> int:
    args = parse_args(arguments)
    campaign = BenchmarkCampaign(
        args.project_directory,
        worker_counts=args.workers,
        task_count=args.task_count,
        repeats=args.repeats,
        warmup_tasks=args.warmup_tasks,
        build=not args.skip_build,
        include_recovery=not args.skip_recovery,
    )
    report = campaign.run()
    output = args.output
    if not output.is_absolute():
        output = args.project_directory / output
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(report.to_json())
    output.with_suffix(".csv").write_text(report_csv(report))
    output.with_suffix(".md").write_text(report_markdown(report))
    for chart_name, svg in report_charts(report).items():
        output.with_name(f"{output.stem}-{chart_name}.svg").write_text(svg)
    print(report_markdown(report), end="")
    print(f"[benchmark] raw report: {output}", flush=True)
    return 0
