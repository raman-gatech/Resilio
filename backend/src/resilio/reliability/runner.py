"""Deterministic Docker Compose fault injection with durable assertions."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

JsonObject = dict[str, Any]

WORKER_1_ID = "10000000-0000-0000-0000-000000000001"
WORKER_2_ID = "20000000-0000-0000-0000-000000000002"
TERMINAL_RUN_STATES = {"SUCCEEDED", "FAILED", "CANCELLED"}


class ReliabilityFailure(AssertionError):
    """A live fault scenario violated its expected recovery invariant."""


@dataclass(frozen=True)
class ScenarioResult:
    """Machine-readable outcome of one isolated fault scenario."""

    name: str
    status: str
    started_at: str
    duration_seconds: float
    evidence: JsonObject = field(default_factory=dict)
    error: str | None = None


@dataclass(frozen=True)
class CampaignReport:
    """Complete environment and scenario evidence for one campaign run."""

    schema_version: int
    started_at: str
    finished_at: str
    duration_seconds: float
    status: str
    scenarios: list[ScenarioResult]
    environment: JsonObject

    def to_json(self) -> str:
        return json.dumps(asdict(self), indent=2, sort_keys=True) + "\n"


class Compose:
    """Small checked subprocess boundary around Docker Compose."""

    def __init__(
        self,
        project_directory: Path,
        *,
        reliability: bool = True,
        additional_files: Sequence[Path] = (),
    ) -> None:
        self.project_directory = project_directory.resolve()
        self.base_file = self.project_directory / "compose.yaml"
        self.override_file = self.project_directory / "reliability" / "compose.yaml"
        self._files = [self.base_file]
        if reliability:
            self._files.append(self.override_file)
        self._files.extend(path.resolve() for path in additional_files)

    def command(self, *arguments: str) -> list[str]:
        command = ["docker", "compose"]
        for compose_file in self._files:
            command.extend(["-f", str(compose_file)])
        command.extend(arguments)
        return command

    def run(
        self,
        *arguments: str,
        timeout: float = 180,
        check: bool = True,
    ) -> str:
        result = subprocess.run(
            self.command(*arguments),
            cwd=self.project_directory,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if check and result.returncode != 0:
            output = (result.stdout + "\n" + result.stderr).strip()
            raise ReliabilityFailure(
                f"Command failed ({result.returncode}): {' '.join(self.command(*arguments))}\n"
                f"{output[-4_000:]}"
            )
        return result.stdout.strip()


class HttpClient:
    """Dependency-free JSON HTTP client with explicit expected statuses."""

    def __init__(self, base_url: str, *, timeout: float = 5) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        payload: JsonObject | None = None,
        *,
        expected: set[int] | None = None,
    ) -> tuple[int, Any]:
        accepted = expected or {200}
        data = json.dumps(payload).encode() if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        request = Request(
            f"{self.base_url}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        try:
            with urlopen(request, timeout=self.timeout) as response:
                status = response.status
                body = response.read()
        except HTTPError as error:
            status = error.code
            body = error.read()
        if status not in accepted:
            raise ReliabilityFailure(
                f"{method} {path} returned {status}; expected {sorted(accepted)}: "
                f"{body.decode(errors='replace')[:2_000]}"
            )
        if not body:
            return status, None
        return status, json.loads(body)

    def get(self, path: str, *, expected: set[int] | None = None) -> tuple[int, Any]:
        return self.request("GET", path, expected=expected)

    def post(
        self,
        path: str,
        payload: JsonObject,
        *,
        expected: set[int] | None = None,
    ) -> tuple[int, Any]:
        return self.request("POST", path, payload, expected=expected)

    def delete(self, path: str, *, expected: set[int] | None = None) -> tuple[int, Any]:
        return self.request("DELETE", path, expected=expected)


def utc_now() -> str:
    return datetime.now(UTC).isoformat()


def wait_for[T](
    description: str,
    predicate: Callable[[], T | None],
    *,
    timeout: float = 45,
    interval: float = 0.25,
) -> T:
    """Poll a fallible live condition until it returns a non-None value."""

    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = predicate()
            if value is not None:
                return value
        except (HTTPError, URLError, OSError, ReliabilityFailure) as error:
            last_error = error
        time.sleep(interval)
    suffix = f"; last error: {last_error}" if last_error is not None else ""
    raise ReliabilityFailure(f"Timed out waiting for {description}{suffix}")


def assert_contiguous_sequences(events: Sequence[JsonObject]) -> None:
    sequences = [int(event["sequence"]) for event in events]
    if sequences != list(range(len(events))):
        raise ReliabilityFailure(f"Execution event sequence is not contiguous: {sequences}")


def event_counts(events: Sequence[JsonObject]) -> Counter[str]:
    return Counter(str(event["event_type"]) for event in events)


def assert_exactly_once_success(
    tasks: Sequence[JsonObject],
    events: Sequence[JsonObject],
) -> None:
    """Prove each task was claimed and succeeded once with no terminal failure."""

    if not tasks or any(task["status"] != "SUCCEEDED" for task in tasks):
        raise ReliabilityFailure(f"Tasks did not all succeed: {tasks}")
    counts_by_task: dict[str, Counter[str]] = {
        str(task["task_run_id"]): Counter() for task in tasks
    }
    for event in events:
        task_run_id = event.get("task_run_id")
        if task_run_id is not None and str(task_run_id) in counts_by_task:
            counts_by_task[str(task_run_id)][str(event["event_type"])] += 1
    for task_run_id, counts in counts_by_task.items():
        if counts["TASK_CLAIMED"] != 1 or counts["TASK_SUCCEEDED"] != 1:
            raise ReliabilityFailure(
                f"Task {task_run_id} was not exactly-once claimed/succeeded: {dict(counts)}"
            )
        if counts["TASK_FAILED"] or counts["TASK_DEAD_LETTERED"]:
            raise ReliabilityFailure(f"Task {task_run_id} has terminal failure events")


class FaultCampaign:
    """Drive real services through known faults and assert durable recovery."""

    scenario_names = (
        "scheduler_termination",
        "dispatcher_termination",
        "worker_termination",
        "duplicate_delivery",
        "network_latency",
        "redis_interruption",
        "database_contention",
    )

    def __init__(
        self,
        project_directory: Path,
        *,
        api_url: str = "http://localhost:8000",
        toxiproxy_url: str = "http://localhost:8474",
        build: bool = True,
        keep_topology: bool = False,
    ) -> None:
        self.project_directory = project_directory.resolve()
        self.compose = Compose(self.project_directory)
        self.base_compose = Compose(self.project_directory, reliability=False)
        self.api = HttpClient(api_url)
        self.toxiproxy = HttpClient(toxiproxy_url)
        self.build = build
        self.keep_topology = keep_topology

    def run(self, selected: Sequence[str] | None = None) -> CampaignReport:
        chosen = list(selected or self.scenario_names)
        unknown = set(chosen) - set(self.scenario_names)
        if unknown:
            raise ValueError(f"Unknown reliability scenarios: {sorted(unknown)}")

        campaign_started = time.monotonic()
        started_at = utc_now()
        results: list[ScenarioResult] = []
        try:
            self.setup()
            for name in chosen:
                results.append(self._run_scenario(name))
        finally:
            if not self.keep_topology:
                self.restore_topology()

        passed = all(result.status == "passed" for result in results)
        return CampaignReport(
            schema_version=1,
            started_at=started_at,
            finished_at=utc_now(),
            duration_seconds=round(time.monotonic() - campaign_started, 3),
            status="passed" if passed else "failed",
            scenarios=results,
            environment={
                "compose_project": "resilio",
                "toxiproxy_version": "2.12.0",
                "scenario_count": len(results),
            },
        )

    def setup(self) -> None:
        """Start the fault topology and route queue traffic through Toxiproxy."""

        self.compose.run("config", "--quiet")
        self.compose.run("up", "-d", "postgres", "redis", "toxiproxy", timeout=240)
        wait_for(
            "Toxiproxy API",
            lambda: self._toxiproxy_ready(),
            timeout=30,
        )
        self._reset_proxy()
        arguments = ["up"]
        if self.build:
            arguments.append("--build")
        arguments.extend(
            [
                "-d",
                "api",
                "scheduler",
                "dispatcher",
                "reaper",
                "retry-scheduler",
                "worker-1",
                "worker-2",
            ]
        )
        self.compose.run(*arguments, timeout=600)
        self._wait_ready()
        self._ensure_core_services()

    def restore_topology(self) -> None:
        """Best-effort cleanup that leaves the normal development stack usable."""

        try:
            self._remove_latency()
        except Exception:
            pass
        for service in ("redis", "scheduler", "dispatcher", "worker-1", "worker-2"):
            try:
                self.compose.run("start", service, timeout=60, check=False)
            except Exception:
                pass
        try:
            self.compose.run(
                "up",
                "-d",
                "--scale",
                "scheduler=1",
                "--scale",
                "dispatcher=1",
                "scheduler",
                "dispatcher",
                timeout=180,
                check=False,
            )
            self.base_compose.run(
                "up",
                "-d",
                "--force-recreate",
                "dispatcher",
                "worker-1",
                "worker-2",
                timeout=240,
                check=False,
            )
            self.compose.run("stop", "toxiproxy", timeout=60, check=False)
        except Exception:
            pass

    def _run_scenario(self, name: str) -> ScenarioResult:
        started_at = utc_now()
        started = time.monotonic()
        print(f"[reliability] RUN  {name}", flush=True)
        evidence: JsonObject = {}
        error_text: str | None = None
        try:
            self._recover_between_scenarios()
            scenario = cast(Callable[[], JsonObject], getattr(self, f"_{name}"))
            evidence = scenario()
            status = "passed"
        except Exception as error:
            status = "failed"
            error_text = f"{type(error).__name__}: {error}"
        finally:
            try:
                self._recover_between_scenarios()
            except Exception as recovery_error:
                status = "failed"
                recovery_text = f"cleanup failed: {type(recovery_error).__name__}: {recovery_error}"
                error_text = f"{error_text}; {recovery_text}" if error_text else recovery_text
        duration = round(time.monotonic() - started, 3)
        print(f"[reliability] {status.upper():4} {name} ({duration:.3f}s)", flush=True)
        return ScenarioResult(
            name=name,
            status=status,
            started_at=started_at,
            duration_seconds=duration,
            evidence=evidence,
            error=error_text,
        )

    def _scheduler_termination(self) -> JsonObject:
        run_id = self._submit(
            "scheduler_termination",
            [
                {
                    "id": "root",
                    "handler": "sleep",
                    "configuration": {"seconds": 2},
                },
                {
                    "id": "after_restart",
                    "handler": "noop",
                    "depends_on": ["root"],
                },
            ],
        )
        self._wait_task(run_id, {"RUNNING"})
        self._hard_stop("scheduler")
        ready = self._wait_task(run_id, {"READY"}, timeout=15)
        if ready["task_key"] != "after_restart" or int(ready["attempt_count"]) != 0:
            raise ReliabilityFailure("Downstream state was not durably preserved after crash")
        self.compose.run("start", "scheduler")
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=45)
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        return self._standard_evidence(run_id, run, tasks, events)

    def _dispatcher_termination(self) -> JsonObject:
        self._hard_stop("dispatcher")
        run_id = self._submit(
            "dispatcher_termination",
            [{"id": "only", "handler": "noop"}],
        )
        queued = self._wait_task(run_id, {"QUEUED"})
        if int(queued["attempt_count"]) != 0:
            raise ReliabilityFailure("Task was claimed while the dispatcher was stopped")
        self.compose.run("start", "dispatcher")
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=45)
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        return self._standard_evidence(run_id, run, tasks, events)

    def _worker_termination(self) -> JsonObject:
        self.compose.run("stop", "worker-2")
        run_id = self._submit(
            "worker_termination",
            [
                {
                    "id": "interruptible",
                    "handler": "sleep",
                    "timeout_seconds": 30,
                    "max_attempts": 3,
                    "retry_base_seconds": 1,
                    "retry_max_seconds": 1,
                    "retry_jitter_ratio": 0,
                    "configuration": {"seconds": 6},
                }
            ],
        )
        running = self._wait_task(run_id, {"RUNNING"}, assigned_worker_id=WORKER_1_ID)
        task_run_id = str(running["task_run_id"])
        self._hard_stop("worker-1")
        self.compose.run("start", "worker-2")
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=45)
        tasks, events = self._tasks_events(run_id)
        _, raw_attempts = self.api.get(f"/v1/task-runs/{task_run_id}/attempts")
        attempts = cast(list[JsonObject], raw_attempts)
        statuses = [str(attempt["status"]) for attempt in attempts]
        counts = event_counts(events)
        if statuses != ["ABANDONED", "SUCCEEDED"]:
            raise ReliabilityFailure(f"Expected abandoned then successful attempts: {statuses}")
        if counts["TASK_LEASE_EXPIRED"] != 1 or counts["TASK_SUCCEEDED"] != 1:
            raise ReliabilityFailure(f"Unexpected worker recovery history: {dict(counts)}")
        evidence = self._standard_evidence(run_id, run, tasks, events)
        evidence.update(
            {
                "killed_worker_id": WORKER_1_ID,
                "recovery_worker_id": WORKER_2_ID,
                "attempt_statuses": statuses,
            }
        )
        return evidence

    def _duplicate_delivery(self) -> JsonObject:
        self.compose.run("stop", "worker-1", "worker-2")
        run_id = self._submit(
            "duplicate_delivery",
            [{"id": "only", "handler": "noop"}],
        )
        task = self._wait_task(run_id, {"QUEUED"})
        task_run_id = str(task["task_run_id"])
        wait_for(
            "the original Redis publication",
            lambda: True if self._redis_stream_length() >= 1 else None,
            timeout=20,
        )
        self.compose.run(
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "XADD",
            "resilio:tasks",
            "*",
            "task_run_id",
            task_run_id,
        )
        self.compose.run("start", "worker-1", "worker-2")
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=30)
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        wait_for(
            "duplicate delivery acknowledgement",
            lambda: True if self._redis_pending_count() == 0 else None,
            timeout=20,
        )
        evidence = self._standard_evidence(run_id, run, tasks, events)
        evidence.update({"injected_messages": 1, "pending_after_recovery": 0})
        return evidence

    def _network_latency(self) -> JsonObject:
        self._add_latency(milliseconds=750, jitter=100)
        started = time.monotonic()
        try:
            run_id = self._submit(
                "network_latency",
                [
                    {"id": "one", "handler": "noop"},
                    {"id": "two", "handler": "noop", "depends_on": ["one"]},
                    {"id": "three", "handler": "noop", "depends_on": ["two"]},
                ],
            )
            run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=60)
        finally:
            self._remove_latency()
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        evidence = self._standard_evidence(run_id, run, tasks, events)
        evidence.update(
            {
                "latency_ms": 750,
                "jitter_ms": 100,
                "workflow_wall_seconds": round(time.monotonic() - started, 3),
            }
        )
        return evidence

    def _redis_interruption(self) -> JsonObject:
        self.compose.run("stop", "redis")
        run_id = self._submit(
            "redis_interruption",
            [{"id": "only", "handler": "noop"}],
        )
        queued = self._wait_task(run_id, {"QUEUED"}, timeout=20)
        ready_status, ready_body = self.api.get("/ready", expected={503})
        if ready_status != 503 or cast(JsonObject, ready_body)["status"] != "not_ready":
            raise ReliabilityFailure("API readiness did not expose the Redis interruption")
        if int(queued["attempt_count"]) != 0:
            raise ReliabilityFailure("Redis-interrupted task was unexpectedly claimed")
        self.compose.run("start", "redis")
        self._wait_ready(timeout=30)
        self._ensure_core_services()
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=45)
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        evidence = self._standard_evidence(run_id, run, tasks, events)
        evidence.update({"readiness_during_fault": 503, "readiness_after_recovery": 200})
        return evidence

    def _database_contention(self) -> JsonObject:
        self.compose.run(
            "up",
            "-d",
            "--scale",
            "scheduler=2",
            "--scale",
            "dispatcher=2",
            "scheduler",
            "dispatcher",
            timeout=180,
        )
        task_count = 32
        run_id = self._submit(
            "database_contention",
            [{"id": f"root_{index:02d}", "handler": "noop"} for index in range(task_count)],
        )
        run = self._wait_run(run_id, {"SUCCEEDED"}, timeout=60)
        tasks, events = self._tasks_events(run_id)
        assert_contiguous_sequences(events)
        assert_exactly_once_success(tasks, events)
        queued_by_task = Counter(
            str(event["task_run_id"]) for event in events if event["event_type"] == "TASK_QUEUED"
        )
        if len(queued_by_task) != task_count or set(queued_by_task.values()) != {1}:
            raise ReliabilityFailure(f"Duplicate/missing queue transitions: {queued_by_task}")
        evidence = self._standard_evidence(run_id, run, tasks, events)
        evidence.update(
            {
                "scheduler_instances": 2,
                "dispatcher_instances": 2,
                "unique_queue_transitions": len(queued_by_task),
            }
        )
        return evidence

    def _submit(self, scenario: str, tasks: list[JsonObject]) -> str:
        suffix = uuid4().hex[:10]
        _, definition_body = self.api.post(
            "/v1/workflow-definitions",
            {"name": f"reliability_{scenario}_{suffix}", "tasks": tasks},
            expected={201},
        )
        definition = cast(JsonObject, definition_body)
        _, run_body = self.api.post(
            "/v1/workflow-runs",
            {
                "workflow_definition_id": definition["id"],
                "tenant_id": str(uuid4()),
                "input": {"reliability_scenario": scenario},
            },
            expected={201},
        )
        return str(cast(JsonObject, run_body)["workflow_run_id"])

    def _hard_stop(self, service: str) -> None:
        """Kill without cleanup, then suppress the restart policy until recovery."""

        self.compose.run("kill", "-s", "SIGKILL", service, timeout=30)
        self.compose.run("stop", service, timeout=30, check=False)

    def _wait_run(
        self,
        run_id: str,
        statuses: set[str],
        *,
        timeout: float = 45,
    ) -> JsonObject:
        def current() -> JsonObject | None:
            _, body = self.api.get(f"/v1/workflow-runs/{run_id}")
            run = cast(JsonObject, body)
            status = str(run["status"])
            if status in statuses:
                return run
            if status in TERMINAL_RUN_STATES:
                raise ReliabilityFailure(
                    f"Workflow {run_id} reached unexpected terminal state {status}"
                )
            return None

        return wait_for(f"workflow {run_id} in {sorted(statuses)}", current, timeout=timeout)

    def _wait_task(
        self,
        run_id: str,
        statuses: set[str],
        *,
        assigned_worker_id: str | None = None,
        timeout: float = 30,
    ) -> JsonObject:
        def current() -> JsonObject | None:
            _, body = self.api.get(f"/v1/workflow-runs/{run_id}/tasks")
            tasks = cast(list[JsonObject], body)
            for task in tasks:
                if task["status"] not in statuses:
                    continue
                if (
                    assigned_worker_id is not None
                    and task["assigned_worker_id"] != assigned_worker_id
                ):
                    continue
                return task
            return None

        return wait_for(f"task in {sorted(statuses)} for {run_id}", current, timeout=timeout)

    def _tasks_events(self, run_id: str) -> tuple[list[JsonObject], list[JsonObject]]:
        _, raw_tasks = self.api.get(f"/v1/workflow-runs/{run_id}/tasks")
        _, raw_events = self.api.get(f"/v1/workflow-runs/{run_id}/events")
        return cast(list[JsonObject], raw_tasks), cast(list[JsonObject], raw_events)

    @staticmethod
    def _standard_evidence(
        run_id: str,
        run: JsonObject,
        tasks: Sequence[JsonObject],
        events: Sequence[JsonObject],
    ) -> JsonObject:
        counts = event_counts(events)
        return {
            "workflow_run_id": run_id,
            "workflow_status": run["status"],
            "task_count": len(tasks),
            "event_count": len(events),
            "claimed_events": counts["TASK_CLAIMED"],
            "succeeded_events": counts["TASK_SUCCEEDED"],
        }

    def _recover_between_scenarios(self) -> None:
        self._remove_latency()
        self.compose.run("start", "redis", timeout=60, check=False)
        self.compose.run(
            "up",
            "-d",
            "--scale",
            "scheduler=1",
            "--scale",
            "dispatcher=1",
            "scheduler",
            "dispatcher",
            "reaper",
            "retry-scheduler",
            "worker-1",
            "worker-2",
            timeout=180,
        )
        self._wait_ready(timeout=30)
        self._ensure_core_services()
        wait_for(
            "an empty Redis pending list",
            lambda: True if self._redis_pending_count() == 0 else None,
            timeout=30,
        )

    def _ensure_core_services(self) -> None:
        required = {
            "api",
            "scheduler",
            "dispatcher",
            "reaper",
            "retry-scheduler",
            "worker-1",
            "worker-2",
        }

        def running() -> set[str] | None:
            output = self.compose.run("ps", "--services", "--status", "running", check=False)
            active = set(output.splitlines())
            return active if required <= active else None

        wait_for("all core services running", running, timeout=45)

    def _wait_ready(self, *, timeout: float = 45) -> None:
        def ready() -> bool | None:
            status, body = self.api.get("/ready", expected={200, 503})
            return True if status == 200 and cast(JsonObject, body)["status"] == "ready" else None

        wait_for("API dependency readiness", ready, timeout=timeout)

    def _toxiproxy_ready(self) -> bool | None:
        status, _ = self.toxiproxy.get("/version", expected={200})
        return True if status == 200 else None

    def _reset_proxy(self) -> None:
        self.toxiproxy.delete("/proxies/resilio-redis", expected={204, 404})
        self.toxiproxy.post(
            "/proxies",
            {
                "name": "resilio-redis",
                "listen": "0.0.0.0:6379",
                "upstream": "redis:6379",
                "enabled": True,
            },
            expected={201},
        )

    def _add_latency(self, *, milliseconds: int, jitter: int) -> None:
        self._remove_latency()
        self.toxiproxy.post(
            "/proxies/resilio-redis/toxics",
            {
                "name": "reliability-latency",
                "type": "latency",
                "stream": "downstream",
                "toxicity": 1.0,
                "attributes": {"latency": milliseconds, "jitter": jitter},
            },
            expected={200},
        )

    def _remove_latency(self) -> None:
        try:
            self.toxiproxy.delete(
                "/proxies/resilio-redis/toxics/reliability-latency",
                expected={204, 404},
            )
        except (HTTPError, URLError, OSError, ReliabilityFailure):
            pass

    def _redis_stream_length(self) -> int:
        output = self.compose.run(
            "exec", "-T", "redis", "redis-cli", "XLEN", "resilio:tasks", timeout=20
        )
        return int(output.splitlines()[-1])

    def _redis_pending_count(self) -> int:
        output = self.compose.run(
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "XPENDING",
            "resilio:tasks",
            "resilio-workers",
            timeout=20,
            check=False,
        )
        first_line = output.splitlines()[0] if output.splitlines() else "0"
        return int(first_line) if first_line.isdigit() else 0


def parse_args(arguments: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Resilio's live fault-injection campaign")
    parser.add_argument(
        "--project-directory",
        type=Path,
        default=Path.cwd(),
        help="Repository root containing compose.yaml",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=Path("artifacts/reliability/latest.json"),
        help="Machine-readable campaign report path",
    )
    parser.add_argument(
        "--scenario",
        action="append",
        choices=FaultCampaign.scenario_names,
        help="Run only this scenario; may be repeated",
    )
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--keep-topology", action="store_true")
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    args = parse_args(arguments)
    campaign = FaultCampaign(
        args.project_directory,
        build=not args.skip_build,
        keep_topology=args.keep_topology,
    )
    report = campaign.run(args.scenario)
    output = args.output
    if not output.is_absolute():
        output = args.project_directory / output
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(report.to_json())
    print(report.to_json(), end="")
    print(f"[reliability] report: {output}", flush=True)
    return 0 if report.status == "passed" else 1
