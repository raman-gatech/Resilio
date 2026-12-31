"""Deterministic DAG validation: O(E + V log V) time, O(V + E) space for valid DAGs."""

from collections import Counter, deque
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DagTask:
    """Minimal task information required to validate a DAG."""

    key: str
    dependencies: tuple[str, ...]


@dataclass(frozen=True)
class DagAnalysis:
    """Graph properties; maximum_parallelism is the largest Kahn level, not concurrency."""

    task_count: int
    dependency_count: int
    maximum_parallelism: int
    topological_order: tuple[str, ...]


class DagValidationError(ValueError):
    """A stable validation error safe to return through the public API."""

    def __init__(self, code: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = details or {}


def validate_dag(tasks: list[DagTask]) -> DagAnalysis:
    """Validate task identities and dependencies using Kahn's algorithm."""

    if not tasks:
        raise DagValidationError("empty_workflow", "A workflow must contain at least one task")

    keys = [task.key for task in tasks]
    duplicate_keys = sorted(key for key, count in Counter(keys).items() if count > 1)
    if duplicate_keys:
        raise DagValidationError(
            "duplicate_task",
            "Task identifiers must be unique",
            {"task_ids": duplicate_keys},
        )

    known_keys = set(keys)
    indegree = dict.fromkeys(keys, 0)
    children: dict[str, list[str]] = {key: [] for key in keys}
    dependency_count = 0

    for task in tasks:
        duplicate_dependencies = sorted(
            dependency for dependency, count in Counter(task.dependencies).items() if count > 1
        )
        if duplicate_dependencies:
            raise DagValidationError(
                "duplicate_dependency",
                f"Task '{task.key}' contains duplicate dependencies",
                {"task_id": task.key, "dependencies": duplicate_dependencies},
            )

        unknown = sorted(set(task.dependencies) - known_keys)
        if unknown:
            raise DagValidationError(
                "unknown_dependency",
                f"Task '{task.key}' references unknown dependencies",
                {"task_id": task.key, "dependencies": unknown},
            )
        if task.key in task.dependencies:
            raise DagValidationError(
                "self_dependency",
                f"Task '{task.key}' cannot depend on itself",
                {"task_id": task.key},
            )

        indegree[task.key] = len(task.dependencies)
        dependency_count += len(task.dependencies)
        for dependency in task.dependencies:
            children[dependency].append(task.key)

    ready = deque(sorted(key for key, degree in indegree.items() if degree == 0))
    topological_order: list[str] = []
    maximum_parallelism = 0

    while ready:
        level_size = len(ready)
        maximum_parallelism = max(maximum_parallelism, level_size)
        for _ in range(level_size):
            task_key = ready.popleft()
            topological_order.append(task_key)
            newly_ready: list[str] = []
            for child in children[task_key]:
                indegree[child] -= 1
                if indegree[child] == 0:
                    newly_ready.append(child)
            ready.extend(sorted(newly_ready))

    if len(topological_order) != len(tasks):
        unresolved_tasks = sorted(key for key, degree in indegree.items() if degree > 0)
        raise DagValidationError(
            "cyclic_workflow",
            "Workflow dependencies must form an acyclic graph; task_ids includes "
            "cycle members and tasks blocked downstream of cycles",
            {"task_ids": unresolved_tasks},
        )

    return DagAnalysis(
        task_count=len(tasks),
        dependency_count=dependency_count,
        maximum_parallelism=maximum_parallelism,
        topological_order=tuple(topological_order),
    )
