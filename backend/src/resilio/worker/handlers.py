"""Registered in-process task handlers used by distributed workers."""

import asyncio
import json
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

TaskHandler = Callable[["HandlerContext"], Awaitable[dict[str, Any] | None]]


@dataclass(frozen=True)
class HandlerContext:
    """Stable execution inputs supplied to a registered handler."""

    workflow_run_id: UUID
    task_run_id: UUID
    task_key: str
    input_data: dict[str, Any]
    configuration: dict[str, Any]
    logical_operation_key: str = ""
    attempt_key: str = ""


class UnknownHandlerError(LookupError):
    """A workflow references a handler absent from this worker."""


class RetryableTaskError(RuntimeError):
    """A handler explicitly reports a transient execution failure."""


class PermanentTaskError(RuntimeError):
    """A handler explicitly reports a non-retriable execution failure."""


class HandlerRegistry:
    """Explicit mapping from persisted handler name to async implementation."""

    def __init__(self) -> None:
        self._handlers: dict[str, TaskHandler] = {}

    def register(self, name: str, handler: TaskHandler) -> None:
        """Register one handler name, rejecting accidental replacement."""

        if name in self._handlers:
            raise ValueError(f"Handler '{name}' is already registered")
        self._handlers[name] = handler

    def resolve(self, name: str) -> TaskHandler:
        """Resolve a handler or raise a stable execution error."""

        try:
            return self._handlers[name]
        except KeyError as error:
            raise UnknownHandlerError(f"Handler '{name}' is not registered") from error


async def noop_handler(_: HandlerContext) -> dict[str, Any]:
    """Complete immediately for orchestration tests and demos."""

    return {"ok": True}


async def echo_handler(context: HandlerContext) -> dict[str, Any]:
    """Return the workflow input unchanged."""

    return context.input_data


async def sleep_handler(context: HandlerContext) -> dict[str, Any]:
    """Sleep for a bounded configured duration."""

    seconds = float(context.configuration.get("seconds", 0))
    if seconds < 0 or seconds > 60:
        raise ValueError("sleep.seconds must be between 0 and 60")
    await asyncio.sleep(seconds)
    return {"slept_seconds": seconds}


async def fanout_handler(context: HandlerContext) -> dict[str, Any]:
    """Emit dynamic sub-tasks from configuration or input for runtime fan-out."""

    raw_tasks = context.configuration.get("tasks") or context.input_data.get("dynamic_tasks") or []
    if not isinstance(raw_tasks, list):
        raise PermanentTaskError("fanout.tasks must be a list of dynamic task descriptors")
    return {"dynamic_tasks": raw_tasks}


async def container_handler(context: HandlerContext) -> dict[str, Any]:
    """Execute an isolated container task via OCI runtime (`docker run --rm`)."""

    image = context.configuration.get("image")
    if not isinstance(image, str) or not image.strip():
        raise PermanentTaskError("container.image must be a non-empty string")
    raw_command = context.configuration.get("command", [])
    if not isinstance(raw_command, list) or not all(isinstance(arg, str) for arg in raw_command):
        raise PermanentTaskError("container.command must be a list of strings")
    runtime = str(context.configuration.get("runtime", "docker"))
    network = str(context.configuration.get("network", "none"))
    memory_limit = str(context.configuration.get("memory", "256m"))
    cpus = str(context.configuration.get("cpus", "1.0"))

    args = [
        runtime,
        "run",
        "--rm",
        "--network",
        network,
        "--memory",
        memory_limit,
        "--cpus",
        cpus,
        "-e",
        f"RESILIO_WORKFLOW_RUN_ID={context.workflow_run_id}",
        "-e",
        f"RESILIO_TASK_RUN_ID={context.task_run_id}",
        "-e",
        f"RESILIO_TASK_KEY={context.task_key}",
        "-e",
        f"RESILIO_INPUT_JSON={json.dumps(context.input_data)}",
        image.strip(),
        *raw_command,
    ]
    try:
        proc = await asyncio.create_subprocess_exec(
            *args,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except FileNotFoundError as exc:
        raise RetryableTaskError(f"Container runtime '{runtime}' is not available") from exc

    stdout_bytes, stderr_bytes = await proc.communicate()
    stdout_text = stdout_bytes.decode("utf-8", errors="replace").strip()
    stderr_text = stderr_bytes.decode("utf-8", errors="replace").strip()
    if proc.returncode != 0:
        raise RetryableTaskError(
            f"Container exited with status {proc.returncode}: {stderr_text or stdout_text}"
        )
    try:
        parsed = json.loads(stdout_text) if stdout_text else {}
    except json.JSONDecodeError:
        parsed = {"stdout": stdout_text}
    if isinstance(parsed, dict):
        return parsed
    return {"result": parsed}


def default_handler_registry() -> HandlerRegistry:
    """Return the handlers available in the standard worker image."""

    registry = HandlerRegistry()
    registry.register("noop", noop_handler)
    registry.register("echo", echo_handler)
    registry.register("sleep", sleep_handler)
    registry.register("fanout", fanout_handler)
    registry.register("container", container_handler)
    return registry
