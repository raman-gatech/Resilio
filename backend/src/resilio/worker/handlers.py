"""Registered in-process task handlers used by distributed workers."""

import asyncio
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


def default_handler_registry() -> HandlerRegistry:
    """Return the handlers available in the standard worker image."""

    registry = HandlerRegistry()
    registry.register("noop", noop_handler)
    registry.register("echo", echo_handler)
    registry.register("sleep", sleep_handler)
    return registry
