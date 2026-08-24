"""Distributed worker runtime backed by Redis delivery and PostgreSQL claims."""

import asyncio
import logging
from contextlib import suppress
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from resilio.db.session import Database
from resilio.observability.logging import log_event
from resilio.observability.metrics import (
    TASK_COMPLETIONS,
    TASKS_CLAIMED,
    WORKER_HEARTBEATS,
)
from resilio.observability.tracing import start_span
from resilio.worker.contracts import ClaimedTask, WorkerRegistrationRequest
from resilio.worker.handlers import HandlerContext, HandlerRegistry, TaskHandler
from resilio.worker.queue import RedisTaskQueue, TaskMessage
from resilio.worker.registry import WorkerRegistry
from resilio.workflow.errors import TaskRunNotFoundError
from resilio.workflow.execution import (
    StaleLeaseError,
    TaskCancellationRequestedError,
    TaskExecutionService,
    TenantCapacityError,
    WorkerCapacityError,
)
from resilio.workflow.retry import classify_failure
from resilio.workflow.state_machine import InvalidStateTransitionError

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkerBatchResult:
    """Observable result of one bounded queue poll."""

    received: int
    executed: int
    duplicates: int
    failed: int


@dataclass(frozen=True)
class _MessageResult:
    executed: bool = False
    duplicate: bool = False
    failed: bool = False


class DistributedWorker:
    """Execute messages only after an authoritative conditional database claim."""

    def __init__(
        self,
        database: Database,
        task_queue: RedisTaskQueue,
        handlers: HandlerRegistry,
        *,
        worker_id: UUID,
        hostname: str,
        capacity: int,
        poll_block_ms: int = 1_000,
        lease_duration_seconds: float = 30,
        lease_heartbeat_seconds: float = 10,
        worker_heartbeat_seconds: float = 2,
        pending_idle_ms: int = 30_000,
    ) -> None:
        if capacity < 1:
            raise ValueError("Worker capacity must be positive")
        if lease_heartbeat_seconds <= 0 or lease_heartbeat_seconds >= lease_duration_seconds:
            raise ValueError("Lease heartbeat must be positive and shorter than the lease")
        if worker_heartbeat_seconds <= 0:
            raise ValueError("Worker heartbeat interval must be positive")
        if pending_idle_ms < 1:
            raise ValueError("Pending delivery idle time must be positive")
        self._database = database
        self._task_queue = task_queue
        self._handlers = handlers
        self.worker_id = worker_id
        self.hostname = hostname
        self.capacity = capacity
        self.poll_block_ms = poll_block_ms
        self.lease_heartbeat_seconds = lease_heartbeat_seconds
        self.worker_heartbeat_seconds = worker_heartbeat_seconds
        self.pending_idle_ms = pending_idle_ms
        self._registry = WorkerRegistry(database)
        self._execution = TaskExecutionService(
            database,
            lease_duration_seconds=lease_duration_seconds,
        )

    async def start(self) -> None:
        """Ensure transport infrastructure and register this stable identity."""

        await self._task_queue.ensure_group()
        await self._registry.register(
            WorkerRegistrationRequest(
                worker_id=self.worker_id,
                hostname=self.hostname,
                capacity=self.capacity,
                metadata={},
            )
        )

    async def run_once(self) -> WorkerBatchResult:
        """Poll and handle at most the worker's currently available capacity."""

        snapshot = await self._registry.get(self.worker_id)
        if snapshot is None:
            await self.start()
            snapshot = await self._registry.get(self.worker_id)
        if snapshot is None:
            raise RuntimeError("Worker registration was not persisted")

        available = max(0, snapshot.capacity - snapshot.active_tasks)
        if available == 0:
            return WorkerBatchResult(received=0, executed=0, duplicates=0, failed=0)

        messages = await self._task_queue.claim_stale(
            consumer=str(self.worker_id),
            count=available,
            min_idle_ms=self.pending_idle_ms,
        )
        remaining = available - len(messages)
        if remaining:
            messages.extend(
                await self._task_queue.read(
                    consumer=str(self.worker_id),
                    count=remaining,
                    block_ms=self.poll_block_ms,
                )
            )
        results = await asyncio.gather(*(self._process_message(message) for message in messages))
        return WorkerBatchResult(
            received=len(messages),
            executed=sum(result.executed for result in results),
            duplicates=sum(result.duplicate for result in results),
            failed=sum(result.failed for result in results),
        )

    async def run_forever(self, *, stop_event: asyncio.Event | None = None) -> None:
        """Poll until cancelled or cooperatively stopped."""

        stopping = stop_event or asyncio.Event()
        await self.start()
        heartbeat_task = asyncio.create_task(self._heartbeat_worker_forever())
        try:
            while not stopping.is_set():
                if heartbeat_task.done():
                    await heartbeat_task
                await self.run_once()
        finally:
            heartbeat_task.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat_task

    async def _process_message(self, message: TaskMessage) -> _MessageResult:
        with start_span(
            "worker.execute_task",
            carrier=message.trace_context,
            attributes={
                "resilio.task_run_id": str(message.task_run_id),
                "resilio.worker_id": str(self.worker_id),
            },
        ):
            return await self._process_message_with_context(message)

    async def _process_message_with_context(self, message: TaskMessage) -> _MessageResult:
        try:
            claim = await self._execution.claim_task(
                message.task_run_id,
                worker_id=self.worker_id,
            )
        except (InvalidStateTransitionError, TaskRunNotFoundError):
            # A duplicate or stale delivery cannot take ownership in PostgreSQL.
            await self._task_queue.acknowledge(message.message_id)
            TASK_COMPLETIONS.labels("duplicate").inc()
            return _MessageResult(duplicate=True)
        except (TenantCapacityError, WorkerCapacityError):
            # Leave the delivery pending so another worker can reclaim it after expiry.
            return _MessageResult()

        TASKS_CLAIMED.inc()
        log_event(
            logger,
            "task_claimed",
            workflow_run_id=str(claim.workflow_run_id),
            task_run_id=str(claim.task_run_id),
            worker_id=str(self.worker_id),
            attempt=claim.attempt_number,
        )

        context = HandlerContext(
            workflow_run_id=claim.workflow_run_id,
            task_run_id=claim.task_run_id,
            task_key=claim.task_key,
            input_data=claim.input_data,
            configuration=claim.configuration,
            logical_operation_key=f"{claim.workflow_run_id}:{claim.task_key}",
            attempt_key=f"{claim.task_run_id}:{claim.attempt_number}",
        )
        try:
            handler = self._handlers.resolve(claim.handler)
            output = await self._run_handler_with_lease(handler, context, claim)
        except TaskCancellationRequestedError:
            try:
                await self._execution.complete_task(
                    claim.task_run_id,
                    worker_id=self.worker_id,
                    lease_token=claim.lease_token,
                )
            except StaleLeaseError:
                await self._task_queue.acknowledge(message.message_id)
                TASK_COMPLETIONS.labels("duplicate").inc()
                return _MessageResult(duplicate=True)
            await self._task_queue.acknowledge(message.message_id)
            TASK_COMPLETIONS.labels("cancelled").inc()
            return _MessageResult(executed=True)
        except StaleLeaseError:
            await self._task_queue.acknowledge(message.message_id)
            TASK_COMPLETIONS.labels("duplicate").inc()
            return _MessageResult(duplicate=True)
        except Exception as error:
            classification = classify_failure(error)
            try:
                await self._execution.fail_task(
                    claim.task_run_id,
                    error_type=type(error).__name__,
                    error_message=str(error),
                    retryable=classification.retryable,
                    timed_out=classification.timed_out,
                    worker_id=self.worker_id,
                    lease_token=claim.lease_token,
                )
            except StaleLeaseError:
                await self._task_queue.acknowledge(message.message_id)
                TASK_COMPLETIONS.labels("duplicate").inc()
                return _MessageResult(duplicate=True)
            await self._task_queue.acknowledge(message.message_id)
            TASK_COMPLETIONS.labels("failed").inc()
            log_event(
                logger,
                "task_failed",
                workflow_run_id=str(claim.workflow_run_id),
                task_run_id=str(claim.task_run_id),
                worker_id=str(self.worker_id),
                attempt=claim.attempt_number,
                error_type=type(error).__name__,
            )
            return _MessageResult(executed=True, failed=True)

        try:
            await self._execution.complete_task(
                claim.task_run_id,
                output=output,
                worker_id=self.worker_id,
                lease_token=claim.lease_token,
            )
        except StaleLeaseError:
            await self._task_queue.acknowledge(message.message_id)
            TASK_COMPLETIONS.labels("duplicate").inc()
            return _MessageResult(duplicate=True)
        await self._task_queue.acknowledge(message.message_id)
        TASK_COMPLETIONS.labels("succeeded").inc()
        log_event(
            logger,
            "task_succeeded",
            workflow_run_id=str(claim.workflow_run_id),
            task_run_id=str(claim.task_run_id),
            worker_id=str(self.worker_id),
            attempt=claim.attempt_number,
        )
        return _MessageResult(executed=True)

    async def _run_handler_with_lease(
        self,
        handler: TaskHandler,
        context: HandlerContext,
        claim: ClaimedTask,
    ) -> dict[str, Any] | None:
        handler_task: asyncio.Future[dict[str, Any] | None] = asyncio.ensure_future(
            handler(context)
        )
        timeout_task = asyncio.create_task(asyncio.sleep(claim.timeout_seconds))
        heartbeat_task = (
            asyncio.create_task(self._heartbeat_lease_forever(claim))
            if claim.lease_token is not None
            else None
        )
        monitored: set[asyncio.Future[Any]] = {handler_task, timeout_task}
        if heartbeat_task is not None:
            monitored.add(heartbeat_task)
        done, _ = await asyncio.wait(
            monitored,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if timeout_task in done:
            handler_task.cancel()
            handler_task.add_done_callback(self._consume_background_result)
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                with suppress(asyncio.CancelledError):
                    await heartbeat_task
            raise TimeoutError(f"Handler exceeded {claim.timeout_seconds} second timeout")

        if handler_task in done:
            timeout_task.cancel()
            with suppress(asyncio.CancelledError):
                await timeout_task
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                with suppress(asyncio.CancelledError):
                    await heartbeat_task
            return await handler_task

        if heartbeat_task is not None and heartbeat_task in done:
            error = heartbeat_task.exception()
            if error is not None:
                handler_task.cancel()
                handler_task.add_done_callback(self._consume_background_result)
                timeout_task.cancel()
                with suppress(asyncio.CancelledError):
                    await timeout_task
                raise error

        raise RuntimeError("Handler monitor exited without a completed future")

    @staticmethod
    def _consume_background_result(task: asyncio.Future[Any]) -> None:
        """Retrieve a detached cancelled handler result to avoid loop warnings."""

        with suppress(asyncio.CancelledError):
            task.exception()

    async def _heartbeat_lease_forever(self, claim: ClaimedTask) -> None:
        if claim.lease_token is None:
            raise RuntimeError("Distributed claims require a lease token")
        while True:
            await asyncio.sleep(self.lease_heartbeat_seconds)
            await self._execution.heartbeat_task(
                claim.task_run_id,
                worker_id=self.worker_id,
                lease_token=claim.lease_token,
            )

    async def _heartbeat_worker_forever(self) -> None:
        while True:
            await asyncio.sleep(self.worker_heartbeat_seconds)
            await self._registry.heartbeat(self.worker_id)
            WORKER_HEARTBEATS.inc()
