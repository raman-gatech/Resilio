"""Crash-safe PostgreSQL outbox publication."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol
from uuid import UUID

from sqlalchemy import select

from resilio.db.models import OutboxEvent
from resilio.db.session import Database
from resilio.observability.logging import log_event
from resilio.observability.metrics import OUTBOX_PUBLICATIONS
from resilio.observability.tracing import capture_trace_context, start_span

logger = logging.getLogger(__name__)


class TaskPublisher(Protocol):
    """Transport boundary required by the dispatcher."""

    async def publish(
        self,
        task_run_id: UUID,
        *,
        delivery_id: UUID | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> str: ...


@dataclass(frozen=True)
class DispatchBatchResult:
    """Outcome of one bounded outbox scan."""

    selected: int
    published: int
    failed: int


@dataclass(frozen=True)
class _PublicationResult:
    """Transport outcome applied to a locked outbox row before batch commit."""

    event: OutboxEvent
    task_run_id: UUID | None
    message_id: str | None
    error: Exception | None


class OutboxDispatcher:
    """Publish durable outbox rows with at-least-once delivery semantics."""

    def __init__(
        self,
        database: Database,
        publisher: TaskPublisher,
        *,
        batch_size: int = 100,
    ) -> None:
        if batch_size < 1:
            raise ValueError("Dispatcher batch size must be positive")
        self._database = database
        self._publisher = publisher
        self._batch_size = batch_size

    async def dispatch_once(self) -> DispatchBatchResult:
        """Lock, concurrently publish, and commit one bounded outbox batch."""

        async with self._database.session() as session:
            async with session.begin():
                events = list(
                    (
                        await session.scalars(
                            select(OutboxEvent)
                            .where(OutboxEvent.published_at.is_(None))
                            .order_by(OutboxEvent.created_at, OutboxEvent.id)
                            .limit(self._batch_size)
                            .with_for_update(skip_locked=True)
                        )
                    ).all()
                )
                if not events:
                    return DispatchBatchResult(selected=0, published=0, failed=0)

                now = datetime.now(UTC)
                for event in events:
                    event.publication_attempts += 1
                    event.last_attempt_at = now
                results = await asyncio.gather(*(self._publish_event(event) for event in events))
                published = 0
                failed = 0
                for result in results:
                    if result.error is not None:
                        result.event.last_error = (
                            f"{type(result.error).__name__}: {result.error}"
                        )[:4_000]
                        failed += 1
                        continue
                    result.event.published_at = now
                    result.event.transport_message_id = result.message_id
                    result.event.last_error = None
                    published += 1

        return DispatchBatchResult(
            selected=len(events),
            published=published,
            failed=failed,
        )

    async def _publish_event(self, event: OutboxEvent) -> _PublicationResult:
        task_run_id: UUID | None = None
        try:
            task_run_id = UUID(str(event.payload["task_run_id"]))
            raw_context: Any = event.payload.get("trace_context", {})
            trace_context = (
                {str(key): str(value) for key, value in raw_context.items()}
                if isinstance(raw_context, dict)
                else {}
            )
            with start_span(
                "dispatcher.publish_task",
                carrier=trace_context,
                attributes={
                    "resilio.workflow_run_id": str(event.workflow_run_id),
                    "resilio.task_run_id": str(task_run_id),
                    "resilio.delivery_id": str(event.id),
                },
            ):
                message_id = await self._publisher.publish(
                    task_run_id,
                    delivery_id=event.id,
                    trace_context=capture_trace_context(),
                )
                OUTBOX_PUBLICATIONS.labels("published").inc()
                log_event(
                    logger,
                    "outbox_published",
                    workflow_run_id=str(event.workflow_run_id),
                    delivery_id=str(event.id),
                    task_run_id=str(task_run_id),
                )
                return _PublicationResult(event, task_run_id, message_id, None)
        except Exception as error:
            OUTBOX_PUBLICATIONS.labels("failed").inc()
            log_event(
                logger,
                "outbox_publication_failed",
                delivery_id=str(event.id),
                task_run_id=str(task_run_id) if task_run_id is not None else None,
                error_type=type(error).__name__,
            )
            return _PublicationResult(event, task_run_id, None, error)

    async def run_forever(
        self,
        *,
        poll_interval_seconds: float,
        stop_event: asyncio.Event | None = None,
    ) -> None:
        """Reconcile unpublished rows until cancelled or cooperatively stopped."""

        stopping = stop_event or asyncio.Event()
        while not stopping.is_set():
            result = await self.dispatch_once()
            if result.published and not result.failed:
                continue
            try:
                await asyncio.wait_for(stopping.wait(), timeout=poll_interval_seconds)
            except TimeoutError:
                pass
