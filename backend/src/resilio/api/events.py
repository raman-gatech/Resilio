"""Versioned WebSocket live event stream backed by PostgreSQL execution events."""

import asyncio
from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Query, WebSocket, WebSocketDisconnect, status
from sqlalchemy import and_, or_, select, tuple_

from resilio.api.dependencies import _extract_bearer, verify_public_credential
from resilio.config import Settings
from resilio.db.models import ExecutionEvent
from resilio.db.session import Database
from resilio.workflow.contracts import ExecutionEventResponse, LiveEventEnvelope

router = APIRouter(tags=["events"])


async def fetch_events_batch(
    database: Database,
    *,
    workflow_run_id: UUID | None = None,
    after_sequence: int | None = None,
    cursor: tuple[datetime, UUID, int] | None = None,
    limit: int = 100,
) -> list[ExecutionEventResponse]:
    """Read the next ordered batch of durable execution events."""

    statement = select(ExecutionEvent)
    if workflow_run_id is not None:
        statement = statement.where(ExecutionEvent.workflow_run_id == workflow_run_id)
        if after_sequence is not None:
            statement = statement.where(ExecutionEvent.sequence > after_sequence)
        statement = statement.order_by(ExecutionEvent.sequence.asc())
    else:
        if cursor is not None:
            last_timestamp, last_workflow_id, last_sequence = cursor
            statement = statement.where(
                or_(
                    ExecutionEvent.timestamp > last_timestamp,
                    and_(
                        ExecutionEvent.timestamp == last_timestamp,
                        tuple_(
                            ExecutionEvent.workflow_run_id,
                            ExecutionEvent.sequence,
                        )
                        > (last_workflow_id, last_sequence),
                    ),
                )
            )
        statement = statement.order_by(
            ExecutionEvent.timestamp.asc(),
            ExecutionEvent.workflow_run_id.asc(),
            ExecutionEvent.sequence.asc(),
        )
    statement = statement.limit(limit)

    async with database.session() as session:
        rows = (await session.scalars(statement)).all()
    return [
        ExecutionEventResponse(
            id=event.id,
            workflow_run_id=event.workflow_run_id,
            task_run_id=event.task_run_id,
            sequence=event.sequence,
            event_type=event.event_type,
            metadata=event.metadata_,
            timestamp=event.timestamp,
        )
        for event in rows
    ]


@router.websocket("/v1/events")
async def stream_events(
    websocket: WebSocket,
    workflow_run_id: Annotated[UUID | None, Query()] = None,
    after_sequence: Annotated[int | None, Query(ge=-1)] = None,
    limit: Annotated[int | None, Query(ge=1, le=1_000)] = None,
    api_key: Annotated[str | None, Query()] = None,
) -> None:
    """Stream versioned execution events over WebSocket (`WS /v1/events`)."""

    settings: Settings = websocket.app.state.settings
    database: Database = websocket.app.state.database
    header_key = websocket.headers.get("x-api-key") or _extract_bearer(
        websocket.headers.get("authorization")
    )
    credential = header_key or api_key
    if not verify_public_credential(settings, credential):
        await websocket.close(
            code=status.WS_1008_POLICY_VIOLATION,
            reason="Valid public API key is required",
        )
        return

    await websocket.accept()
    current_after_sequence = after_sequence
    cursor: tuple[datetime, UUID, int] | None = None
    sent = 0
    poll_interval = settings.event_stream_poll_interval_seconds

    try:
        while True:
            batch_limit = 100 if limit is None else min(100, max(1, limit - sent))
            events = await fetch_events_batch(
                database,
                workflow_run_id=workflow_run_id,
                after_sequence=current_after_sequence,
                cursor=cursor,
                limit=batch_limit,
            )
            for event in events:
                envelope = LiveEventEnvelope(event=event)
                await websocket.send_json(envelope.model_dump(mode="json"))
                sent += 1
                if workflow_run_id is not None:
                    current_after_sequence = event.sequence
                else:
                    cursor = (event.timestamp, event.workflow_run_id, event.sequence)
                if limit is not None and sent >= limit:
                    await websocket.close(code=status.WS_1000_NORMAL_CLOSURE)
                    return

            if not events:
                try:
                    message = await asyncio.wait_for(
                        websocket.receive(),
                        timeout=poll_interval,
                    )
                    if message.get("type") == "websocket.disconnect":
                        return
                except TimeoutError:
                    pass
    except WebSocketDisconnect:
        return
