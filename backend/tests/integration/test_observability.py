from dataclasses import dataclass
from uuid import uuid4

import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient
from redis.asyncio import Redis
from sqlalchemy import select

from resilio.db.models import OutboxEvent, WorkflowRun
from resilio.db.session import Database
from resilio.dispatcher import OutboxDispatcher
from resilio.main import create_app
from resilio.readiness import ReadinessResult
from resilio.scheduler import Scheduler
from resilio.worker.queue import RedisTaskQueue

pytestmark = pytest.mark.integration

TRACE_ID = "11111111111111111111111111111111"
INCOMING_TRACEPARENT = f"00-{TRACE_ID}-2222222222222222-01"


@dataclass
class ReadyDependencies:
    async def start(self) -> None:
        pass

    async def stop(self) -> None:
        pass

    async def check(self) -> ReadinessResult:
        return ReadinessResult(
            ready=True,
            dependencies={"postgresql": "up", "redis": "up"},
        )


async def test_trace_context_survives_database_outbox_and_redis(
    database: Database,
    redis_client: Redis,
) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "trace-propagation",
                    "tasks": [{"id": "only", "handler": "noop"}],
                },
            )
            started = await client.post(
                "/v1/workflow-runs",
                headers={"traceparent": INCOMING_TRACEPARENT},
                json={
                    "workflow_definition_id": definition.json()["id"],
                    "tenant_id": str(uuid4()),
                    "input": {},
                },
            )

    assert started.status_code == 201
    workflow_run_id = started.json()["workflow_run_id"]
    assert TRACE_ID in started.headers["traceparent"]
    async with database.session() as session:
        workflow = await session.get(WorkflowRun, workflow_run_id)
    assert workflow is not None
    assert TRACE_ID in workflow.trace_context["traceparent"]

    assert len(await Scheduler(database).schedule_ready_tasks()) == 1
    async with database.session() as session:
        outbox = await session.scalar(
            select(OutboxEvent).where(OutboxEvent.workflow_run_id == workflow.id)
        )
    assert outbox is not None
    assert TRACE_ID in outbox.payload["trace_context"]["traceparent"]

    queue = RedisTaskQueue(redis_client, stream="test:trace-tasks", group="test-trace-workers")
    await queue.ensure_group()
    result = await OutboxDispatcher(database, queue).dispatch_once()
    messages = await queue.read(consumer="trace-test", count=1, block_ms=10)

    assert result.published == 1
    assert len(messages) == 1
    assert messages[0].trace_context is not None
    assert TRACE_ID in messages[0].trace_context["traceparent"]
