import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from asgi_lifespan import LifespanManager
from fastapi.testclient import TestClient
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

from resilio.config import Settings
from resilio.db.models import ExecutionEvent, TaskRun, WorkflowDefinition, WorkflowRun
from resilio.db.session import Database
from resilio.main import create_app
from resilio.readiness import ReadinessResult
from resilio.scheduler import Scheduler
from resilio.workflow.execution import TaskExecutionService

pytestmark = pytest.mark.integration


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


def checkout_definition() -> dict[str, object]:
    return {
        "name": "checkout",
        "description": "Durable checkout pipeline",
        "tasks": [
            {"id": "validate", "handler": "validate_order"},
            {
                "id": "inventory",
                "handler": "reserve_inventory",
                "depends_on": ["validate"],
            },
            {
                "id": "payment",
                "handler": "process_payment",
                "depends_on": ["validate"],
            },
            {
                "id": "finalize",
                "handler": "finalize_order",
                "depends_on": ["inventory", "payment"],
            },
        ],
    }


async def test_definition_versions_are_immutable_and_retrievable(database: Database) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            first = await client.post("/v1/workflow-definitions", json=checkout_definition())
            second_payload = checkout_definition()
            second_payload["description"] = "A separately persisted revision"
            second = await client.post("/v1/workflow-definitions", json=second_payload)
            fetched = await client.get(f"/v1/workflow-definitions/{first.json()['id']}")

    assert first.status_code == 201
    assert second.status_code == 201
    assert first.json()["version"] == 1
    assert second.json()["version"] == 2
    assert first.json()["id"] != second.json()["id"]
    assert fetched.json() == first.json()
    assert first.json()["analysis"] == {
        "task_count": 4,
        "dependency_count": 4,
        "maximum_parallelism": 2,
        "topological_order": ["validate", "inventory", "payment", "finalize"],
    }


async def test_invalid_dag_is_rejected_without_partial_persistence(database: Database) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "cyclic",
                    "tasks": [
                        {"id": "a", "handler": "noop", "depends_on": ["b"]},
                        {"id": "b", "handler": "noop", "depends_on": ["a"]},
                    ],
                },
            )

    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "cyclic_workflow"
    async with database.session() as session:
        count = await session.scalar(select(func.count()).select_from(WorkflowDefinition))
    assert count == 0


async def test_concurrent_definition_creation_assigns_distinct_versions(
    database: Database,
) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            first, second = await asyncio.gather(
                client.post("/v1/workflow-definitions", json=checkout_definition()),
                client.post("/v1/workflow-definitions", json=checkout_definition()),
            )

    assert first.status_code == 201
    assert second.status_code == 201
    assert sorted([first.json()["version"], second.json()["version"]]) == [1, 2]


async def test_start_run_atomically_materializes_task_state_and_events(
    database: Database,
) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            definition = await client.post("/v1/workflow-definitions", json=checkout_definition())
            started = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": definition.json()["id"],
                    "tenant_id": str(tenant_id),
                    "input": {"order_id": "order-123"},
                },
            )
            workflow_run_id = started.json()["workflow_run_id"]
            fetched = await client.get(f"/v1/workflow-runs/{workflow_run_id}")
            task_response = await client.get(f"/v1/workflow-runs/{workflow_run_id}/tasks")
            event_response = await client.get(f"/v1/workflow-runs/{workflow_run_id}/events")

    assert started.status_code == 201
    assert started.json()["status"] == "RUNNING"
    assert fetched.json() == started.json()
    tasks = {task["task_key"]: task for task in task_response.json()}
    assert tasks["validate"]["status"] == "READY"
    assert tasks["validate"]["remaining_dependencies"] == 0
    assert tasks["inventory"]["status"] == "BLOCKED"
    assert tasks["inventory"]["remaining_dependencies"] == 1
    assert tasks["finalize"]["remaining_dependencies"] == 2
    assert [event["event_type"] for event in event_response.json()] == [
        "WORKFLOW_STARTED",
        "TASK_READY",
    ]

    async with database.session() as session:
        assert await session.scalar(select(func.count()).select_from(WorkflowRun)) == 1
        assert await session.scalar(select(func.count()).select_from(TaskRun)) == 4
        events = list(
            (
                await session.scalars(
                    select(ExecutionEvent.event_type).order_by(ExecutionEvent.event_type)
                )
            ).all()
        )
    assert events == ["TASK_READY", "WORKFLOW_STARTED"]


async def test_missing_definition_creates_no_run(database: Database) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            response = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": str(uuid4()),
                    "tenant_id": str(uuid4()),
                    "input": {},
                },
            )

    assert response.status_code == 404
    async with database.session() as session:
        assert await session.scalar(select(func.count()).select_from(WorkflowRun)) == 0


async def test_worker_registration_and_listing(database: Database) -> None:
    worker_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            registered = await client.post(
                "/internal/workers/register",
                json={
                    "worker_id": str(worker_id),
                    "hostname": "api-worker",
                    "capacity": 3,
                    "metadata": {"zone": "test"},
                },
            )
            listed = await client.get("/v1/workers")

    assert registered.status_code == 201
    assert registered.json()["id"] == str(worker_id)
    assert registered.json()["status"] == "ONLINE"
    assert registered.json()["active_tasks"] == 0
    assert listed.status_code == 200
    assert listed.json() == [registered.json()]


async def test_authentication_enforces_separate_public_and_internal_credentials(
    database: Database,
) -> None:
    settings = Settings(
        auth_enabled=True,
        public_api_keys=["tenant-secret-key"],
        internal_worker_token="worker-secret-token",
    )
    application = create_app(
        settings=settings,
        database=database,
        readiness=ReadyDependencies(),
    )
    worker_payload = {
        "worker_id": str(uuid4()),
        "hostname": "secure-worker",
        "capacity": 2,
        "metadata": {},
    }
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            unauth_public = await client.get("/v1/workers")
            wrong_token_public = await client.get(
                "/v1/workers",
                headers={"X-API-Key": "worker-secret-token"},
            )
            valid_public = await client.get(
                "/v1/workers",
                headers={"X-API-Key": "tenant-secret-key"},
            )
            unauth_internal = await client.post(
                "/internal/workers/register",
                json=worker_payload,
            )
            tenant_on_internal = await client.post(
                "/internal/workers/register",
                json=worker_payload,
                headers={"Authorization": "Bearer tenant-secret-key"},
            )
            valid_internal = await client.post(
                "/internal/workers/register",
                json=worker_payload,
                headers={"X-Worker-Token": "worker-secret-token"},
            )
            health = await client.get("/health")

    assert unauth_public.status_code == 401
    assert wrong_token_public.status_code == 401
    assert valid_public.status_code == 200
    assert unauth_internal.status_code == 401
    assert tenant_on_internal.status_code == 401
    assert valid_internal.status_code == 201
    assert health.status_code == 200


async def test_websocket_event_stream_emits_ordered_durable_events(
    database: Database,
) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "ws_stream",
                    "tasks": [{"id": "only", "handler": "noop"}],
                },
            )
            started = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": definition.json()["id"],
                    "tenant_id": str(tenant_id),
                    "input": {},
                },
            )
            workflow_run_id = started.json()["workflow_run_id"]

    [task_run_id] = await Scheduler(database).schedule_ready_tasks()
    execution = TaskExecutionService(database)
    await execution.claim_task(task_run_id)
    await execution.complete_task(task_run_id)

    def collect_ws_events() -> list[dict[str, object]]:
        ws_app = create_app(
            database=Database(database.engine.url.render_as_string(hide_password=False)),
            readiness=ReadyDependencies(),
        )
        received: list[dict[str, object]] = []
        with TestClient(ws_app) as sync_client:
            with sync_client.websocket_connect(
                f"/v1/events?workflow_run_id={workflow_run_id}&limit=6"
            ) as websocket:
                for _ in range(6):
                    received.append(websocket.receive_json())
        return received

    envelopes = await asyncio.to_thread(collect_ws_events)
    assert len(envelopes) == 6
    assert all(envelope["schema_version"] == "1.0" for envelope in envelopes)
    assert [envelope["event"]["event_type"] for envelope in envelopes] == [  # type: ignore[index]
        "WORKFLOW_STARTED",
        "TASK_READY",
        "TASK_QUEUED",
        "TASK_CLAIMED",
        "TASK_SUCCEEDED",
        "WORKFLOW_SUCCEEDED",
    ]
    assert [envelope["event"]["sequence"] for envelope in envelopes] == [0, 1, 2, 3, 4, 5]  # type: ignore[index]


async def test_workflow_schedules_create_list_trigger_and_delete(
    database: Database,
) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "scheduled_job",
                    "tasks": [{"id": "step_one", "handler": "noop"}],
                },
            )
            created = await client.post(
                "/v1/workflow-schedules",
                json={
                    "name": "every_minute",
                    "workflow_definition_id": definition.json()["id"],
                    "tenant_id": str(tenant_id),
                    "cron_expression": "* * * * *",
                    "input": {"origin": "cron"},
                },
            )
            assert created.status_code == 201
            schedule_id = created.json()["id"]

            listed = await client.get(
                "/v1/workflow-schedules", params={"tenant_id": str(tenant_id)}
            )
            assert listed.status_code == 200
            assert len(listed.json()) == 1

            future_now = datetime.now(UTC) + timedelta(minutes=2)
            scheduler = Scheduler(database, now=lambda: future_now)
            triggered = await scheduler.trigger_due_schedules()
            assert len(triggered) == 1

            deleted = await client.delete(f"/v1/workflow-schedules/{schedule_id}")
            assert deleted.status_code == 204


async def test_dynamic_fanout_and_saga_compensation_execution(
    database: Database,
) -> None:
    tenant_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            fanout_def = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "fanout_workflow",
                    "tasks": [{"id": "splitter", "handler": "fanout"}],
                },
            )
            fanout_run_resp = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": fanout_def.json()["id"],
                    "tenant_id": str(tenant_id),
                    "input": {},
                },
            )
            fanout_run_id = fanout_run_resp.json()["workflow_run_id"]

            saga_def = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "saga_workflow",
                    "tasks": [
                        {
                            "id": "reserve_inventory",
                            "handler": "noop",
                            "compensation_handler": "echo",
                        },
                        {
                            "id": "charge_payment",
                            "handler": "noop",
                            "depends_on": ["reserve_inventory"],
                            "max_attempts": 1,
                        },
                    ],
                },
            )
            saga_run_resp = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": saga_def.json()["id"],
                    "tenant_id": str(tenant_id),
                    "input": {"order_id": "ord-1"},
                },
            )
            saga_run_id = saga_run_resp.json()["workflow_run_id"]

    scheduler = Scheduler(database)
    execution = TaskExecutionService(database)

    # Execute fanout workflow + its 2 dynamically spawned tasks
    scheduled = await scheduler.schedule_ready_tasks()
    assert len(scheduled) == 2  # splitter + reserve_inventory
    for task_id in scheduled:
        claimed = await execution.claim_task(task_id)
        if claimed.task_key == "splitter":
            await execution.complete_task(
                task_id,
                output={
                    "dynamic_tasks": [
                        {"id": "a", "handler": "noop", "input": {"shard": "a"}},
                        {"id": "b", "handler": "noop", "input": {"shard": "b"}},
                    ]
                },
            )
        else:
            await execution.complete_task(task_id, output={"reserved": True})

    next_batch = await scheduler.schedule_ready_tasks()
    assert len(next_batch) == 3  # 2 dynamic fanout tasks + charge_payment
    for task_id in next_batch:
        claimed = await execution.claim_task(task_id)
        if claimed.task_key == "charge_payment":
            await execution.fail_task(
                task_id,
                error_type="PaymentDeclined",
                error_message="Card declined",
                retryable=False,
            )
        else:
            await execution.complete_task(task_id, output={"done": True})

    # Schedule and complete the saga compensation task for reserve_inventory
    comp_batch = await scheduler.schedule_ready_tasks()
    assert len(comp_batch) == 1
    comp_claimed = await execution.claim_task(comp_batch[0])
    assert comp_claimed.task_key == "reserve_inventory__compensate"
    assert comp_claimed.handler == "echo"
    await execution.complete_task(comp_batch[0], output={"compensated": True})

    async with AsyncClient(
        transport=ASGITransport(app=application), base_url="http://test"
    ) as client:
        fanout_detail = await client.get(f"/v1/workflow-runs/{fanout_run_id}")
        assert fanout_detail.json()["status"] == "SUCCEEDED"

        saga_events = await client.get(f"/v1/workflow-runs/{saga_run_id}/events")
        event_types = [e["event_type"] for e in saga_events.json()]
        assert "SAGA_COMPENSATION_READY" in event_types
        assert "SAGA_COMPENSATION_COMPLETED" in event_types
