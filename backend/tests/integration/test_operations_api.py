from dataclasses import dataclass
from uuid import uuid4

import pytest
from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient

from resilio.db.session import Database
from resilio.main import create_app
from resilio.readiness import ReadinessResult
from resilio.scheduler import Scheduler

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


async def test_console_collections_and_measured_summary(database: Database) -> None:
    tenant_id = uuid4()
    worker_id = uuid4()
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            definition = await client.post(
                "/v1/workflow-definitions",
                json={
                    "name": "console_projection",
                    "description": "Operations console contract",
                    "tasks": [
                        {"id": "root", "handler": "noop"},
                        {"id": "child", "handler": "noop", "depends_on": ["root"]},
                    ],
                },
            )
            run = await client.post(
                "/v1/workflow-runs",
                json={
                    "workflow_definition_id": definition.json()["id"],
                    "tenant_id": str(tenant_id),
                    "input": {"source": "console"},
                },
            )
            await client.post(
                "/internal/workers/register",
                json={
                    "worker_id": str(worker_id),
                    "hostname": "console-worker",
                    "capacity": 4,
                    "metadata": {"zone": "test"},
                },
            )
            definitions = await client.get("/v1/workflow-definitions")
            runs = await client.get("/v1/workflow-runs")
            worker = await client.get(f"/v1/workers/{worker_id}")
            initial_summary = await client.get("/v1/operations/summary")

            await Scheduler(database).schedule_ready_tasks()
            queued_summary = await client.get("/v1/operations/summary")

    assert definitions.status_code == 200
    assert definitions.json()[0]["name"] == "console_projection"
    assert definitions.json()[0]["task_count"] == 2
    assert runs.status_code == 200
    assert runs.json()[0]["workflow_run_id"] == run.json()["workflow_run_id"]
    assert runs.json()[0]["definition_name"] == "console_projection"
    assert runs.json()[0]["task_count"] == 2
    assert runs.json()[0]["active_task_count"] == 1
    assert worker.status_code == 200
    assert worker.json()["current_tasks"] == []
    assert initial_summary.json()["running_workflows"] == 1
    assert initial_summary.json()["active_workers"] == 1
    assert initial_summary.json()["total_tasks"] == 2
    assert len(initial_summary.json()["activity"]) == 12
    assert queued_summary.json()["queued_tasks"] == 1
    assert queued_summary.json()["queue_depth"] == 1
    assert queued_summary.json()["scheduling_latency_p95_ms"] >= 0


async def test_console_collection_filters_and_missing_worker(database: Database) -> None:
    application = create_app(database=database, readiness=ReadyDependencies())
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://test",
        ) as client:
            invalid_status = await client.get("/v1/workflow-runs?status=NOT_A_STATE")
            missing_worker = await client.get(f"/v1/workers/{uuid4()}")

    assert invalid_status.status_code == 422
    assert invalid_status.json()["detail"]["code"] == "invalid_status"
    assert missing_worker.status_code == 404
