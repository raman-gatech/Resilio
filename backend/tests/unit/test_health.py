from dataclasses import dataclass

from asgi_lifespan import LifespanManager
from httpx import ASGITransport, AsyncClient

from resilio.main import create_app
from resilio.readiness import ReadinessResult


@dataclass
class StubReadiness:
    result: ReadinessResult
    started: bool = False
    stopped: bool = False

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def check(self) -> ReadinessResult:
        return self.result


async def test_health_reports_service_identity() -> None:
    readiness = StubReadiness(ReadinessResult(ready=True, dependencies={}))
    application = create_app(readiness=readiness)
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ok",
        "service": "resilio-api",
        "version": "0.1.0",
    }
    assert readiness.started
    assert readiness.stopped


async def test_ready_reports_dependency_state() -> None:
    readiness = StubReadiness(
        ReadinessResult(
            ready=True,
            dependencies={"postgresql": "up", "redis": "up"},
        )
    )
    application = create_app(readiness=readiness)
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            response = await client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {
        "status": "ready",
        "dependencies": {"postgresql": "up", "redis": "up"},
    }


async def test_ready_returns_503_without_hiding_process_liveness() -> None:
    readiness = StubReadiness(
        ReadinessResult(
            ready=False,
            dependencies={"postgresql": "down", "redis": "up"},
        )
    )
    application = create_app(readiness=readiness)
    async with LifespanManager(application):
        async with AsyncClient(
            transport=ASGITransport(app=application), base_url="http://test"
        ) as client:
            ready_response = await client.get("/ready")
            health_response = await client.get("/health")

    assert ready_response.status_code == 503
    assert ready_response.json()["status"] == "not_ready"
    assert health_response.status_code == 200
