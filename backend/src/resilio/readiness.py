"""Dependency readiness checks and resource lifecycle management."""

from dataclasses import dataclass
from typing import Protocol

from redis.asyncio import Redis

from resilio.config import Settings
from resilio.db.session import Database
from resilio.observability.metrics import DEPENDENCY_UP


@dataclass(frozen=True)
class ReadinessResult:
    """Readiness state for the service and each required dependency."""

    ready: bool
    dependencies: dict[str, str]


class Readiness(Protocol):
    """Interface that keeps readiness independently testable."""

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def check(self) -> ReadinessResult: ...


class DependencyReadiness:
    """Check that PostgreSQL and Redis can serve control-plane traffic."""

    def __init__(self, settings: Settings, database: Database) -> None:
        self._settings = settings
        self._database = database
        self._redis: Redis | None = None

    async def start(self) -> None:
        self._redis = Redis.from_url(self._settings.redis_url, decode_responses=True)

    async def stop(self) -> None:
        if self._redis is not None:
            await self._redis.aclose()

    async def check(self) -> ReadinessResult:
        dependencies: dict[str, str] = {}

        if self._redis is None:
            return ReadinessResult(
                ready=False,
                dependencies={"postgresql": "not_started", "redis": "not_started"},
            )

        try:
            await self._database.ping()
            dependencies["postgresql"] = "up"
        except Exception:
            dependencies["postgresql"] = "down"
        DEPENDENCY_UP.labels("postgresql").set(dependencies["postgresql"] == "up")

        try:
            await self._redis.ping()
            dependencies["redis"] = "up"
        except Exception:
            dependencies["redis"] = "down"
        DEPENDENCY_UP.labels("redis").set(dependencies["redis"] == "up")

        return ReadinessResult(
            ready=all(status == "up" for status in dependencies.values()),
            dependencies=dependencies,
        )
