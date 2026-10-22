import asyncio
import os
from collections.abc import AsyncIterator
from pathlib import Path

import pytest
import pytest_asyncio
from alembic.config import Config
from redis.asyncio import Redis
from sqlalchemy import text

from alembic import command
from resilio.db.session import Database

BACKEND_ROOT = Path(__file__).resolve().parents[2]


def integration_database_url() -> str:
    url = os.environ.get("RESILIO_TEST_DATABASE_URL")
    if not url:
        pytest.fail(
            "RESILIO_TEST_DATABASE_URL is required; run `make backend-integration`",
            pytrace=False,
        )
    return url


def integration_redis_url() -> str:
    url = os.environ.get("RESILIO_TEST_REDIS_URL")
    if not url:
        pytest.fail(
            "RESILIO_TEST_REDIS_URL is required; run `make backend-integration`",
            pytrace=False,
        )
    return url


def migration_config(url: str) -> Config:
    configuration = Config(str(BACKEND_ROOT / "alembic.ini"))
    configuration.set_main_option("script_location", str(BACKEND_ROOT / "alembic"))
    configuration.set_main_option("sqlalchemy.url", url)
    return configuration


async def run_migration(command_function: object, revision: str) -> None:
    url = integration_database_url()
    configuration = migration_config(url)
    await asyncio.to_thread(command_function, configuration, revision)  # type: ignore[arg-type]


@pytest_asyncio.fixture
async def database() -> AsyncIterator[Database]:
    await run_migration(command.upgrade, "head")
    database = Database(integration_database_url())
    async with database.engine.begin() as connection:
        await connection.execute(
            text(
                "TRUNCATE workflow_schedules, submission_idempotency, outbox_events, "
                "execution_events, task_attempts, task_runs, workflow_runs, tenant_quotas, "
                "task_dependencies, task_definitions, workflow_definitions, workers CASCADE"
            )
        )
    try:
        yield database
    finally:
        await database.dispose()


@pytest_asyncio.fixture
async def redis_client() -> AsyncIterator[Redis]:
    redis = Redis.from_url(integration_redis_url(), decode_responses=True)
    await redis.flushdb()
    try:
        yield redis
    finally:
        await redis.flushdb()
        await redis.aclose()
