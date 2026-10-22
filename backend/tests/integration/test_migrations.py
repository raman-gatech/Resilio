import asyncio

import pytest
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from alembic import command
from tests.integration.conftest import integration_database_url, migration_config

pytestmark = pytest.mark.integration


async def table_names(url: str) -> set[str]:
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        names = await connection.run_sync(
            lambda sync_connection: inspect(sync_connection).get_table_names()
        )
    await engine.dispose()
    return set(names)


async def column_names(url: str, table: str) -> set[str]:
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        columns = await connection.run_sync(
            lambda sync_connection: inspect(sync_connection).get_columns(table)
        )
    await engine.dispose()
    return {str(column["name"]) for column in columns}


def test_migration_round_trip() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.downgrade(configuration, "base")
    assert "workflow_definitions" not in asyncio.run(table_names(url))

    command.upgrade(configuration, "head")
    assert {
        "alembic_version",
        "workflow_definitions",
        "task_definitions",
        "task_dependencies",
        "workflow_runs",
        "task_runs",
        "execution_events",
        "outbox_events",
        "workers",
        "task_attempts",
        "tenant_quotas",
        "submission_idempotency",
        "workflow_schedules",
    } <= asyncio.run(table_names(url))


def test_worker_schema_upgrades_from_event_allocator_revision() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0003")
    assert "workers" not in asyncio.run(table_names(url))

    command.upgrade(configuration, "head")
    assert "workers" in asyncio.run(table_names(url))


def test_outbox_schema_upgrades_from_worker_revision() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0004")
    assert "outbox_events" not in asyncio.run(table_names(url))

    command.upgrade(configuration, "head")
    assert "outbox_events" in asyncio.run(table_names(url))


def test_lease_integrity_upgrades_from_outbox_revision() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0005")
    command.upgrade(configuration, "head")

    assert "task_runs" in asyncio.run(table_names(url))


def test_retry_schema_upgrades_from_lease_revision() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0006")
    assert "task_attempts" not in asyncio.run(table_names(url))

    command.upgrade(configuration, "head")
    assert "task_attempts" in asyncio.run(table_names(url))


def test_control_schema_upgrades_from_retry_revision() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0007")
    names = asyncio.run(table_names(url))
    assert "tenant_quotas" not in names
    assert "submission_idempotency" not in names

    command.upgrade(configuration, "head")
    names = asyncio.run(table_names(url))
    assert {"tenant_quotas", "submission_idempotency"} <= names


def test_trace_context_upgrades_from_control_schema() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0008")
    assert "trace_context" not in asyncio.run(column_names(url, "workflow_runs"))

    command.upgrade(configuration, "head")
    assert "trace_context" in asyncio.run(column_names(url, "workflow_runs"))


def test_remaining_tasks_and_event_stream_index_upgrade_from_trace_context() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0009")
    assert "remaining_tasks" not in asyncio.run(column_names(url, "workflow_runs"))

    command.upgrade(configuration, "head")
    assert "remaining_tasks" in asyncio.run(column_names(url, "workflow_runs"))


def test_schedules_sagas_and_fanout_upgrade_from_remaining_tasks() -> None:
    url = integration_database_url()
    configuration = migration_config(url)

    command.upgrade(configuration, "head")
    command.downgrade(configuration, "20260823_0010")
    assert "workflow_schedules" not in asyncio.run(table_names(url))
    assert "compensation_handler" not in asyncio.run(column_names(url, "task_definitions"))
    assert "dynamic_handler" not in asyncio.run(column_names(url, "task_runs"))

    command.upgrade(configuration, "head")
    assert "workflow_schedules" in asyncio.run(table_names(url))
    assert "compensation_handler" in asyncio.run(column_names(url, "task_definitions"))
    assert "dynamic_handler" in asyncio.run(column_names(url, "task_runs"))
