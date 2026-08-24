import pytest

from resilio.worker.handlers import HandlerContext, UnknownHandlerError, default_handler_registry


def test_default_handler_registry_rejects_unknown_handlers() -> None:
    registry = default_handler_registry()

    with pytest.raises(UnknownHandlerError, match="missing"):
        registry.resolve("missing")


async def test_echo_handler_returns_input() -> None:
    from uuid import uuid4

    handler = default_handler_registry().resolve("echo")
    context = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="echo",
        input_data={"message": "hello"},
        configuration={},
    )

    assert await handler(context) == {"message": "hello"}


async def test_sleep_handler_rejects_unbounded_duration() -> None:
    from uuid import uuid4

    handler = default_handler_registry().resolve("sleep")
    context = HandlerContext(
        workflow_run_id=uuid4(),
        task_run_id=uuid4(),
        task_key="sleep",
        input_data={},
        configuration={"seconds": 61},
    )

    with pytest.raises(ValueError, match="between 0 and 60"):
        await handler(context)
