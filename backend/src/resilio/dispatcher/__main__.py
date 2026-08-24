"""Transactional outbox dispatcher process entry point."""

import asyncio
import signal

from redis.asyncio import Redis

from resilio.config import get_settings
from resilio.db.session import Database
from resilio.dispatcher.service import OutboxDispatcher
from resilio.observability import configure_process, shutdown_tracing
from resilio.worker.queue import RedisTaskQueue


async def run() -> None:
    """Run the outbox dispatcher until SIGINT or SIGTERM."""

    settings = get_settings()
    configure_process(settings, service="resilio-dispatcher")
    database = Database(settings.database_url)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    queue = RedisTaskQueue(
        redis,
        stream=settings.redis_task_stream,
        group=settings.redis_worker_group,
    )
    await queue.ensure_group()
    dispatcher = OutboxDispatcher(
        database,
        queue,
        batch_size=settings.dispatcher_batch_size,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_name, stop_event.set)

    try:
        await dispatcher.run_forever(
            poll_interval_seconds=settings.dispatcher_poll_interval_seconds,
            stop_event=stop_event,
        )
    finally:
        await redis.aclose()
        await database.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    asyncio.run(run())
