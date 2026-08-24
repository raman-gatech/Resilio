"""Distributed worker process entry point."""

import asyncio
import signal
import socket
from uuid import uuid4

from redis.asyncio import Redis

from resilio.config import get_settings
from resilio.db.session import Database
from resilio.observability import configure_process, shutdown_tracing
from resilio.worker.handlers import default_handler_registry
from resilio.worker.queue import RedisTaskQueue
from resilio.worker.runtime import DistributedWorker


async def run() -> None:
    """Run one configured worker until SIGINT or SIGTERM."""

    settings = get_settings()
    configure_process(settings, service="resilio-worker")
    database = Database(settings.database_url)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    queue = RedisTaskQueue(
        redis,
        stream=settings.redis_task_stream,
        group=settings.redis_worker_group,
    )
    worker = DistributedWorker(
        database,
        queue,
        default_handler_registry(),
        worker_id=settings.worker_id or uuid4(),
        hostname=socket.gethostname(),
        capacity=settings.worker_capacity,
        poll_block_ms=settings.worker_poll_block_ms,
        lease_duration_seconds=settings.task_lease_duration_seconds,
        lease_heartbeat_seconds=settings.task_lease_heartbeat_seconds,
        worker_heartbeat_seconds=settings.worker_heartbeat_seconds,
        pending_idle_ms=settings.worker_pending_idle_ms,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_name, stop_event.set)

    try:
        await worker.run_forever(stop_event=stop_event)
    finally:
        await redis.aclose()
        await database.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    asyncio.run(run())
