"""Retry scheduler process entry point."""

import asyncio
import signal

from resilio.config import get_settings
from resilio.db.session import Database
from resilio.observability import configure_process, shutdown_tracing
from resilio.retry_scheduler.service import RetryScheduler


async def run() -> None:
    """Run delayed retry activation until SIGINT or SIGTERM."""

    settings = get_settings()
    configure_process(settings, service="resilio-retry-scheduler")
    database = Database(settings.database_url)
    scheduler = RetryScheduler(database, batch_size=settings.retry_scheduler_batch_size)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_name, stop_event.set)

    try:
        await scheduler.run_forever(
            poll_interval_seconds=settings.retry_scheduler_poll_interval_seconds,
            stop_event=stop_event,
        )
    finally:
        await database.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    asyncio.run(run())
