"""Scheduler service process entry point."""

import asyncio
import signal

from resilio.config import get_settings
from resilio.db.session import Database
from resilio.observability import configure_process, shutdown_tracing
from resilio.scheduler.service import Scheduler


async def run() -> None:
    """Run the scheduler until SIGINT or SIGTERM."""

    settings = get_settings()
    configure_process(settings, service="resilio-scheduler")
    database = Database(settings.database_url)
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_name, stop_event.set)

    scheduler = Scheduler(
        database,
        batch_size=settings.scheduler_batch_size,
        priority_aging_seconds=settings.priority_aging_seconds,
    )
    try:
        await scheduler.run_forever(
            poll_interval_seconds=settings.scheduler_poll_interval_seconds,
            stop_event=stop_event,
        )
    finally:
        await database.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    asyncio.run(run())
