"""Lease reaper process entry point."""

import asyncio
import signal

from resilio.config import get_settings
from resilio.db.session import Database
from resilio.observability import configure_process, shutdown_tracing
from resilio.reaper.service import LeaseReaper


async def run() -> None:
    """Run lease and worker recovery until SIGINT or SIGTERM."""

    settings = get_settings()
    configure_process(settings, service="resilio-reaper")
    database = Database(settings.database_url)
    reaper = LeaseReaper(
        database,
        worker_dead_after_seconds=settings.worker_dead_after_seconds,
        batch_size=settings.reaper_batch_size,
    )
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_name, stop_event.set)

    try:
        await reaper.run_forever(
            poll_interval_seconds=settings.reaper_poll_interval_seconds,
            stop_event=stop_event,
        )
    finally:
        await database.dispose()
        shutdown_tracing()


if __name__ == "__main__":
    asyncio.run(run())
