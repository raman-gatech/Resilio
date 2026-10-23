"""FastAPI application factory and process entry point."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from resilio import __version__
from resilio.api.events import EventStreamHub
from resilio.api.events import router as events_router
from resilio.api.health import router as health_router
from resilio.api.operations import router as operations_router
from resilio.api.workers import router as worker_router
from resilio.api.workflows import internal_router as internal_workflow_router
from resilio.api.workflows import router as workflow_router
from resilio.config import Settings, get_settings
from resilio.db.session import Database
from resilio.observability import configure_process
from resilio.observability.middleware import observe_http
from resilio.readiness import DependencyReadiness, Readiness


def create_app(
    *,
    settings: Settings | None = None,
    readiness: Readiness | None = None,
    database: Database | None = None,
) -> FastAPI:
    """Create an application with injectable dependencies for testing."""

    app_settings = settings or get_settings()
    owns_database = database is None
    app_database = database or Database(
        app_settings.database_url,
        pool_size=app_settings.database_pool_size,
        max_overflow=app_settings.database_max_overflow,
        pool_recycle=app_settings.database_pool_recycle_seconds,
        pool_timeout=app_settings.database_pool_timeout_seconds,
    )
    app_readiness = readiness or DependencyReadiness(app_settings, app_database)
    configure_process(app_settings, service=app_settings.service_name, metrics=False)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        await app_readiness.start()
        try:
            yield
        finally:
            await app_readiness.stop()
            if owns_database:
                await app_database.dispose()

    application = FastAPI(
        title="Resilio API",
        summary="Fault-tolerant distributed workflow orchestration",
        version=__version__,
        lifespan=lifespan,
    )
    application.state.service_name = app_settings.service_name
    application.state.settings = app_settings
    application.state.readiness = app_readiness
    application.state.database = app_database
    application.state.event_hub = EventStreamHub(
        app_database,
        poll_interval_seconds=app_settings.event_stream_poll_interval_seconds,
    )
    application.add_middleware(
        CORSMiddleware,
        allow_origins=app_settings.cors_origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    application.middleware("http")(observe_http)
    application.include_router(health_router)
    application.include_router(operations_router)
    application.include_router(workflow_router)
    application.include_router(internal_workflow_router)
    application.include_router(worker_router)
    application.include_router(events_router)
    application.mount("/metrics", make_asgi_app())
    return application


app = create_app()
