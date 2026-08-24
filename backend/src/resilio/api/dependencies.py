"""FastAPI dependency providers."""

from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from resilio.config import Settings
from resilio.db.session import Database


async def get_database_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Provide one request-scoped SQLAlchemy session."""

    database: Database = request.app.state.database
    async with database.session() as session:
        yield session


DatabaseSession = Annotated[AsyncSession, Depends(get_database_session)]


def get_application_settings(request: Request) -> Settings:
    """Return the settings bound to this application instance."""

    settings: Settings = request.app.state.settings
    return settings


ApplicationSettings = Annotated[Settings, Depends(get_application_settings)]
