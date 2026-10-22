"""FastAPI dependency providers and authentication guards."""

import hmac
from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Header, HTTPException, Request, status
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


def _extract_bearer(authorization: str | None) -> str | None:
    if not authorization:
        return None
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() == "bearer" and token.strip():
        return token.strip()
    return None


def verify_public_credential(settings: Settings, credential: str | None) -> bool:
    """Return True when public API authentication is disabled or credential matches."""

    if not settings.auth_enabled:
        return True
    if not credential or not settings.public_api_keys:
        return False
    return any(
        hmac.compare_digest(credential.encode("utf-8"), candidate.encode("utf-8"))
        for candidate in settings.public_api_keys
    )


def verify_internal_credential(settings: Settings, credential: str | None) -> bool:
    """Return True when internal authentication is disabled or worker token matches."""

    if not settings.auth_enabled:
        return True
    expected = settings.internal_worker_token
    if not credential or not expected:
        return False
    return hmac.compare_digest(credential.encode("utf-8"), expected.encode("utf-8"))


async def require_public_api_key(
    settings: ApplicationSettings,
    x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Enforce tenant API key authentication on /v1 routes when enabled."""

    credential = x_api_key or _extract_bearer(authorization)
    if not verify_public_credential(settings, credential):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "code": "unauthorized",
                "message": "Valid public API key is required",
            },
            headers={"WWW-Authenticate": "Bearer"},
        )


async def require_internal_token(
    settings: ApplicationSettings,
    x_worker_token: Annotated[str | None, Header(alias="X-Worker-Token")] = None,
    authorization: Annotated[str | None, Header(alias="Authorization")] = None,
) -> None:
    """Enforce internal worker/admin token authentication on /internal routes when enabled."""

    credential = x_worker_token or _extract_bearer(authorization)
    if not verify_internal_credential(settings, credential):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail={
                "code": "unauthorized",
                "message": "Valid internal worker token is required",
            },
            headers={"WWW-Authenticate": "Bearer"},
        )
