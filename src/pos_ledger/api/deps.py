"""FastAPI dependency helpers for repository, settings, and admin authentication."""

import hmac
from typing import cast

from fastapi import HTTPException, Request, status

from pos_ledger.config import Settings
from pos_ledger.repo.protocol import LedgerRepository


def get_repo(request: Request) -> LedgerRepository:
    """Return the active LedgerRepository from FastAPI app state."""
    return cast(LedgerRepository, request.app.state.repo)


def get_settings(request: Request) -> Settings:
    """Return runtime Settings from FastAPI app state."""
    return cast(Settings, request.app.state.settings)


def _extract_admin_token(request: Request) -> str | None:
    """Extract admin token from X-Admin-Token or Authorization: Bearer headers."""
    x_token = request.headers.get("X-Admin-Token")
    if x_token is not None and x_token.strip():
        return x_token.strip()

    auth_header = request.headers.get("Authorization")
    if auth_header is not None:
        scheme, _, token = auth_header.partition(" ")
        if scheme.lower() == "bearer" and token.strip():
            return token.strip()
    return None


def require_admin_token(request: Request) -> None:
    """Enforce constant-time admin token check, failing closed in production mode."""
    settings = get_settings(request)
    expected = (settings.admin_api_token or "").strip()
    if not expected:
        if settings.app_env == "production":
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Admin authentication is not configured",
            )
        return

    provided = _extract_admin_token(request)
    if provided is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing admin authentication token",
        )
    if not hmac.compare_digest(provided.encode("utf-8"), expected.encode("utf-8")):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid admin authentication token",
        )
