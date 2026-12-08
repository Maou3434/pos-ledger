"""FastAPI dependency helpers for accessing app-scoped repository and settings."""

from typing import cast

from fastapi import Request

from pos_ledger.config import Settings
from pos_ledger.repo.protocol import LedgerRepository


def get_repo(request: Request) -> LedgerRepository:
    """Return the active LedgerRepository from FastAPI app state."""
    return cast(LedgerRepository, request.app.state.repo)


def get_settings(request: Request) -> Settings:
    """Return runtime Settings from FastAPI app state."""
    return cast(Settings, request.app.state.settings)
