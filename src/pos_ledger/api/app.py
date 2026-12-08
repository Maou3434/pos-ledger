"""FastAPI application factory, exception mapping, and PostgreSQL lifespan."""

import re
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from pos_ledger.api.deps import get_repo, get_settings
from pos_ledger.api.routes_admin_and_loyalty import (
    admin_router,
    loyalty_router,
    reconciliation_router,
)
from pos_ledger.api.routes_events import router as events_router
from pos_ledger.api.routes_gift_cards import router as gift_cards_router
from pos_ledger.api.routes_totals import router as totals_router
from pos_ledger.api.schemas import BatchRollbackErrorOut
from pos_ledger.config import Settings
from pos_ledger.db.pool import create_pool, init_schema
from pos_ledger.domain.models import (
    DomainError,
    EntityNotFoundError,
    EventConflictError,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
)
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import LedgerRepository

_EVENT_ID_RE = re.compile(
    r"event_id\s+([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})"
)

_DOMAIN_ERROR_MAP: tuple[tuple[type[DomainError], int, str], ...] = (
    (EventConflictError, status.HTTP_409_CONFLICT, "EVENT_PAYLOAD_CONFLICT"),
    (InsufficientFundsError, status.HTTP_409_CONFLICT, "INSUFFICIENT_FUNDS"),
    (LeaseLimitExceededError, status.HTTP_409_CONFLICT, "LEASE_LIMIT_EXCEEDED"),
    (EntityNotFoundError, status.HTTP_404_NOT_FOUND, "ENTITY_NOT_FOUND"),
    (InvalidEventError, status.HTTP_422_UNPROCESSABLE_CONTENT, "INVALID_EVENT"),
)


def _extract_error_event_id(exc: DomainError) -> UUID | None:
    """Extract an optional event_id attached to or referenced by a domain exception."""
    attached = getattr(exc, "event_id", None)
    if isinstance(attached, UUID):
        return attached
    if isinstance(exc, EventConflictError):
        match = _EVENT_ID_RE.search(str(exc))
        if match is not None:
            return UUID(match.group(1))
    return None


def _build_domain_handler(
    status_code: int, error_code: str
) -> Callable[[Request, Exception], Awaitable[JSONResponse]]:
    """Build an async FastAPI exception handler returning single or batch rollback JSON."""

    async def handler(request: Request, exc: Exception) -> JSONResponse:
        if request.url.path == "/events/batch" and isinstance(exc, DomainError):
            body = BatchRollbackErrorOut(
                detail=str(exc),
                error_code=error_code,
                event_id=_extract_error_event_id(exc),
                batch_rolled_back=True,
            )
            return JSONResponse(status_code=status_code, content=body.model_dump(mode="json"))
        return JSONResponse(status_code=status_code, content={"detail": str(exc)})

    return handler


def _register_exception_handlers(app: FastAPI) -> None:
    """Map pure domain exceptions to explicit HTTP status codes."""
    for exc_type, status_code, error_code in _DOMAIN_ERROR_MAP:
        app.add_exception_handler(exc_type, _build_domain_handler(status_code, error_code))


def create_app(
    settings: Settings | None = None,
    repo: LedgerRepository | None = None,
) -> FastAPI:
    """Build and configure the FastAPI application."""
    resolved_settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        app_instance.state.settings = resolved_settings
        if repo is not None:
            app_instance.state.repo = repo
            yield
            return

        pool = create_pool(resolved_settings.database_url)
        await pool.open()
        try:
            await init_schema(pool)
            app_instance.state.repo = PostgresLedgerRepository(
                pool=pool,
                config=resolved_settings.to_ledger_config(),
            )
            yield
        finally:
            await pool.close()

    app = FastAPI(title="pos-ledger", version="0.1.0", lifespan=lifespan)
    _register_exception_handlers(app)

    @app.get("/health")
    async def health(request: Request) -> dict[str, str]:
        db_ok = await get_repo(request).health_check()
        return {
            "status": "ok" if db_ok else "degraded",
            "replica_id": get_settings(request).replica_id,
            "db": "ok" if db_ok else "error",
        }

    app.include_router(events_router)
    app.include_router(totals_router)
    app.include_router(gift_cards_router)
    app.include_router(loyalty_router)
    app.include_router(admin_router)
    app.include_router(reconciliation_router)
    return app
