"""FastAPI application factory, exception mapping, and PostgreSQL lifespan."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from pos_ledger.api.deps import get_repo, get_settings
from pos_ledger.api.routes_admin_and_loyalty import admin_router, loyalty_router
from pos_ledger.api.routes_events import router as events_router
from pos_ledger.api.routes_gift_cards import router as gift_cards_router
from pos_ledger.api.routes_totals import router as totals_router
from pos_ledger.config import Settings
from pos_ledger.db.pool import create_pool, init_schema
from pos_ledger.domain.models import (
    EntityNotFoundError,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
)
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import LedgerRepository


def _register_exception_handlers(app: FastAPI) -> None:
    """Map pure domain exceptions to explicit HTTP status codes."""

    @app.exception_handler(EntityNotFoundError)
    async def handle_not_found(_req: Request, exc: EntityNotFoundError) -> JSONResponse:
        return JSONResponse(status_code=status.HTTP_404_NOT_FOUND, content={"detail": str(exc)})

    @app.exception_handler(InsufficientFundsError)
    async def handle_insufficient(_req: Request, exc: InsufficientFundsError) -> JSONResponse:
        return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"detail": str(exc)})

    @app.exception_handler(LeaseLimitExceededError)
    async def handle_lease_limit(_req: Request, exc: LeaseLimitExceededError) -> JSONResponse:
        return JSONResponse(status_code=status.HTTP_409_CONFLICT, content={"detail": str(exc)})

    @app.exception_handler(InvalidEventError)
    async def handle_invalid_event(_req: Request, exc: InvalidEventError) -> JSONResponse:
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content={"detail": str(exc)},
        )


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
    return app
