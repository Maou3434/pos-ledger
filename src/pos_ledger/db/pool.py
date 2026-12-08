"""Database connection pool and idempotent schema initialization."""

from importlib.resources import files

from psycopg_pool import AsyncConnectionPool

SCHEMA_LOCK_NS = 777
SCHEMA_LOCK_KEY = 1


def load_schema_sql() -> str:
    """Read the bundled PostgreSQL DDL script."""
    return files("pos_ledger.db").joinpath("schema.sql").read_text(encoding="utf-8")


def create_pool(database_url: str, min_size: int = 2, max_size: int = 16) -> AsyncConnectionPool:
    """Create an unopened psycopg async connection pool."""
    return AsyncConnectionPool(
        conninfo=database_url, min_size=min_size, max_size=max_size, open=False
    )


async def init_schema(pool: AsyncConnectionPool) -> None:
    """Apply DDL statements idempotently under a PostgreSQL advisory transaction lock."""
    ddl = load_schema_sql()
    async with pool.connection() as conn, conn.transaction():
        await conn.execute(
            "SELECT pg_advisory_xact_lock(%s, %s)",
            (SCHEMA_LOCK_NS, SCHEMA_LOCK_KEY),
        )
        await conn.execute(ddl)
