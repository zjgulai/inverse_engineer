import asyncio
import re
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.db.session import UnsafeDatabaseTarget, require_test_database_url

_DATABASE_NAME = re.compile(r"^[a-z][a-z0-9_]*_test$")
_DISPOSABLE_BASE_DATABASE = "gtm_agent_test"
_DISPOSABLE_TEST_HOST = "127.0.0.1"
_DISPOSABLE_TEST_PORT = 55433
_DISPOSABLE_TEST_ROLE = "gtm_agent_test"
_CONNECTION_IDENTITY_QUERY_KEYS = frozenset(
    {"database", "dbname", "host", "password", "port", "user", "username"}
)


def require_disposable_test_database_url(base_url: str) -> str:
    """Validate the local-only service permitted to create/drop test databases."""

    raw_url = require_test_database_url(base_url)
    parsed = make_url(raw_url)
    if parsed.host != _DISPOSABLE_TEST_HOST:
        raise UnsafeDatabaseTarget(
            "disposable PostgreSQL test database must use the project host"
        )
    if parsed.port != _DISPOSABLE_TEST_PORT:
        raise UnsafeDatabaseTarget(
            "disposable PostgreSQL test database must use the project test port"
        )
    if parsed.username != _DISPOSABLE_TEST_ROLE:
        raise UnsafeDatabaseTarget(
            "disposable PostgreSQL test database must use the dedicated test role"
        )
    if parsed.database != _DISPOSABLE_BASE_DATABASE:
        raise UnsafeDatabaseTarget(
            "disposable PostgreSQL test database must use the project base database"
        )
    if _CONNECTION_IDENTITY_QUERY_KEYS.intersection(parsed.query):
        raise UnsafeDatabaseTarget(
            "disposable PostgreSQL test database cannot override connection identity"
        )
    return raw_url


async def _create_database(admin_url: str, database_name: str) -> None:
    engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as connection:
            await connection.execute(text(f'CREATE DATABASE "{database_name}"'))
    finally:
        await engine.dispose()


async def _drop_database(admin_url: str, database_name: str) -> None:
    engine = create_async_engine(admin_url, isolation_level="AUTOCOMMIT")
    try:
        async with engine.connect() as connection:
            await connection.execute(
                text(f'DROP DATABASE IF EXISTS "{database_name}" WITH (FORCE)')
            )
    finally:
        await engine.dispose()


@contextmanager
def temporary_test_database_url(base_url: str, prefix: str) -> Iterator[str]:
    database_name = f"{prefix}_{uuid4().hex[:10]}_test"
    if _DATABASE_NAME.fullmatch(database_name) is None:
        raise ValueError("temporary database name is not safe")
    parsed = make_url(require_disposable_test_database_url(base_url))
    admin_url = parsed.set(database="postgres").render_as_string(hide_password=False)
    target_url = parsed.set(database=database_name).render_as_string(hide_password=False)
    asyncio.run(_create_database(admin_url, database_name))
    try:
        yield target_url
    finally:
        asyncio.run(_drop_database(admin_url, database_name))
