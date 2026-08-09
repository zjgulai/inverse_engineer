import asyncio
import re
from collections.abc import Iterator
from contextlib import contextmanager
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

_DATABASE_NAME = re.compile(r"^[a-z][a-z0-9_]*_test$")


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
    parsed = make_url(base_url)
    admin_url = parsed.set(database="postgres").render_as_string(hide_password=False)
    target_url = parsed.set(database=database_name).render_as_string(hide_password=False)
    asyncio.run(_create_database(admin_url, database_name))
    try:
        yield target_url
    finally:
        asyncio.run(_drop_database(admin_url, database_name))
