"""Migration-path tests for the 0020 reverse core upgrade, replay and downgrade."""

from __future__ import annotations

import asyncio

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from tests.integration.db.test_m1a_evidence_integrity_schema import _database_at
from tests.integration.db.test_reverse_core_schema import REVERSE_REVISION, REVERSE_TABLES

PRIOR_REVISION = "0019_m1a_report_integrity"


def _stamp(database_url: str) -> str:
    engine = create_async_engine(database_url)

    async def read() -> str:
        async with engine.connect() as connection:
            return str(
                await connection.scalar(text("SELECT version_num FROM alembic_version"))
            )

    try:
        return asyncio.run(read())
    finally:
        asyncio.run(engine.dispose())


def _missing_tables(database_url: str, tables: tuple[str, ...]) -> set[str]:
    engine = create_async_engine(database_url)

    async def read() -> set[str]:
        async with engine.connect() as connection:
            missing = set()
            for table_name in tables:
                exists = await connection.scalar(
                    text("SELECT to_regclass(:relation)"),
                    {"relation": f"public.{table_name}"},
                )
                if exists is None:
                    missing.add(table_name)
            return missing

    try:
        return asyncio.run(read())
    finally:
        asyncio.run(engine.dispose())


def _row_counts(database_url: str, tables: tuple[str, ...]) -> dict[str, int]:
    engine = create_async_engine(database_url)

    async def read() -> dict[str, int]:
        async with engine.connect() as connection:
            return {
                table_name: int(
                    await connection.scalar(text(f"SELECT count(*) FROM public.{table_name}"))
                )
                for table_name in tables
            }

    try:
        return asyncio.run(read())
    finally:
        asyncio.run(engine.dispose())


def _upgrade(database_url: str, config: Config, revision: str) -> None:
    import os

    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = database_url
    try:
        command.upgrade(config, revision)
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def _downgrade(database_url: str, config: Config, revision: str) -> None:
    import os

    previous = os.environ.get("ALEMBIC_DATABASE_URL")
    os.environ["ALEMBIC_DATABASE_URL"] = database_url
    try:
        command.downgrade(config, revision)
    finally:
        if previous is None:
            os.environ.pop("ALEMBIC_DATABASE_URL", None)
        else:
            os.environ["ALEMBIC_DATABASE_URL"] = previous


def test_reverse_core_upgrade_from_0019() -> None:
    with _database_at(PRIOR_REVISION) as (database_url, config):
        assert _stamp(database_url) == PRIOR_REVISION
        _upgrade(database_url, config, REVERSE_REVISION)
        assert _stamp(database_url) == REVERSE_REVISION
        assert _missing_tables(database_url, REVERSE_TABLES) == set()


def test_reverse_core_replays_from_empty_database() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, _config):
        assert _stamp(database_url) == REVERSE_REVISION
        counts = _row_counts(database_url, REVERSE_TABLES)
        assert all(count == 0 for count in counts.values())


def test_reverse_core_downgrade_drops_tables() -> None:
    with _database_at(REVERSE_REVISION) as (database_url, config):
        _downgrade(database_url, config, PRIOR_REVISION)
        assert _stamp(database_url) == PRIOR_REVISION
        assert _missing_tables(database_url, REVERSE_TABLES) == set(REVERSE_TABLES)


def test_reverse_core_has_single_head() -> None:
    with _database_at(REVERSE_REVISION) as (_database_url, config):
        heads = list(ScriptDirectory.from_config(config).get_heads())
        assert heads == [REVERSE_REVISION]


def test_reverse_core_models_match_migrations() -> None:
    import os

    with _database_at(REVERSE_REVISION) as (database_url, config):
        previous = os.environ.get("ALEMBIC_DATABASE_URL")
        os.environ["ALEMBIC_DATABASE_URL"] = database_url
        try:
            command.check(config)
        finally:
            if previous is None:
                os.environ.pop("ALEMBIC_DATABASE_URL", None)
            else:
                os.environ["ALEMBIC_DATABASE_URL"] = previous
