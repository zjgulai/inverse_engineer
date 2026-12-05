import json
from typing import Any
from urllib.parse import unquote, urlsplit

from pydantic import SecretStr
from sqlalchemy import Engine, event
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
from sqlalchemy.pool import NullPool


class UnsafeDatabaseTarget(ValueError):
    """Raised before a destructive test operation can target a non-test database."""


def _reveal_url(database_url: str | SecretStr) -> str:
    if isinstance(database_url, SecretStr):
        return database_url.get_secret_value()
    return database_url


def require_test_database_url(database_url: str | SecretStr) -> str:
    raw_url = _reveal_url(database_url)
    parsed = urlsplit(raw_url)
    database_name = unquote(parsed.path.rsplit("/", maxsplit=1)[-1])
    if parsed.scheme not in {"postgresql", "postgresql+asyncpg"}:
        raise UnsafeDatabaseTarget(
            "PostgreSQL test database URL must use the postgresql or postgresql+asyncpg scheme"
        )
    if not database_name.endswith("_test"):
        raise UnsafeDatabaseTarget("PostgreSQL test database name must end with _test")
    return raw_url


def _try_serialize_jsonb_payload_value(payload: Any) -> str | None:
    if not isinstance(payload, dict):
        return None
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))


@event.listens_for(Engine, "before_cursor_execute", retval=True)
def serialize_payload_parameter(
    dbapi_connection: Any,
    cursor: Any,
    statement: Any,
    parameters: Any,
    context: Any,
    executemany: bool,
) -> tuple[Any, Any]:
    """Serialize nested dict payload values asyncpg cannot bind for JSONB.

    Registered with retval=True, and a retval listener must always return the
    (statement, parameters) pair: SQLAlchemy unpacks the return value, so a
    None return fails the execution. Unchanged input passes through as-is.
    """

    if executemany and isinstance(parameters, (list, tuple)):
        compiled = getattr(context, "compiled", None)
        positiontup = getattr(compiled, "positiontup", None) if compiled else None
        if not positiontup:
            return statement, parameters
        try:
            payload_index = positiontup.index("payload")
        except ValueError:
            return statement, parameters
        if payload_index < 0:
            return statement, parameters
        rows: list[Any] = []
        updated = False
        for row in parameters:
            if isinstance(row, dict):
                payload = row.get("payload")
                serialized = _try_serialize_jsonb_payload_value(payload)
                if serialized is None:
                    rows.append(row)
                    continue
                updated = True
                row = row.copy()
                row["payload"] = serialized
                rows.append(row)
            elif isinstance(row, (tuple, list)):
                if payload_index >= len(row):
                    rows.append(row)
                    continue
                payload = row[payload_index]
                serialized = _try_serialize_jsonb_payload_value(payload)
                if serialized is None:
                    rows.append(row)
                    continue
                updated = True
                if isinstance(row, tuple):
                    row = list(row)
                row = row.copy()
                row[payload_index] = serialized
                rows.append(row)
            else:
                rows.append(row)
        if updated:
            return statement, rows
        return statement, parameters

    if isinstance(parameters, (list, tuple)):
        compiled = getattr(context, "compiled", None)
        positiontup = getattr(compiled, "positiontup", None) if compiled else None
        if not positiontup:
            return statement, parameters
        try:
            payload_index = positiontup.index("payload")
        except ValueError:
            return statement, parameters
        if payload_index < 0 or payload_index >= len(parameters):
            return statement, parameters
        payload = parameters[payload_index]
        serialized = _try_serialize_jsonb_payload_value(payload)
        if serialized is None:
            return statement, parameters
        if isinstance(parameters, tuple):
            parameters = list(parameters)
        parameters[payload_index] = serialized
        return statement, parameters

    if isinstance(parameters, dict):
        payload = parameters.get("payload")
        serialized = _try_serialize_jsonb_payload_value(payload)
        if serialized is not None:
            parameters["payload"] = serialized
    return statement, parameters


def _set_application_role(engine: AsyncEngine) -> AsyncEngine:
    @event.listens_for(engine.sync_engine, "checkout")
    def enforce_role(
        dbapi_connection: Any,
        _connection_record: Any,
        _connection_proxy: Any,
    ) -> None:
        cursor = dbapi_connection.cursor()
        try:
            cursor.execute("SET ROLE gtm_agent_app")
        finally:
            cursor.close()

    return engine


def create_database_engine(database_url: str | SecretStr) -> AsyncEngine:
    """Create a pooled runtime engine that fails closed into the application role."""

    return _set_application_role(
        create_async_engine(_reveal_url(database_url), pool_pre_ping=True)
    )


def create_isolated_database_engine(database_url: str | SecretStr) -> AsyncEngine:
    """Create a per-invocation runtime engine without cross-loop pooled state."""

    return _set_application_role(
        create_async_engine(
            _reveal_url(database_url),
            pool_pre_ping=True,
            poolclass=NullPool,
        )
    )


def create_session_factory(
    engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, expire_on_commit=False)
