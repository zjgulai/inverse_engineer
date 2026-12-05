import pytest
from pydantic import SecretStr

from app.db.session import UnsafeDatabaseTarget, require_test_database_url
from tests.integration.database_utils import (
    require_disposable_test_database_url,
    temporary_test_database_url,
)


def test_test_database_guard_accepts_exact_suffix_with_query() -> None:
    url = SecretStr(
        "postgresql+asyncpg://agent:password@db.internal/gtm_agent_test?ssl=require"
    )

    assert require_test_database_url(url).endswith("gtm_agent_test?ssl=require")


@pytest.mark.parametrize(
    ("url", "expected_fragment"),
    [
        ("postgresql+asyncpg://agent:password@db.internal/gtm_agent", "_test"),
        ("postgresql+asyncpg://agent:password@db.internal/gtm_agent_testing", "_test"),
        ("postgresql+asyncpg://agent:password@db.internal/", "_test"),
        ("sqlite:///gtm_agent_test", "scheme"),
    ],
)
def test_test_database_guard_rejects_unsafe_targets_without_leaking_url(
    url: str, expected_fragment: str
) -> None:
    with pytest.raises(UnsafeDatabaseTarget) as captured:
        require_test_database_url(SecretStr(url))

    assert "password" not in str(captured.value)
    assert expected_fragment in str(captured.value)


@pytest.mark.parametrize(
    "url",
    (
        "postgresql+asyncpg://gtm_agent_test:password@db.internal/gtm_agent_test",
        "postgresql+asyncpg://gtm_agent_test:password@localhost:55433/gtm_agent_test",
        "postgresql+asyncpg://gtm_agent_test:password@[::1]:55433/gtm_agent_test",
        "postgresql+asyncpg://production_admin:password@127.0.0.1:55433/gtm_agent_test",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:5432/gtm_agent_test",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/other_test",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?host=db.internal",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?port=5432",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?user=production_admin",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?password=override",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?database=production",
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test?dbname=production",
    ),
)
def test_disposable_database_guard_requires_local_test_service_without_leaking_url(
    url: str,
) -> None:
    with pytest.raises(UnsafeDatabaseTarget) as captured:
        require_disposable_test_database_url(SecretStr(url))

    assert "password" not in str(captured.value)
    assert "disposable PostgreSQL" in str(captured.value)


def test_disposable_database_guard_accepts_project_local_test_service() -> None:
    url = SecretStr(
        "postgresql+asyncpg://gtm_agent_test:password@127.0.0.1:55433/gtm_agent_test"
    )

    assert require_disposable_test_database_url(url).endswith("gtm_agent_test")


def test_temporary_database_helper_rejects_remote_target_before_connecting() -> None:
    with pytest.raises(UnsafeDatabaseTarget):
        with temporary_test_database_url(
            "postgresql+asyncpg://gtm_agent_test:password@db.internal/gtm_agent_test",
            "guard",
        ):
            pytest.fail("remote database must not be opened")
