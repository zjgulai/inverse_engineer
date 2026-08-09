import pytest
from pydantic import SecretStr

from app.db.session import UnsafeDatabaseTarget, require_test_database_url


def test_test_database_guard_accepts_exact_suffix_with_query() -> None:
    url = SecretStr(
        "postgresql+asyncpg://agent:password@db.internal/gtm_agent_test?ssl=require"
    )

    assert require_test_database_url(url).endswith("gtm_agent_test?ssl=require")


@pytest.mark.parametrize(
    "url",
    [
        "postgresql+asyncpg://agent:password@db.internal/gtm_agent",
        "postgresql+asyncpg://agent:password@db.internal/gtm_agent_testing",
        "postgresql+asyncpg://agent:password@db.internal/",
        "sqlite:///gtm_agent_test",
    ],
)
def test_test_database_guard_rejects_unsafe_targets_without_leaking_url(url: str) -> None:
    with pytest.raises(UnsafeDatabaseTarget) as captured:
        require_test_database_url(SecretStr(url))

    assert "password" not in str(captured.value)
    assert "_test" in str(captured.value)
