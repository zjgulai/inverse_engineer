from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest
from pydantic import ValidationError


def _settings_type() -> type[Any]:
    try:
        from app.config import Settings
    except ImportError as exc:
        pytest.fail(f"Settings is not implemented: {exc}")
    return Settings


@pytest.fixture
def base_values() -> Iterator[dict[str, Any]]:
    values: dict[str, Any] = {
        "app_env": "local",
        "database_url": "postgresql+asyncpg://agent:password@db.internal/agent",
        "migration_database_url": "postgresql+asyncpg://migrator:password@db.internal/agent",
        "test_database_url": (
            "postgresql+asyncpg://agent_test:password@db.internal/agent_test"
        ),
        "redis_url": "redis://redis.internal:6379/0",
        "object_store_endpoint": "https://objects.internal.example.com",
        "object_store_bucket": "gtm-agent",
        "object_store_region": "us-west-2",
        "object_store_access_key": "object-access-key",
        "object_store_secret_key": "object-store-super-secret",
        "feishu_channel_enabled": False,
        "feishu_tenant_key": None,
        "feishu_app_id": "cli_test_app",
        "feishu_app_secret": "feishu-super-secret",
        "feishu_api_base_url": "https://open.private-feishu.example.com",
        "feishu_account_base_url": "https://accounts.private-feishu.example.com",
        "feishu_transport": "websocket",
        "feishu_security_mode": "audit",
        "feishu_encrypt_key": None,
        "feishu_verification_token": None,
        "report_token_active_key_id": "key-2026-07",
        "report_token_peppers": {
            "key-2026-07": "report-pepper-super-secret",
            "key-previous": "previous-report-pepper-secret",
        },
    }
    yield values


def test_deep_research_is_disabled_when_both_limits_are_absent(
    base_values: dict[str, Any],
) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.deep_research_enabled is False


def test_dr_d1_a_defaults_are_frozen_without_enabling_runtime(
    base_values: dict[str, Any],
) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.deep_research_default_cost_usd == Decimal("5.00")
    assert settings.deep_research_default_wall_minutes == 30
    assert settings.deep_research_default_source_budget == 30
    assert settings.deep_research_enabled is False


@pytest.mark.parametrize(
    ("configured_limit", "value"),
    [
        ("deep_research_max_cost_usd", Decimal("5.00")),
        ("deep_research_max_wall_minutes", 30),
    ],
)
def test_deep_research_rejects_a_single_limit(
    base_values: dict[str, Any], configured_limit: str, value: object
) -> None:
    base_values[configured_limit] = value

    with pytest.raises(ValidationError, match="configured together"):
        _settings_type()(_env_file=None, **base_values)


def test_deep_research_is_enabled_with_two_positive_limits(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        deep_research_max_cost_usd=Decimal("7.50"),
        deep_research_max_wall_minutes=45,
    )

    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.deep_research_enabled is True
    assert settings.deep_research_max_cost_usd == Decimal("7.50")
    assert settings.deep_research_max_wall_minutes == 45


def test_deep_research_rejects_non_positive_limits(base_values: dict[str, Any]) -> None:
    base_values.update(
        deep_research_max_cost_usd=Decimal("0"),
        deep_research_max_wall_minutes=-1,
    )

    with pytest.raises(ValidationError):
        _settings_type()(_env_file=None, **base_values)


def test_enterprise_model_is_disabled_and_configuration_is_deferred_by_default(
    base_values: dict[str, Any],
) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.enterprise_model_enabled is False
    assert settings.enterprise_model_api_base_url is None
    assert settings.enterprise_model_credential_id is None


def test_enabled_enterprise_model_requires_complete_approved_configuration(
    base_values: dict[str, Any],
) -> None:
    base_values["enterprise_model_enabled"] = True

    with pytest.raises(ValidationError, match="enabled enterprise model requires"):
        _settings_type()(_env_file=None, **base_values)


def test_enabled_enterprise_model_accepts_credential_reference_not_raw_secret(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        enterprise_model_enabled=True,
        enterprise_model_provider="private-approved-provider",
        enterprise_model_api_base_url="https://models.internal.example.com",
        enterprise_model_credential_id="00000000-0000-4500-8000-000000000001",
        enterprise_model_name="approved-chat-v1",
        enterprise_embedding_model_name="approved-embedding-v1",
        enterprise_embedding_dimensions=3,
        enterprise_model_data_region="private-dc-west",
        enterprise_model_retention_policy="zero-retention-contract",
        enterprise_model_input_cost_per_million_usd=Decimal("2.00"),
        enterprise_model_output_cost_per_million_usd=Decimal("8.00"),
        enterprise_embedding_input_cost_per_million_usd=Decimal("0.25"),
    )

    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.enterprise_model_enabled is True
    assert settings.enterprise_embedding_dimensions == 3
    assert "api_key" not in settings.model_dump()


def test_settings_preserve_private_feishu_endpoints(base_values: dict[str, Any]) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    assert str(settings.feishu_api_base_url) == "https://open.private-feishu.example.com/"
    assert str(settings.feishu_account_base_url) == "https://accounts.private-feishu.example.com/"


def test_disabled_feishu_channel_allows_deployment_configuration_to_be_deferred(
    base_values: dict[str, Any],
) -> None:
    for key in (
        "feishu_tenant_key",
        "feishu_app_id",
        "feishu_app_secret",
        "feishu_api_base_url",
        "feishu_account_base_url",
    ):
        base_values.pop(key, None)

    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.feishu_channel_enabled is False
    assert settings.feishu_app_id is None


def test_feishu_knowledge_connector_is_disabled_and_fail_closed_by_default(
    base_values: dict[str, Any],
) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.feishu_knowledge_enabled is False
    assert settings.feishu_knowledge_credential_id is None
    assert settings.feishu_knowledge_wiki_space_ids == ()
    assert settings.feishu_knowledge_docx_ids == ()
    assert settings.feishu_knowledge_bitable_app_tokens == ()
    assert settings.feishu_knowledge_spreadsheet_tokens == ()


def test_feishu_knowledge_connector_is_independent_from_channel(
    base_values: dict[str, Any],
) -> None:
    credential_id = "00000000-0000-4000-8000-000000000801"
    base_values.update(
        feishu_channel_enabled=False,
        feishu_tenant_key="tenant-a",
        feishu_knowledge_enabled=True,
        feishu_knowledge_credential_id=credential_id,
        feishu_knowledge_wiki_space_ids=("space1",),
    )
    base_values.pop("feishu_account_base_url")
    base_values.pop("feishu_app_id")
    base_values.pop("feishu_app_secret")

    settings = _settings_type()(_env_file=None, **base_values)

    assert settings.feishu_channel_enabled is False
    assert str(settings.feishu_knowledge_credential_id) == credential_id
    assert settings.feishu_knowledge_wiki_space_ids == ("space1",)


def test_enabled_feishu_knowledge_connector_requires_an_explicit_allowlist(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        feishu_tenant_key="tenant-a",
        feishu_knowledge_enabled=True,
        feishu_knowledge_credential_id="00000000-0000-4000-8000-000000000801",
    )

    with pytest.raises(ValidationError, match="approved root allowlist"):
        _settings_type()(_env_file=None, **base_values)


def test_feishu_knowledge_allowlist_rejects_blank_roots(
    base_values: dict[str, Any],
) -> None:
    base_values.update(feishu_knowledge_wiki_space_ids=("   ",))

    with pytest.raises(ValidationError):
        _settings_type()(_env_file=None, **base_values)


def test_disabled_knowledge_settings_compile_to_an_empty_runtime_allowlist(
    base_values: dict[str, Any],
) -> None:
    from app.connectors.feishu.allowlist import FeishuApprovedRoots

    base_values.update(feishu_knowledge_wiki_space_ids=("space1",))
    settings = _settings_type()(_env_file=None, **base_values)

    assert FeishuApprovedRoots.from_settings(settings) == FeishuApprovedRoots()


def test_enabled_knowledge_settings_compile_to_exact_runtime_allowlists(
    base_values: dict[str, Any],
) -> None:
    from app.connectors.feishu.allowlist import FeishuApprovedRoots

    base_values.update(
        feishu_tenant_key="tenant-a",
        feishu_knowledge_enabled=True,
        feishu_knowledge_credential_id="00000000-0000-4000-8000-000000000801",
        feishu_knowledge_wiki_space_ids=("space1",),
        feishu_knowledge_docx_ids=("doc1",),
        feishu_knowledge_bitable_app_tokens=("app1",),
        feishu_knowledge_spreadsheet_tokens=("sheet1",),
    )
    settings = _settings_type()(_env_file=None, **base_values)

    assert FeishuApprovedRoots.from_settings(settings) == FeishuApprovedRoots(
        wiki_space_ids=frozenset({"space1"}),
        docx_ids=frozenset({"doc1"}),
        bitable_app_tokens=frozenset({"app1"}),
        spreadsheet_tokens=frozenset({"sheet1"}),
    )


def test_enabled_feishu_channel_requires_complete_tenant_configuration(
    base_values: dict[str, Any],
) -> None:
    base_values.update(feishu_channel_enabled=True, feishu_tenant_key="tenant-a")
    base_values.pop("feishu_app_secret")

    with pytest.raises(ValidationError, match="enabled Feishu channel"):
        _settings_type()(_env_file=None, **base_values)


def test_settings_repr_redacts_secret_values(base_values: dict[str, Any]) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    rendered = repr(settings)
    assert "password" not in rendered
    assert "object-access-key" not in rendered
    assert "feishu-super-secret" not in rendered
    assert "object-store-super-secret" not in rendered
    assert "report-pepper-super-secret" not in rendered
    assert "previous-report-pepper-secret" not in rendered


def test_production_requires_strict_feishu_security(base_values: dict[str, Any]) -> None:
    base_values.update(
        app_env="production",
        feishu_channel_enabled=True,
        feishu_tenant_key="tenant-a",
        feishu_security_mode="audit",
    )

    with pytest.raises(ValidationError, match="strict"):
        _settings_type()(_env_file=None, **base_values)


def test_production_webhook_requires_encryption_and_verification_secrets(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        app_env="production",
        feishu_channel_enabled=True,
        feishu_tenant_key="tenant-a",
        feishu_security_mode="strict",
        feishu_transport="webhook",
    )

    with pytest.raises(ValidationError, match="encrypt_key and verification_token"):
        _settings_type()(_env_file=None, **base_values)


def test_report_token_active_key_must_exist_in_keyring(base_values: dict[str, Any]) -> None:
    base_values["report_token_active_key_id"] = "missing-key"

    with pytest.raises(ValidationError, match="active report token key"):
        _settings_type()(_env_file=None, **base_values)


def test_app_environment_cannot_be_empty(base_values: dict[str, Any]) -> None:
    base_values["app_env"] = ""

    with pytest.raises(ValidationError):
        _settings_type()(_env_file=None, **base_values)


def test_database_urls_are_distinct_and_secret(base_values: dict[str, Any]) -> None:
    settings = _settings_type()(_env_file=None, **base_values)

    rendered = repr(settings)
    assert "migrator:password" not in rendered
    assert "agent_test:password" not in rendered
    assert settings.database_url != settings.test_database_url


def test_celery_stage_time_limits_and_lease_are_strictly_ordered(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        celery_stage_soft_time_limit_seconds=60,
        celery_stage_hard_time_limit_seconds=60,
        celery_stage_lease_seconds=30,
    )

    with pytest.raises(ValidationError, match="soft time limit"):
        _settings_type()(_env_file=None, **base_values)


def test_model_timeout_must_finish_before_celery_soft_limit(
    base_values: dict[str, Any],
) -> None:
    base_values.update(
        enterprise_model_timeout_seconds=60,
        celery_stage_soft_time_limit_seconds=60,
        celery_stage_hard_time_limit_seconds=90,
        celery_stage_lease_seconds=120,
    )

    with pytest.raises(ValidationError, match="model timeout"):
        _settings_type()(_env_file=None, **base_values)


@pytest.mark.parametrize(
    "test_database_url",
    [
        "postgresql+asyncpg://agent:password@db.internal/agent",
        "postgresql+asyncpg://agent:password@db.internal/test_database?ssl=require",
    ],
)
def test_test_database_requires_fixed_test_suffix(
    base_values: dict[str, Any], test_database_url: str
) -> None:
    base_values["test_database_url"] = test_database_url

    with pytest.raises(ValidationError, match="_test"):
        _settings_type()(_env_file=None, **base_values)
