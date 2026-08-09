from decimal import Decimal
from typing import Literal, Self
from urllib.parse import unquote, urlsplit
from uuid import UUID

from pydantic import AnyHttpUrl, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.core.types import NonEmptyStr


class Settings(BaseSettings):
    """Validated, immutable application settings loaded from the deployment environment."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        frozen=True,
        validate_default=True,
    )

    app_env: Literal["local", "test", "staging", "production"] = "local"

    database_url: SecretStr
    migration_database_url: SecretStr
    test_database_url: SecretStr
    redis_url: SecretStr

    object_store_endpoint: AnyHttpUrl
    object_store_bucket: str = Field(min_length=1)
    object_store_region: str = Field(min_length=1)
    object_store_access_key: SecretStr
    object_store_secret_key: SecretStr

    feishu_channel_enabled: bool = False
    feishu_tenant_key: str | None = Field(default=None, min_length=1)
    feishu_app_id: SecretStr | None = None
    feishu_app_secret: SecretStr | None = None
    feishu_api_base_url: AnyHttpUrl | None = None
    feishu_account_base_url: AnyHttpUrl | None = None
    feishu_transport: Literal["websocket", "webhook"] = "websocket"
    feishu_security_mode: Literal["audit", "strict", "compat"] = "audit"
    feishu_encrypt_key: SecretStr | None = None
    feishu_verification_token: SecretStr | None = None
    feishu_handler_version: str = Field(default="foundation-v1", min_length=1)
    feishu_stale_message_window_seconds: int = Field(default=1800, gt=0)

    feishu_knowledge_enabled: bool = False
    feishu_knowledge_credential_id: UUID | None = None
    feishu_knowledge_wiki_space_ids: tuple[NonEmptyStr, ...] = ()
    feishu_knowledge_docx_ids: tuple[NonEmptyStr, ...] = ()
    feishu_knowledge_bitable_app_tokens: tuple[NonEmptyStr, ...] = ()
    feishu_knowledge_spreadsheet_tokens: tuple[NonEmptyStr, ...] = ()

    enterprise_model_enabled: bool = False
    enterprise_model_provider: NonEmptyStr | None = None
    enterprise_model_api_base_url: AnyHttpUrl | None = None
    enterprise_model_credential_id: UUID | None = None
    enterprise_model_name: NonEmptyStr | None = None
    enterprise_embedding_model_name: NonEmptyStr | None = None
    enterprise_embedding_dimensions: int | None = Field(default=None, gt=0)
    enterprise_model_data_region: NonEmptyStr | None = None
    enterprise_model_retention_policy: NonEmptyStr | None = None
    enterprise_model_input_cost_per_million_usd: Decimal | None = Field(
        default=None, gt=0
    )
    enterprise_model_output_cost_per_million_usd: Decimal | None = Field(
        default=None, gt=0
    )
    enterprise_embedding_input_cost_per_million_usd: Decimal | None = Field(
        default=None, gt=0
    )
    enterprise_model_timeout_seconds: int = Field(default=30, gt=0)

    celery_stage_soft_time_limit_seconds: int = Field(default=270, gt=0)
    celery_stage_hard_time_limit_seconds: int = Field(default=300, gt=0)
    celery_stage_lease_seconds: int = Field(default=360, gt=0)
    celery_stage_max_retries: int = Field(default=3, ge=0)
    celery_publish_max_retries: int = Field(default=5, ge=0)
    celery_retry_base_seconds: int = Field(default=5, gt=0)
    celery_retry_max_seconds: int = Field(default=60, gt=0)
    celery_recovery_interval_seconds: int = Field(default=5, gt=0)

    report_token_active_key_id: str = Field(min_length=1)
    report_token_peppers: dict[str, SecretStr] = Field(min_length=1)

    deep_research_max_cost_usd: Decimal | None = Field(default=None, gt=0)
    deep_research_max_wall_minutes: int | None = Field(default=None, gt=0)
    deep_research_default_cost_usd: Decimal = Field(
        default=Decimal("5.00"),
        gt=0,
        max_digits=24,
        decimal_places=12,
    )
    deep_research_default_wall_minutes: int = Field(default=30, gt=0)
    deep_research_default_source_budget: int = Field(default=30, gt=0)

    @field_validator("database_url", "migration_database_url", "test_database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        raw_value = value.get_secret_value()
        if not raw_value.startswith(("postgresql://", "postgresql+asyncpg://")):
            raise ValueError("database_url must use PostgreSQL")
        return value

    @field_validator("test_database_url")
    @classmethod
    def validate_test_database_name(cls, value: SecretStr) -> SecretStr:
        parsed = urlsplit(value.get_secret_value())
        database_name = unquote(parsed.path.rsplit("/", maxsplit=1)[-1])
        if not database_name.endswith("_test"):
            raise ValueError("test_database_url database name must end with _test")
        return value

    @field_validator("redis_url")
    @classmethod
    def validate_redis_url(cls, value: SecretStr) -> SecretStr:
        raw_value = value.get_secret_value()
        if not raw_value.startswith(("redis://", "rediss://")):
            raise ValueError("redis_url must use Redis")
        return value

    @model_validator(mode="after")
    def validate_security_and_budgets(self) -> Self:
        cost_configured = self.deep_research_max_cost_usd is not None
        wall_configured = self.deep_research_max_wall_minutes is not None
        if cost_configured != wall_configured:
            raise ValueError("Deep Research cost and wall limits must be configured together")
        if (
            self.deep_research_max_cost_usd is not None
            and self.deep_research_default_cost_usd
            > self.deep_research_max_cost_usd
        ):
            raise ValueError("Deep Research default cost cannot exceed administrator cap")
        if (
            self.deep_research_max_wall_minutes is not None
            and self.deep_research_default_wall_minutes
            > self.deep_research_max_wall_minutes
        ):
            raise ValueError("Deep Research default wall time cannot exceed administrator cap")
        if (
            self.celery_stage_soft_time_limit_seconds
            >= self.celery_stage_hard_time_limit_seconds
        ):
            raise ValueError("Celery soft time limit must be below the hard time limit")
        if (
            self.enterprise_model_timeout_seconds
            >= self.celery_stage_soft_time_limit_seconds
        ):
            raise ValueError("enterprise model timeout must be below the Celery soft limit")
        if (
            self.celery_stage_lease_seconds
            <= self.celery_stage_hard_time_limit_seconds
        ):
            raise ValueError("Celery stage lease must exceed the hard time limit")
        if self.celery_retry_base_seconds > self.celery_retry_max_seconds:
            raise ValueError("Celery retry base cannot exceed retry maximum")
        if self.feishu_channel_enabled:
            required = {
                "FEISHU_TENANT_KEY": self.feishu_tenant_key,
                "FEISHU_APP_ID": self.feishu_app_id,
                "FEISHU_APP_SECRET": self.feishu_app_secret,
                "FEISHU_API_BASE_URL": self.feishu_api_base_url,
                "FEISHU_ACCOUNT_BASE_URL": self.feishu_account_base_url,
            }
            missing = sorted(name for name, value in required.items() if value is None)
            if missing:
                raise ValueError(
                    "enabled Feishu channel requires: " + ", ".join(missing)
                )
        if self.feishu_knowledge_enabled:
            knowledge_required = {
                "FEISHU_TENANT_KEY": self.feishu_tenant_key,
                "FEISHU_API_BASE_URL": self.feishu_api_base_url,
                "FEISHU_KNOWLEDGE_CREDENTIAL_ID": self.feishu_knowledge_credential_id,
            }
            missing = sorted(
                name for name, value in knowledge_required.items() if value is None
            )
            if missing:
                raise ValueError(
                    "enabled Feishu knowledge connector requires: " + ", ".join(missing)
                )
            approved_roots = (
                self.feishu_knowledge_wiki_space_ids
                + self.feishu_knowledge_docx_ids
                + self.feishu_knowledge_bitable_app_tokens
                + self.feishu_knowledge_spreadsheet_tokens
            )
            if not approved_roots:
                raise ValueError(
                    "enabled Feishu knowledge connector requires an approved root allowlist"
                )
        if self.enterprise_model_enabled:
            model_required = {
                "ENTERPRISE_MODEL_PROVIDER": self.enterprise_model_provider,
                "ENTERPRISE_MODEL_API_BASE_URL": self.enterprise_model_api_base_url,
                "ENTERPRISE_MODEL_CREDENTIAL_ID": self.enterprise_model_credential_id,
                "ENTERPRISE_MODEL_NAME": self.enterprise_model_name,
                "ENTERPRISE_EMBEDDING_MODEL_NAME": self.enterprise_embedding_model_name,
                "ENTERPRISE_EMBEDDING_DIMENSIONS": self.enterprise_embedding_dimensions,
                "ENTERPRISE_MODEL_DATA_REGION": self.enterprise_model_data_region,
                "ENTERPRISE_MODEL_RETENTION_POLICY": (
                    self.enterprise_model_retention_policy
                ),
                "ENTERPRISE_MODEL_INPUT_COST_PER_MILLION_USD": (
                    self.enterprise_model_input_cost_per_million_usd
                ),
                "ENTERPRISE_MODEL_OUTPUT_COST_PER_MILLION_USD": (
                    self.enterprise_model_output_cost_per_million_usd
                ),
                "ENTERPRISE_EMBEDDING_INPUT_COST_PER_MILLION_USD": (
                    self.enterprise_embedding_input_cost_per_million_usd
                ),
            }
            missing = sorted(
                name for name, value in model_required.items() if value is None
            )
            if missing:
                raise ValueError(
                    "enabled enterprise model requires: " + ", ".join(missing)
                )
        if (
            self.feishu_channel_enabled
            and self.app_env == "production"
            and self.feishu_security_mode != "strict"
        ):
            raise ValueError("production requires strict Feishu security mode")
        if (
            self.feishu_channel_enabled
            and self.app_env == "production"
            and self.feishu_transport == "webhook"
        ):
            if self.feishu_encrypt_key is None or self.feishu_verification_token is None:
                raise ValueError(
                    "production webhook requires encrypt_key and verification_token"
                )
        if self.report_token_active_key_id not in self.report_token_peppers:
            raise ValueError("active report token key must exist in the pepper keyring")
        return self

    @property
    def deep_research_enabled(self) -> bool:
        return (
            self.deep_research_max_cost_usd is not None
            and self.deep_research_max_wall_minutes is not None
        )
