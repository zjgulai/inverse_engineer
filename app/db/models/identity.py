from datetime import datetime
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import Mapped, mapped_column

from app.db.base import Base, TimestampMixin

UUID_DEFAULT = text("gen_random_uuid()")


class Tenant(TimestampMixin, Base):
    __tablename__ = "tenants"

    tenant_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    tenant_key: Mapped[str] = mapped_column(String(128), nullable=False, unique=True)
    display_name: Mapped[str] = mapped_column(String(255), nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))


class Principal(TimestampMixin, Base):
    __tablename__ = "principals"
    __table_args__ = (
        CheckConstraint(
            "kind IN ('user', 'group', 'chat', 'service')",
            name="principal_kind",
        ),
        UniqueConstraint("tenant_key", "kind", "external_key"),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    principal_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    kind: Mapped[str] = mapped_column(String(32), nullable=False)
    external_key: Mapped[str | None] = mapped_column(String(255))
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))
    row_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))


class PrincipalMembership(TimestampMixin, Base):
    __tablename__ = "principal_memberships"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "group_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "member_principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "group_principal_id", "member_principal_id"),
        CheckConstraint(
            "group_principal_id <> member_principal_id",
            name="membership_no_self_reference",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    membership_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    group_principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    member_principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class PrincipalACLEpoch(Base):
    __tablename__ = "principal_acl_epochs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        CheckConstraint("acl_epoch >= 0", name="acl_epoch_nonnegative"),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), primary_key=True)
    acl_epoch: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("0"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class UserIdentity(TimestampMixin, Base):
    __tablename__ = "user_identities"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "provider", "app_scoped_open_id"),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    identity_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    app_scoped_open_id: Mapped[str] = mapped_column(String(255), nullable=False)
    active: Mapped[bool] = mapped_column(Boolean, nullable=False, server_default=text("true"))


class Resource(TimestampMixin, Base):
    __tablename__ = "resources"
    __table_args__ = (
        UniqueConstraint("tenant_key", "connector_name", "external_id"),
        CheckConstraint(
            "status IN ('active', 'deleted', 'revoked')",
            name="resource_status",
        ),
    )

    tenant_key: Mapped[str] = mapped_column(
        String(128), ForeignKey("tenants.tenant_key", ondelete="CASCADE"), primary_key=True
    )
    resource_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    connector_name: Mapped[str] = mapped_column(String(128), nullable=False)
    external_id: Mapped[str] = mapped_column(String(512), nullable=False)
    resource_type: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, server_default="active")
    row_version: Mapped[int] = mapped_column(Integer, nullable=False, server_default=text("1"))


class ResourceACL(TimestampMixin, Base):
    __tablename__ = "resource_acl"
    __table_args__ = (
        ForeignKeyConstraint(
            ["tenant_key", "resource_id"],
            ["resources.tenant_key", "resources.resource_id"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["tenant_key", "principal_id"],
            ["principals.tenant_key", "principals.principal_id"],
            ondelete="CASCADE",
        ),
        UniqueConstraint("tenant_key", "resource_id", "principal_id", "permission"),
        CheckConstraint("permission IN ('read')", name="resource_acl_permission"),
    )

    tenant_key: Mapped[str] = mapped_column(String(128), primary_key=True)
    acl_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True), primary_key=True, server_default=UUID_DEFAULT
    )
    resource_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    principal_id: Mapped[UUID] = mapped_column(PGUUID(as_uuid=True), nullable=False)
    permission: Mapped[str] = mapped_column(String(32), nullable=False, server_default="read")
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
