import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.cloud_resource import CloudResource
    from app.models.organization import Organization


class CloudAccount(Base):
    """Cloud provider account, subscription, or project belonging to an organization."""

    __tablename__ = "cloud_accounts"
    __table_args__ = (
        CheckConstraint(
            "provider IN ('aws', 'azure', 'gcp')",
            name="ck_cloud_accounts_provider",
        ),
        UniqueConstraint(
            "organization_id",
            "provider",
            "provider_account_id",
            name="uq_cloud_accounts_org_provider_account",
        ),
        UniqueConstraint(
            "organization_id",
            "name",
            name="uq_cloud_accounts_org_name",
        ),
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_cloud_accounts_id_org",
        ),
    )

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    organization_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "organizations.id",
            name="fk_cloud_accounts_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    provider: Mapped[str] = mapped_column(String(20), nullable=False)
    provider_account_id: Mapped[str] = mapped_column(String(128), nullable=False)
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    environment: Mapped[str | None] = mapped_column(String(50), nullable=True)
    is_active: Mapped[bool] = mapped_column(
        Boolean,
        nullable=False,
        default=True,
        server_default=text("true"),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    organization: Mapped["Organization"] = relationship(
        "Organization",
        back_populates="cloud_accounts",
    )
    cloud_resources: Mapped[list["CloudResource"]] = relationship(
        "CloudResource",
        back_populates="cloud_account",
        foreign_keys="[CloudResource.cloud_account_id, CloudResource.organization_id]",
        passive_deletes=True,
        overlaps="organization,cloud_resources,business_project",
    )
