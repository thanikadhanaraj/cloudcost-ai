import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import (
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.business_project import BusinessProject
    from app.models.cloud_account import CloudAccount
    from app.models.organization import Organization


class CloudResource(Base):
    """Cloud infrastructure resource owned by a cloud account and optionally mapped to a project."""

    __tablename__ = "cloud_resources"
    __table_args__ = (
        UniqueConstraint(
            "cloud_account_id",
            "provider_resource_id",
            name="uq_cloud_resources_account_provider_resource",
        ),
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_cloud_resources_id_org",
        ),
        ForeignKeyConstraint(
            ["cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_cloud_resources_cloud_account_org",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["business_project_id", "organization_id"],
            ["business_projects.id", "business_projects.organization_id"],
            name="fk_cloud_resources_business_project_org",
            ondelete="RESTRICT",
        ),
        Index(
            "ix_cloud_resources_org_cloud_account",
            "organization_id",
            "cloud_account_id",
        ),
        Index(
            "ix_cloud_resources_org_business_project",
            "organization_id",
            "business_project_id",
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
            name="fk_cloud_resources_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    cloud_account_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    business_project_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    provider_resource_id: Mapped[str] = mapped_column(String(512), nullable=False)
    resource_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    resource_type: Mapped[str] = mapped_column(String(100), nullable=False)
    provider_service: Mapped[str | None] = mapped_column(String(100), nullable=True)
    region: Mapped[str | None] = mapped_column(String(100), nullable=True)
    status: Mapped[str] = mapped_column(
        String(50),
        nullable=False,
        default="unknown",
        server_default=text("'unknown'"),
    )
    tags: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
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
        back_populates="cloud_resources",
        foreign_keys=[organization_id],
        overlaps="cloud_account,cloud_resources,business_project",
    )
    cloud_account: Mapped["CloudAccount"] = relationship(
        "CloudAccount",
        back_populates="cloud_resources",
        foreign_keys=[cloud_account_id, organization_id],
        overlaps="organization,cloud_resources,business_project",
    )
    business_project: Mapped[Optional["BusinessProject"]] = relationship(
        "BusinessProject",
        back_populates="cloud_resources",
        foreign_keys=[business_project_id, organization_id],
        overlaps="organization,cloud_resources,cloud_account",
    )
