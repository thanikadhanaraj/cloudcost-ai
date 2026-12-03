import uuid
from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import Boolean, DateTime, String, UniqueConstraint, func, text
from sqlalchemy.dialects.postgresql import UUID as PG_UUID
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.business_project import BusinessProject
    from app.models.cloud_account import CloudAccount
    from app.models.cloud_resource import CloudResource
    from app.models.organization_membership import OrganizationMembership


class Organization(Base):
    """Customer company workspace providing tenant-level isolation."""

    __tablename__ = "organizations"
    __table_args__ = (UniqueConstraint("slug", name="uq_organizations_slug"),)

    id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        primary_key=True,
        default=uuid.uuid4,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    slug: Mapped[str] = mapped_column(String(100), nullable=False)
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

    memberships: Mapped[list["OrganizationMembership"]] = relationship(
        "OrganizationMembership",
        back_populates="organization",
        passive_deletes=True,
    )
    cloud_accounts: Mapped[list["CloudAccount"]] = relationship(
        "CloudAccount",
        back_populates="organization",
        passive_deletes=True,
    )
    business_projects: Mapped[list["BusinessProject"]] = relationship(
        "BusinessProject",
        back_populates="organization",
        passive_deletes=True,
    )
    cloud_resources: Mapped[list["CloudResource"]] = relationship(
        "CloudResource",
        back_populates="organization",
        foreign_keys="CloudResource.organization_id",
        passive_deletes=True,
        overlaps="cloud_account,cloud_resources,business_project",
    )
