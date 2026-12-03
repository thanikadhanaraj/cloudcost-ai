import uuid
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from sqlalchemy import (
    CHAR,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Numeric,
    String,
    Text,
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


class BusinessProject(Base):
    """Internal company product, team, or cost center within an organization."""

    __tablename__ = "business_projects"
    __table_args__ = (
        UniqueConstraint(
            "organization_id",
            "name",
            name="uq_business_projects_org_name",
        ),
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_business_projects_id_org",
        ),
        Index(
            "uq_business_projects_org_code",
            "organization_id",
            "code",
            unique=True,
            postgresql_where=text("code IS NOT NULL"),
        ),
        CheckConstraint(
            "monthly_budget_amount IS NULL OR monthly_budget_amount >= 0",
            name="ck_business_projects_budget_amount_non_negative",
        ),
        CheckConstraint(
            "(monthly_budget_amount IS NULL AND budget_currency IS NULL) "
            "OR (monthly_budget_amount IS NOT NULL AND budget_currency IS NOT NULL)",
            name="ck_business_projects_budget_pair",
        ),
        CheckConstraint(
            "budget_currency IS NULL OR budget_currency ~ '^[A-Z]{3}$'",
            name="ck_business_projects_budget_currency_iso",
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
            name="fk_business_projects_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    name: Mapped[str] = mapped_column(String(255), nullable=False)
    code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    description: Mapped[str | None] = mapped_column(Text, nullable=True)
    monthly_budget_amount: Mapped[Decimal | None] = mapped_column(
        Numeric(14, 2),
        nullable=True,
    )
    budget_currency: Mapped[str | None] = mapped_column(CHAR(3), nullable=True)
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
        back_populates="business_projects",
    )
    cloud_resources: Mapped[list["CloudResource"]] = relationship(
        "CloudResource",
        back_populates="business_project",
        foreign_keys="[CloudResource.business_project_id, CloudResource.organization_id]",
        passive_deletes=True,
        overlaps="organization,cloud_resources,cloud_account",
    )
