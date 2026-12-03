import uuid
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import (
    CHAR,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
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
    from app.models.cloud_resource import CloudResource
    from app.models.ingestion_batch import IngestionBatch
    from app.models.organization import Organization


class BillingRecord(Base):
    """Normalized cloud billing cost and usage line item."""

    __tablename__ = "billing_records"
    __table_args__ = (
        UniqueConstraint(
            "cloud_account_id",
            "idempotency_key",
            name="uq_billing_records_account_idempotency",
        ),
        ForeignKeyConstraint(
            ["cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_billing_records_cloud_account_org",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["business_project_id", "organization_id"],
            ["business_projects.id", "business_projects.organization_id"],
            name="fk_billing_records_business_project_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["cloud_resource_id", "organization_id"],
            ["cloud_resources.id", "cloud_resources.organization_id"],
            name="fk_billing_records_cloud_resource_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["source_batch_id", "organization_id"],
            ["ingestion_batches.id", "ingestion_batches.organization_id"],
            name="fk_billing_records_source_batch_org",
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "provider IN ('aws', 'azure', 'gcp')",
            name="ck_billing_records_provider",
        ),
        CheckConstraint(
            "billing_period_end > billing_period_start",
            name="ck_billing_records_billing_period_order",
        ),
        CheckConstraint(
            "usage_start_at IS NULL OR usage_end_at IS NULL "
            "OR usage_end_at >= usage_start_at",
            name="ck_billing_records_usage_window_order",
        ),
        CheckConstraint(
            "currency ~ '^[A-Z]{3}$'",
            name="ck_billing_records_currency_iso",
        ),
        CheckConstraint(
            "pricing_model IS NULL OR pricing_model IN "
            "('on_demand', 'reserved', 'savings_plan', 'spot', 'committed_use', 'other')",
            name="ck_billing_records_pricing_model",
        ),
        CheckConstraint(
            "source_row_number >= 1",
            name="ck_billing_records_source_row_positive",
        ),
        Index(
            "ix_billing_records_org_period_currency",
            "organization_id",
            "currency",
            "billing_period_start",
            "billing_period_end",
        ),
        Index(
            "ix_billing_records_org_account_period",
            "organization_id",
            "cloud_account_id",
            "billing_period_start",
        ),
        Index(
            "ix_billing_records_org_project_period",
            "organization_id",
            "business_project_id",
            "billing_period_start",
        ),
        Index(
            "ix_billing_records_account_provider_resource",
            "cloud_account_id",
            "provider_resource_id",
        ),
        Index(
            "ix_billing_records_source_batch",
            "organization_id",
            "source_batch_id",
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
            name="fk_billing_records_organization_id",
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
    cloud_resource_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    source_batch_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    source_row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    provider_resource_id: Mapped[str | None] = mapped_column(String(512), nullable=True)
    provider: Mapped[str] = mapped_column(String(20), nullable=False)
    provider_service: Mapped[str] = mapped_column(String(150), nullable=False)
    region: Mapped[str | None] = mapped_column(String(100), nullable=True)
    billing_period_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    billing_period_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    usage_start_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    usage_end_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    usage_type: Mapped[str | None] = mapped_column(String(255), nullable=True)
    usage_quantity: Mapped[Decimal | None] = mapped_column(
        Numeric(18, 6),
        nullable=True,
    )
    usage_unit: Mapped[str | None] = mapped_column(String(64), nullable=True)
    cost_amount: Mapped[Decimal] = mapped_column(Numeric(18, 6), nullable=False)
    currency: Mapped[str] = mapped_column(CHAR(3), nullable=False)
    pricing_model: Mapped[str | None] = mapped_column(String(50), nullable=True)
    source_line_item_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    idempotency_key: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    raw_payload: Mapped[dict[str, Any]] = mapped_column(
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

    organization: Mapped["Organization"] = relationship(
        "Organization",
        foreign_keys=[organization_id],
        overlaps="cloud_account,business_project,cloud_resource,source_batch,billing_records",
    )
    cloud_account: Mapped["CloudAccount"] = relationship(
        "CloudAccount",
        foreign_keys=[cloud_account_id, organization_id],
        overlaps="organization,business_project,cloud_resource,source_batch,billing_records",
    )
    business_project: Mapped[Optional["BusinessProject"]] = relationship(
        "BusinessProject",
        foreign_keys=[business_project_id, organization_id],
        overlaps="organization,cloud_account,cloud_resource,source_batch,billing_records",
    )
    cloud_resource: Mapped[Optional["CloudResource"]] = relationship(
        "CloudResource",
        foreign_keys=[cloud_resource_id, organization_id],
        overlaps="organization,cloud_account,business_project,source_batch,billing_records",
    )
    source_batch: Mapped["IngestionBatch"] = relationship(
        "IngestionBatch",
        back_populates="billing_records",
        foreign_keys=[source_batch_id, organization_id],
        overlaps="organization,cloud_account,business_project,cloud_resource",
    )
