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


class ResourceUtilizationMetric(Base):
    """Normalized, immutable cloud resource utilization measurement."""

    __tablename__ = "resource_utilization_metrics"
    __table_args__ = (
        UniqueConstraint(
            "cloud_account_id",
            "idempotency_key",
            name="uq_utilization_account_idempotency",
        ),
        ForeignKeyConstraint(
            ["cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_utilization_cloud_account_org",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["business_project_id", "organization_id"],
            ["business_projects.id", "business_projects.organization_id"],
            name="fk_utilization_business_project_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["cloud_resource_id", "organization_id"],
            ["cloud_resources.id", "cloud_resources.organization_id"],
            name="fk_utilization_cloud_resource_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["source_batch_id", "organization_id"],
            ["ingestion_batches.id", "ingestion_batches.organization_id"],
            name="fk_utilization_source_batch_org",
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "provider IN ('aws', 'azure', 'gcp')",
            name="ck_utilization_provider",
        ),
        CheckConstraint(
            "window_start_at IS NULL OR window_end_at IS NULL "
            "OR window_end_at >= window_start_at",
            name="ck_utilization_window_order",
        ),
        CheckConstraint(
            "aggregation_type IS NULL OR aggregation_type IN "
            "('average', 'maximum', 'minimum', 'sum', 'p95', 'sample')",
            name="ck_utilization_aggregation_type",
        ),
        CheckConstraint(
            "source_row_number >= 1",
            name="ck_utilization_source_row_positive",
        ),
        Index(
            "ix_utilization_org_resource_metric_time",
            "organization_id",
            "cloud_account_id",
            "provider_resource_id",
            "metric_name",
            "measured_at",
        ),
        Index(
            "ix_utilization_org_project_time",
            "organization_id",
            "business_project_id",
            "measured_at",
        ),
        Index(
            "ix_utilization_source_batch",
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
            name="fk_utilization_organization_id",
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
    provider_resource_id: Mapped[str] = mapped_column(String(512), nullable=False)
    provider: Mapped[str] = mapped_column(String(20), nullable=False)
    metric_name: Mapped[str] = mapped_column(String(100), nullable=False)
    metric_value: Mapped[Decimal] = mapped_column(Numeric(18, 6), nullable=False)
    unit: Mapped[str] = mapped_column(String(50), nullable=False)
    measured_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    window_start_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    window_end_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    aggregation_type: Mapped[str | None] = mapped_column(String(30), nullable=True)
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
        overlaps="cloud_account,business_project,cloud_resource,source_batch,utilization_metrics",
    )
    cloud_account: Mapped["CloudAccount"] = relationship(
        "CloudAccount",
        foreign_keys=[cloud_account_id, organization_id],
        overlaps="organization,business_project,cloud_resource,source_batch,utilization_metrics",
    )
    business_project: Mapped[Optional["BusinessProject"]] = relationship(
        "BusinessProject",
        foreign_keys=[business_project_id, organization_id],
        overlaps="organization,cloud_account,cloud_resource,source_batch,utilization_metrics",
    )
    cloud_resource: Mapped[Optional["CloudResource"]] = relationship(
        "CloudResource",
        foreign_keys=[cloud_resource_id, organization_id],
        overlaps="organization,cloud_account,business_project,source_batch,utilization_metrics",
    )
    source_batch: Mapped["IngestionBatch"] = relationship(
        "IngestionBatch",
        back_populates="utilization_metrics",
        foreign_keys=[source_batch_id, organization_id],
        overlaps="organization,cloud_account,business_project,cloud_resource",
    )
