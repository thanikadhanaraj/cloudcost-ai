import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import (
    CHAR,
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.mutable import MutableList
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.billing_record import BillingRecord
    from app.models.cloud_account import CloudAccount
    from app.models.organization import Organization
    from app.models.resource_utilization_metric import ResourceUtilizationMetric
    from app.models.user import User


class IngestionBatch(Base):
    """Audit and outcome record for a standardized CSV ingestion upload."""

    __tablename__ = "ingestion_batches"
    __table_args__ = (
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_ingestion_batches_id_org",
        ),
        ForeignKeyConstraint(
            ["cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_ingestion_batches_cloud_account_org",
            ondelete="CASCADE",
        ),
        CheckConstraint(
            "data_type IN ('billing', 'utilization')",
            name="ck_ingestion_batches_data_type",
        ),
        CheckConstraint(
            "file_size_bytes >= 0",
            name="ck_ingestion_batches_file_size",
        ),
        CheckConstraint(
            "status IN ('processing', 'completed', 'failed')",
            name="ck_ingestion_batches_status",
        ),
        CheckConstraint(
            "total_rows >= 0 AND inserted_rows >= 0 "
            "AND duplicate_rows >= 0 AND error_rows >= 0",
            name="ck_ingestion_batches_row_counts",
        ),
        CheckConstraint(
            "completed_at IS NULL OR completed_at >= created_at",
            name="ck_ingestion_batches_completed_after_created",
        ),
        Index("ix_ingestion_batches_org_created", "organization_id", "created_at"),
        Index(
            "ix_ingestion_batches_account_checksum",
            "cloud_account_id",
            "file_sha256",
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
            name="fk_ingestion_batches_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    cloud_account_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    uploaded_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "users.id",
            name="fk_ingestion_batches_uploaded_by_user",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    data_type: Mapped[str] = mapped_column(String(30), nullable=False)
    source_file_name: Mapped[str] = mapped_column(String(255), nullable=False)
    file_sha256: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    file_size_bytes: Mapped[int] = mapped_column(BigInteger, nullable=False)
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="processing",
        server_default=text("'processing'"),
    )
    total_rows: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    inserted_rows: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    duplicate_rows: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    error_rows: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    error_summary: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(JSONB),
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    error_message: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )

    organization: Mapped["Organization"] = relationship(
        "Organization",
        foreign_keys=[organization_id],
        overlaps="cloud_account,billing_records,utilization_metrics",
    )
    cloud_account: Mapped["CloudAccount"] = relationship(
        "CloudAccount",
        foreign_keys=[cloud_account_id, organization_id],
        overlaps="organization,billing_records,utilization_metrics",
    )
    uploaded_by_user: Mapped[Optional["User"]] = relationship(
        "User",
        foreign_keys=[uploaded_by_user_id],
    )
    billing_records: Mapped[list["BillingRecord"]] = relationship(
        "BillingRecord",
        back_populates="source_batch",
        foreign_keys="[BillingRecord.source_batch_id, BillingRecord.organization_id]",
        passive_deletes=True,
        overlaps="organization,cloud_account,business_project,cloud_resource",
    )
    utilization_metrics: Mapped[list["ResourceUtilizationMetric"]] = relationship(
        "ResourceUtilizationMetric",
        back_populates="source_batch",
        foreign_keys="[ResourceUtilizationMetric.source_batch_id, ResourceUtilizationMetric.organization_id]",
        passive_deletes=True,
        overlaps="organization,cloud_account,business_project,cloud_resource",
    )
