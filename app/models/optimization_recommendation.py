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
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.mutable import MutableDict, MutableList
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.business_project import BusinessProject
    from app.models.cloud_account import CloudAccount
    from app.models.cloud_resource import CloudResource
    from app.models.optimization_audit_log import OptimizationAuditLog
    from app.models.optimization_execution import OptimizationExecution
    from app.models.organization import Organization
    from app.models.user import User


class OptimizationRecommendation(Base):
    """Persisted optimization recommendation snapshot with approval lifecycle state."""

    __tablename__ = "optimization_recommendations"
    __table_args__ = (
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_opt_recs_id_org",
        ),
        Index(
            "uq_opt_recs_active_fingerprint",
            "organization_id",
            "recommendation_fingerprint",
            unique=True,
            postgresql_where=text("status IN ('pending', 'approved')"),
        ),
        ForeignKeyConstraint(
            ["source_cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_opt_recs_source_account_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["source_business_project_id", "organization_id"],
            ["business_projects.id", "business_projects.organization_id"],
            name="fk_opt_recs_source_project_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["source_cloud_resource_id", "organization_id"],
            ["cloud_resources.id", "cloud_resources.organization_id"],
            name="fk_opt_recs_source_resource_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["target_cloud_account_id", "organization_id"],
            ["cloud_accounts.id", "cloud_accounts.organization_id"],
            name="fk_opt_recs_target_account_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["target_business_project_id", "organization_id"],
            ["business_projects.id", "business_projects.organization_id"],
            name="fk_opt_recs_target_project_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["target_cloud_resource_id", "organization_id"],
            ["cloud_resources.id", "cloud_resources.organization_id"],
            name="fk_opt_recs_target_resource_org",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "category IN ('idle_resource_shutdown', 'rightsizing_downscale', "
            "'rightsizing_review', 'workload_scheduling', 'workload_consolidation', "
            "'cross_project_capacity_reuse')",
            name="ck_opt_recs_category",
        ),
        CheckConstraint(
            "status IN ('pending', 'approved', 'rejected', 'expired', "
            "'simulated', 'failed', 'stale')",
            name="ck_opt_recs_status",
        ),
        CheckConstraint(
            "savings_availability IN ('available', 'unavailable')",
            name="ck_opt_recs_savings_availability",
        ),
        CheckConstraint(
            "primary_currency IS NULL OR primary_currency ~ '^[A-Z]{3}$'",
            name="ck_opt_recs_primary_currency_iso",
        ),
        CheckConstraint(
            "confidence IN ('high', 'medium', 'low')",
            name="ck_opt_recs_confidence",
        ),
        CheckConstraint(
            "observation_window_end > observation_window_start",
            name="ck_opt_recs_observation_window",
        ),
        CheckConstraint(
            "expires_at > generated_at",
            name="ck_opt_recs_expires_after_generated",
        ),
        Index("ix_opt_recs_org_status_created", "organization_id", "status", "created_at"),
        Index("ix_opt_recs_org_account", "organization_id", "source_cloud_account_id"),
        Index("ix_opt_recs_org_project", "organization_id", "source_business_project_id"),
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
            name="fk_opt_recs_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    recommendation_fingerprint: Mapped[str] = mapped_column(CHAR(64), nullable=False)
    category: Mapped[str] = mapped_column(String(50), nullable=False)
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="pending",
        server_default=text("'pending'"),
    )

    source_cloud_account_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    source_business_project_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    source_cloud_resource_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    source_provider_resource_id: Mapped[str] = mapped_column(
        String(512),
        nullable=False,
    )

    target_cloud_account_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    target_business_project_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    target_cloud_resource_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    target_provider_resource_id: Mapped[str | None] = mapped_column(
        String(512),
        nullable=True,
    )

    suggested_action: Mapped[str] = mapped_column(Text, nullable=False)
    expected_benefit: Mapped[str] = mapped_column(Text, nullable=False)
    action_parameters: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    evidence_snapshot: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    savings_availability: Mapped[str] = mapped_column(String(20), nullable=False)
    primary_currency: Mapped[str | None] = mapped_column(CHAR(3), nullable=True)
    gross_potential_savings: Mapped[Decimal | None] = mapped_column(
        Numeric(18, 6),
        nullable=True,
    )
    estimated_transition_cost: Mapped[Decimal | None] = mapped_column(
        Numeric(18, 6),
        nullable=True,
    )
    estimated_net_savings: Mapped[Decimal | None] = mapped_column(
        Numeric(18, 6),
        nullable=True,
    )
    savings_estimates_snapshot: Mapped[list[dict[str, Any]]] = mapped_column(
        MutableList.as_mutable(JSONB),
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    calculation_assumptions: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(JSONB),
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    compatibility_snapshot: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    blocking_constraints: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(JSONB),
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    required_verification_steps: Mapped[list[str]] = mapped_column(
        MutableList.as_mutable(JSONB),
        nullable=False,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    confidence: Mapped[str] = mapped_column(String(20), nullable=False)
    observation_window_start: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    observation_window_end: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )

    generated_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "users.id",
            name="fk_opt_recs_generated_by_user",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    generated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    expires_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
    )
    decided_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "users.id",
            name="fk_opt_recs_decided_by_user",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    decided_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    decision_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    stale_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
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
        foreign_keys=[organization_id],
        overlaps="source_cloud_account,source_business_project,source_cloud_resource,target_cloud_account,target_business_project,target_cloud_resource,executions,audit_logs",
    )
    source_cloud_account: Mapped["CloudAccount"] = relationship(
        "CloudAccount",
        foreign_keys=[source_cloud_account_id, organization_id],
        overlaps="organization,source_business_project,source_cloud_resource,target_cloud_account,target_business_project,target_cloud_resource,executions,audit_logs",
    )
    source_business_project: Mapped[Optional["BusinessProject"]] = relationship(
        "BusinessProject",
        foreign_keys=[source_business_project_id, organization_id],
        overlaps="organization,source_cloud_account,source_cloud_resource,target_cloud_account,target_business_project,target_cloud_resource,executions,audit_logs",
    )
    source_cloud_resource: Mapped[Optional["CloudResource"]] = relationship(
        "CloudResource",
        foreign_keys=[source_cloud_resource_id, organization_id],
        overlaps="organization,source_cloud_account,source_business_project,target_cloud_account,target_business_project,target_cloud_resource,executions,audit_logs",
    )
    target_cloud_account: Mapped[Optional["CloudAccount"]] = relationship(
        "CloudAccount",
        foreign_keys=[target_cloud_account_id, organization_id],
        overlaps="organization,source_cloud_account,source_business_project,source_cloud_resource,target_business_project,target_cloud_resource,executions,audit_logs",
    )
    target_business_project: Mapped[Optional["BusinessProject"]] = relationship(
        "BusinessProject",
        foreign_keys=[target_business_project_id, organization_id],
        overlaps="organization,source_cloud_account,source_business_project,source_cloud_resource,target_cloud_account,target_cloud_resource,executions,audit_logs",
    )
    target_cloud_resource: Mapped[Optional["CloudResource"]] = relationship(
        "CloudResource",
        foreign_keys=[target_cloud_resource_id, organization_id],
        overlaps="organization,source_cloud_account,source_business_project,source_cloud_resource,target_cloud_account,target_business_project,executions,audit_logs",
    )
    generated_by_user: Mapped[Optional["User"]] = relationship(
        "User",
        foreign_keys=[generated_by_user_id],
    )
    decided_by_user: Mapped[Optional["User"]] = relationship(
        "User",
        foreign_keys=[decided_by_user_id],
    )
    executions: Mapped[list["OptimizationExecution"]] = relationship(
        "OptimizationExecution",
        back_populates="recommendation",
        foreign_keys="[OptimizationExecution.recommendation_id, OptimizationExecution.organization_id]",
        passive_deletes="all",
        overlaps="organization,audit_logs",
    )
    audit_logs: Mapped[list["OptimizationAuditLog"]] = relationship(
        "OptimizationAuditLog",
        back_populates="recommendation",
        foreign_keys="[OptimizationAuditLog.recommendation_id, OptimizationAuditLog.organization_id]",
        passive_deletes="all",
        overlaps="organization,executions,execution",
    )
