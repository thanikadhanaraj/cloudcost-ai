import uuid
from datetime import datetime
from typing import TYPE_CHECKING, Any, Optional

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.optimization_audit_log import OptimizationAuditLog
    from app.models.optimization_recommendation import OptimizationRecommendation
    from app.models.organization import Organization
    from app.models.user import User


class OptimizationExecution(Base):
    """Simulated optimization execution record strictly scoped to simulation mode."""

    __tablename__ = "optimization_executions"
    __table_args__ = (
        UniqueConstraint(
            "id",
            "organization_id",
            name="uq_opt_exec_id_org",
        ),
        UniqueConstraint(
            "recommendation_id",
            name="uq_opt_exec_recommendation_id",
        ),
        ForeignKeyConstraint(
            ["recommendation_id", "organization_id"],
            ["optimization_recommendations.id", "optimization_recommendations.organization_id"],
            name="fk_opt_exec_recommendation_org",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "execution_mode = 'simulation'",
            name="ck_opt_exec_mode_simulation_only",
        ),
        CheckConstraint(
            "status IN ('running', 'completed', 'failed')",
            name="ck_opt_exec_status",
        ),
        CheckConstraint(
            "completed_at IS NULL OR completed_at >= started_at",
            name="ck_opt_exec_completed_after_started",
        ),
        Index(
            "ix_opt_exec_org_rec_started",
            "organization_id",
            "recommendation_id",
            "started_at",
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
            name="fk_opt_exec_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    recommendation_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    initiated_by_user_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "users.id",
            name="fk_opt_exec_initiated_by_user",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    execution_mode: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="simulation",
        server_default=text("'simulation'"),
    )
    status: Mapped[str] = mapped_column(
        String(20),
        nullable=False,
        default="running",
        server_default=text("'running'"),
    )
    validated_action_parameters: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    before_state: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    after_state: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    execution_result: Mapped[dict[str, Any]] = mapped_column(
        MutableDict.as_mutable(JSONB),
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    failure_reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    organization: Mapped["Organization"] = relationship(
        "Organization",
        foreign_keys=[organization_id],
        overlaps="recommendation,executions,audit_logs",
    )
    recommendation: Mapped["OptimizationRecommendation"] = relationship(
        "OptimizationRecommendation",
        back_populates="executions",
        foreign_keys=[recommendation_id, organization_id],
        overlaps="organization,audit_logs",
    )
    initiated_by_user: Mapped[Optional["User"]] = relationship(
        "User",
        foreign_keys=[initiated_by_user_id],
    )
    audit_logs: Mapped[list["OptimizationAuditLog"]] = relationship(
        "OptimizationAuditLog",
        back_populates="execution",
        foreign_keys="[OptimizationAuditLog.execution_id, OptimizationAuditLog.organization_id]",
        passive_deletes="all",
        overlaps="organization,recommendation,audit_logs",
    )
