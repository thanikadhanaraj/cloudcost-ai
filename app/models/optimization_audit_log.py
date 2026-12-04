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
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID as PG_UUID
from sqlalchemy.ext.mutable import MutableDict
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.db.base import Base

if TYPE_CHECKING:
    from app.models.optimization_execution import OptimizationExecution
    from app.models.optimization_recommendation import OptimizationRecommendation
    from app.models.organization import Organization
    from app.models.user import User


class OptimizationAuditLog(Base):
    """Immutable, append-only audit log for recommendation approval and simulation events."""

    __tablename__ = "optimization_audit_logs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["recommendation_id", "organization_id"],
            ["optimization_recommendations.id", "optimization_recommendations.organization_id"],
            name="fk_opt_audit_recommendation_org",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["execution_id", "organization_id"],
            ["optimization_executions.id", "optimization_executions.organization_id"],
            name="fk_opt_audit_execution_org",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "event_type IN ('generated', 'approved', 'rejected', 'expired', "
            "'marked_stale', 'simulation_started', 'simulation_completed', 'simulation_failed')",
            name="ck_opt_audit_event_type",
        ),
        Index(
            "ix_opt_audit_org_created",
            "organization_id",
            "created_at",
        ),
        Index(
            "ix_opt_audit_org_rec_created",
            "organization_id",
            "recommendation_id",
            "created_at",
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
            name="fk_opt_audit_organization_id",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    recommendation_id: Mapped[uuid.UUID] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=False,
    )
    execution_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        nullable=True,
    )
    actor_user_id: Mapped[uuid.UUID | None] = mapped_column(
        PG_UUID(as_uuid=True),
        ForeignKey(
            "users.id",
            name="fk_opt_audit_actor_user",
            ondelete="SET NULL",
        ),
        nullable=True,
    )
    event_type: Mapped[str] = mapped_column(String(40), nullable=False)
    previous_status: Mapped[str | None] = mapped_column(String(20), nullable=True)
    new_status: Mapped[str] = mapped_column(String(20), nullable=False)
    reason: Mapped[str | None] = mapped_column(Text, nullable=True)
    details: Mapped[dict[str, Any]] = mapped_column(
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
        overlaps="recommendation,execution,audit_logs",
    )
    recommendation: Mapped["OptimizationRecommendation"] = relationship(
        "OptimizationRecommendation",
        back_populates="audit_logs",
        foreign_keys=[recommendation_id, organization_id],
        overlaps="organization,execution,audit_logs",
    )
    execution: Mapped[Optional["OptimizationExecution"]] = relationship(
        "OptimizationExecution",
        back_populates="audit_logs",
        foreign_keys=[execution_id, organization_id],
        overlaps="organization,recommendation,audit_logs",
    )
    actor_user: Mapped[Optional["User"]] = relationship(
        "User",
        foreign_keys=[actor_user_id],
    )
