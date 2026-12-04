from __future__ import annotations

import hashlib
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.ingestion.validators import parse_utc_timestamp
from app.models.optimization_audit_log import OptimizationAuditLog
from app.models.optimization_recommendation import OptimizationRecommendation
from app.schemas.optimization import (
    CurrencySavingsEstimate,
    OptimizationAuditLogListResponse,
    OptimizationAuditLogResponse,
    OptimizationRecommendation as EngineOptimizationRecommendation,
    PersistedRecommendationListResponse,
    PersistedRecommendationResponse,
    RecommendationGenerateResponse,
)
from app.services import analytics_service, optimization_service

_ACTIVE_FINGERPRINT_STATUSES = ("pending", "approved")
_VALID_STATUSES = frozenset(
    {
        "pending",
        "approved",
        "rejected",
        "expired",
        "simulated",
        "failed",
        "stale",
    }
)
_VALID_CATEGORIES = frozenset(
    {
        "idle_resource_shutdown",
        "rightsizing_downscale",
        "rightsizing_review",
        "workload_scheduling",
        "workload_consolidation",
        "cross_project_capacity_reuse",
    }
)
_VALID_AUDIT_EVENT_TYPES = frozenset(
    {
        "generated",
        "approved",
        "rejected",
        "expired",
        "marked_stale",
        "simulation_started",
        "simulation_completed",
        "simulation_failed",
    }
)
DEFAULT_RECOMMENDATION_TTL_DAYS = 14
DEFAULT_LIST_LIMIT = 20
MAX_LIST_LIMIT = 100


class RecommendationNotFoundError(ValueError):
    """Raised when a persisted recommendation does not exist in the organization."""


class RecommendationConflictError(ValueError):
    """Raised when a lifecycle transition violates current recommendation state or expiration."""


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_json_compatible(value: Any) -> Any:
    """Recursively convert Decimal, UUID, and datetime values for JSONB storage."""
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, datetime):
        return _to_utc(value).isoformat()
    if isinstance(value, dict):
        return {str(k): _to_json_compatible(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_json_compatible(v) for v in value]
    return value


def compute_recommendation_fingerprint(
    organization_id: UUID,
    rec: EngineOptimizationRecommendation,
) -> str:
    """Compute a deterministic SHA-256 fingerprint for active deduplication."""
    target_account = str(rec.target.cloud_account_id) if rec.target is not None else ""
    target_resource = rec.target.provider_resource_id if rec.target is not None else ""
    seed = "|".join(
        [
            str(organization_id),
            rec.category,
            str(rec.source.cloud_account_id),
            rec.source.provider_resource_id,
            target_account,
            target_resource,
        ]
    )
    return hashlib.sha256(seed.encode("utf-8")).hexdigest()


def _select_primary_savings_estimate(
    estimates: list[CurrencySavingsEstimate],
) -> CurrencySavingsEstimate | None:
    """Select one single-currency estimate for top-level columns without combining currencies."""
    if not estimates:
        return None
    return sorted(
        estimates,
        key=lambda est: (
            0 if est.currency == "USD" else 1,
            -est.estimated_net_savings,
            est.currency,
        ),
    )[0]


def _build_action_parameters(rec: EngineOptimizationRecommendation) -> dict[str, Any]:
    return {
        "category": rec.category,
        "execution_mode": "simulation",
        "source": rec.source.model_dump(mode="json"),
        "target": rec.target.model_dump(mode="json") if rec.target is not None else None,
        "capacity_evaluation": (
            rec.capacity_evaluation.model_dump(mode="json")
            if rec.capacity_evaluation is not None
            else None
        ),
    }


def _build_evidence_snapshot(rec: EngineOptimizationRecommendation) -> dict[str, Any]:
    return {
        "engine_recommendation_id": str(rec.recommendation_id),
        "source": rec.source.model_dump(mode="json"),
        "target": rec.target.model_dump(mode="json") if rec.target is not None else None,
        "current_observed_utilization": _to_json_compatible(
            rec.current_observed_utilization
        ),
        "capacity_evaluation": (
            rec.capacity_evaluation.model_dump(mode="json")
            if rec.capacity_evaluation is not None
            else None
        ),
    }


def _get_active_by_fingerprint(
    db: Session,
    *,
    organization_id: UUID,
    fingerprint: str,
) -> OptimizationRecommendation | None:
    return db.scalar(
        select(OptimizationRecommendation).where(
            OptimizationRecommendation.organization_id == organization_id,
            OptimizationRecommendation.recommendation_fingerprint == fingerprint,
            OptimizationRecommendation.status.in_(_ACTIVE_FINGERPRINT_STATUSES),
        )
    )


def _build_recommendation_model(
    *,
    organization_id: UUID,
    actor_user_id: UUID | None,
    rec: EngineOptimizationRecommendation,
    fingerprint: str,
    generated_at: datetime,
    expires_at: datetime,
) -> OptimizationRecommendation:
    primary = _select_primary_savings_estimate(rec.savings_estimates)
    primary_currency = primary.currency.strip().upper() if primary is not None else None

    return OptimizationRecommendation(
        id=uuid4(),
        organization_id=organization_id,
        recommendation_fingerprint=fingerprint,
        category=rec.category,
        status="pending",
        source_cloud_account_id=rec.source.cloud_account_id,
        source_business_project_id=rec.source.business_project_id,
        source_cloud_resource_id=rec.source.cloud_resource_id,
        source_provider_resource_id=rec.source.provider_resource_id,
        target_cloud_account_id=(
            rec.target.cloud_account_id if rec.target is not None else None
        ),
        target_business_project_id=(
            rec.target.business_project_id if rec.target is not None else None
        ),
        target_cloud_resource_id=(
            rec.target.cloud_resource_id if rec.target is not None else None
        ),
        target_provider_resource_id=(
            rec.target.provider_resource_id if rec.target is not None else None
        ),
        suggested_action=rec.suggested_action,
        expected_benefit=rec.expected_benefit,
        action_parameters=_build_action_parameters(rec),
        evidence_snapshot=_build_evidence_snapshot(rec),
        savings_availability=rec.savings_availability,
        primary_currency=primary_currency,
        gross_potential_savings=(
            primary.gross_potential_savings if primary is not None else None
        ),
        estimated_transition_cost=(
            primary.estimated_transition_cost if primary is not None else None
        ),
        estimated_net_savings=(
            primary.estimated_net_savings if primary is not None else None
        ),
        savings_estimates_snapshot=[
            est.model_dump(mode="json") for est in rec.savings_estimates
        ],
        calculation_assumptions=list(rec.calculation_assumptions),
        compatibility_snapshot=rec.compatibility.model_dump(mode="json"),
        blocking_constraints=list(rec.blocking_constraints),
        required_verification_steps=list(rec.required_verification_steps),
        confidence=rec.confidence,
        observation_window_start=_to_utc(rec.observation_window_start),
        observation_window_end=_to_utc(rec.observation_window_end),
        generated_by_user_id=actor_user_id,
        generated_at=generated_at,
        expires_at=expires_at,
    )


def generate_and_persist_recommendations(
    db: Session,
    *,
    organization_id: UUID,
    actor_user_id: UUID | None = None,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    category: str | None = None,
    confidence: str | None = None,
    expires_in_days: int = DEFAULT_RECOMMENDATION_TTL_DAYS,
    reference_now: datetime | None = None,
) -> RecommendationGenerateResponse:
    """Run deterministic optimization analysis and persist new recommendation snapshots safely."""
    if expires_in_days < 1 or expires_in_days > 90:
        raise analytics_service.AnalyticsValidationError(
            "expires_in_days must be between 1 and 90."
        )

    engine_resp = optimization_service.generate_optimization_recommendations(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        category=category,
        confidence=confidence,
        reference_now=reference_now,
    )

    now_utc = (
        _to_utc(reference_now)
        if reference_now is not None
        else datetime.now(timezone.utc)
    )
    expires_at = now_utc + timedelta(days=expires_in_days)

    generated_count = 0
    existing_count = 0
    persisted_rows: list[OptimizationRecommendation] = []
    seen_fingerprints: dict[str, OptimizationRecommendation] = {}

    try:
        for rec in engine_resp.items:
            fingerprint = compute_recommendation_fingerprint(organization_id, rec)

            if fingerprint in seen_fingerprints:
                persisted_rows.append(seen_fingerprints[fingerprint])
                existing_count += 1
                continue

            existing = _get_active_by_fingerprint(
                db,
                organization_id=organization_id,
                fingerprint=fingerprint,
            )
            if existing is not None:
                seen_fingerprints[fingerprint] = existing
                persisted_rows.append(existing)
                existing_count += 1
                continue

            try:
                with db.begin_nested():
                    row = _build_recommendation_model(
                        organization_id=organization_id,
                        actor_user_id=actor_user_id,
                        rec=rec,
                        fingerprint=fingerprint,
                        generated_at=now_utc,
                        expires_at=expires_at,
                    )
                    db.add(row)
                    db.flush()

                    audit = OptimizationAuditLog(
                        id=uuid4(),
                        organization_id=organization_id,
                        recommendation_id=row.id,
                        execution_id=None,
                        actor_user_id=actor_user_id,
                        event_type="generated",
                        previous_status=None,
                        new_status="pending",
                        reason=None,
                        details={
                            "category": rec.category,
                            "confidence": rec.confidence,
                            "recommendation_fingerprint": fingerprint,
                            "savings_availability": rec.savings_availability,
                            "primary_currency": row.primary_currency,
                            "observation_window_start": row.observation_window_start.isoformat(),
                            "observation_window_end": row.observation_window_end.isoformat(),
                        },
                    )
                    db.add(audit)
                    db.flush()

                seen_fingerprints[fingerprint] = row
                persisted_rows.append(row)
                generated_count += 1
            except IntegrityError:
                winner = _get_active_by_fingerprint(
                    db,
                    organization_id=organization_id,
                    fingerprint=fingerprint,
                )
                if winner is None:
                    raise
                seen_fingerprints[fingerprint] = winner
                persisted_rows.append(winner)
                existing_count += 1

        db.commit()
    except SQLAlchemyError:
        db.rollback()
        raise

    for row in persisted_rows:
        db.refresh(row)

    return RecommendationGenerateResponse(
        organization_id=organization_id,
        generated_count=generated_count,
        existing_count=existing_count,
        total_evaluated=len(engine_resp.items),
        items=[PersistedRecommendationResponse.model_validate(r) for r in persisted_rows],
    )


def list_persisted_recommendations(
    db: Session,
    *,
    organization_id: UUID,
    status_filter: str | None = None,
    category_filter: str | None = None,
    source_cloud_account_id: UUID | None = None,
    source_business_project_id: UUID | None = None,
    limit: int = DEFAULT_LIST_LIMIT,
    offset: int = 0,
) -> PersistedRecommendationListResponse:
    """List persisted optimization recommendations scoped strictly to one organization."""
    if limit < 1 or limit > MAX_LIST_LIMIT:
        raise analytics_service.AnalyticsValidationError(
            f"limit must be between 1 and {MAX_LIST_LIMIT}."
        )
    if offset < 0:
        raise analytics_service.AnalyticsValidationError("offset must be >= 0.")

    normalized_status: str | None = None
    if status_filter is not None and status_filter.strip():
        cleaned_status = status_filter.strip().lower()
        if cleaned_status not in _VALID_STATUSES:
            raise analytics_service.AnalyticsValidationError(
                f"Unsupported recommendation status '{status_filter}'."
            )
        normalized_status = cleaned_status

    normalized_category: str | None = None
    if category_filter is not None and category_filter.strip():
        cleaned_category = category_filter.strip().lower()
        if cleaned_category not in _VALID_CATEGORIES:
            raise analytics_service.AnalyticsValidationError(
                f"Unsupported recommendation category '{category_filter}'."
            )
        normalized_category = cleaned_category

    if source_cloud_account_id is not None or source_business_project_id is not None:
        analytics_service.resolve_analytics_filters(
            db,
            organization_id=organization_id,
            cloud_account_id=source_cloud_account_id,
            business_project_id=source_business_project_id,
        )

    conditions: list[Any] = [
        OptimizationRecommendation.organization_id == organization_id,
    ]
    if normalized_status is not None:
        conditions.append(OptimizationRecommendation.status == normalized_status)
    if normalized_category is not None:
        conditions.append(OptimizationRecommendation.category == normalized_category)
    if source_cloud_account_id is not None:
        conditions.append(
            OptimizationRecommendation.source_cloud_account_id == source_cloud_account_id
        )
    if source_business_project_id is not None:
        conditions.append(
            OptimizationRecommendation.source_business_project_id
            == source_business_project_id
        )

    total = int(
        db.scalar(
            select(func.count(OptimizationRecommendation.id)).where(*conditions)
        )
        or 0
    )

    rows = db.scalars(
        select(OptimizationRecommendation)
        .where(*conditions)
        .order_by(
            OptimizationRecommendation.generated_at.desc(),
            OptimizationRecommendation.id.asc(),
        )
        .limit(limit)
        .offset(offset)
    ).all()

    return PersistedRecommendationListResponse(
        items=[PersistedRecommendationResponse.model_validate(r) for r in rows],
        total=total,
        limit=limit,
        offset=offset,
        has_more=(offset + len(rows)) < total,
    )


def get_persisted_recommendation(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
) -> PersistedRecommendationResponse:
    """Retrieve a single persisted recommendation strictly scoped to the organization."""
    row = db.scalar(
        select(OptimizationRecommendation).where(
            OptimizationRecommendation.id == recommendation_id,
            OptimizationRecommendation.organization_id == organization_id,
        )
    )
    if row is None:
        raise RecommendationNotFoundError(
            "Optimization recommendation not found in this organization."
        )
    return PersistedRecommendationResponse.model_validate(row)


def _lock_org_recommendation(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
) -> OptimizationRecommendation:
    """Lock a single tenant-scoped recommendation row with SELECT ... FOR UPDATE."""
    row = db.scalar(
        select(OptimizationRecommendation)
        .where(
            OptimizationRecommendation.id == recommendation_id,
            OptimizationRecommendation.organization_id == organization_id,
        )
        .with_for_update()
    )
    if row is None:
        raise RecommendationNotFoundError(
            "Optimization recommendation not found in this organization."
        )
    return row


def _build_decision_audit_log(
    *,
    organization_id: UUID,
    row: OptimizationRecommendation,
    actor_user_id: UUID,
    event_type: str,
    previous_status: str,
    new_status: str,
    reason: str | None,
    details: dict[str, Any],
    execution_id: UUID | None = None,
) -> OptimizationAuditLog:
    return OptimizationAuditLog(
        id=uuid4(),
        organization_id=organization_id,
        recommendation_id=row.id,
        execution_id=execution_id,
        actor_user_id=actor_user_id,
        event_type=event_type,
        previous_status=previous_status,
        new_status=new_status,
        reason=reason,
        details=details,
    )


def _expire_if_past_due(
    db: Session,
    *,
    organization_id: UUID,
    row: OptimizationRecommendation,
    actor_user_id: UUID,
    now_utc: datetime,
    action: str,
) -> None:
    """Expire a locked recommendation if past expires_at and commit atomically."""
    if _to_utc(row.expires_at) > now_utc:
        return

    prior_status = row.status
    expiration_reasons = {
        "approve": "Recommendation expired prior to approval decision.",
        "reject": "Recommendation expired prior to rejection decision.",
        "simulate": "Recommendation expired prior to simulation execution.",
    }
    expiration_reason = expiration_reasons.get(
        action, f"Recommendation expired prior to {action}."
    )
    row.status = "expired"
    db.add(
        _build_decision_audit_log(
            organization_id=organization_id,
            row=row,
            actor_user_id=actor_user_id,
            event_type="expired",
            previous_status=prior_status,
            new_status="expired",
            reason=expiration_reason,
            details={
                "category": row.category,
                "recommendation_fingerprint": row.recommendation_fingerprint,
                "expires_at": _to_utc(row.expires_at).isoformat(),
                "checked_at": now_utc.isoformat(),
                "triggered_by_action": action,
            },
        )
    )
    db.flush()
    db.commit()
    raise RecommendationConflictError(
        f"Cannot {action} recommendation because it has expired."
    )


def _resolve_decision_timestamp(reference_now: datetime | None) -> datetime:
    """Resolve current UTC decision timestamp or normalized deterministic test clock."""
    return (
        _to_utc(reference_now)
        if reference_now is not None
        else datetime.now(timezone.utc)
    )


def approve_recommendation(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
    actor_user_id: UUID,
    reason: str | None = None,
    reference_now: datetime | None = None,
) -> PersistedRecommendationResponse:
    """Approve a pending, unexpired recommendation under a row-level lock with atomic audit logging."""
    normalized_reason = reason.strip() if reason is not None else None
    if normalized_reason == "":
        normalized_reason = None

    try:
        row = _lock_org_recommendation(
            db,
            organization_id=organization_id,
            recommendation_id=recommendation_id,
        )

        if row.status != "pending":
            db.rollback()
            raise RecommendationConflictError(
                f"Cannot approve recommendation in '{row.status}' status; only pending recommendations can be approved."
            )

        now_utc = _resolve_decision_timestamp(reference_now)

        _expire_if_past_due(
            db,
            organization_id=organization_id,
            row=row,
            actor_user_id=actor_user_id,
            now_utc=now_utc,
            action="approve",
        )

        row.status = "approved"
        row.decided_by_user_id = actor_user_id
        row.decided_at = now_utc
        row.decision_reason = normalized_reason

        db.add(
            _build_decision_audit_log(
                organization_id=organization_id,
                row=row,
                actor_user_id=actor_user_id,
                event_type="approved",
                previous_status="pending",
                new_status="approved",
                reason=normalized_reason,
                details={
                    "category": row.category,
                    "recommendation_fingerprint": row.recommendation_fingerprint,
                    "decided_at": now_utc.isoformat(),
                    "expires_at": _to_utc(row.expires_at).isoformat(),
                },
            )
        )
        db.flush()
        db.commit()
    except SQLAlchemyError:
        db.rollback()
        raise

    db.refresh(row)
    return PersistedRecommendationResponse.model_validate(row)


def reject_recommendation(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
    actor_user_id: UUID,
    reason: str,
    reference_now: datetime | None = None,
) -> PersistedRecommendationResponse:
    """Reject a pending, unexpired recommendation with a mandatory reason under a row-level lock."""
    cleaned_reason = reason.strip()
    if not cleaned_reason:
        raise analytics_service.AnalyticsValidationError(
            "Rejection reason must not be empty."
        )
    if len(cleaned_reason) > 1000:
        raise analytics_service.AnalyticsValidationError(
            "Rejection reason must be at most 1000 characters."
        )

    try:
        row = _lock_org_recommendation(
            db,
            organization_id=organization_id,
            recommendation_id=recommendation_id,
        )

        if row.status != "pending":
            db.rollback()
            raise RecommendationConflictError(
                f"Cannot reject recommendation in '{row.status}' status; only pending recommendations can be rejected."
            )

        now_utc = _resolve_decision_timestamp(reference_now)

        _expire_if_past_due(
            db,
            organization_id=organization_id,
            row=row,
            actor_user_id=actor_user_id,
            now_utc=now_utc,
            action="reject",
        )

        row.status = "rejected"
        row.decided_by_user_id = actor_user_id
        row.decided_at = now_utc
        row.decision_reason = cleaned_reason

        db.add(
            _build_decision_audit_log(
                organization_id=organization_id,
                row=row,
                actor_user_id=actor_user_id,
                event_type="rejected",
                previous_status="pending",
                new_status="rejected",
                reason=cleaned_reason,
                details={
                    "category": row.category,
                    "recommendation_fingerprint": row.recommendation_fingerprint,
                    "decided_at": now_utc.isoformat(),
                    "expires_at": _to_utc(row.expires_at).isoformat(),
                },
            )
        )
        db.flush()
        db.commit()
    except SQLAlchemyError:
        db.rollback()
        raise

    db.refresh(row)
    return PersistedRecommendationResponse.model_validate(row)


def _parse_audit_date_bound(
    raw: datetime | str | None,
    field_name: str,
    *,
    end_of_day_if_date_only: bool,
) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return _to_utc(raw)
    try:
        return parse_utc_timestamp(
            raw,
            field_name,
            allow_none=True,
            end_of_day_if_date_only=end_of_day_if_date_only,
        )
    except ValueError as exc:
        raise analytics_service.AnalyticsValidationError(str(exc)) from exc


def list_audit_logs(
    db: Session,
    *,
    organization_id: UUID,
    page: int = 1,
    page_size: int = DEFAULT_LIST_LIMIT,
    event_type: str | None = None,
    recommendation_id: UUID | None = None,
    execution_id: UUID | None = None,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
) -> OptimizationAuditLogListResponse:
    """List immutable optimization audit logs strictly scoped to one organization."""
    if page < 1:
        raise analytics_service.AnalyticsValidationError("page must be >= 1.")
    if page_size < 1 or page_size > MAX_LIST_LIMIT:
        raise analytics_service.AnalyticsValidationError(
            f"page_size must be between 1 and {MAX_LIST_LIMIT}."
        )

    normalized_event_type: str | None = None
    if event_type is not None and event_type.strip():
        cleaned_event_type = event_type.strip().lower()
        if cleaned_event_type not in _VALID_AUDIT_EVENT_TYPES:
            raise analytics_service.AnalyticsValidationError(
                f"Unsupported audit event_type '{event_type}'."
            )
        normalized_event_type = cleaned_event_type

    start_dt = _parse_audit_date_bound(
        start_date, "start_date", end_of_day_if_date_only=False
    )
    end_dt = _parse_audit_date_bound(
        end_date, "end_date", end_of_day_if_date_only=True
    )
    if start_dt is not None and end_dt is not None and start_dt > end_dt:
        raise analytics_service.AnalyticsValidationError(
            "start_date must not be later than end_date."
        )

    conditions: list[Any] = [
        OptimizationAuditLog.organization_id == organization_id,
    ]
    if normalized_event_type is not None:
        conditions.append(OptimizationAuditLog.event_type == normalized_event_type)
    if recommendation_id is not None:
        conditions.append(OptimizationAuditLog.recommendation_id == recommendation_id)
    if execution_id is not None:
        conditions.append(OptimizationAuditLog.execution_id == execution_id)
    if start_dt is not None:
        conditions.append(OptimizationAuditLog.created_at >= start_dt)
    if end_dt is not None:
        conditions.append(OptimizationAuditLog.created_at <= end_dt)

    total_count = int(
        db.scalar(select(func.count(OptimizationAuditLog.id)).where(*conditions)) or 0
    )
    total_pages = (
        (total_count + page_size - 1) // page_size if total_count > 0 else 0
    )
    offset = (page - 1) * page_size

    rows = db.scalars(
        select(OptimizationAuditLog)
        .where(*conditions)
        .order_by(
            OptimizationAuditLog.created_at.desc(),
            OptimizationAuditLog.id.asc(),
        )
        .limit(page_size)
        .offset(offset)
    ).all()

    return OptimizationAuditLogListResponse(
        items=[OptimizationAuditLogResponse.model_validate(r) for r in rows],
        total_count=total_count,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )
