from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from app.models.optimization_execution import OptimizationExecution
from app.models.optimization_recommendation import OptimizationRecommendation
from app.schemas.optimization import OptimizationExecutionResponse
from app.services import analytics_service, recommendation_service

_COST_QUANTUM = Decimal("0.000001")

_CATEGORY_SIMULATION_STATE: dict[str, tuple[str, str]] = {
    "idle_resource_shutdown": (
        "stopped_or_decommissioned_simulated",
        "Simulated snapshot creation and shutdown/decommissioning of idle cloud resource.",
    ),
    "rightsizing_downscale": (
        "downscaled_one_tier_simulated",
        "Simulated downsizing by one capacity tier while preserving peak safety headroom.",
    ),
    "rightsizing_review": (
        "reviewed_pending_sku_metadata_simulated",
        "Simulated capacity review; target SKU remains pending until provisioned SKU metadata is attached.",
    ),
    "workload_scheduling": (
        "scheduled_off_peak_shutdown_simulated",
        "Simulated automated start/stop schedule during recurring quiet UTC hours.",
    ),
    "workload_consolidation": (
        "consolidated_capacity_simulated",
        "Simulated workload consolidation onto existing spare host capacity.",
    ),
    "cross_project_capacity_reuse": (
        "co_hosted_capacity_allocated_simulated",
        "Simulated cross-project workload co-hosting on source spare capacity with preserved safety margin.",
    ),
}


class ExecutionNotFoundError(ValueError):
    """Raised when no execution record exists for a recommendation in the organization."""


class SimulationExecutionError(ValueError):
    """Raised when deterministic simulation fails after starting an execution record."""


def _quantize_cost(value: Decimal) -> Decimal:
    return value.quantize(_COST_QUANTUM, rounding=ROUND_HALF_UP)


def _parse_decimal_str(raw: Any, field_name: str) -> Decimal:
    if raw is None or isinstance(raw, bool):
        raise analytics_service.AnalyticsValidationError(
            f"Missing numeric field '{field_name}' in approved recommendation snapshot."
        )
    try:
        dec = Decimal(str(raw))
    except (InvalidOperation, ValueError) as exc:
        raise analytics_service.AnalyticsValidationError(
            f"Invalid numeric field '{field_name}' in approved recommendation snapshot."
        ) from exc
    if not dec.is_finite():
        raise analytics_service.AnalyticsValidationError(
            f"Non-finite numeric field '{field_name}' in approved recommendation snapshot."
        )
    return dec


def _validate_and_extract_snapshots(
    row: OptimizationRecommendation,
) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
    """Validate required approved snapshots without inventing missing evidence."""
    action_params = dict(row.action_parameters or {})
    evidence_snap = dict(row.evidence_snapshot or {})
    savings_snaps = list(row.savings_estimates_snapshot or [])

    if not action_params:
        raise analytics_service.AnalyticsValidationError(
            "Cannot simulate recommendation: approved action_parameters snapshot is missing."
        )
    source_param = action_params.get("source")
    if not isinstance(source_param, dict) or not source_param.get("provider_resource_id"):
        raise analytics_service.AnalyticsValidationError(
            "Cannot simulate recommendation: approved source resource parameters are missing."
        )
    if source_param.get("provider_resource_id") != row.source_provider_resource_id:
        raise analytics_service.AnalyticsValidationError(
            "Cannot simulate recommendation: source resource parameter mismatch."
        )

    if not evidence_snap:
        raise analytics_service.AnalyticsValidationError(
            "Cannot simulate recommendation: evidence_snapshot is missing."
        )
    observed_util = evidence_snap.get("current_observed_utilization")
    if not isinstance(observed_util, dict) or not observed_util:
        raise analytics_service.AnalyticsValidationError(
            "Cannot simulate recommendation: observed utilization telemetry evidence is missing."
        )

    if row.category == "cross_project_capacity_reuse":
        target_param = action_params.get("target")
        cap_eval = evidence_snap.get("capacity_evaluation")
        if (
            not row.target_provider_resource_id
            or not isinstance(target_param, dict)
            or not target_param.get("provider_resource_id")
        ):
            raise analytics_service.AnalyticsValidationError(
                "Cannot simulate cross-project recommendation: target resource snapshot is missing."
            )
        if not isinstance(cap_eval, dict) or not cap_eval:
            raise analytics_service.AnalyticsValidationError(
                "Cannot simulate cross-project recommendation: capacity_evaluation evidence is missing."
            )

    if row.savings_availability == "available":
        if not savings_snaps:
            raise analytics_service.AnalyticsValidationError(
                "Cannot simulate recommendation: savings_availability is 'available' but savings_estimates_snapshot is empty."
            )
        for est in savings_snaps:
            if not isinstance(est, dict) or not str(est.get("currency", "")).strip():
                raise analytics_service.AnalyticsValidationError(
                    "Cannot simulate recommendation: invalid currency savings snapshot entry."
                )
            for key in (
                "observed_period_cost",
                "gross_potential_savings",
                "estimated_transition_cost",
                "estimated_net_savings",
            ):
                _parse_decimal_str(est.get(key), key)

    return action_params, evidence_snap, savings_snaps


def _build_validated_action_parameters(
    row: OptimizationRecommendation,
    action_params: dict[str, Any],
) -> dict[str, Any]:
    """Build immutable validated action parameters purely from the approved snapshot."""
    return {
        "recommendation_id": str(row.id),
        "recommendation_fingerprint": row.recommendation_fingerprint,
        "category": row.category,
        "execution_mode": "simulation",
        "source": dict(action_params["source"]),
        "target": (
            dict(action_params["target"])
            if isinstance(action_params.get("target"), dict)
            else None
        ),
        "capacity_evaluation": (
            dict(action_params["capacity_evaluation"])
            if isinstance(action_params.get("capacity_evaluation"), dict)
            else None
        ),
        "approved_by_user_id": (
            str(row.decided_by_user_id) if row.decided_by_user_id else None
        ),
        "approved_at": (
            recommendation_service._to_utc(row.decided_at).isoformat()
            if row.decided_at is not None
            else None
        ),
    }


def _build_before_state(
    row: OptimizationRecommendation,
    action_params: dict[str, Any],
    evidence_snap: dict[str, Any],
    savings_snaps: list[dict[str, Any]],
) -> dict[str, Any]:
    """Capture original resource, utilization, capacity, and baseline costs prior to simulation."""
    source_snap = dict(action_params["source"])
    target_snap = (
        dict(action_params["target"])
        if isinstance(action_params.get("target"), dict)
        else None
    )
    baseline_costs = [
        {
            "currency": str(est["currency"]).strip().upper(),
            "observed_period_cost": str(
                _quantize_cost(Decimal(str(est["observed_period_cost"])))
            ),
            "billing_period_start": est.get("billing_period_start"),
            "billing_period_end": est.get("billing_period_end"),
            "billing_window_days": est.get("billing_window_days"),
        }
        for est in savings_snaps
    ]

    return {
        "is_simulated": True,
        "cloud_changes_applied": False,
        "recommendation_status_at_start": row.status,
        "source_resource": {
            "cloud_account_id": str(row.source_cloud_account_id),
            "business_project_id": (
                str(row.source_business_project_id)
                if row.source_business_project_id is not None
                else None
            ),
            "cloud_resource_id": (
                str(row.source_cloud_resource_id)
                if row.source_cloud_resource_id is not None
                else None
            ),
            "provider_resource_id": row.source_provider_resource_id,
            "provider": source_snap.get("provider"),
            "resource_type": source_snap.get("resource_type"),
            "region": source_snap.get("region"),
        },
        "target_resource": target_snap,
        "observed_utilization": dict(evidence_snap["current_observed_utilization"]),
        "capacity_baseline": (
            dict(evidence_snap["capacity_evaluation"])
            if isinstance(evidence_snap.get("capacity_evaluation"), dict)
            else None
        ),
        "baseline_costs_by_currency": baseline_costs,
    }


def _execute_deterministic_simulation(
    *,
    row: OptimizationRecommendation,
    validated_params: dict[str, Any],
    before_state: dict[str, Any],
    savings_snaps: list[dict[str, Any]],
    completed_at: datetime,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Run deterministic non-destructive simulation purely from approved snapshots."""
    sim_state, action_summary = _CATEGORY_SIMULATION_STATE.get(
        row.category,
        (
            "simulated_recommendation_review",
            "Simulated deterministic optimization evaluation without live cloud modifications.",
        ),
    )

    savings_by_currency: list[dict[str, Any]] = []
    projected_costs_by_currency: list[dict[str, Any]] = []

    for est in savings_snaps:
        curr = str(est["currency"]).strip().upper()
        observed_cost = _quantize_cost(Decimal(str(est["observed_period_cost"])))
        gross_savings = _quantize_cost(Decimal(str(est["gross_potential_savings"])))
        transition_cost = _quantize_cost(Decimal(str(est["estimated_transition_cost"])))
        net_savings = _quantize_cost(Decimal(str(est["estimated_net_savings"])))
        projected_cost = max(
            Decimal("0.000000"),
            _quantize_cost(observed_cost - gross_savings),
        )

        savings_by_currency.append(
            {
                "currency": curr,
                "observed_period_cost": str(observed_cost),
                "gross_potential_savings": str(gross_savings),
                "estimated_transition_cost": str(transition_cost),
                "estimated_net_savings": str(net_savings),
                "projected_post_action_period_cost": str(projected_cost),
                "formula": est.get("formula"),
                "is_simulated_estimate": True,
                "realized_savings": False,
            }
        )
        projected_costs_by_currency.append(
            {
                "currency": curr,
                "projected_post_action_period_cost": str(projected_cost),
                "estimated_net_savings": str(net_savings),
            }
        )

    compat_snap = dict(row.compatibility_snapshot or {})
    warnings: list[str] = list(row.blocking_constraints or [])
    if compat_snap.get("status") == "requires_verification":
        unknowns = ", ".join(str(f) for f in compat_snap.get("unknown_fields", []))
        warnings.append(
            f"Compatibility requires manual verification before real execution (unknown fields: {unknowns or 'unspecified'})."
        )
    if row.savings_availability == "unavailable":
        warnings.append(
            "Monetary savings estimates were unavailable in the approved snapshot; no pricing or cost figures were invented."
        )

    after_state: dict[str, Any] = {
        "is_simulated": True,
        "simulation_only": True,
        "cloud_changes_applied": False,
        "simulated_operational_state": sim_state,
        "action_summary": action_summary,
        "source_resource": dict(before_state["source_resource"]),
        "target_resource": before_state["target_resource"],
        "projected_costs_by_currency": projected_costs_by_currency,
    }
    if row.category == "cross_project_capacity_reuse":
        after_state["simulated_capacity_impact"] = validated_params.get(
            "capacity_evaluation"
        )

    execution_result: dict[str, Any] = {
        "is_simulated": True,
        "simulation_only": True,
        "realized_savings": False,
        "cloud_changes_applied": False,
        "disclaimer": (
            "SIMULATED ESTIMATE ONLY: No cloud provider APIs were called, no cloud resources "
            "were modified, and savings represent deterministic estimates rather than realized savings."
        ),
        "category": row.category,
        "confidence": row.confidence,
        "savings_availability": row.savings_availability,
        "savings_by_currency": savings_by_currency,
        "assumptions": list(row.calculation_assumptions or []),
        "limitations": [
            "Simulation uses strictly the stored approved recommendation snapshots and historical ingested telemetry.",
            "No live AWS, Azure, or GCP API calls, quota checks, or runtime dependency probes were performed.",
        ],
        "warnings": warnings,
        "compatibility_status": compat_snap.get("status"),
        "required_verification_steps": list(row.required_verification_steps or []),
        "simulated_at": completed_at.isoformat(),
    }

    return after_state, execution_result


_DEFAULT_FAILURE_REASON = "Simulation failed during deterministic evaluation."


def simulate_recommendation(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
    actor_user_id: UUID,
    reference_now: datetime | None = None,
) -> OptimizationExecutionResponse:
    """Simulate an approved, unexpired recommendation once under row lock without touching cloud APIs."""
    try:
        row = recommendation_service._lock_org_recommendation(
            db,
            organization_id=organization_id,
            recommendation_id=recommendation_id,
        )

        existing_exec = db.scalar(
            select(OptimizationExecution).where(
                OptimizationExecution.recommendation_id == row.id
            )
        )
        if existing_exec is not None:
            db.rollback()
            raise recommendation_service.RecommendationConflictError(
                "An execution record already exists for this recommendation; simulation cannot be executed twice."
            )

        if row.status != "approved":
            db.rollback()
            raise recommendation_service.RecommendationConflictError(
                f"Cannot simulate recommendation in '{row.status}' status; only approved recommendations can be simulated."
            )

        started_at = recommendation_service._resolve_decision_timestamp(reference_now)

        recommendation_service._expire_if_past_due(
            db,
            organization_id=organization_id,
            row=row,
            actor_user_id=actor_user_id,
            now_utc=started_at,
            action="simulate",
        )

        try:
            action_params, evidence_snap, savings_snaps = _validate_and_extract_snapshots(
                row
            )
        except analytics_service.AnalyticsValidationError:
            db.rollback()
            raise

        validated_params = _build_validated_action_parameters(row, action_params)
        before_state = _build_before_state(
            row, action_params, evidence_snap, savings_snaps
        )

        execution = OptimizationExecution(
            id=uuid4(),
            organization_id=organization_id,
            recommendation_id=row.id,
            initiated_by_user_id=actor_user_id,
            execution_mode="simulation",
            status="running",
            validated_action_parameters=validated_params,
            before_state=before_state,
            after_state={},
            execution_result={},
            failure_reason=None,
            started_at=started_at,
            completed_at=None,
        )
        db.add(execution)
        db.flush()

        db.add(
            recommendation_service._build_decision_audit_log(
                organization_id=organization_id,
                row=row,
                execution_id=execution.id,
                actor_user_id=actor_user_id,
                event_type="simulation_started",
                previous_status="approved",
                new_status="approved",
                reason="Started deterministic optimization simulation.",
                details={
                    "category": row.category,
                    "execution_mode": "simulation",
                    "started_at": started_at.isoformat(),
                },
            )
        )
        db.flush()

        safe_reason: str | None = None
        try:
            completed_at = max(
                started_at,
                recommendation_service._resolve_decision_timestamp(reference_now),
            )
            after_state, execution_result = _execute_deterministic_simulation(
                row=row,
                validated_params=validated_params,
                before_state=before_state,
                savings_snaps=savings_snaps,
                completed_at=completed_at,
            )
        except SQLAlchemyError:
            raise
        except SimulationExecutionError:
            safe_reason = _DEFAULT_FAILURE_REASON
        except Exception:
            safe_reason = _DEFAULT_FAILURE_REASON

        if safe_reason is not None:
            failed_at = max(
                started_at,
                recommendation_service._resolve_decision_timestamp(reference_now),
            )
            execution.status = "failed"
            execution.failure_reason = safe_reason
            execution.completed_at = failed_at
            execution.after_state = {}
            execution.execution_result = {
                "is_simulated": True,
                "simulation_only": True,
                "cloud_changes_applied": False,
                "status": "failed",
                "failure_reason": safe_reason,
                "failed_at": failed_at.isoformat(),
            }
            row.status = "failed"
            db.add(
                recommendation_service._build_decision_audit_log(
                    organization_id=organization_id,
                    row=row,
                    execution_id=execution.id,
                    actor_user_id=actor_user_id,
                    event_type="simulation_failed",
                    previous_status="approved",
                    new_status="failed",
                    reason=safe_reason,
                    details={
                        "category": row.category,
                        "execution_mode": "simulation",
                        "failed_at": failed_at.isoformat(),
                    },
                )
            )
            db.flush()
            db.commit()
        else:
            execution.status = "completed"
            execution.completed_at = completed_at
            execution.after_state = after_state
            execution.execution_result = execution_result
            row.status = "simulated"
            db.add(
                recommendation_service._build_decision_audit_log(
                    organization_id=organization_id,
                    row=row,
                    execution_id=execution.id,
                    actor_user_id=actor_user_id,
                    event_type="simulation_completed",
                    previous_status="approved",
                    new_status="simulated",
                    reason="Completed deterministic optimization simulation.",
                    details={
                        "category": row.category,
                        "execution_mode": "simulation",
                        "savings_availability": row.savings_availability,
                        "completed_at": completed_at.isoformat(),
                    },
                )
            )
            db.flush()
            db.commit()

    except IntegrityError as exc:
        db.rollback()
        existing = db.scalar(
            select(OptimizationExecution.id).where(
                OptimizationExecution.recommendation_id == recommendation_id
            )
        )
        if existing is not None:
            raise recommendation_service.RecommendationConflictError(
                "An execution record already exists for this recommendation; simulation cannot be executed twice."
            ) from exc
        raise
    except SQLAlchemyError:
        db.rollback()
        raise

    db.refresh(execution)
    return OptimizationExecutionResponse.model_validate(execution)


def get_recommendation_execution(
    db: Session,
    *,
    organization_id: UUID,
    recommendation_id: UUID,
) -> OptimizationExecutionResponse:
    """Retrieve the simulated execution record for a recommendation strictly scoped to the organization."""
    execution = db.scalar(
        select(OptimizationExecution).where(
            OptimizationExecution.recommendation_id == recommendation_id,
            OptimizationExecution.organization_id == organization_id,
        )
    )
    if execution is None:
        raise ExecutionNotFoundError(
            "Optimization execution not found for this recommendation in this organization."
        )
    return OptimizationExecutionResponse.model_validate(execution)
