from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.billing_record import BillingRecord
from app.models.business_project import BusinessProject
from app.models.cloud_account import CloudAccount
from app.models.cloud_resource import CloudResource
from app.schemas.optimization import (
    CapacityEvaluation,
    CompatibilityEvaluation,
    CompatibilityStatus,
    ConfidenceLevel,
    CrossProjectOpportunitiesResponse,
    CurrencyPortfolioSavingsSummary,
    CurrencySavingsEstimate,
    OptimizationFiltersMetadata,
    OptimizationRecommendation,
    OptimizationRecommendationsResponse,
    OptimizationSummaryResponse,
    RecommendationCategory,
    RejectedCrossProjectCandidate,
    ResourceRef,
)
from app.schemas.utilization import ResourceFindingItem, ResourceUtilizationSummaryItem
from app.services.analytics_service import AnalyticsValidationError
from app.services.utilization_service import (
    detect_resource_findings,
    get_resource_utilization_overview,
)

_COST_QUANTUM = Decimal("0.000001")
_CAP_QUANTUM = Decimal("0.01")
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
_VALID_CONFIDENCES = frozenset({"high", "medium", "low"})
_RESTRICTED_POLICIES = frozenset(
    {"restricted", "pci_restricted", "hipaa_restricted", "dedicated_single_tenant"}
)
_SAME_PROJECT_PRIORITY: dict[str, int] = {
    "idle": 4,
    "overprovisioned": 3,
    "underutilized": 2,
    "scheduling_opportunity": 1,
}


@dataclass(frozen=True, slots=True)
class _ResourceRecordInfo:
    cloud_resource_id: UUID
    organization_id: UUID
    cloud_account_id: UUID
    cloud_account_name: str
    provider: str
    business_project_id: UUID | None
    business_project_name: str | None
    provider_resource_id: str
    resource_name: str | None
    resource_type: str
    provider_service: str | None
    region: str | None
    tags: dict[str, Any]


@dataclass(slots=True)
class _SourceCapacityState:
    resource: _ResourceRecordInfo
    provisioned_vcpus: Decimal
    usable_vcpus: Decimal
    peak_used_vcpus: Decimal
    remaining_vcpus: Decimal
    safety_margin_reserved: Decimal
    provisioned_memory_gb: Decimal | None
    remaining_memory_gb: Decimal | None
    observed_cpu_avg: Decimal
    observed_cpu_p95: Decimal
    was_allocated: bool = False


@dataclass(frozen=True, slots=True)
class _DestinationDemand:
    resource: _ResourceRecordInfo
    demand_vcpus: Decimal
    demand_memory_gb: Decimal | None
    observed_cpu_avg: Decimal | None
    observed_cpu_p95: Decimal | None
    explicit_expansion_cost: Decimal | None
    explicit_expansion_currency: str | None


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _quantize_cost(val: Decimal) -> Decimal:
    return val.quantize(_COST_QUANTUM, rounding=ROUND_HALF_UP)


def _quantize_cap(val: Decimal) -> Decimal:
    return val.quantize(_CAP_QUANTUM, rounding=ROUND_HALF_UP)


def _parse_decimal_tag(tags: dict[str, Any], *keys: str) -> Decimal | None:
    for key in keys:
        raw = tags.get(key)
        if raw is None or isinstance(raw, bool):
            continue
        try:
            dec = Decimal(str(raw))
        except (InvalidOperation, ValueError):
            continue
        if dec.is_finite() and dec > Decimal("0"):
            return dec
    return None


def _parse_str_tag(tags: dict[str, Any], *keys: str) -> str | None:
    for key in keys:
        raw = tags.get(key)
        if isinstance(raw, str) and raw.strip():
            return raw.strip()
    return None


def _is_truthy_tag(tags: dict[str, Any], *keys: str) -> bool:
    for key in keys:
        raw = tags.get(key)
        if raw is True:
            return True
        if isinstance(raw, str) and raw.strip().lower() in {"true", "yes", "1"}:
            return True
    return False


def _deterministic_rec_id(
    organization_id: UUID,
    category: str,
    source_account_id: UUID,
    source_provider_res_id: str,
    target_key: str = "",
) -> UUID:
    seed = (
        f"cloudcost:{organization_id}:{category}:{source_account_id}:"
        f"{source_provider_res_id}:{target_key}"
    )
    return uuid5(NAMESPACE_URL, seed)


def _extract_transition_cost(
    tags: dict[str, Any] | None,
) -> tuple[Decimal | None, str | None]:
    if not tags:
        return None, None
    amount = _parse_decimal_tag(
        tags, "estimated_transition_cost", "transition_cost"
    )
    if amount is None:
        return None, None
    currency = _parse_str_tag(tags, "transition_cost_currency")
    return _quantize_cost(amount), (currency.upper() if currency else None)


def _fetch_org_resources_map(
    db: Session,
    *,
    organization_id: UUID,
) -> dict[tuple[UUID, str], _ResourceRecordInfo]:
    """Load organization-scoped CloudResource metadata indexed by (account_id, provider_resource_id)."""
    rows = db.execute(
        select(
            CloudResource,
            CloudAccount.name.label("account_name"),
            CloudAccount.provider.label("provider"),
            BusinessProject.name.label("project_name"),
        )
        .join(
            CloudAccount,
            (CloudAccount.id == CloudResource.cloud_account_id)
            & (CloudAccount.organization_id == CloudResource.organization_id),
        )
        .outerjoin(
            BusinessProject,
            (BusinessProject.id == CloudResource.business_project_id)
            & (BusinessProject.organization_id == CloudResource.organization_id),
        )
        .where(CloudResource.organization_id == organization_id)
        .order_by(CloudResource.cloud_account_id.asc(), CloudResource.provider_resource_id.asc())
    ).all()

    result: dict[tuple[UUID, str], _ResourceRecordInfo] = {}
    for res, acc_name, provider, proj_name in rows:
        result[(res.cloud_account_id, res.provider_resource_id)] = _ResourceRecordInfo(
            cloud_resource_id=res.id,
            organization_id=res.organization_id,
            cloud_account_id=res.cloud_account_id,
            cloud_account_name=acc_name,
            provider=provider,
            business_project_id=res.business_project_id,
            business_project_name=proj_name,
            provider_resource_id=res.provider_resource_id,
            resource_name=res.resource_name,
            resource_type=res.resource_type,
            provider_service=res.provider_service,
            region=res.region,
            tags=dict(res.tags or {}),
        )
    return result


def _fetch_billing_by_resource(
    db: Session,
    *,
    organization_id: UUID,
    window_start: datetime,
    window_end: datetime,
    keys: set[tuple[UUID, str]],
) -> dict[tuple[UUID, str], list[tuple[str, Decimal, int, datetime, datetime]]]:
    if not keys:
        return {}
    acc_ids = {k[0] for k in keys}
    res_ids = {k[1] for k in keys}
    from sqlalchemy import func

    rows = db.execute(
        select(
            BillingRecord.cloud_account_id,
            BillingRecord.provider_resource_id,
            BillingRecord.currency,
            func.sum(BillingRecord.cost_amount).label("total_cost"),
            func.count(BillingRecord.id).label("cnt"),
            func.min(BillingRecord.billing_period_start).label("p_start"),
            func.max(BillingRecord.billing_period_end).label("p_end"),
        )
        .where(
            BillingRecord.organization_id == organization_id,
            BillingRecord.cloud_account_id.in_(acc_ids),
            BillingRecord.provider_resource_id.in_(res_ids),
            BillingRecord.billing_period_end > window_start,
            BillingRecord.billing_period_start < window_end,
        )
        .group_by(
            BillingRecord.cloud_account_id,
            BillingRecord.provider_resource_id,
            BillingRecord.currency,
        )
        .order_by(BillingRecord.currency.asc())
    ).all()

    out: dict[tuple[UUID, str], list[tuple[str, Decimal, int, datetime, datetime]]] = (
        defaultdict(list)
    )
    for row in rows:
        key = (row.cloud_account_id, row.provider_resource_id)
        if key not in keys:
            continue
        out[key].append(
            (
                row.currency.strip(),
                _quantize_cost(Decimal(row.total_cost)),
                int(row.cnt),
                _to_utc(row.p_start),
                _to_utc(row.p_end),
            )
        )
    return out


def _build_resource_ref(
    *,
    account_id: UUID,
    account_name: str,
    provider: str,
    project_id: UUID | None,
    project_name: str | None,
    cloud_resource_id: UUID | None,
    provider_resource_id: str,
    resource_name: str | None,
    resource_type: str | None,
    region: str | None,
) -> ResourceRef:
    return ResourceRef(
        cloud_account_id=account_id,
        cloud_account_name=account_name,
        provider=provider,
        business_project_id=project_id,
        business_project_name=project_name,
        cloud_resource_id=cloud_resource_id,
        provider_resource_id=provider_resource_id,
        resource_name=resource_name,
        resource_type=resource_type,
        region=region,
    )


def _build_same_project_recommendation(
    *,
    finding: ResourceFindingItem,
    res_info: _ResourceRecordInfo | None,
    safety_margin_pct: Decimal,
) -> OptimizationRecommendation:
    tags = res_info.tags if res_info is not None else {}
    transition_amount, transition_curr = _extract_transition_cost(tags)
    assumptions: list[str] = [
        "Savings figures are potential historical estimates based on ingested billing records and are not guaranteed.",
    ]
    verification_steps: list[str] = []
    blocking_constraints: list[str] = []

    if finding.classification == "idle":
        category: RecommendationCategory = "idle_resource_shutdown"
        ratio = settings.OPTIMIZATION_IDLE_AVOIDABLE_RATIO
        ratio_desc = f"{ratio} (conservative 85% avoidable compute share excluding residual snapshots/IPs)"
        suggested_action = (
            f"Review '{finding.resource_name or finding.provider_resource_id}' with its workload "
            "owner and snapshot/stop or decommission it after confirming no standby dependency."
        )
        expected_benefit = "Eliminates ongoing recurring spend from an idle resource."
        verification_steps.extend(
            [
                "Confirm the resource is not a passive failover standby or scheduled batch host.",
                "Create a final snapshot/backup and obtain owner approval before stopping or removing.",
            ]
        )
        assumptions.append(
            f"Assumes {ratio * Decimal('100'):.0f}% of recurring period cost is avoidable; attached storage or snapshots may retain minor cost."
        )
    elif finding.classification == "overprovisioned":
        category = "rightsizing_downscale"
        ratio = settings.OPTIMIZATION_DOWNSIZE_AVOIDABLE_RATIO
        ratio_desc = f"{ratio} (conservative 35% step-down tier reduction)"
        suggested_action = (
            f"Evaluate downsizing '{finding.resource_name or finding.provider_resource_id}' by one "
            f"instance/capacity tier while preserving at least {safety_margin_pct}% peak headroom."
        )
        expected_benefit = "Reduces provisioned capacity closer to observed peak demand."
        verification_steps.extend(
            [
                "Verify memory, disk IOPS, and burst CPU requirements on the smaller SKU.",
                "Apply downsizing during an approved maintenance window.",
            ]
        )
        assumptions.append(
            "Does not equate CPU% linearly to cost%; applies a conservative 35% cost reduction for a one-tier step-down."
        )
    elif finding.classification == "underutilized":
        category = "rightsizing_review"
        ratio = Decimal("0")
        ratio_desc = "N/A"
        suggested_action = (
            f"Inspect provisioned SKU and memory/IO telemetry for "
            f"'{finding.resource_name or finding.provider_resource_id}' to assess right-sizing."
        )
        expected_benefit = "Potential cost reduction once target SKU capacity is verified."
        verification_steps.extend(
            [
                "Record provisioned vCPU/memory/SKU metadata on the resource before selecting a smaller tier.",
                "Verify memory and disk utilization alongside CPU before resizing.",
            ]
        )
        assumptions.append(
            "Provisioned capacity/SKU metadata is unavailable; monetary savings are marked unavailable rather than estimated."
        )
    else:
        category = "workload_scheduling"
        quiet_str = str(finding.configured_threshold.get("quiet_utc_hours", ""))
        quiet_hours_count = len([h for h in quiet_str.split(",") if h.strip()])
        raw_ratio = (
            Decimal(quiet_hours_count) / Decimal("24")
        ) * settings.OPTIMIZATION_SCHEDULE_COMPUTE_SHARE
        ratio = min(settings.OPTIMIZATION_SCHEDULE_MAX_RATIO, raw_ratio).quantize(
            Decimal("0.0001"), rounding=ROUND_HALF_UP
        )
        ratio_desc = (
            f"min({settings.OPTIMIZATION_SCHEDULE_MAX_RATIO}, "
            f"({quiet_hours_count}/24) * {settings.OPTIMIZATION_SCHEDULE_COMPUTE_SHARE})"
        )
        suggested_action = (
            f"Configure an automated start/stop schedule covering recurring quiet UTC hours ({quiet_str}) "
            f"for '{finding.resource_name or finding.provider_resource_id}'."
        )
        expected_benefit = "Avoids compute charges during predictable recurring off-peak hours."
        verification_steps.extend(
            [
                "Confirm no background cron jobs or external SLAs rely on the resource during quiet UTC hours.",
                "Verify persistent storage volumes remain billed during stopped intervals.",
            ]
        )
        assumptions.append(
            f"Assumes compute accounts for ~70% of resource spend during {quiet_hours_count} quiet hours/day; persistent storage continues billing."
        )

    savings_estimates: list[CurrencySavingsEstimate] = []
    if category != "rightsizing_review" and finding.cost_availability == "available":
        for cost in finding.associated_costs:
            if cost.total_cost <= Decimal("0"):
                continue
            window_days = max(
                1,
                int(
                    round(
                        (cost.billing_period_end - cost.billing_period_start).total_seconds()
                        / 86400
                    )
                ),
            )
            gross = _quantize_cost(cost.total_cost * ratio)
            applied_transition = Decimal("0.000000")
            if transition_amount is not None:
                if transition_curr is None or transition_curr == cost.currency:
                    applied_transition = transition_amount
                else:
                    assumptions.append(
                        f"Transition cost ({transition_curr} {transition_amount}) was not deducted from {cost.currency} estimate due to currency difference."
                    )
            net = max(Decimal("0.000000"), _quantize_cost(gross - applied_transition))
            formula = (
                f"max(0, ({cost.total_cost} * {ratio_desc}) - {applied_transition}) "
                f"over {window_days}d billing window"
            )
            savings_estimates.append(
                CurrencySavingsEstimate(
                    currency=cost.currency,
                    observed_period_cost=cost.total_cost,
                    gross_potential_savings=gross,
                    estimated_transition_cost=applied_transition,
                    estimated_net_savings=net,
                    billing_period_start=cost.billing_period_start,
                    billing_period_end=cost.billing_period_end,
                    billing_window_days=window_days,
                    formula=formula,
                )
            )
    elif category != "rightsizing_review":
        assumptions.append(
            "No associated billing records were found in this window; savings are reported as unavailable."
        )

    source_ref = _build_resource_ref(
        account_id=finding.cloud_account_id,
        account_name=finding.cloud_account_name,
        provider=finding.provider,
        project_id=res_info.business_project_id if res_info else finding.business_project_id,
        project_name=res_info.business_project_name if res_info else None,
        cloud_resource_id=finding.cloud_resource_id,
        provider_resource_id=finding.provider_resource_id,
        resource_name=finding.resource_name,
        resource_type=finding.resource_type,
        region=res_info.region if res_info else None,
    )

    return OptimizationRecommendation(
        recommendation_id=_deterministic_rec_id(
            finding.organization_id,
            category,
            finding.cloud_account_id,
            finding.provider_resource_id,
        ),
        organization_id=finding.organization_id,
        category=category,
        source=source_ref,
        target=None,
        current_observed_utilization={
            "metric_name": finding.metric_name,
            "unit": finding.unit,
            "average": finding.observed_stats.average,
            "maximum": finding.observed_stats.maximum,
            "p95": finding.observed_stats.p95,
            "observation_count": finding.observation_count,
            "coverage_ratio": finding.coverage_ratio,
        },
        capacity_evaluation=None,
        compatibility=CompatibilityEvaluation(
            status="not_applicable",
            unknown_fields=[],
            blocking_constraints=[],
        ),
        blocking_constraints=blocking_constraints,
        suggested_action=suggested_action,
        expected_benefit=expected_benefit,
        savings_availability="available" if savings_estimates else "unavailable",
        savings_estimates=savings_estimates,
        calculation_assumptions=assumptions,
        observation_window_start=finding.observation_window_start,
        observation_window_end=finding.observation_window_end,
        confidence=finding.confidence,
        required_verification_steps=verification_steps,
    )


def _evaluate_cross_project_pair(
    *,
    source: _SourceCapacityState,
    target: _DestinationDemand,
    safety_margin_pct: Decimal,
) -> tuple[CompatibilityEvaluation | None, RejectedCrossProjectCandidate | None]:
    """Evaluate provider, account, region, type, architecture, policy, and capacity compatibility."""
    s_res = source.resource
    t_res = target.resource

    if s_res.provider != t_res.provider:
        return None, RejectedCrossProjectCandidate(
            source_provider_resource_id=s_res.provider_resource_id,
            target_provider_resource_id=t_res.provider_resource_id,
            source_project_id=s_res.business_project_id,
            target_project_id=t_res.business_project_id,
            reason_code="incompatible_provider",
            detail=f"Source provider '{s_res.provider}' does not match target provider '{t_res.provider}'.",
        )

    same_account = s_res.cloud_account_id == t_res.cloud_account_id
    if not same_account and not _is_truthy_tag(s_res.tags, "allow_cross_account_sharing"):
        return None, RejectedCrossProjectCandidate(
            source_provider_resource_id=s_res.provider_resource_id,
            target_provider_resource_id=t_res.provider_resource_id,
            source_project_id=s_res.business_project_id,
            target_project_id=t_res.business_project_id,
            reason_code="cross_account_unsupported",
            detail="Source and target belong to different cloud accounts without explicit cross-account sharing support.",
        )

    if s_res.resource_type != t_res.resource_type:
        return None, RejectedCrossProjectCandidate(
            source_provider_resource_id=s_res.provider_resource_id,
            target_provider_resource_id=t_res.provider_resource_id,
            source_project_id=s_res.business_project_id,
            target_project_id=t_res.business_project_id,
            reason_code="incompatible_resource_type",
            detail=f"Resource types differ ('{s_res.resource_type}' vs '{t_res.resource_type}').",
        )

    unknown_fields: list[str] = []
    blocking_constraints: list[str] = []

    compatible_region: bool | None
    if s_res.region is not None and t_res.region is not None:
        if s_res.region != t_res.region:
            return None, RejectedCrossProjectCandidate(
                source_provider_resource_id=s_res.provider_resource_id,
                target_provider_resource_id=t_res.provider_resource_id,
                source_project_id=s_res.business_project_id,
                target_project_id=t_res.business_project_id,
                reason_code="incompatible_region",
                detail=f"Source region '{s_res.region}' does not match target region '{t_res.region}'.",
            )
        compatible_region = True
    else:
        compatible_region = None
        unknown_fields.append("region")
        blocking_constraints.append(
            "Region metadata is missing on source or target resource; cross-region latency and egress impact must be verified."
        )

    s_arch = _parse_str_tag(s_res.tags, "architecture", "cpu_architecture")
    t_arch = _parse_str_tag(t_res.tags, "architecture", "cpu_architecture")
    compatible_arch: bool | None
    if s_arch is not None and t_arch is not None:
        if s_arch.lower() != t_arch.lower():
            return None, RejectedCrossProjectCandidate(
                source_provider_resource_id=s_res.provider_resource_id,
                target_provider_resource_id=t_res.provider_resource_id,
                source_project_id=s_res.business_project_id,
                target_project_id=t_res.business_project_id,
                reason_code="incompatible_architecture",
                detail=f"CPU architecture mismatch ('{s_arch}' vs '{t_arch}').",
            )
        compatible_arch = True
    else:
        compatible_arch = None
        unknown_fields.append("architecture")
        blocking_constraints.append(
            "CPU architecture metadata is unknown on source or target resource; verify instruction-set compatibility."
        )

    s_policy = _parse_str_tag(s_res.tags, "policy_tier", "security_tier", "isolation_level")
    t_policy = _parse_str_tag(t_res.tags, "policy_tier", "security_tier", "isolation_level")
    if (s_policy and s_policy.lower() in _RESTRICTED_POLICIES) or (
        t_policy and t_policy.lower() in _RESTRICTED_POLICIES
    ):
        return None, RejectedCrossProjectCandidate(
            source_provider_resource_id=s_res.provider_resource_id,
            target_provider_resource_id=t_res.provider_resource_id,
            source_project_id=s_res.business_project_id,
            target_project_id=t_res.business_project_id,
            reason_code="policy_restriction",
            detail="Security or isolation policy prohibits multi-project workload co-tenancy.",
        )

    s_vpc = _parse_str_tag(s_res.tags, "vpc_id", "network_zone")
    t_vpc = _parse_str_tag(t_res.tags, "vpc_id", "network_zone")
    policy_compatible: bool | None
    if s_vpc is not None and t_vpc is not None:
        if s_vpc != t_vpc:
            return None, RejectedCrossProjectCandidate(
                source_provider_resource_id=s_res.provider_resource_id,
                target_provider_resource_id=t_res.provider_resource_id,
                source_project_id=s_res.business_project_id,
                target_project_id=t_res.business_project_id,
                reason_code="network_mismatch",
                detail=f"Network/VPC boundary mismatch ('{s_vpc}' vs '{t_vpc}').",
            )
        policy_compatible = True
    else:
        policy_compatible = None
        unknown_fields.append("network_vpc_id")
        blocking_constraints.append(
            "Network/VPC metadata is unavailable; verify security groups, routing, and IAM permissions before co-hosting."
        )

    # Capacity check (preserving safety margin and prior allocations)
    if source.remaining_vcpus < target.demand_vcpus:
        reason = (
            "capacity_already_allocated"
            if source.was_allocated
            else "insufficient_capacity"
        )
        detail = (
            f"Remaining safe vCPU capacity ({source.remaining_vcpus}, after {safety_margin_pct}% safety margin "
            f"and prior allocations) is below estimated target demand ({target.demand_vcpus} vCPUs)."
        )
        return None, RejectedCrossProjectCandidate(
            source_provider_resource_id=s_res.provider_resource_id,
            target_provider_resource_id=t_res.provider_resource_id,
            source_project_id=s_res.business_project_id,
            target_project_id=t_res.business_project_id,
            reason_code=reason,
            detail=detail,
        )

    if target.demand_memory_gb is not None:
        if source.remaining_memory_gb is not None:
            if source.remaining_memory_gb < target.demand_memory_gb:
                return None, RejectedCrossProjectCandidate(
                    source_provider_resource_id=s_res.provider_resource_id,
                    target_provider_resource_id=t_res.provider_resource_id,
                    source_project_id=s_res.business_project_id,
                    target_project_id=t_res.business_project_id,
                    reason_code="insufficient_memory_capacity",
                    detail=(
                        f"Remaining source memory ({source.remaining_memory_gb} GB) is below "
                        f"target memory demand ({target.demand_memory_gb} GB)."
                    ),
                )
        else:
            unknown_fields.append("source_memory_gb")
            blocking_constraints.append(
                "Source memory capacity metadata is unavailable to validate target memory demand."
            )

    status: CompatibilityStatus = (
        "requires_verification" if unknown_fields else "compatible"
    )
    return (
        CompatibilityEvaluation(
            status=status,
            same_provider=True,
            same_account=same_account,
            compatible_region=compatible_region,
            compatible_resource_type=True,
            compatible_architecture=compatible_arch,
            policy_compatible=policy_compatible,
            unknown_fields=unknown_fields,
            blocking_constraints=blocking_constraints,
        ),
        None,
    )


def generate_optimization_recommendations(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    category: str | None = None,
    confidence: str | None = None,
    reference_now: datetime | None = None,
) -> OptimizationRecommendationsResponse:
    """Generate deterministic, non-destructive same-project and cross-project recommendations."""
    cat_filter: RecommendationCategory | None = None
    if category is not None and category.strip():
        cleaned_cat = category.strip().lower()
        if cleaned_cat not in _VALID_CATEGORIES:
            raise AnalyticsValidationError(
                f"Unsupported recommendation category '{category}'."
            )
        cat_filter = cleaned_cat  # type: ignore[assignment]

    conf_filter: ConfidenceLevel | None = None
    if confidence is not None and confidence.strip():
        cleaned_conf = confidence.strip().lower()
        if cleaned_conf not in _VALID_CONFIDENCES:
            raise AnalyticsValidationError(
                f"Unsupported confidence level '{confidence}'."
            )
        conf_filter = cleaned_conf  # type: ignore[assignment]

    # Fetch findings and utilization overview for the whole organization (filtered later so
    # cross-project matching sees partner projects even when business_project_id filter is set).
    findings_resp = detect_resource_findings(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=None,
        provider=provider,
        resource_type=resource_type,
        reference_now=reference_now,
    )
    util_overview = get_resource_utilization_overview(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=None,
        provider=provider,
        resource_type=resource_type,
        reference_now=reference_now,
    )

    if business_project_id is not None:
        # Validate project ownership via existing utilization helper
        detect_resource_findings(
            db,
            organization_id=organization_id,
            start_date=start_date,
            end_date=end_date,
            business_project_id=business_project_id,
            reference_now=reference_now,
        )

    resources_map = _fetch_org_resources_map(db, organization_id=organization_id)
    safety_margin_pct = settings.OPTIMIZATION_SAFETY_MARGIN_PERCENT
    safety_margin_ratio = safety_margin_pct / Decimal("100")

    recommendations: list[OptimizationRecommendation] = []

    # 1. Pick highest-priority same-project finding per (cloud_account_id, provider_resource_id)
    best_finding_by_resource: dict[tuple[UUID, str], ResourceFindingItem] = {}
    for item in findings_resp.items:
        key = (item.cloud_account_id, item.provider_resource_id)
        existing = best_finding_by_resource.get(key)
        if existing is None or (
            _SAME_PROJECT_PRIORITY[item.classification]
            > _SAME_PROJECT_PRIORITY[existing.classification]
        ):
            best_finding_by_resource[key] = item

    for key in sorted(best_finding_by_resource.keys()):
        finding = best_finding_by_resource[key]
        if (
            business_project_id is not None
            and finding.business_project_id != business_project_id
        ):
            continue
        rec = _build_same_project_recommendation(
            finding=finding,
            res_info=resources_map.get(key),
            safety_margin_pct=safety_margin_pct,
        )
        recommendations.append(rec)

    # 2. Index fresh CPU utilization stats per resource for capacity & demand analysis
    cpu_stats_by_key: dict[tuple[UUID, str], ResourceUtilizationSummaryItem] = {}
    for u in util_overview.items:
        if u.metric_name == "cpu_utilization" and u.unit == "percent" and not u.is_stale:
            cpu_stats_by_key[(u.cloud_account_id, u.provider_resource_id)] = u

    # 3. Build source capacity states & destination demand workloads (strictly grounded)
    source_pool: list[_SourceCapacityState] = []
    demand_pool: list[_DestinationDemand] = []

    for key, res_info in resources_map.items():
        if cloud_account_id is not None and res_info.cloud_account_id != cloud_account_id:
            continue
        if provider is not None and res_info.provider != provider.strip().lower():
            continue
        if resource_type is not None and res_info.resource_type != resource_type.strip():
            continue

        cpu_stat = cpu_stats_by_key.get(key)
        prov_vcpus = _parse_decimal_tag(
            res_info.tags, "provisioned_vcpus", "vcpus", "cpu_cores"
        )
        prov_mem_gb = _parse_decimal_tag(res_info.tags, "memory_gb")

        # Check explicit destination demand or measured high-utilization pressure
        explicit_demand_vcpus = _parse_decimal_tag(
            res_info.tags, "requested_vcpus", "additional_vcpus_needed", "expansion_demand_vcpus"
        )
        demand_mem_gb = _parse_decimal_tag(res_info.tags, "demand_memory_gb")
        explicit_exp_cost = _parse_decimal_tag(res_info.tags, "estimated_expansion_cost")
        explicit_exp_curr = _parse_str_tag(res_info.tags, "expansion_cost_currency")

        is_high_pressure = (
            cpu_stat is not None
            and cpu_stat.observation_count >= settings.UTILIZATION_MIN_OBSERVATION_COUNT
            and (
                (cpu_stat.stats.p95 or cpu_stat.stats.maximum)
                >= settings.OPTIMIZATION_HIGH_UTILIZATION_P95_PERCENT
            )
        )

        if explicit_demand_vcpus is not None and res_info.business_project_id is not None:
            demand_pool.append(
                _DestinationDemand(
                    resource=res_info,
                    demand_vcpus=_quantize_cap(explicit_demand_vcpus),
                    demand_memory_gb=demand_mem_gb,
                    observed_cpu_avg=cpu_stat.stats.average if cpu_stat else None,
                    observed_cpu_p95=cpu_stat.stats.p95 if cpu_stat else None,
                    explicit_expansion_cost=_quantize_cost(explicit_exp_cost)
                    if explicit_exp_cost
                    else None,
                    explicit_expansion_currency=(
                        explicit_exp_curr.upper() if explicit_exp_curr else None
                    ),
                )
            )
            continue

        if is_high_pressure and prov_vcpus is not None and res_info.business_project_id is not None:
            inferred_demand = max(
                Decimal("1.00"), _quantize_cap(prov_vcpus * Decimal("0.25"))
            )
            demand_pool.append(
                _DestinationDemand(
                    resource=res_info,
                    demand_vcpus=inferred_demand,
                    demand_memory_gb=demand_mem_gb,
                    observed_cpu_avg=cpu_stat.stats.average if cpu_stat else None,
                    observed_cpu_p95=cpu_stat.stats.p95 if cpu_stat else None,
                    explicit_expansion_cost=None,
                    explicit_expansion_currency=None,
                )
            )
            continue

        # Source capacity candidate: must have known capacity >= 2 vCPUs, not committed,
        # and fresh low utilization (<= 35% avg and <= 50% p95/max).
        if _is_truthy_tag(res_info.tags, "committed_to_workload", "do_not_share"):
            continue

        if prov_vcpus is not None and prov_vcpus >= Decimal("2") and cpu_stat is not None:
            peak_pct = cpu_stat.stats.p95 or cpu_stat.stats.maximum
            if (
                cpu_stat.observation_count >= settings.UTILIZATION_MIN_OBSERVATION_COUNT
                and cpu_stat.coverage_ratio >= settings.UTILIZATION_MIN_COVERAGE_RATIO
                and cpu_stat.stats.average <= Decimal("35.00")
                and peak_pct <= Decimal("50.00")
            ):
                safety_reserved = _quantize_cap(prov_vcpus * safety_margin_ratio)
                usable = _quantize_cap(prov_vcpus - safety_reserved)
                peak_used = _quantize_cap(prov_vcpus * (peak_pct / Decimal("100")))
                avail = max(Decimal("0.00"), _quantize_cap(usable - peak_used))
                if avail > Decimal("0.00"):
                    source_pool.append(
                        _SourceCapacityState(
                            resource=res_info,
                            provisioned_vcpus=prov_vcpus,
                            usable_vcpus=usable,
                            peak_used_vcpus=peak_used,
                            remaining_vcpus=avail,
                            safety_margin_reserved=safety_reserved,
                            provisioned_memory_gb=prov_mem_gb,
                            remaining_memory_gb=prov_mem_gb,
                            observed_cpu_avg=cpu_stat.stats.average,
                            observed_cpu_p95=peak_pct,
                        )
                    )

    # Fetch billing for demand workloads (used for avoided provisioning cost estimates)
    demand_keys = {
        (d.resource.cloud_account_id, d.resource.provider_resource_id)
        for d in demand_pool
    }
    demand_billing = _fetch_billing_by_resource(
        db,
        organization_id=organization_id,
        window_start=findings_resp.filters.start_date,
        window_end=findings_resp.filters.end_date,
        keys=demand_keys,
    )

    # 4. Deterministic cross-project capacity matching (no double allocation)
    demand_pool.sort(
        key=lambda d: (-d.demand_vcpus, d.resource.provider_resource_id)
    )
    source_pool.sort(
        key=lambda s: (-s.remaining_vcpus, s.resource.provider_resource_id)
    )

    rejected_cross_project: list[RejectedCrossProjectCandidate] = []

    for target in demand_pool:
        t_res = target.resource
        cross_sources = [
            s
            for s in source_pool
            if s.resource.business_project_id != t_res.business_project_id
        ]
        # Prefer same-account + same-region + compatible candidates first
        cross_sources.sort(
            key=lambda s: (
                0 if s.resource.cloud_account_id == t_res.cloud_account_id else 1,
                0 if (s.resource.region and s.resource.region == t_res.region) else 1,
                -s.remaining_vcpus,
                s.resource.provider_resource_id,
            )
        )

        matched = False
        for src in cross_sources:
            s_res = src.resource
            if (
                business_project_id is not None
                and s_res.business_project_id != business_project_id
                and t_res.business_project_id != business_project_id
            ):
                continue

            compat, rejection = _evaluate_cross_project_pair(
                source=src,
                target=target,
                safety_margin_pct=safety_margin_pct,
            )
            if rejection is not None:
                rejected_cross_project.append(rejection)
                continue

            assert compat is not None
            if matched:
                # Target already satisfied cleanly by an earlier source
                break

            # Reserve capacity atomically in tracker so it cannot be double-allocated
            remaining_after = _quantize_cap(src.remaining_vcpus - target.demand_vcpus)
            src.remaining_vcpus = remaining_after
            src.was_allocated = True
            if target.demand_memory_gb is not None and src.remaining_memory_gb is not None:
                src.remaining_memory_gb = _quantize_cap(
                    src.remaining_memory_gb - target.demand_memory_gb
                )
            matched = True

            # Estimate avoided provisioning savings conservatively
            assumptions: list[str] = [
                f"Preserves a {safety_margin_pct}% safety margin ({src.safety_margin_reserved} vCPUs) on the source resource above observed peak usage ({src.peak_used_vcpus} vCPUs).",
                "Cloud resources are not physically transferred between projects; savings represent avoided new capacity provisioning via approved workload consolidation or shared hosting.",
            ]
            verification_steps = [
                "Approve cross-project workload co-hosting with owners of both business projects.",
                "Validate IAM permissions, network security groups, and maintenance SLAs before onboarding workload.",
            ]
            if compat.unknown_fields:
                verification_steps.insert(
                    0,
                    f"Verify unknown compatibility attributes before proceeding: {', '.join(compat.unknown_fields)}.",
                )

            t_trans, t_trans_curr = _extract_transition_cost(t_res.tags)
            s_trans, s_trans_curr = _extract_transition_cost(s_res.tags)

            savings_estimates: list[CurrencySavingsEstimate] = []
            if (
                target.explicit_expansion_cost is not None
                and target.explicit_expansion_currency is not None
            ):
                curr = target.explicit_expansion_currency
                gross = target.explicit_expansion_cost
                trans_sum = Decimal("0.000000")
                if t_trans is not None and (t_trans_curr is None or t_trans_curr == curr):
                    trans_sum += t_trans
                if s_trans is not None and (s_trans_curr is None or s_trans_curr == curr):
                    trans_sum += s_trans
                net = max(Decimal("0.000000"), _quantize_cost(gross - trans_sum))
                savings_estimates.append(
                    CurrencySavingsEstimate(
                        currency=curr,
                        observed_period_cost=gross,
                        gross_potential_savings=gross,
                        estimated_transition_cost=_quantize_cost(trans_sum),
                        estimated_net_savings=net,
                        billing_period_start=findings_resp.filters.start_date,
                        billing_period_end=findings_resp.filters.end_date,
                        billing_window_days=settings.UTILIZATION_OBSERVATION_WINDOW_DAYS,
                        formula=f"max(0, {gross} avoided expansion cost - {trans_sum} transition cost)",
                    )
                )
            else:
                t_vcpus = _parse_decimal_tag(
                    t_res.tags, "provisioned_vcpus", "vcpus", "cpu_cores"
                )
                t_bills = demand_billing.get(
                    (t_res.cloud_account_id, t_res.provider_resource_id), []
                )
                if t_vcpus is not None and t_bills:
                    demand_ratio = min(
                        Decimal("1.0000"),
                        (target.demand_vcpus / t_vcpus).quantize(
                            Decimal("0.0001"), rounding=ROUND_HALF_UP
                        ),
                    )
                    for curr, cost_amt, _, p_start, p_end in t_bills:
                        if cost_amt <= Decimal("0"):
                            continue
                        w_days = max(
                            1, int(round((p_end - p_start).total_seconds() / 86400))
                        )
                        gross = _quantize_cost(cost_amt * demand_ratio)
                        trans_sum = Decimal("0.000000")
                        if t_trans is not None and (t_trans_curr is None or t_trans_curr == curr):
                            trans_sum += t_trans
                        if s_trans is not None and (s_trans_curr is None or s_trans_curr == curr):
                            trans_sum += s_trans
                        net = max(Decimal("0.000000"), _quantize_cost(gross - trans_sum))
                        savings_estimates.append(
                            CurrencySavingsEstimate(
                                currency=curr,
                                observed_period_cost=cost_amt,
                                gross_potential_savings=gross,
                                estimated_transition_cost=_quantize_cost(trans_sum),
                                estimated_net_savings=net,
                                billing_period_start=p_start,
                                billing_period_end=p_end,
                                billing_window_days=w_days,
                                formula=f"max(0, ({cost_amt} * {demand_ratio} demand ratio) - {trans_sum})",
                            )
                        )
                else:
                    assumptions.append(
                        "Avoided provisioning savings are unavailable due to missing target billing or expansion-cost evidence."
                    )

            conf: ConfidenceLevel = "low" if compat.unknown_fields else "high"
            src_ref = _build_resource_ref(
                account_id=s_res.cloud_account_id,
                account_name=s_res.cloud_account_name,
                provider=s_res.provider,
                project_id=s_res.business_project_id,
                project_name=s_res.business_project_name,
                cloud_resource_id=s_res.cloud_resource_id,
                provider_resource_id=s_res.provider_resource_id,
                resource_name=s_res.resource_name,
                resource_type=s_res.resource_type,
                region=s_res.region,
            )
            tgt_ref = _build_resource_ref(
                account_id=t_res.cloud_account_id,
                account_name=t_res.cloud_account_name,
                provider=t_res.provider,
                project_id=t_res.business_project_id,
                project_name=t_res.business_project_name,
                cloud_resource_id=t_res.cloud_resource_id,
                provider_resource_id=t_res.provider_resource_id,
                resource_name=t_res.resource_name,
                resource_type=t_res.resource_type,
                region=t_res.region,
            )

            recommendations.append(
                OptimizationRecommendation(
                    recommendation_id=_deterministic_rec_id(
                        organization_id,
                        "cross_project_capacity_reuse",
                        s_res.cloud_account_id,
                        s_res.provider_resource_id,
                        f"{t_res.cloud_account_id}:{t_res.provider_resource_id}",
                    ),
                    organization_id=organization_id,
                    category="cross_project_capacity_reuse",
                    source=src_ref,
                    target=tgt_ref,
                    current_observed_utilization={
                        "source_cpu_avg_percent": src.observed_cpu_avg,
                        "source_cpu_p95_percent": src.observed_cpu_p95,
                        "target_cpu_avg_percent": target.observed_cpu_avg,
                        "target_cpu_p95_percent": target.observed_cpu_p95,
                    },
                    capacity_evaluation=CapacityEvaluation(
                        unit="vcpus",
                        source_provisioned_capacity=src.provisioned_vcpus,
                        source_available_capacity=_quantize_cap(
                            src.remaining_vcpus + target.demand_vcpus
                        ),
                        safety_margin_reserved=src.safety_margin_reserved,
                        target_estimated_demand=target.demand_vcpus,
                        remaining_capacity_after_match=remaining_after,
                    ),
                    compatibility=compat,
                    blocking_constraints=compat.blocking_constraints,
                    suggested_action=(
                        f"Evaluate consolidating or co-hosting demand from "
                        f"'{t_res.business_project_name or t_res.business_project_id}' "
                        f"({t_res.resource_name or t_res.provider_resource_id}) onto spare capacity "
                        f"in '{s_res.business_project_name or 'Unassigned'}' "
                        f"({s_res.resource_name or s_res.provider_resource_id}) via approved shared services."
                    ),
                    expected_benefit=(
                        f"Potentially avoids provisioning {target.demand_vcpus} additional vCPUs while preserving "
                        f"{safety_margin_pct}% safety headroom on the source host."
                    ),
                    savings_availability="available" if savings_estimates else "unavailable",
                    savings_estimates=savings_estimates,
                    calculation_assumptions=assumptions,
                    observation_window_start=findings_resp.filters.start_date,
                    observation_window_end=findings_resp.filters.end_date,
                    confidence=conf,
                    required_verification_steps=verification_steps,
                )
            )

    # Apply requested category and confidence filters
    filtered_items = [
        r
        for r in recommendations
        if (cat_filter is None or r.category == cat_filter)
        and (conf_filter is None or r.confidence == conf_filter)
    ]

    filtered_items.sort(
        key=lambda r: (
            r.category,
            r.source.provider_resource_id,
            r.target.provider_resource_id if r.target else "",
        )
    )
    rejected_cross_project.sort(
        key=lambda rej: (
            rej.reason_code,
            rej.source_provider_resource_id,
            rej.target_provider_resource_id,
        )
    )

    filters_meta = OptimizationFiltersMetadata(
        organization_id=organization_id,
        start_date=findings_resp.filters.start_date,
        end_date=findings_resp.filters.end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=findings_resp.filters.provider,
        resource_type=findings_resp.filters.resource_type,
        category=cat_filter,
        confidence=conf_filter,
        safety_margin_percent=safety_margin_pct,
    )

    return OptimizationRecommendationsResponse(
        filters=filters_meta,
        items=filtered_items,
        rejected_cross_project_count=len(rejected_cross_project),
        rejected_cross_project_candidates=rejected_cross_project,
    )


def get_cross_project_opportunities(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    confidence: str | None = None,
    reference_now: datetime | None = None,
) -> CrossProjectOpportunitiesResponse:
    """Return cross-project capacity reuse opportunities and rejected candidate reasons."""
    full = generate_optimization_recommendations(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        category="cross_project_capacity_reuse",
        confidence=confidence,
        reference_now=reference_now,
    )
    return CrossProjectOpportunitiesResponse(
        filters=full.filters,
        items=full.items,
        rejected_candidates=full.rejected_cross_project_candidates,
    )


def get_optimization_summary(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    category: str | None = None,
    confidence: str | None = None,
    reference_now: datetime | None = None,
) -> OptimizationSummaryResponse:
    """Summarize optimization recommendations without double-counting mutually exclusive savings."""
    full = generate_optimization_recommendations(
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

    counts_by_cat: dict[RecommendationCategory, int] = {
        "idle_resource_shutdown": 0,
        "rightsizing_downscale": 0,
        "rightsizing_review": 0,
        "workload_scheduling": 0,
        "workload_consolidation": 0,
        "cross_project_capacity_reuse": 0,
    }
    counts_by_conf: dict[ConfidenceLevel, int] = {"high": 0, "medium": 0, "low": 0}
    compatible_cnt = 0
    verif_cnt = 0

    # Prevent double-counting mutually exclusive savings on the same resource+currency:
    # same-project savings key on (source_account, source_provider_res, currency);
    # cross-project avoided expansion cost keys on (target_account, target_provider_res, currency).
    best_per_entity_currency: dict[tuple[UUID, str, str], CurrencySavingsEstimate] = {}
    rec_count_by_currency: dict[str, int] = defaultdict(int)

    for rec in full.items:
        counts_by_cat[rec.category] += 1
        counts_by_conf[rec.confidence] += 1
        if rec.compatibility.status == "compatible":
            compatible_cnt += 1
        elif rec.compatibility.status == "requires_verification":
            verif_cnt += 1

        entity_ref = (
            rec.target
            if rec.category == "cross_project_capacity_reuse" and rec.target is not None
            else rec.source
        )
        for est in rec.savings_estimates:
            rec_count_by_currency[est.currency] += 1
            dedup_key = (
                entity_ref.cloud_account_id,
                entity_ref.provider_resource_id,
                est.currency,
            )
            prev = best_per_entity_currency.get(dedup_key)
            if prev is None or est.estimated_net_savings > prev.estimated_net_savings:
                best_per_entity_currency[dedup_key] = est

    agg_curr: dict[str, dict[str, Decimal]] = {}
    for (_, _, curr), est in best_per_entity_currency.items():
        b = agg_curr.setdefault(
            curr,
            {
                "gross": Decimal("0.000000"),
                "trans": Decimal("0.000000"),
                "net": Decimal("0.000000"),
            },
        )
        b["gross"] += est.gross_potential_savings
        b["trans"] += est.estimated_transition_cost
        b["net"] += est.estimated_net_savings

    savings_by_currency = [
        CurrencyPortfolioSavingsSummary(
            currency=curr,
            recommendation_count=rec_count_by_currency[curr],
            total_gross_potential_savings=_quantize_cost(vals["gross"]),
            total_transition_costs=_quantize_cost(vals["trans"]),
            total_estimated_net_savings=_quantize_cost(vals["net"]),
        )
        for curr, vals in sorted(agg_curr.items())
    ]

    return OptimizationSummaryResponse(
        filters=full.filters,
        total_recommendations=len(full.items),
        counts_by_category=counts_by_cat,
        counts_by_confidence=counts_by_conf,
        cross_project_compatible_count=compatible_cnt,
        cross_project_verification_required_count=verif_cnt,
        rejected_cross_project_count=full.rejected_cross_project_count,
        savings_by_currency=savings_by_currency,
    )
