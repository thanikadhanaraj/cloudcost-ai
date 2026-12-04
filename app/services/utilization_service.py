from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any
from uuid import UUID

from sqlalchemy import distinct, func, select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.ingestion.mappings.base import SUPPORTED_PROVIDERS
from app.ingestion.validators import parse_utc_timestamp
from app.models.billing_record import BillingRecord
from app.models.business_project import BusinessProject
from app.models.cloud_account import CloudAccount
from app.models.cloud_resource import CloudResource
from app.models.resource_utilization_metric import ResourceUtilizationMetric
from app.schemas.utilization import (
    AssociatedResourceCost,
    CurrencyFindingCostSummary,
    EvidenceConfidence,
    FindingClassification,
    MetricObservedStats,
    ResourceFindingItem,
    ResourceFindingsResponse,
    ResourceFindingsSummaryResponse,
    ResourceUtilizationResponse,
    ResourceUtilizationSummaryItem,
    SkippedUtilizationSeries,
    UnsupportedMetricItem,
    UtilizationFiltersMetadata,
)
from app.services.analytics_service import (
    AnalyticsFilterNotFoundError,
    AnalyticsValidationError,
)

_QUANTUM = Decimal("0.000001")
_PCT_QUANTUM = Decimal("0.01")
_VALID_CLASSIFICATIONS = frozenset(
    {"idle", "underutilized", "overprovisioned", "scheduling_opportunity"}
)


@dataclass(frozen=True, slots=True)
class MetricRule:
    """Metric-specific, unit-enforced detection thresholds and coverage requirements."""

    metric_name: str
    expected_unit: str
    supported_categories: tuple[FindingClassification, ...]
    idle_avg_threshold: Decimal | None = None
    idle_max_threshold: Decimal | None = None
    underutilized_avg_threshold: Decimal | None = None
    underutilized_p95_threshold: Decimal | None = None
    overprovisioned_pct_threshold: Decimal | None = None
    aggregation_method: str = "average/min/max/p95"


def _build_metric_rules(
    *,
    idle_cpu_avg: Decimal,
    idle_cpu_max: Decimal,
    under_cpu_avg: Decimal,
    under_cpu_p95: Decimal,
    overprov_pct: Decimal,
    idle_net_avg: Decimal,
    idle_net_max: Decimal,
) -> dict[tuple[str, str], MetricRule]:
    return {
        ("cpu_utilization", "percent"): MetricRule(
            metric_name="cpu_utilization",
            expected_unit="percent",
            supported_categories=(
                "idle",
                "underutilized",
                "overprovisioned",
                "scheduling_opportunity",
            ),
            idle_avg_threshold=idle_cpu_avg,
            idle_max_threshold=idle_cpu_max,
            underutilized_avg_threshold=under_cpu_avg,
            underutilized_p95_threshold=under_cpu_p95,
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("memory_utilization", "percent"): MetricRule(
            metric_name="memory_utilization",
            expected_unit="percent",
            supported_categories=("underutilized", "overprovisioned"),
            underutilized_avg_threshold=under_cpu_avg,
            underutilized_p95_threshold=under_cpu_p95,
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("network_in_bytes", "bytes"): MetricRule(
            metric_name="network_in_bytes",
            expected_unit="bytes",
            supported_categories=("idle", "underutilized", "overprovisioned"),
            idle_avg_threshold=idle_net_avg,
            idle_max_threshold=idle_net_max,
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("network_out_bytes", "bytes"): MetricRule(
            metric_name="network_out_bytes",
            expected_unit="bytes",
            supported_categories=("idle", "underutilized", "overprovisioned"),
            idle_avg_threshold=idle_net_avg,
            idle_max_threshold=idle_net_max,
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("network_in_bytes", "bytes_per_second"): MetricRule(
            metric_name="network_in_bytes",
            expected_unit="bytes_per_second",
            supported_categories=("idle", "underutilized", "overprovisioned"),
            idle_avg_threshold=Decimal("100.000000"),
            idle_max_threshold=Decimal("1024.000000"),
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("network_out_bytes", "bytes_per_second"): MetricRule(
            metric_name="network_out_bytes",
            expected_unit="bytes_per_second",
            supported_categories=("idle", "underutilized", "overprovisioned"),
            idle_avg_threshold=Decimal("100.000000"),
            idle_max_threshold=Decimal("1024.000000"),
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("storage_used_bytes", "bytes"): MetricRule(
            metric_name="storage_used_bytes",
            expected_unit="bytes",
            supported_categories=("idle", "underutilized", "overprovisioned"),
            idle_avg_threshold=Decimal("0.000000"),
            idle_max_threshold=Decimal("0.000000"),
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("free_storage_bytes", "bytes"): MetricRule(
            metric_name="free_storage_bytes",
            expected_unit="bytes",
            supported_categories=("underutilized", "overprovisioned"),
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("memory_available_bytes", "bytes"): MetricRule(
            metric_name="memory_available_bytes",
            expected_unit="bytes",
            supported_categories=("underutilized", "overprovisioned"),
            underutilized_avg_threshold=Decimal("35.00"),
            overprovisioned_pct_threshold=overprov_pct,
        ),
        ("disk_read_ops", "count"): MetricRule(
            metric_name="disk_read_ops",
            expected_unit="count",
            supported_categories=("idle",),
            idle_avg_threshold=Decimal("1.000000"),
            idle_max_threshold=Decimal("5.000000"),
        ),
        ("disk_write_ops", "count"): MetricRule(
            metric_name="disk_write_ops",
            expected_unit="count",
            supported_categories=("idle",),
            idle_avg_threshold=Decimal("1.000000"),
            idle_max_threshold=Decimal("5.000000"),
        ),
        ("disk_read_ops", "count_per_second"): MetricRule(
            metric_name="disk_read_ops",
            expected_unit="count_per_second",
            supported_categories=("idle",),
            idle_avg_threshold=Decimal("1.000000"),
            idle_max_threshold=Decimal("5.000000"),
        ),
        ("disk_write_ops", "count_per_second"): MetricRule(
            metric_name="disk_write_ops",
            expected_unit="count_per_second",
            supported_categories=("idle",),
            idle_avg_threshold=Decimal("1.000000"),
            idle_max_threshold=Decimal("5.000000"),
        ),
    }


_SUPPORTED_METRIC_UNITS: dict[str, set[str]] = defaultdict(set)
for _m_name, _u_name in _build_metric_rules(
    idle_cpu_avg=Decimal("2"),
    idle_cpu_max=Decimal("5"),
    under_cpu_avg=Decimal("25"),
    under_cpu_p95=Decimal("40"),
    overprov_pct=Decimal("20"),
    idle_net_avg=Decimal("10240"),
    idle_net_max=Decimal("102400"),
):
    _SUPPORTED_METRIC_UNITS[_m_name].add(_u_name)


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _to_decimal(val: Decimal | float | int | None) -> Decimal | None:
    if val is None:
        return None
    if isinstance(val, Decimal):
        return val.quantize(_QUANTUM, rounding=ROUND_HALF_UP)
    return Decimal(str(val)).quantize(_QUANTUM, rounding=ROUND_HALF_UP)


def _parse_positive_decimal(raw: Any) -> Decimal | None:
    if raw is None or isinstance(raw, bool):
        return None
    try:
        dec = Decimal(str(raw))
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite() or dec <= Decimal("0"):
        return None
    return dec


def _format_num(val: Decimal) -> str:
    txt = format(val.quantize(_QUANTUM, rounding=ROUND_HALF_UP), "f")
    whole, _, frac = txt.partition(".")
    trimmed = frac.rstrip("0")
    if len(trimmed) <= 2:
        return f"{whole}.{frac[:2]}"
    return f"{whole}.{trimmed}"


def _extract_known_capacity(
    *,
    metric_name: str,
    unit: str,
    tags: dict[str, Any] | None,
) -> tuple[Decimal | None, dict[str, Decimal | int | str] | None]:
    """Extract reliable provisioned capacity metadata from CloudResource.tags when available."""
    if not tags:
        return None, None

    if metric_name == "cpu_utilization" and unit == "percent":
        for key in ("provisioned_vcpus", "vcpus", "cpu_cores"):
            vcpus = _parse_positive_decimal(tags.get(key))
            if vcpus is not None and vcpus >= Decimal("2"):
                return Decimal("100"), {key: vcpus}
        return None, None

    if metric_name in {"memory_utilization", "memory_available_bytes"}:
        mem_bytes = _parse_positive_decimal(tags.get("provisioned_memory_bytes"))
        if mem_bytes is not None:
            return (
                Decimal("100") if unit == "percent" else mem_bytes,
                {"provisioned_memory_bytes": mem_bytes},
            )
        mem_gb = _parse_positive_decimal(tags.get("memory_gb"))
        if mem_gb is not None:
            cap_bytes = mem_gb * Decimal(1024**3)
            return (
                Decimal("100") if unit == "percent" else cap_bytes,
                {"memory_gb": mem_gb},
            )
        return None, None

    if metric_name in {"storage_used_bytes", "free_storage_bytes"} and unit == "bytes":
        st_bytes = _parse_positive_decimal(tags.get("provisioned_storage_bytes"))
        if st_bytes is not None:
            return st_bytes, {"provisioned_storage_bytes": st_bytes}
        st_gb = _parse_positive_decimal(tags.get("allocated_storage_gb"))
        if st_gb is not None:
            return st_gb * Decimal(1024**3), {"allocated_storage_gb": st_gb}
        return None, None

    if metric_name in {"network_in_bytes", "network_out_bytes"}:
        if unit == "bytes":
            net_bytes = _parse_positive_decimal(tags.get("network_capacity_bytes"))
            if net_bytes is not None:
                return net_bytes, {"network_capacity_bytes": net_bytes}
        elif unit == "bytes_per_second":
            net_bps = _parse_positive_decimal(tags.get("network_capacity_bytes_per_sec"))
            if net_bps is not None:
                return net_bps, {"network_capacity_bytes_per_sec": net_bps}
            net_mbps = _parse_positive_decimal(tags.get("network_bandwidth_mbps"))
            if net_mbps is not None:
                # Mbps -> bytes/sec (125,000 bytes/sec per Mbps)
                return net_mbps * Decimal("125000"), {"network_bandwidth_mbps": net_mbps}
        return None, None

    return None, None


def _resolve_utilization_filters(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None,
    end_date: datetime | str | None,
    cloud_account_id: UUID | None,
    business_project_id: UUID | None,
    provider: str | None,
    resource_type: str | None,
    classification: str | None,
    observation_window_days: int,
    stale_after_hours: int,
    min_observation_count: int,
    min_coverage_ratio: Decimal,
    reference_now: datetime | None,
) -> tuple[UtilizationFiltersMetadata, str | None]:
    now_utc = _to_utc(reference_now) if reference_now is not None else datetime.now(timezone.utc)

    def _parse_dt(val: datetime | str | None, field: str) -> datetime | None:
        if val is None:
            return None
        if isinstance(val, datetime):
            return _to_utc(val)
        return parse_utc_timestamp(val, field, allow_none=False)

    try:
        parsed_start = _parse_dt(start_date, "start_date")
        parsed_end = _parse_dt(end_date, "end_date")
    except ValueError as exc:
        raise AnalyticsValidationError(str(exc)) from exc

    if parsed_end is None:
        eff_end = now_utc
    else:
        eff_end = parsed_end

    if parsed_start is None:
        eff_start = eff_end - timedelta(days=observation_window_days)
    else:
        eff_start = parsed_start

    if eff_end <= eff_start:
        raise AnalyticsValidationError("end_date must be strictly greater than start_date.")

    normalized_provider: str | None = None
    if provider is not None and provider.strip():
        cleaned = provider.strip().lower()
        if cleaned not in SUPPORTED_PROVIDERS:
            raise AnalyticsValidationError(
                f"Unsupported cloud provider '{provider}'. Supported values: aws, azure, gcp."
            )
        normalized_provider = cleaned

    normalized_resource_type: str | None = None
    if resource_type is not None and resource_type.strip():
        normalized_resource_type = resource_type.strip()

    normalized_classification: FindingClassification | None = None
    if classification is not None and classification.strip():
        cleaned_cls = classification.strip().lower()
        if cleaned_cls not in _VALID_CLASSIFICATIONS:
            raise AnalyticsValidationError(
                f"Unsupported classification '{classification}'. "
                "Supported values: idle, underutilized, overprovisioned, scheduling_opportunity."
            )
        normalized_classification = cleaned_cls  # type: ignore[assignment]

    if cloud_account_id is not None:
        owned = db.scalar(
            select(CloudAccount.id).where(
                CloudAccount.id == cloud_account_id,
                CloudAccount.organization_id == organization_id,
            )
        )
        if owned is None:
            raise AnalyticsFilterNotFoundError("Cloud account not found in this organization.")

    if business_project_id is not None:
        owned_proj = db.scalar(
            select(BusinessProject.id).where(
                BusinessProject.id == business_project_id,
                BusinessProject.organization_id == organization_id,
            )
        )
        if owned_proj is None:
            raise AnalyticsFilterNotFoundError("Business project not found in this organization.")

    meta = UtilizationFiltersMetadata(
        organization_id=organization_id,
        start_date=eff_start,
        end_date=eff_end,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=normalized_provider,
        resource_type=normalized_resource_type,
        classification=normalized_classification,
        stale_after_hours=stale_after_hours,
        min_observation_count=min_observation_count,
        min_coverage_ratio=min_coverage_ratio,
    )
    return meta, normalized_resource_type


def _fetch_associated_costs_for_keys(
    db: Session,
    *,
    organization_id: UUID,
    window_start: datetime,
    window_end: datetime,
    account_resource_keys: set[tuple[UUID, str]],
) -> dict[tuple[UUID, str], list[AssociatedResourceCost]]:
    """Query associated BillingRecord totals grouped strictly by account, resource, and currency."""
    if not account_resource_keys:
        return {}

    account_ids = {acc_id for acc_id, _ in account_resource_keys}
    provider_res_ids = {res_id for _, res_id in account_resource_keys}

    rows = db.execute(
        select(
            BillingRecord.cloud_account_id.label("cloud_account_id"),
            BillingRecord.provider_resource_id.label("provider_resource_id"),
            BillingRecord.currency.label("currency"),
            func.sum(BillingRecord.cost_amount).label("total_cost"),
            func.count(BillingRecord.id).label("billing_record_count"),
            func.min(BillingRecord.billing_period_start).label("period_start"),
            func.max(BillingRecord.billing_period_end).label("period_end"),
        )
        .where(
            BillingRecord.organization_id == organization_id,
            BillingRecord.cloud_account_id.in_(account_ids),
            BillingRecord.provider_resource_id.in_(provider_res_ids),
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

    cost_map: dict[tuple[UUID, str], list[AssociatedResourceCost]] = defaultdict(list)
    for row in rows:
        key = (row.cloud_account_id, row.provider_resource_id)
        if key not in account_resource_keys:
            continue
        cost_map[key].append(
            AssociatedResourceCost(
                currency=row.currency.strip(),
                total_cost=_to_decimal(row.total_cost) or Decimal("0.000000"),
                billing_record_count=int(row.billing_record_count),
                billing_period_start=_to_utc(row.period_start),
                billing_period_end=_to_utc(row.period_end),
            )
        )
    return cost_map


def _query_aggregated_utilization_rows(
    db: Session,
    *,
    filters: UtilizationFiltersMetadata,
) -> list[Any]:
    """Aggregate utilization telemetry per resource, metric, and unit directly in PostgreSQL."""
    day_utc = func.date_trunc(
        "day", func.timezone("UTC", ResourceUtilizationMetric.measured_at)
    )
    resolved_project_expr = func.coalesce(
        CloudResource.business_project_id,
        ResourceUtilizationMetric.business_project_id,
    )

    clauses: list[Any] = [
        ResourceUtilizationMetric.organization_id == filters.organization_id,
        ResourceUtilizationMetric.measured_at >= filters.start_date,
        ResourceUtilizationMetric.measured_at < filters.end_date,
    ]
    if filters.cloud_account_id is not None:
        clauses.append(ResourceUtilizationMetric.cloud_account_id == filters.cloud_account_id)
    if filters.business_project_id is not None:
        clauses.append(resolved_project_expr == filters.business_project_id)
    if filters.provider is not None:
        clauses.append(ResourceUtilizationMetric.provider == filters.provider)
    if filters.resource_type is not None:
        clauses.append(CloudResource.resource_type == filters.resource_type)

    stmt = (
        select(
            ResourceUtilizationMetric.organization_id.label("organization_id"),
            ResourceUtilizationMetric.cloud_account_id.label("cloud_account_id"),
            CloudAccount.name.label("cloud_account_name"),
            CloudAccount.provider.label("provider"),
            ResourceUtilizationMetric.provider_resource_id.label("provider_resource_id"),
            CloudResource.id.label("cloud_resource_id"),
            resolved_project_expr.label("business_project_id"),
            CloudResource.resource_name.label("resource_name"),
            CloudResource.resource_type.label("resource_type"),
            CloudResource.tags.label("resource_tags"),
            ResourceUtilizationMetric.metric_name.label("metric_name"),
            ResourceUtilizationMetric.unit.label("unit"),
            func.count(ResourceUtilizationMetric.id).label("observation_count"),
            func.count(distinct(day_utc)).label("distinct_days"),
            func.avg(ResourceUtilizationMetric.metric_value).label("avg_value"),
            func.min(ResourceUtilizationMetric.metric_value).label("min_value"),
            func.max(ResourceUtilizationMetric.metric_value).label("max_value"),
            func.percentile_cont(0.95)
            .within_group(ResourceUtilizationMetric.metric_value)
            .label("p95_value"),
            func.min(ResourceUtilizationMetric.measured_at).label("first_measured_at"),
            func.max(ResourceUtilizationMetric.measured_at).label("last_measured_at"),
        )
        .join(
            CloudAccount,
            (CloudAccount.id == ResourceUtilizationMetric.cloud_account_id)
            & (CloudAccount.organization_id == ResourceUtilizationMetric.organization_id),
        )
        .outerjoin(
            CloudResource,
            (CloudResource.organization_id == ResourceUtilizationMetric.organization_id)
            & (CloudResource.cloud_account_id == ResourceUtilizationMetric.cloud_account_id)
            & (
                CloudResource.provider_resource_id
                == ResourceUtilizationMetric.provider_resource_id
            ),
        )
        .where(*clauses)
        .group_by(
            ResourceUtilizationMetric.organization_id,
            ResourceUtilizationMetric.cloud_account_id,
            CloudAccount.name,
            CloudAccount.provider,
            ResourceUtilizationMetric.provider_resource_id,
            CloudResource.id,
            resolved_project_expr,
            CloudResource.resource_name,
            CloudResource.resource_type,
            CloudResource.tags,
            ResourceUtilizationMetric.metric_name,
            ResourceUtilizationMetric.unit,
        )
        .order_by(
            ResourceUtilizationMetric.cloud_account_id.asc(),
            ResourceUtilizationMetric.provider_resource_id.asc(),
            ResourceUtilizationMetric.metric_name.asc(),
            ResourceUtilizationMetric.unit.asc(),
        )
    )
    return list(db.execute(stmt).all())


def _detect_schedule_quiet_hours(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    provider_resource_id: str,
    window_start: datetime,
    window_end: datetime,
    min_quiet_hours: int,
    quiet_avg_threshold: Decimal,
    quiet_max_threshold: Decimal,
) -> list[int]:
    """Return recurring quiet UTC hours (observed >= 2 days) using PostgreSQL aggregation."""
    ts_utc = func.timezone("UTC", ResourceUtilizationMetric.measured_at)
    hour_expr = func.extract("hour", ts_utc).label("hour_utc")
    day_expr = func.date_trunc("day", ts_utc)

    rows = db.execute(
        select(
            hour_expr,
            func.count(distinct(day_expr)).label("day_count"),
            func.avg(ResourceUtilizationMetric.metric_value).label("avg_val"),
            func.max(ResourceUtilizationMetric.metric_value).label("max_val"),
        )
        .where(
            ResourceUtilizationMetric.organization_id == organization_id,
            ResourceUtilizationMetric.cloud_account_id == cloud_account_id,
            ResourceUtilizationMetric.provider_resource_id == provider_resource_id,
            ResourceUtilizationMetric.metric_name == "cpu_utilization",
            ResourceUtilizationMetric.unit == "percent",
            ResourceUtilizationMetric.measured_at >= window_start,
            ResourceUtilizationMetric.measured_at < window_end,
        )
        .group_by(hour_expr)
        .order_by(hour_expr.asc())
    ).all()

    quiet_hours: list[int] = []
    for row in rows:
        avg_val = _to_decimal(row.avg_val)
        max_val = _to_decimal(row.max_val)
        assert avg_val is not None and max_val is not None
        if (
            int(row.day_count) >= 2
            and avg_val <= quiet_avg_threshold
            and max_val <= quiet_max_threshold
        ):
            quiet_hours.append(int(row.hour_utc))

    return quiet_hours if len(quiet_hours) >= min_quiet_hours else []


def _expected_window_days(start_date: datetime, end_date: datetime) -> int:
    total_seconds = max(1.0, (end_date - start_date).total_seconds())
    days = int((total_seconds + 86399) // 86400)
    return max(1, days)


def _compute_confidence(
    *,
    observation_count: int,
    min_observation_count: int,
    coverage_ratio: Decimal,
) -> EvidenceConfidence:
    if (
        observation_count >= min_observation_count * 2
        and coverage_ratio >= Decimal("0.70")
    ):
        return "high"
    if observation_count >= min_observation_count and coverage_ratio >= Decimal("0.40"):
        return "medium"
    return "low"


def _unsupported_reason(metric_name: str, unit: str) -> str:
    if metric_name not in _SUPPORTED_METRIC_UNITS:
        return f"Metric '{metric_name}' does not have an evaluation rule configured."
    allowed = ", ".join(sorted(_SUPPORTED_METRIC_UNITS[metric_name]))
    return f"Unit '{unit}' is incompatible with metric '{metric_name}' (expected: {allowed})."


def get_resource_utilization_overview(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    observation_window_days: int | None = None,
    stale_after_hours: int | None = None,
    min_observation_count: int | None = None,
    min_coverage_ratio: Decimal | None = None,
    reference_now: datetime | None = None,
    batch_size: int = 500,
) -> ResourceUtilizationResponse:
    """Return SQL-aggregated resource utilization metrics with currency-explicit cost links."""
    eff_window_days = (
        settings.UTILIZATION_OBSERVATION_WINDOW_DAYS
        if observation_window_days is None
        else observation_window_days
    )
    eff_stale_hours = (
        settings.UTILIZATION_STALE_AFTER_HOURS
        if stale_after_hours is None
        else stale_after_hours
    )
    eff_min_obs = (
        settings.UTILIZATION_MIN_OBSERVATION_COUNT
        if min_observation_count is None
        else min_observation_count
    )
    eff_min_cov = (
        settings.UTILIZATION_MIN_COVERAGE_RATIO
        if min_coverage_ratio is None
        else min_coverage_ratio
    )

    filters, _ = _resolve_utilization_filters(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        classification=None,
        observation_window_days=eff_window_days,
        stale_after_hours=eff_stale_hours,
        min_observation_count=eff_min_obs,
        min_coverage_ratio=eff_min_cov,
        reference_now=reference_now,
    )

    rules = _build_metric_rules(
        idle_cpu_avg=settings.UTILIZATION_IDLE_CPU_AVG_PERCENT,
        idle_cpu_max=settings.UTILIZATION_IDLE_CPU_MAX_PERCENT,
        under_cpu_avg=settings.UTILIZATION_UNDERUTILIZED_CPU_AVG_PERCENT,
        under_cpu_p95=settings.UTILIZATION_UNDERUTILIZED_CPU_P95_PERCENT,
        overprov_pct=settings.UTILIZATION_OVERPROVISIONED_AVG_PERCENT,
        idle_net_avg=settings.UTILIZATION_IDLE_NETWORK_AVG_BYTES,
        idle_net_max=settings.UTILIZATION_IDLE_NETWORK_MAX_BYTES,
    )

    agg_rows = _query_aggregated_utilization_rows(db, filters=filters)
    expected_days = _expected_window_days(filters.start_date, filters.end_date)
    stale_cutoff = filters.end_date - timedelta(hours=eff_stale_hours)

    items: list[ResourceUtilizationSummaryItem] = []
    unsupported_counts: dict[tuple[str, str], int] = defaultdict(int)

    for start_idx in range(0, len(agg_rows), batch_size):
        chunk = agg_rows[start_idx : start_idx + batch_size]
        keys = {(r.cloud_account_id, r.provider_resource_id) for r in chunk}
        cost_map = _fetch_associated_costs_for_keys(
            db,
            organization_id=organization_id,
            window_start=filters.start_date,
            window_end=filters.end_date,
            account_resource_keys=keys,
        )

        for row in chunk:
            is_supported = (row.metric_name, row.unit) in rules
            if not is_supported:
                unsupported_counts[(row.metric_name, row.unit)] += int(
                    row.observation_count
                )

            last_ts = _to_utc(row.last_measured_at)
            first_ts = _to_utc(row.first_measured_at)
            cov = min(
                Decimal("1.00"),
                (Decimal(int(row.distinct_days)) / Decimal(expected_days)).quantize(
                    _PCT_QUANTUM, rounding=ROUND_HALF_UP
                ),
            )
            costs = cost_map.get((row.cloud_account_id, row.provider_resource_id), [])

            items.append(
                ResourceUtilizationSummaryItem(
                    organization_id=row.organization_id,
                    cloud_account_id=row.cloud_account_id,
                    cloud_account_name=row.cloud_account_name,
                    provider=row.provider,
                    business_project_id=row.business_project_id,
                    cloud_resource_id=row.cloud_resource_id,
                    provider_resource_id=row.provider_resource_id,
                    resource_name=row.resource_name,
                    resource_type=row.resource_type,
                    metric_name=row.metric_name,
                    unit=row.unit,
                    is_supported_metric=is_supported,
                    stats=MetricObservedStats(
                        average=_to_decimal(row.avg_value) or Decimal("0.000000"),
                        minimum=_to_decimal(row.min_value) or Decimal("0.000000"),
                        maximum=_to_decimal(row.max_value) or Decimal("0.000000"),
                        p95=_to_decimal(row.p95_value),
                    ),
                    observation_count=int(row.observation_count),
                    distinct_days=int(row.distinct_days),
                    coverage_ratio=cov,
                    first_measured_at=first_ts,
                    last_measured_at=last_ts,
                    is_stale=last_ts < stale_cutoff,
                    cost_availability="available" if costs else "unavailable",
                    associated_costs=costs,
                )
            )

    unsupported_list = [
        UnsupportedMetricItem(
            metric_name=m_name,
            unit=u_name,
            observation_count=obs_count,
            reason=_unsupported_reason(m_name, u_name),
        )
        for (m_name, u_name), obs_count in sorted(unsupported_counts.items())
    ]

    return ResourceUtilizationResponse(
        filters=filters,
        items=items,
        unsupported_metrics=unsupported_list,
    )


def detect_resource_findings(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    classification: str | None = None,
    observation_window_days: int | None = None,
    stale_after_hours: int | None = None,
    min_observation_count: int | None = None,
    min_coverage_ratio: Decimal | None = None,
    idle_cpu_avg_percent: Decimal | None = None,
    idle_cpu_max_percent: Decimal | None = None,
    underutilized_cpu_avg_percent: Decimal | None = None,
    underutilized_cpu_p95_percent: Decimal | None = None,
    overprovisioned_avg_percent: Decimal | None = None,
    reference_now: datetime | None = None,
    batch_size: int = 500,
) -> ResourceFindingsResponse:
    """Identify idle, underutilized, overprovisioned, and schedulable resources from PostgreSQL telemetry."""
    eff_window_days = (
        settings.UTILIZATION_OBSERVATION_WINDOW_DAYS
        if observation_window_days is None
        else observation_window_days
    )
    eff_stale_hours = (
        settings.UTILIZATION_STALE_AFTER_HOURS
        if stale_after_hours is None
        else stale_after_hours
    )
    eff_min_obs = (
        settings.UTILIZATION_MIN_OBSERVATION_COUNT
        if min_observation_count is None
        else min_observation_count
    )
    eff_min_cov = (
        settings.UTILIZATION_MIN_COVERAGE_RATIO
        if min_coverage_ratio is None
        else min_coverage_ratio
    )

    filters, _ = _resolve_utilization_filters(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        classification=classification,
        observation_window_days=eff_window_days,
        stale_after_hours=eff_stale_hours,
        min_observation_count=eff_min_obs,
        min_coverage_ratio=eff_min_cov,
        reference_now=reference_now,
    )

    eff_idle_cpu_avg = (
        settings.UTILIZATION_IDLE_CPU_AVG_PERCENT
        if idle_cpu_avg_percent is None
        else idle_cpu_avg_percent
    )
    eff_idle_cpu_max = (
        settings.UTILIZATION_IDLE_CPU_MAX_PERCENT
        if idle_cpu_max_percent is None
        else idle_cpu_max_percent
    )
    eff_under_cpu_avg = (
        settings.UTILIZATION_UNDERUTILIZED_CPU_AVG_PERCENT
        if underutilized_cpu_avg_percent is None
        else underutilized_cpu_avg_percent
    )
    eff_under_cpu_p95 = (
        settings.UTILIZATION_UNDERUTILIZED_CPU_P95_PERCENT
        if underutilized_cpu_p95_percent is None
        else underutilized_cpu_p95_percent
    )
    eff_overprov_pct = (
        settings.UTILIZATION_OVERPROVISIONED_AVG_PERCENT
        if overprovisioned_avg_percent is None
        else overprovisioned_avg_percent
    )

    rules = _build_metric_rules(
        idle_cpu_avg=eff_idle_cpu_avg,
        idle_cpu_max=eff_idle_cpu_max,
        under_cpu_avg=eff_under_cpu_avg,
        under_cpu_p95=eff_under_cpu_p95,
        overprov_pct=eff_overprov_pct,
        idle_net_avg=settings.UTILIZATION_IDLE_NETWORK_AVG_BYTES,
        idle_net_max=settings.UTILIZATION_IDLE_NETWORK_MAX_BYTES,
    )

    agg_rows = _query_aggregated_utilization_rows(db, filters=filters)
    expected_days = _expected_window_days(filters.start_date, filters.end_date)
    stale_cutoff = filters.end_date - timedelta(hours=eff_stale_hours)

    findings: list[ResourceFindingItem] = []
    skipped_series: list[SkippedUtilizationSeries] = []
    unsupported_counts: dict[tuple[str, str], int] = defaultdict(int)
    evaluated_series_count = 0
    insufficient_data_count = 0
    stale_series_count = 0

    for start_idx in range(0, len(agg_rows), batch_size):
        chunk = agg_rows[start_idx : start_idx + batch_size]
        keys = {(r.cloud_account_id, r.provider_resource_id) for r in chunk}
        cost_map = _fetch_associated_costs_for_keys(
            db,
            organization_id=organization_id,
            window_start=filters.start_date,
            window_end=filters.end_date,
            account_resource_keys=keys,
        )

        for row in chunk:
            obs_count = int(row.observation_count)
            distinct_days = int(row.distinct_days)
            cov = min(
                Decimal("1.00"),
                (Decimal(distinct_days) / Decimal(expected_days)).quantize(
                    _PCT_QUANTUM, rounding=ROUND_HALF_UP
                ),
            )
            last_ts = _to_utc(row.last_measured_at)
            rule = rules.get((row.metric_name, row.unit))

            if rule is None:
                unsupported_counts[(row.metric_name, row.unit)] += obs_count
                skipped_series.append(
                    SkippedUtilizationSeries(
                        provider_resource_id=row.provider_resource_id,
                        cloud_account_id=row.cloud_account_id,
                        metric_name=row.metric_name,
                        unit=row.unit,
                        reason_code="unsupported_metric",
                        observation_count=obs_count,
                        coverage_ratio=cov,
                        last_measured_at=last_ts,
                        detail=_unsupported_reason(row.metric_name, row.unit),
                    )
                )
                continue

            if last_ts < stale_cutoff:
                stale_series_count += 1
                skipped_series.append(
                    SkippedUtilizationSeries(
                        provider_resource_id=row.provider_resource_id,
                        cloud_account_id=row.cloud_account_id,
                        metric_name=row.metric_name,
                        unit=row.unit,
                        reason_code="stale_metrics",
                        observation_count=obs_count,
                        coverage_ratio=cov,
                        last_measured_at=last_ts,
                        detail=(
                            f"Latest observation ({last_ts.isoformat()}) is older than the "
                            f"configured {eff_stale_hours}-hour freshness threshold."
                        ),
                    )
                )
                continue

            if obs_count < eff_min_obs:
                insufficient_data_count += 1
                skipped_series.append(
                    SkippedUtilizationSeries(
                        provider_resource_id=row.provider_resource_id,
                        cloud_account_id=row.cloud_account_id,
                        metric_name=row.metric_name,
                        unit=row.unit,
                        reason_code="insufficient_observations",
                        observation_count=obs_count,
                        coverage_ratio=cov,
                        last_measured_at=last_ts,
                        detail=(
                            f"Found {obs_count} observation(s); at least {eff_min_obs} "
                            "sustained observations are required."
                        ),
                    )
                )
                continue

            if cov < eff_min_cov:
                insufficient_data_count += 1
                skipped_series.append(
                    SkippedUtilizationSeries(
                        provider_resource_id=row.provider_resource_id,
                        cloud_account_id=row.cloud_account_id,
                        metric_name=row.metric_name,
                        unit=row.unit,
                        reason_code="insufficient_coverage",
                        observation_count=obs_count,
                        coverage_ratio=cov,
                        last_measured_at=last_ts,
                        detail=(
                            f"Observation coverage is {cov} ({distinct_days}/{expected_days} days); "
                            f"at least {eff_min_cov} coverage is required."
                        ),
                    )
                )
                continue

            evaluated_series_count += 1
            avg_val = _to_decimal(row.avg_value) or Decimal("0.000000")
            min_val = _to_decimal(row.min_value) or Decimal("0.000000")
            max_val = _to_decimal(row.max_value) or Decimal("0.000000")
            p95_val = _to_decimal(row.p95_value)
            stats = MetricObservedStats(
                average=avg_val,
                minimum=min_val,
                maximum=max_val,
                p95=p95_val,
            )
            costs = cost_map.get((row.cloud_account_id, row.provider_resource_id), [])
            cost_avail = "available" if costs else "unavailable"
            confidence = _compute_confidence(
                observation_count=obs_count,
                min_observation_count=eff_min_obs,
                coverage_ratio=cov,
            )

            capacity_val, capacity_meta = _extract_known_capacity(
                metric_name=row.metric_name,
                unit=row.unit,
                tags=row.resource_tags,
            )

            finding_cls: FindingClassification | None = None
            threshold_meta: dict[str, Decimal | int | str | None] = {}
            explanation = ""
            res_label = row.resource_name or row.provider_resource_id

            # 1. Idle check (sustained negligible activity across avg and max)
            if (
                "idle" in rule.supported_categories
                and rule.idle_avg_threshold is not None
                and rule.idle_max_threshold is not None
                and avg_val <= rule.idle_avg_threshold
                and max_val <= rule.idle_max_threshold
            ):
                finding_cls = "idle"
                threshold_meta = {
                    "idle_avg_threshold": rule.idle_avg_threshold,
                    "idle_max_threshold": rule.idle_max_threshold,
                    "unit": rule.expected_unit,
                }
                explanation = (
                    f"Resource '{res_label}' ({row.provider_resource_id}) recorded consistently "
                    f"negligible {row.metric_name} averaging {_format_num(avg_val)} {row.unit} "
                    f"(max {_format_num(max_val)} {row.unit}) across {obs_count} observations "
                    f"({distinct_days}/{expected_days} days), below the idle thresholds of "
                    f"avg <= {_format_num(rule.idle_avg_threshold)} and "
                    f"max <= {_format_num(rule.idle_max_threshold)} {row.unit}."
                )

            # 2. Overprovisioned or Underutilized check
            elif row.unit == "percent":
                if (
                    "underutilized" in rule.supported_categories
                    and rule.underutilized_avg_threshold is not None
                    and avg_val <= rule.underutilized_avg_threshold
                    and (
                        rule.underutilized_p95_threshold is None
                        or (p95_val is not None and p95_val <= rule.underutilized_p95_threshold)
                    )
                ):
                    if (
                        "overprovisioned" in rule.supported_categories
                        and capacity_val is not None
                        and capacity_meta is not None
                        and rule.overprovisioned_pct_threshold is not None
                        and avg_val <= rule.overprovisioned_pct_threshold
                        and (p95_val is None or p95_val <= settings.UTILIZATION_OVERPROVISIONED_P95_PERCENT)
                    ):
                        finding_cls = "overprovisioned"
                        threshold_meta = {
                            "overprovisioned_avg_percent": rule.overprovisioned_pct_threshold,
                            "overprovisioned_p95_percent": settings.UTILIZATION_OVERPROVISIONED_P95_PERCENT,
                            "unit": row.unit,
                        }
                        explanation = (
                            f"Resource '{res_label}' ({row.provider_resource_id}) has known "
                            f"provisioned capacity ({capacity_meta}) while {row.metric_name} averaged "
                            f"{_format_num(avg_val)}% (p95 {_format_num(p95_val or max_val)}%) across "
                            f"{obs_count} observations, well below the "
                            f"{_format_num(rule.overprovisioned_pct_threshold)}% capacity threshold."
                        )
                    else:
                        finding_cls = "underutilized"
                        threshold_meta = {
                            "underutilized_avg_percent": rule.underutilized_avg_threshold,
                            "underutilized_p95_percent": rule.underutilized_p95_threshold,
                            "unit": row.unit,
                        }
                        capacity_note = (
                            ""
                            if capacity_meta is not None
                            else " Provisioned capacity metadata is unavailable, so underutilization is reported without assuming overprovisioning."
                        )
                        explanation = (
                            f"Resource '{res_label}' ({row.provider_resource_id}) sustained low "
                            f"{row.metric_name} averaging {_format_num(avg_val)}% "
                            f"(p95 {_format_num(p95_val or max_val)}%) across {obs_count} observations, "
                            f"below the {_format_num(rule.underutilized_avg_threshold)}% threshold."
                            f"{capacity_note}"
                        )
            else:
                # Non-percent quantity metrics (bytes / bytes_per_second) can only claim
                # capacity-relative overprovisioning or underutilization when capacity is known.
                if (
                    capacity_val is not None
                    and capacity_meta is not None
                    and rule.overprovisioned_pct_threshold is not None
                ):
                    if row.metric_name in {"free_storage_bytes", "memory_available_bytes"}:
                        used_avg = max(Decimal("0"), capacity_val - avg_val)
                    else:
                        used_avg = avg_val
                    used_pct = ((used_avg / capacity_val) * Decimal("100")).quantize(
                        _PCT_QUANTUM, rounding=ROUND_HALF_UP
                    )
                    if used_pct <= rule.overprovisioned_pct_threshold:
                        finding_cls = "overprovisioned"
                        threshold_meta = {
                            "overprovisioned_capacity_pct_threshold": rule.overprovisioned_pct_threshold,
                            "observed_capacity_utilization_pct": used_pct,
                            "unit": row.unit,
                        }
                        explanation = (
                            f"Resource '{res_label}' ({row.provider_resource_id}) is utilizing "
                            f"approximately {used_pct}% of its known provisioned capacity "
                            f"({capacity_meta}) based on {row.metric_name} across {obs_count} observations."
                        )
                    elif (
                        rule.underutilized_avg_threshold is not None
                        and used_pct <= rule.underutilized_avg_threshold
                    ):
                        finding_cls = "underutilized"
                        threshold_meta = {
                            "underutilized_capacity_pct_threshold": rule.underutilized_avg_threshold,
                            "observed_capacity_utilization_pct": used_pct,
                            "unit": row.unit,
                        }
                        explanation = (
                            f"Resource '{res_label}' ({row.provider_resource_id}) is utilizing "
                            f"{used_pct}% of its known provisioned capacity ({capacity_meta}) based on "
                            f"{row.metric_name} across {obs_count} observations."
                        )

            # 3. Scheduling opportunity (only for active CPU resources not already idle/under/over)
            if (
                finding_cls is None
                and row.metric_name == "cpu_utilization"
                and row.unit == "percent"
                and distinct_days >= 3
                and (p95_val or max_val) >= settings.UTILIZATION_SCHEDULE_ACTIVE_P95_PERCENT
            ):
                quiet_hours = _detect_schedule_quiet_hours(
                    db,
                    organization_id=organization_id,
                    cloud_account_id=row.cloud_account_id,
                    provider_resource_id=row.provider_resource_id,
                    window_start=filters.start_date,
                    window_end=filters.end_date,
                    min_quiet_hours=settings.UTILIZATION_SCHEDULE_MIN_QUIET_HOURS,
                    quiet_avg_threshold=settings.UTILIZATION_SCHEDULE_QUIET_AVG_PERCENT,
                    quiet_max_threshold=settings.UTILIZATION_SCHEDULE_QUIET_MAX_PERCENT,
                )
                if quiet_hours:
                    finding_cls = "scheduling_opportunity"
                    hours_preview = ", ".join(f"{h:02d}:00" for h in quiet_hours)
                    threshold_meta = {
                        "min_quiet_hours": settings.UTILIZATION_SCHEDULE_MIN_QUIET_HOURS,
                        "quiet_avg_percent": settings.UTILIZATION_SCHEDULE_QUIET_AVG_PERCENT,
                        "quiet_max_percent": settings.UTILIZATION_SCHEDULE_QUIET_MAX_PERCENT,
                        "quiet_utc_hours": ", ".join(f"{h:02d}" for h in quiet_hours),
                    }
                    explanation = (
                        f"Resource '{res_label}' ({row.provider_resource_id}) shows recurring low "
                        f"CPU utilization across {len(quiet_hours)} UTC hours ({hours_preview}) "
                        f"on multiple days while reaching p95 {_format_num(p95_val or max_val)}% "
                        f"during active periods, indicating a potential scheduling candidate."
                    )

            if finding_cls is None:
                continue

            if (
                filters.classification is not None
                and finding_cls != filters.classification
            ):
                continue

            findings.append(
                ResourceFindingItem(
                    organization_id=row.organization_id,
                    cloud_account_id=row.cloud_account_id,
                    cloud_account_name=row.cloud_account_name,
                    business_project_id=row.business_project_id,
                    cloud_resource_id=row.cloud_resource_id,
                    provider_resource_id=row.provider_resource_id,
                    provider=row.provider,
                    resource_type=row.resource_type,
                    resource_name=row.resource_name,
                    classification=finding_cls,
                    metric_name=row.metric_name,
                    unit=row.unit,
                    observed_stats=stats,
                    configured_threshold=threshold_meta,
                    observation_window_start=filters.start_date,
                    observation_window_end=filters.end_date,
                    observation_count=obs_count,
                    coverage_ratio=cov,
                    last_measured_at=last_ts,
                    confidence=confidence,
                    explanation=explanation,
                    cost_availability=cost_avail,  # type: ignore[arg-type]
                    associated_costs=costs,
                    known_capacity_used=capacity_meta,
                )
            )

    unsupported_list = [
        UnsupportedMetricItem(
            metric_name=m_name,
            unit=u_name,
            observation_count=obs_count,
            reason=_unsupported_reason(m_name, u_name),
        )
        for (m_name, u_name), obs_count in sorted(unsupported_counts.items())
    ]

    if not agg_rows:
        status_value = "no_data"
    elif evaluated_series_count == 0 and (insufficient_data_count > 0 or stale_series_count > 0):
        status_value = "insufficient_data"
    else:
        status_value = "ok"

    return ResourceFindingsResponse(
        filters=filters,
        status=status_value,  # type: ignore[arg-type]
        evaluated_series_count=evaluated_series_count,
        insufficient_data_count=insufficient_data_count,
        stale_series_count=stale_series_count,
        skipped_series=skipped_series,
        unsupported_metrics=unsupported_list,
        items=findings,
    )


def get_resource_findings_summary(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    resource_type: str | None = None,
    classification: str | None = None,
    observation_window_days: int | None = None,
    stale_after_hours: int | None = None,
    min_observation_count: int | None = None,
    min_coverage_ratio: Decimal | None = None,
    reference_now: datetime | None = None,
) -> ResourceFindingsSummaryResponse:
    """Summarize resource findings by classification, confidence, resource type, and currency."""
    result = detect_resource_findings(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        classification=classification,
        observation_window_days=observation_window_days,
        stale_after_hours=stale_after_hours,
        min_observation_count=min_observation_count,
        min_coverage_ratio=min_coverage_ratio,
        reference_now=reference_now,
    )

    counts_by_cls: dict[FindingClassification, int] = {
        "idle": 0,
        "underutilized": 0,
        "overprovisioned": 0,
        "scheduling_opportunity": 0,
    }
    counts_by_conf: dict[EvidenceConfidence, int] = {
        "high": 0,
        "medium": 0,
        "low": 0,
    }
    counts_by_type: dict[str, int] = defaultdict(int)
    seen_resource_currency: dict[tuple[UUID, str, str], Decimal] = {}

    for item in result.items:
        counts_by_cls[item.classification] += 1
        counts_by_conf[item.confidence] += 1
        counts_by_type[item.resource_type or "unregistered"] += 1
        for cost in item.associated_costs:
            seen_resource_currency[
                (item.cloud_account_id, item.provider_resource_id, cost.currency)
            ] = cost.total_cost

    currency_totals: dict[str, dict[str, Any]] = {}
    for (_, _, curr), amount in seen_resource_currency.items():
        bucket = currency_totals.setdefault(
            curr, {"count": 0, "total": Decimal("0.000000")}
        )
        bucket["count"] += 1
        bucket["total"] += amount

    costs_by_currency = [
        CurrencyFindingCostSummary(
            currency=curr,
            resource_count=vals["count"],
            total_cost=_to_decimal(vals["total"]) or Decimal("0.000000"),
        )
        for curr, vals in sorted(currency_totals.items())
    ]

    return ResourceFindingsSummaryResponse(
        filters=result.filters,
        status=result.status,
        total_findings=len(result.items),
        counts_by_classification=counts_by_cls,
        counts_by_confidence=counts_by_conf,
        counts_by_resource_type=dict(sorted(counts_by_type.items())),
        evaluated_series_count=result.evaluated_series_count,
        insufficient_data_count=result.insufficient_data_count,
        stale_series_count=result.stale_series_count,
        unsupported_metric_count=len(result.unsupported_metrics),
        associated_costs_by_currency=costs_by_currency,
    )
