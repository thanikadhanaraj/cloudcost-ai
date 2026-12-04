from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.core.config import settings
from app.models.billing_record import BillingRecord
from app.models.business_project import BusinessProject
from app.models.cloud_account import CloudAccount
from app.schemas.anomaly import (
    AnomaliesResponse,
    AnomalyFiltersMetadata,
    AnomalyScope,
    AnomalySeverity,
    AnomalySummaryResponse,
    CostAnomalyItem,
    CurrencyAnomalySummary,
    InsufficientHistorySeries,
)
from app.services.analytics_service import (
    AnalyticsValidationError,
    NormalizedAnalyticsFilters,
    resolve_analytics_filters,
)

_COST_QUANTUM = Decimal("0.000001")
_SCORE_QUANTUM = Decimal("0.01")
_MAD_CONSISTENCY_FACTOR = Decimal("1.4826")
_SEVERITY_RANK: dict[AnomalySeverity, int] = {
    "critical": 4,
    "high": 3,
    "medium": 2,
    "low": 1,
}
_VALID_SEVERITIES = frozenset(_SEVERITY_RANK.keys())


@dataclass(frozen=True, slots=True)
class _SeriesIdentity:
    scope: AnomalyScope
    currency: str
    entity_label: str
    organization_id: UUID
    cloud_account_id: UUID | None = None
    cloud_account_name: str | None = None
    business_project_id: UUID | None = None
    project_name: str | None = None
    provider: str | None = None
    provider_service: str | None = None


def _to_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _quantize_cost(value: Decimal | int | None) -> Decimal:
    if value is None:
        return Decimal("0.000000")
    dec = value if isinstance(value, Decimal) else Decimal(value)
    return dec.quantize(_COST_QUANTUM, rounding=ROUND_HALF_UP)


def _format_amount_for_explanation(value: Decimal) -> str:
    quantized = _quantize_cost(value)
    text_val = format(quantized, "f")
    whole, _, frac = text_val.partition(".")
    trimmed_frac = frac.rstrip("0")
    if len(trimmed_frac) <= 2:
        return f"{whole}.{frac[:2]}"
    return f"{whole}.{trimmed_frac}"


def _decimal_median(values: list[Decimal]) -> Decimal:
    """Compute exact deterministic Decimal median for a non-empty list."""
    ordered = sorted(values)
    count = len(ordered)
    mid = count // 2
    if count % 2 == 1:
        return _quantize_cost(ordered[mid])
    return _quantize_cost((ordered[mid - 1] + ordered[mid]) / Decimal("2"))


def _validate_severity(severity: str | None) -> AnomalySeverity | None:
    if severity is None:
        return None
    cleaned = severity.strip().lower()
    if not cleaned:
        return None
    if cleaned not in _VALID_SEVERITIES:
        raise AnalyticsValidationError(
            f"Unsupported severity '{severity}'. Supported values: low, medium, high, critical."
        )
    return cleaned  # type: ignore[return-value]


def _classify_severity(
    *,
    diff: Decimal,
    deviation_score: Decimal | None,
    percentage_change: Decimal | None,
    baseline_median: Decimal,
    min_absolute_difference: Decimal,
) -> AnomalySeverity:
    """Assign deterministic severity using both statistical deviation and absolute cost impact."""
    if deviation_score is not None:
        if deviation_score >= Decimal("10") and diff >= min_absolute_difference * Decimal("10"):
            return "critical"
        if deviation_score >= Decimal("6") and diff >= min_absolute_difference * Decimal("4"):
            return "high"
        if deviation_score >= Decimal("4.5") and diff >= min_absolute_difference * Decimal("2"):
            return "medium"
        return "low"

    # Zero-MAD path
    if baseline_median <= Decimal("0"):
        if diff >= min_absolute_difference * Decimal("10"):
            return "critical"
        if diff >= min_absolute_difference * Decimal("4"):
            return "high"
        if diff >= min_absolute_difference * Decimal("2"):
            return "medium"
        return "low"

    assert percentage_change is not None
    if percentage_change >= Decimal("300") and diff >= min_absolute_difference * Decimal("10"):
        return "critical"
    if percentage_change >= Decimal("150") and diff >= min_absolute_difference * Decimal("4"):
        return "high"
    if percentage_change >= Decimal("75") and diff >= min_absolute_difference * Decimal("2"):
        return "medium"
    return "low"


def _build_explanation(
    *,
    entity_label: str,
    currency: str,
    observed_cost: Decimal,
    baseline_median: Decimal,
    diff: Decimal,
    percentage_change: Decimal | None,
    deviation_score: Decimal | None,
    detection_method: str,
    observation_day: datetime,
) -> str:
    day_str = observation_day.strftime("%Y-%m-%d")
    obs_str = _format_amount_for_explanation(observed_cost)
    base_str = _format_amount_for_explanation(baseline_median)
    diff_str = _format_amount_for_explanation(diff)

    if percentage_change is None:
        return (
            f"{entity_label} recorded {currency} {obs_str} in daily spending on {day_str} "
            f"compared with its historical median of {currency} {base_str} "
            f"(an absolute increase of {currency} {diff_str}; percentage change omitted due to "
            f"non-positive baseline)."
        )

    pct_str = format(percentage_change, "f").rstrip("0").rstrip(".") or "0"
    if detection_method == "zero_mad_threshold":
        return (
            f"{entity_label} recorded {currency} {obs_str} in daily spending on {day_str} "
            f"compared with its constant historical median of {currency} {base_str}. "
            f"This is a {pct_str}% increase ({currency} {diff_str} above baseline, MAD is 0) "
            f"and exceeds the configured zero-MAD anomaly threshold."
        )

    assert deviation_score is not None
    return (
        f"{entity_label} recorded {currency} {obs_str} in daily spending on {day_str} "
        f"compared with its historical median of {currency} {base_str}. "
        f"This is a {pct_str}% increase ({currency} {diff_str} above baseline, "
        f"modified Z-score {deviation_score}) and exceeds the configured MAD threshold."
    )


def _fetch_daily_series_by_scope(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
    fetch_start: datetime | None,
    fetch_end: datetime,
) -> dict[_SeriesIdentity, list[tuple[datetime, Decimal]]]:
    """Query PostgreSQL for daily UTC cost aggregates across all applicable scopes."""
    effective_ts = func.coalesce(
        BillingRecord.usage_start_at,
        BillingRecord.billing_period_start,
    )
    day_bucket = func.date_trunc("day", func.timezone("UTC", effective_ts)).label(
        "day_bucket"
    )
    cost_sum = func.sum(BillingRecord.cost_amount).label("daily_cost")

    base_clauses: list[Any] = [
        BillingRecord.organization_id == filters.organization_id,
        effective_ts < fetch_end,
    ]
    if fetch_start is not None:
        base_clauses.append(effective_ts >= fetch_start)
    if filters.cloud_account_id is not None:
        base_clauses.append(BillingRecord.cloud_account_id == filters.cloud_account_id)
    if filters.business_project_id is not None:
        base_clauses.append(
            BillingRecord.business_project_id == filters.business_project_id
        )
    if filters.provider is not None:
        base_clauses.append(BillingRecord.provider == filters.provider)
    if filters.currency is not None:
        base_clauses.append(BillingRecord.currency == filters.currency)

    series_map: dict[_SeriesIdentity, list[tuple[datetime, Decimal]]] = defaultdict(list)

    # 1. Organization-level daily totals (only when not narrowed to sub-entities/provider)
    if (
        filters.cloud_account_id is None
        and filters.business_project_id is None
        and filters.provider is None
    ):
        org_rows = db.execute(
            select(
                day_bucket,
                BillingRecord.currency.label("currency"),
                cost_sum,
            )
            .where(*base_clauses)
            .group_by(day_bucket, BillingRecord.currency)
            .order_by(day_bucket.asc(), BillingRecord.currency.asc())
        ).all()
        for row in org_rows:
            ident = _SeriesIdentity(
                scope="organization",
                currency=row.currency.strip(),
                entity_label="Organization",
                organization_id=filters.organization_id,
            )
            series_map[ident].append(
                (_to_utc(row.day_bucket), _quantize_cost(row.daily_cost))
            )

    # 2. Account-level daily totals (skipped only if narrowed to a business project)
    if filters.business_project_id is None:
        acc_rows = db.execute(
            select(
                CloudAccount.id.label("cloud_account_id"),
                CloudAccount.name.label("cloud_account_name"),
                CloudAccount.provider.label("provider"),
                day_bucket,
                BillingRecord.currency.label("currency"),
                cost_sum,
            )
            .join(
                CloudAccount,
                (CloudAccount.id == BillingRecord.cloud_account_id)
                & (CloudAccount.organization_id == BillingRecord.organization_id),
            )
            .where(*base_clauses)
            .group_by(
                CloudAccount.id,
                CloudAccount.name,
                CloudAccount.provider,
                day_bucket,
                BillingRecord.currency,
            )
            .order_by(day_bucket.asc(), CloudAccount.id.asc(), BillingRecord.currency.asc())
        ).all()
        for row in acc_rows:
            ident = _SeriesIdentity(
                scope="account",
                currency=row.currency.strip(),
                entity_label=f"Account '{row.cloud_account_name}'",
                organization_id=filters.organization_id,
                cloud_account_id=row.cloud_account_id,
                cloud_account_name=row.cloud_account_name,
                provider=row.provider,
            )
            series_map[ident].append(
                (_to_utc(row.day_bucket), _quantize_cost(row.daily_cost))
            )

    # 3. Project-level daily totals (including Unassigned)
    proj_rows = db.execute(
        select(
            BillingRecord.business_project_id.label("business_project_id"),
            BusinessProject.name.label("project_name"),
            day_bucket,
            BillingRecord.currency.label("currency"),
            cost_sum,
        )
        .outerjoin(
            BusinessProject,
            (BusinessProject.id == BillingRecord.business_project_id)
            & (BusinessProject.organization_id == BillingRecord.organization_id),
        )
        .where(*base_clauses)
        .group_by(
            BillingRecord.business_project_id,
            BusinessProject.name,
            day_bucket,
            BillingRecord.currency,
        )
        .order_by(
            day_bucket.asc(),
            BillingRecord.business_project_id.asc().nulls_last(),
            BillingRecord.currency.asc(),
        )
    ).all()
    for row in proj_rows:
        proj_name = row.project_name if row.project_name is not None else "Unassigned"
        ident = _SeriesIdentity(
            scope="project",
            currency=row.currency.strip(),
            entity_label=(
                f"Project '{proj_name}'"
                if row.business_project_id is not None
                else "Unassigned project costs"
            ),
            organization_id=filters.organization_id,
            business_project_id=row.business_project_id,
            project_name=proj_name,
        )
        series_map[ident].append(
            (_to_utc(row.day_bucket), _quantize_cost(row.daily_cost))
        )

    # 4. Cloud service-level daily totals
    svc_rows = db.execute(
        select(
            BillingRecord.provider_service.label("provider_service"),
            day_bucket,
            BillingRecord.currency.label("currency"),
            cost_sum,
        )
        .where(*base_clauses)
        .group_by(
            BillingRecord.provider_service,
            day_bucket,
            BillingRecord.currency,
        )
        .order_by(
            day_bucket.asc(),
            BillingRecord.provider_service.asc(),
            BillingRecord.currency.asc(),
        )
    ).all()
    for row in svc_rows:
        ident = _SeriesIdentity(
            scope="service",
            currency=row.currency.strip(),
            entity_label=f"Service '{row.provider_service}'",
            organization_id=filters.organization_id,
            provider_service=row.provider_service,
        )
        series_map[ident].append(
            (_to_utc(row.day_bucket), _quantize_cost(row.daily_cost))
        )

    return series_map


def detect_cost_anomalies(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    currency: str | None = None,
    severity: str | None = None,
    min_history_days: int | None = None,
    lookback_days: int | None = None,
    mad_threshold: Decimal | None = None,
    zero_mad_pct_threshold: Decimal | None = None,
    min_absolute_difference: Decimal | None = None,
    reference_now: datetime | None = None,
) -> AnomaliesResponse:
    """Detect deterministic, explainable cost anomalies using historical daily Median/MAD."""
    filters = resolve_analytics_filters(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        currency=currency,
    )
    severity_filter = _validate_severity(severity)

    eff_min_history = (
        settings.ANOMALY_MIN_HISTORY_DAYS
        if min_history_days is None
        else min_history_days
    )
    eff_lookback = (
        settings.ANOMALY_LOOKBACK_DAYS if lookback_days is None else lookback_days
    )
    eff_mad_threshold = (
        settings.ANOMALY_MAD_THRESHOLD if mad_threshold is None else mad_threshold
    )
    eff_zero_mad_pct = (
        settings.ANOMALY_ZERO_MAD_PCT_THRESHOLD
        if zero_mad_pct_threshold is None
        else zero_mad_pct_threshold
    )
    eff_min_abs_diff = _quantize_cost(
        settings.ANOMALY_MIN_ABSOLUTE_DIFFERENCE
        if min_absolute_difference is None
        else min_absolute_difference
    )

    if eff_min_history < 1:
        raise AnalyticsValidationError("min_history_days must be at least 1.")
    if eff_lookback < eff_min_history:
        raise AnalyticsValidationError(
            "lookback_days must be greater than or equal to min_history_days."
        )
    if eff_mad_threshold <= Decimal("0"):
        raise AnalyticsValidationError("mad_threshold must be greater than 0.")
    if eff_zero_mad_pct <= Decimal("0"):
        raise AnalyticsValidationError("zero_mad_pct_threshold must be greater than 0.")
    if eff_min_abs_diff < Decimal("0"):
        raise AnalyticsValidationError("min_absolute_difference must be non-negative.")

    now_utc = _to_utc(reference_now) if reference_now is not None else datetime.now(timezone.utc)
    current_utc_day_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)

    # Exclude the current incomplete UTC day from baselines and complete-day evaluation.
    fetch_end = (
        min(filters.end_date, current_utc_day_start)
        if filters.end_date is not None
        else current_utc_day_start
    )
    fetch_start = (
        filters.start_date - timedelta(days=eff_lookback)
        if filters.start_date is not None
        else None
    )

    series_map = _fetch_daily_series_by_scope(
        db,
        filters=filters,
        fetch_start=fetch_start,
        fetch_end=fetch_end,
    )

    anomalies: list[CostAnomalyItem] = []
    insufficient_series: list[InsufficientHistorySeries] = []
    evaluated_series_count = 0

    for ident, points in series_map.items():
        points_sorted = sorted(points, key=lambda pair: pair[0])
        target_indices = [
            idx
            for idx, (day_dt, _) in enumerate(points_sorted)
            if (filters.start_date is None or day_dt >= filters.start_date)
            and (filters.end_date is None or day_dt < filters.end_date)
            and day_dt < current_utc_day_start
        ]

        if not target_indices:
            continue

        series_had_sufficient_day = False
        max_prior_history = 0

        for idx in target_indices:
            obs_day, observed_cost = points_sorted[idx]
            lookback_start = obs_day - timedelta(days=eff_lookback)
            baseline_pairs = [
                (d, c)
                for d, c in points_sorted[:idx]
                if lookback_start <= d < obs_day and d < current_utc_day_start
            ]
            max_prior_history = max(max_prior_history, len(baseline_pairs))
            if len(baseline_pairs) < eff_min_history:
                continue

            series_had_sufficient_day = True
            baseline_costs = [c for _, c in baseline_pairs]
            baseline_median = _decimal_median(baseline_costs)
            diff = _quantize_cost(observed_cost - baseline_median)

            if diff <= Decimal("0") or diff < eff_min_abs_diff:
                continue

            deviations = [abs(x - baseline_median) for x in baseline_costs]
            mad = _decimal_median(deviations)

            percentage_change: Decimal | None = None
            if baseline_median > Decimal("0"):
                percentage_change = ((diff / baseline_median) * Decimal("100")).quantize(
                    _SCORE_QUANTUM, rounding=ROUND_HALF_UP
                )

            deviation_score: Decimal | None = None
            if mad > Decimal("0"):
                scaled_mad = mad * _MAD_CONSISTENCY_FACTOR
                deviation_score = (diff / scaled_mad).quantize(
                    _SCORE_QUANTUM, rounding=ROUND_HALF_UP
                )
                if deviation_score < eff_mad_threshold:
                    continue
                detection_method = "median_mad"
            else:
                if (
                    percentage_change is not None
                    and percentage_change < eff_zero_mad_pct
                ):
                    continue
                detection_method = "zero_mad_threshold"

            item_severity = _classify_severity(
                diff=diff,
                deviation_score=deviation_score,
                percentage_change=percentage_change,
                baseline_median=baseline_median,
                min_absolute_difference=eff_min_abs_diff,
            )
            if severity_filter is not None and item_severity != severity_filter:
                continue

            explanation = _build_explanation(
                entity_label=ident.entity_label,
                currency=ident.currency,
                observed_cost=observed_cost,
                baseline_median=baseline_median,
                diff=diff,
                percentage_change=percentage_change,
                deviation_score=deviation_score,
                detection_method=detection_method,
                observation_day=obs_day,
            )

            anomalies.append(
                CostAnomalyItem(
                    scope=ident.scope,
                    organization_id=ident.organization_id,
                    cloud_account_id=ident.cloud_account_id,
                    cloud_account_name=ident.cloud_account_name,
                    business_project_id=ident.business_project_id,
                    project_name=ident.project_name,
                    provider=ident.provider,
                    provider_service=ident.provider_service,
                    currency=ident.currency,
                    observed_cost=observed_cost,
                    historical_baseline=baseline_median,
                    baseline_mad=mad,
                    absolute_difference=diff,
                    percentage_change=percentage_change,
                    deviation_score=deviation_score,
                    baseline_observation_count=len(baseline_costs),
                    detection_method=detection_method,
                    severity=item_severity,
                    explanation=explanation,
                    observation_period_start=obs_day,
                    observation_period_end=obs_day + timedelta(days=1),
                    baseline_period_start=baseline_pairs[0][0],
                    baseline_period_end=baseline_pairs[-1][0] + timedelta(days=1),
                )
            )

        if series_had_sufficient_day:
            evaluated_series_count += 1
        else:
            insufficient_series.append(
                InsufficientHistorySeries(
                    scope=ident.scope,
                    entity_label=ident.entity_label,
                    currency=ident.currency,
                    available_complete_days=max_prior_history,
                    required_history_days=eff_min_history,
                    reason=(
                        f"Requires at least {eff_min_history} prior complete daily observations; "
                        f"only {max_prior_history} available."
                    ),
                )
            )

    anomalies.sort(
        key=lambda item: (
            -_SEVERITY_RANK[item.severity],
            -item.observation_period_start.timestamp(),
            -item.absolute_difference,
            item.scope,
            item.currency,
            item.provider_service or "",
            item.project_name or "",
            item.cloud_account_name or "",
        )
    )
    insufficient_series.sort(
        key=lambda s: (s.scope, s.currency, s.entity_label)
    )

    if not series_map:
        status_value = "no_data"
    elif evaluated_series_count == 0 and insufficient_series:
        status_value = "insufficient_data"
    else:
        status_value = "ok"

    filters_meta = AnomalyFiltersMetadata(
        organization_id=filters.organization_id,
        start_date=filters.start_date,
        end_date=filters.end_date,
        cloud_account_id=filters.cloud_account_id,
        business_project_id=filters.business_project_id,
        provider=filters.provider,
        currency=filters.currency,
        severity=severity_filter,
        min_history_days=eff_min_history,
        lookback_days=eff_lookback,
        mad_threshold=eff_mad_threshold,
        zero_mad_pct_threshold=eff_zero_mad_pct,
        min_absolute_difference=eff_min_abs_diff,
    )

    return AnomaliesResponse(
        filters=filters_meta,
        status=status_value,  # type: ignore[arg-type]
        evaluated_series_count=evaluated_series_count,
        insufficient_data_count=len(insufficient_series),
        insufficient_data_series=insufficient_series,
        items=anomalies,
    )


def get_anomaly_summary(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    currency: str | None = None,
    severity: str | None = None,
    min_history_days: int | None = None,
    lookback_days: int | None = None,
    mad_threshold: Decimal | None = None,
    zero_mad_pct_threshold: Decimal | None = None,
    min_absolute_difference: Decimal | None = None,
    reference_now: datetime | None = None,
) -> AnomalySummaryResponse:
    """Summarize detected cost anomalies by severity, scope, and explicit currency."""
    result = detect_cost_anomalies(
        db,
        organization_id=organization_id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        currency=currency,
        severity=severity,
        min_history_days=min_history_days,
        lookback_days=lookback_days,
        mad_threshold=mad_threshold,
        zero_mad_pct_threshold=zero_mad_pct_threshold,
        min_absolute_difference=min_absolute_difference,
        reference_now=reference_now,
    )

    counts_by_severity: dict[AnomalySeverity, int] = {
        "low": 0,
        "medium": 0,
        "high": 0,
        "critical": 0,
    }
    counts_by_scope: dict[AnomalyScope, int] = {
        "organization": 0,
        "account": 0,
        "project": 0,
        "service": 0,
    }
    currency_buckets: dict[str, dict[str, Any]] = {}

    obs_start: datetime | None = None
    obs_end: datetime | None = None

    for item in result.items:
        counts_by_severity[item.severity] += 1
        counts_by_scope[item.scope] += 1

        bucket = currency_buckets.setdefault(
            item.currency,
            {
                "count": 0,
                "observed": Decimal("0.000000"),
                "baseline": Decimal("0.000000"),
                "excess": Decimal("0.000000"),
            },
        )
        bucket["count"] += 1
        bucket["observed"] += item.observed_cost
        bucket["baseline"] += item.historical_baseline
        bucket["excess"] += item.absolute_difference

        if obs_start is None or item.observation_period_start < obs_start:
            obs_start = item.observation_period_start
        if obs_end is None or item.observation_period_end > obs_end:
            obs_end = item.observation_period_end

    counts_by_currency = [
        CurrencyAnomalySummary(
            currency=curr,
            anomaly_count=vals["count"],
            total_observed_cost=_quantize_cost(vals["observed"]),
            total_baseline_cost=_quantize_cost(vals["baseline"]),
            total_excess_cost=_quantize_cost(vals["excess"]),
        )
        for curr, vals in sorted(currency_buckets.items())
    ]

    max_severity: AnomalySeverity | None = None
    for candidate in ("critical", "high", "medium", "low"):
        if counts_by_severity[candidate] > 0:
            max_severity = candidate
            break

    return AnomalySummaryResponse(
        filters=result.filters,
        status=result.status,
        total_anomalies=len(result.items),
        max_severity=max_severity,
        counts_by_severity=counts_by_severity,
        counts_by_scope=counts_by_scope,
        counts_by_currency=counts_by_currency,
        evaluated_series_count=result.evaluated_series_count,
        insufficient_data_count=result.insufficient_data_count,
        observation_start=obs_start,
        observation_end=obs_end,
    )
