from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

AnomalyScope = Literal["organization", "account", "project", "service"]
AnomalySeverity = Literal["low", "medium", "high", "critical"]


class AnomalyFiltersMetadata(BaseModel):
    """Applied tenant, entity, currency, severity, and UTC date filters."""

    organization_id: UUID
    start_date: datetime | None = None
    end_date: datetime | None = None
    date_boundary_convention: str = "start_date inclusive (>=), end_date exclusive (<)"
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    currency: str | None = None
    severity: AnomalySeverity | None = None
    min_history_days: int
    lookback_days: int
    mad_threshold: Decimal
    zero_mad_pct_threshold: Decimal
    min_absolute_difference: Decimal
    incomplete_current_day_excluded: bool = True


class CostAnomalyItem(BaseModel):
    """Explainable statistical cost anomaly for a specific scope, entity, and currency."""

    scope: AnomalyScope
    organization_id: UUID
    cloud_account_id: UUID | None = None
    cloud_account_name: str | None = None
    business_project_id: UUID | None = None
    project_name: str | None = None
    provider: str | None = None
    provider_service: str | None = None
    currency: str
    observed_cost: Decimal
    historical_baseline: Decimal
    baseline_mad: Decimal
    absolute_difference: Decimal
    percentage_change: Decimal | None = None
    deviation_score: Decimal | None = None
    baseline_observation_count: int
    detection_method: str
    severity: AnomalySeverity
    explanation: str
    observation_period_start: datetime
    observation_period_end: datetime
    baseline_period_start: datetime
    baseline_period_end: datetime


class InsufficientHistorySeries(BaseModel):
    """Series skipped from anomaly detection due to insufficient complete historical days."""

    scope: AnomalyScope
    entity_label: str
    currency: str
    available_complete_days: int
    required_history_days: int
    reason: str


class AnomaliesResponse(BaseModel):
    """Structured response listing detected cost anomalies and evaluation status."""

    filters: AnomalyFiltersMetadata
    status: Literal["ok", "insufficient_data", "no_data"]
    evaluated_series_count: int
    insufficient_data_count: int
    insufficient_data_series: list[InsufficientHistorySeries]
    items: list[CostAnomalyItem]


class CurrencyAnomalySummary(BaseModel):
    """Per-currency anomaly count and excess impact summary."""

    currency: str
    anomaly_count: int
    total_observed_cost: Decimal
    total_baseline_cost: Decimal
    total_excess_cost: Decimal


class AnomalySummaryResponse(BaseModel):
    """High-level summary of detected cost anomalies grouped by severity, scope, and currency."""

    filters: AnomalyFiltersMetadata
    status: Literal["ok", "insufficient_data", "no_data"]
    total_anomalies: int
    max_severity: AnomalySeverity | None = None
    counts_by_severity: dict[AnomalySeverity, int]
    counts_by_scope: dict[AnomalyScope, int]
    counts_by_currency: list[CurrencyAnomalySummary]
    evaluated_series_count: int
    insufficient_data_count: int
    observation_start: datetime | None = None
    observation_end: datetime | None = None
