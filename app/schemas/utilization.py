from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel

FindingClassification = Literal[
    "idle",
    "underutilized",
    "overprovisioned",
    "scheduling_opportunity",
]
EvidenceConfidence = Literal["high", "medium", "low"]
CostAvailability = Literal["available", "unavailable"]


class UtilizationFiltersMetadata(BaseModel):
    """Applied tenant, resource, window, and classification filters."""

    organization_id: UUID
    start_date: datetime
    end_date: datetime
    date_boundary_convention: str = "start_date inclusive (>=), end_date exclusive (<)"
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    resource_type: str | None = None
    classification: FindingClassification | None = None
    stale_after_hours: int
    min_observation_count: int
    min_coverage_ratio: Decimal


class AssociatedResourceCost(BaseModel):
    """Currency-explicit billing spend associated with a resource in the window."""

    currency: str
    total_cost: Decimal
    billing_record_count: int
    billing_period_start: datetime
    billing_period_end: datetime


class MetricObservedStats(BaseModel):
    """Aggregated telemetry statistics computed for one metric and unit."""

    average: Decimal
    minimum: Decimal
    maximum: Decimal
    p95: Decimal | None = None


class UnsupportedMetricItem(BaseModel):
    """Telemetry metric/unit pair not eligible for rule evaluation."""

    metric_name: str
    unit: str
    observation_count: int
    reason: str


class ResourceUtilizationSummaryItem(BaseModel):
    """PostgreSQL-aggregated resource utilization metrics for one resource/metric/unit."""

    organization_id: UUID
    cloud_account_id: UUID
    cloud_account_name: str
    provider: str
    business_project_id: UUID | None = None
    cloud_resource_id: UUID | None = None
    provider_resource_id: str
    resource_name: str | None = None
    resource_type: str | None = None
    metric_name: str
    unit: str
    is_supported_metric: bool
    stats: MetricObservedStats
    observation_count: int
    distinct_days: int
    coverage_ratio: Decimal
    first_measured_at: datetime
    last_measured_at: datetime
    is_stale: bool
    cost_availability: CostAvailability
    associated_costs: list[AssociatedResourceCost]


class ResourceUtilizationResponse(BaseModel):
    """Response containing SQL-aggregated resource utilization metrics."""

    filters: UtilizationFiltersMetadata
    items: list[ResourceUtilizationSummaryItem]
    unsupported_metrics: list[UnsupportedMetricItem]


class ResourceFindingItem(BaseModel):
    """Evidence-backed utilization finding for a single resource and metric."""

    organization_id: UUID
    cloud_account_id: UUID
    cloud_account_name: str
    business_project_id: UUID | None = None
    cloud_resource_id: UUID | None = None
    provider_resource_id: str
    provider: str
    resource_type: str | None = None
    resource_name: str | None = None
    classification: FindingClassification
    metric_name: str
    unit: str
    observed_stats: MetricObservedStats
    configured_threshold: dict[str, Decimal | int | str | None]
    observation_window_start: datetime
    observation_window_end: datetime
    observation_count: int
    coverage_ratio: Decimal
    last_measured_at: datetime
    confidence: EvidenceConfidence
    explanation: str
    cost_availability: CostAvailability
    associated_costs: list[AssociatedResourceCost]
    known_capacity_used: dict[str, Decimal | int | str] | None = None


class SkippedUtilizationSeries(BaseModel):
    """Utilization series skipped due to insufficient observations, coverage, or staleness."""

    provider_resource_id: str
    cloud_account_id: UUID
    metric_name: str
    unit: str
    reason_code: Literal[
        "insufficient_observations",
        "insufficient_coverage",
        "stale_metrics",
        "missing_capacity",
        "unsupported_metric",
    ]
    observation_count: int
    coverage_ratio: Decimal
    last_measured_at: datetime
    detail: str


class ResourceFindingsResponse(BaseModel):
    """Structured response listing detected idle/underutilized/overprovisioned/scheduling findings."""

    filters: UtilizationFiltersMetadata
    status: Literal["ok", "insufficient_data", "no_data"]
    evaluated_series_count: int
    insufficient_data_count: int
    stale_series_count: int
    skipped_series: list[SkippedUtilizationSeries]
    unsupported_metrics: list[UnsupportedMetricItem]
    items: list[ResourceFindingItem]


class CurrencyFindingCostSummary(BaseModel):
    """Per-currency cost associated with flagged resources (never mixing currencies)."""

    currency: str
    resource_count: int
    total_cost: Decimal


class ResourceFindingsSummaryResponse(BaseModel):
    """High-level summary of resource utilization findings by category and currency."""

    filters: UtilizationFiltersMetadata
    status: Literal["ok", "insufficient_data", "no_data"]
    total_findings: int
    counts_by_classification: dict[FindingClassification, int]
    counts_by_confidence: dict[EvidenceConfidence, int]
    counts_by_resource_type: dict[str, int]
    evaluated_series_count: int
    insufficient_data_count: int
    stale_series_count: int
    unsupported_metric_count: int
    associated_costs_by_currency: list[CurrencyFindingCostSummary]
