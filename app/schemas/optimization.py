from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

RecommendationCategory = Literal[
    "idle_resource_shutdown",
    "rightsizing_downscale",
    "rightsizing_review",
    "workload_scheduling",
    "workload_consolidation",
    "cross_project_capacity_reuse",
]
CompatibilityStatus = Literal[
    "not_applicable",
    "compatible",
    "requires_verification",
    "incompatible",
]
SavingsAvailability = Literal["available", "unavailable"]
ConfidenceLevel = Literal["high", "medium", "low"]


class OptimizationFiltersMetadata(BaseModel):
    """Applied tenant, resource, category, confidence, and window filters."""

    organization_id: UUID
    start_date: datetime
    end_date: datetime
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    resource_type: str | None = None
    category: RecommendationCategory | None = None
    confidence: ConfidenceLevel | None = None
    safety_margin_percent: Decimal


class ResourceRef(BaseModel):
    """Normalized cloud resource, account, and project reference."""

    cloud_account_id: UUID
    cloud_account_name: str
    provider: str
    business_project_id: UUID | None = None
    business_project_name: str | None = None
    cloud_resource_id: UUID | None = None
    provider_resource_id: str
    resource_name: str | None = None
    resource_type: str | None = None
    region: str | None = None


class CurrencySavingsEstimate(BaseModel):
    """Potential, non-guaranteed monetary savings estimate in one explicit currency."""

    currency: str
    observed_period_cost: Decimal
    gross_potential_savings: Decimal
    estimated_transition_cost: Decimal
    estimated_net_savings: Decimal
    billing_period_start: datetime
    billing_period_end: datetime
    billing_window_days: int
    formula: str
    is_potential_estimate: bool = True


class CapacityEvaluation(BaseModel):
    """Source available capacity vs. estimated destination demand."""

    unit: str
    source_provisioned_capacity: Decimal | None = None
    source_available_capacity: Decimal | None = None
    safety_margin_reserved: Decimal | None = None
    target_estimated_demand: Decimal | None = None
    remaining_capacity_after_match: Decimal | None = None


class CompatibilityEvaluation(BaseModel):
    """Structured technical, policy, and organizational compatibility check."""

    status: CompatibilityStatus
    same_provider: bool | None = None
    same_account: bool | None = None
    compatible_region: bool | None = None
    compatible_resource_type: bool | None = None
    compatible_architecture: bool | None = None
    policy_compatible: bool | None = None
    unknown_fields: list[str]
    blocking_constraints: list[str]


class OptimizationRecommendation(BaseModel):
    """Actionable, non-destructive optimization recommendation with full evidence."""

    recommendation_id: UUID
    organization_id: UUID
    category: RecommendationCategory
    source: ResourceRef
    target: ResourceRef | None = None
    current_observed_utilization: dict[str, Decimal | int | str | None]
    capacity_evaluation: CapacityEvaluation | None = None
    compatibility: CompatibilityEvaluation
    blocking_constraints: list[str]
    suggested_action: str
    expected_benefit: str
    savings_availability: SavingsAvailability
    savings_estimates: list[CurrencySavingsEstimate]
    calculation_assumptions: list[str]
    observation_window_start: datetime
    observation_window_end: datetime
    confidence: ConfidenceLevel
    required_verification_steps: list[str]


class RejectedCrossProjectCandidate(BaseModel):
    """Candidate pair rejected during cross-project matching with explicit reason."""

    source_provider_resource_id: str
    target_provider_resource_id: str
    source_project_id: UUID | None = None
    target_project_id: UUID | None = None
    reason_code: str
    detail: str


class OptimizationRecommendationsResponse(BaseModel):
    """List of organization-scoped optimization recommendations."""

    filters: OptimizationFiltersMetadata
    items: list[OptimizationRecommendation]
    rejected_cross_project_count: int
    rejected_cross_project_candidates: list[RejectedCrossProjectCandidate]


class CrossProjectOpportunitiesResponse(BaseModel):
    """Cross-project capacity reuse and consolidation opportunities."""

    filters: OptimizationFiltersMetadata
    items: list[OptimizationRecommendation]
    rejected_candidates: list[RejectedCrossProjectCandidate]


class CurrencyPortfolioSavingsSummary(BaseModel):
    """Deduplicated portfolio-level potential savings summary per currency."""

    currency: str
    recommendation_count: int
    total_gross_potential_savings: Decimal
    total_transition_costs: Decimal
    total_estimated_net_savings: Decimal
    is_potential_estimate: bool = True


class OptimizationSummaryResponse(BaseModel):
    """Summary of optimization recommendations by category, confidence, and currency."""

    filters: OptimizationFiltersMetadata
    total_recommendations: int
    counts_by_category: dict[RecommendationCategory, int]
    counts_by_confidence: dict[ConfidenceLevel, int]
    cross_project_compatible_count: int
    cross_project_verification_required_count: int
    rejected_cross_project_count: int
    savings_by_currency: list[CurrencyPortfolioSavingsSummary]


RecommendationStatus = Literal[
    "pending",
    "approved",
    "rejected",
    "expired",
    "simulated",
    "failed",
    "stale",
]


class RecommendationGenerateRequest(BaseModel):
    """Optional filters and TTL settings when generating persisted recommendations."""

    model_config = ConfigDict(extra="forbid")

    start_date: str | None = None
    end_date: str | None = None
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    resource_type: str | None = None
    category: RecommendationCategory | None = None
    confidence: ConfidenceLevel | None = None
    expires_in_days: int = Field(default=14, ge=1, le=90)


class PersistedRecommendationResponse(BaseModel):
    """Persisted optimization recommendation snapshot and lifecycle metadata."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    organization_id: UUID
    recommendation_fingerprint: str
    category: RecommendationCategory
    status: RecommendationStatus
    source_cloud_account_id: UUID
    source_business_project_id: UUID | None = None
    source_cloud_resource_id: UUID | None = None
    source_provider_resource_id: str
    target_cloud_account_id: UUID | None = None
    target_business_project_id: UUID | None = None
    target_cloud_resource_id: UUID | None = None
    target_provider_resource_id: str | None = None
    suggested_action: str
    expected_benefit: str
    action_parameters: dict[str, Any]
    evidence_snapshot: dict[str, Any]
    savings_availability: SavingsAvailability
    primary_currency: str | None = None
    gross_potential_savings: Decimal | None = None
    estimated_transition_cost: Decimal | None = None
    estimated_net_savings: Decimal | None = None
    savings_estimates_snapshot: list[CurrencySavingsEstimate]
    calculation_assumptions: list[str]
    compatibility_snapshot: CompatibilityEvaluation
    blocking_constraints: list[str]
    required_verification_steps: list[str]
    confidence: ConfidenceLevel
    observation_window_start: datetime
    observation_window_end: datetime
    generated_by_user_id: UUID | None = None
    generated_at: datetime
    expires_at: datetime
    decided_by_user_id: UUID | None = None
    decided_at: datetime | None = None
    decision_reason: str | None = None
    stale_reason: str | None = None
    created_at: datetime
    updated_at: datetime


class RecommendationGenerateResponse(BaseModel):
    """Summary and persisted items produced by a recommendation generation run."""

    organization_id: UUID
    generated_count: int
    existing_count: int
    total_evaluated: int
    items: list[PersistedRecommendationResponse]


class PersistedRecommendationListResponse(BaseModel):
    """Paginated organization-scoped list of persisted optimization recommendations."""

    items: list[PersistedRecommendationResponse]
    total: int
    limit: int
    offset: int
    has_more: bool


class RecommendationApproveRequest(BaseModel):
    """Optional approval reason payload for a pending optimization recommendation."""

    model_config = ConfigDict(extra="forbid")

    reason: str | None = Field(default=None, max_length=1000)

    @field_validator("reason")
    @classmethod
    def normalize_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None


class RecommendationRejectRequest(BaseModel):
    """Mandatory trimmed rejection reason payload for a pending optimization recommendation."""

    model_config = ConfigDict(extra="forbid")

    reason: str = Field(..., min_length=1, max_length=1000)

    @field_validator("reason")
    @classmethod
    def validate_reason(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Rejection reason must not be empty.")
        return cleaned


ExecutionMode = Literal["simulation"]
ExecutionStatus = Literal["running", "completed", "failed"]


class RecommendationSimulateRequest(BaseModel):
    """Empty validated payload ensuring clients cannot override approved action parameters."""

    model_config = ConfigDict(extra="forbid")


class OptimizationExecutionResponse(BaseModel):
    """Persisted simulated optimization execution record and structured outcome."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    organization_id: UUID
    recommendation_id: UUID
    initiated_by_user_id: UUID | None = None
    execution_mode: ExecutionMode
    status: ExecutionStatus
    validated_action_parameters: dict[str, Any]
    before_state: dict[str, Any]
    after_state: dict[str, Any]
    execution_result: dict[str, Any]
    failure_reason: str | None = None
    started_at: datetime
    completed_at: datetime | None = None
    created_at: datetime


AuditEventType = Literal[
    "generated",
    "approved",
    "rejected",
    "expired",
    "marked_stale",
    "simulation_started",
    "simulation_completed",
    "simulation_failed",
]


class OptimizationAuditLogResponse(BaseModel):
    """Immutable optimization recommendation and execution audit event."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    organization_id: UUID
    recommendation_id: UUID
    execution_id: UUID | None = None
    actor_user_id: UUID | None = None
    event_type: AuditEventType
    previous_status: RecommendationStatus | None = None
    new_status: RecommendationStatus
    reason: str | None = None
    details: dict[str, Any]
    created_at: datetime


class OptimizationAuditLogListResponse(BaseModel):
    """Paginated organization-scoped optimization audit history response."""

    items: list[OptimizationAuditLogResponse]
    total_count: int
    page: int
    page_size: int
    total_pages: int
