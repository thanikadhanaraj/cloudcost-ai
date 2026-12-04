from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel


class AnalyticsFiltersMetadata(BaseModel):
    """Applied tenant, resource, provider, currency, and date-window filters."""

    organization_id: UUID
    start_date: datetime | None = None
    end_date: datetime | None = None
    date_boundary_convention: str = "start_date inclusive (>=), end_date exclusive (<)"
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    currency: str | None = None


class CurrencyCostTotal(BaseModel):
    """Currency-explicit cost summary row."""

    currency: str
    net_cost: Decimal
    gross_cost: Decimal
    credits_and_refunds: Decimal
    billing_record_count: int


class OrganizationCostSummaryResponse(BaseModel):
    """Organization-level billing summary grouped by currency."""

    filters: AnalyticsFiltersMetadata
    totals_by_currency: list[CurrencyCostTotal]
    total_billing_records: int
    cloud_accounts_with_billing: int
    business_projects_with_billing: int
    period_start: datetime | None = None
    period_end: datetime | None = None


class AccountCostBreakdownItem(BaseModel):
    """Cloud account spending total for one explicit currency."""

    cloud_account_id: UUID
    cloud_account_name: str
    provider: str
    currency: str
    total_cost: Decimal
    billing_record_count: int


class AccountCostBreakdownResponse(BaseModel):
    """Account-level cost breakdown response."""

    filters: AnalyticsFiltersMetadata
    items: list[AccountCostBreakdownItem]


class ProjectCostBreakdownItem(BaseModel):
    """Business project (or Unassigned) spending total for one explicit currency."""

    business_project_id: UUID | None
    project_name: str
    project_code: str | None
    is_assigned: bool
    currency: str
    total_cost: Decimal
    billing_record_count: int


class ProjectCostBreakdownResponse(BaseModel):
    """Business-project cost breakdown response preserving unassigned costs."""

    filters: AnalyticsFiltersMetadata
    items: list[ProjectCostBreakdownItem]


class ServiceCostBreakdownItem(BaseModel):
    """Cloud provider service spending total for one explicit currency."""

    provider_service: str
    currency: str
    total_cost: Decimal
    billing_record_count: int


class ServiceCostBreakdownResponse(BaseModel):
    """Cloud-service cost breakdown ordered by highest cost first."""

    filters: AnalyticsFiltersMetadata
    items: list[ServiceCostBreakdownItem]


class ResourceCostBreakdownItem(BaseModel):
    """Resource-level (or unassigned resource-less) spending total for one currency."""

    cloud_resource_id: UUID | None
    provider_resource_id: str | None
    resource_name: str | None
    resource_type: str | None
    provider_service: str
    cloud_account_id: UUID
    cloud_account_name: str
    provider: str
    is_unassigned: bool
    currency: str
    total_cost: Decimal
    billing_record_count: int


class ResourceCostBreakdownResponse(BaseModel):
    """Resource-level cost breakdown response."""

    filters: AnalyticsFiltersMetadata
    items: list[ResourceCostBreakdownItem]


class MonthlyCostTrendItem(BaseModel):
    """Monthly spending bucket for one explicit currency."""

    month: str
    month_start: datetime
    currency: str
    total_cost: Decimal
    billing_record_count: int


class MonthlyCostTrendResponse(BaseModel):
    """Monthly cost trend response keeping each currency in its own series."""

    filters: AnalyticsFiltersMetadata
    items: list[MonthlyCostTrendItem]
