from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from uuid import UUID

from sqlalchemy import case, distinct, func, select
from sqlalchemy.orm import Session

from app.ingestion.mappings.base import SUPPORTED_PROVIDERS
from app.ingestion.validators import parse_utc_timestamp, validate_currency
from app.models.billing_record import BillingRecord
from app.models.business_project import BusinessProject
from app.models.cloud_account import CloudAccount
from app.models.cloud_resource import CloudResource
from app.schemas.analytics import (
    AccountCostBreakdownItem,
    AccountCostBreakdownResponse,
    AnalyticsFiltersMetadata,
    CurrencyCostTotal,
    MonthlyCostTrendItem,
    MonthlyCostTrendResponse,
    OrganizationCostSummaryResponse,
    ProjectCostBreakdownItem,
    ProjectCostBreakdownResponse,
    ResourceCostBreakdownItem,
    ResourceCostBreakdownResponse,
    ServiceCostBreakdownItem,
    ServiceCostBreakdownResponse,
)

_COST_QUANTUM = Decimal("0.000001")


class AnalyticsValidationError(ValueError):
    """Raised when analytics query filters fail validation."""


class AnalyticsFilterNotFoundError(ValueError):
    """Raised when a supplied filter entity does not belong to the organization."""


@dataclass(frozen=True, slots=True)
class NormalizedAnalyticsFilters:
    """Validated organization-scoped query filters."""

    organization_id: UUID
    start_date: datetime | None = None
    end_date: datetime | None = None
    cloud_account_id: UUID | None = None
    business_project_id: UUID | None = None
    provider: str | None = None
    currency: str | None = None


def _quantize_cost(value: Decimal | int | None) -> Decimal:
    if value is None:
        return Decimal("0.000000")
    dec = value if isinstance(value, Decimal) else Decimal(value)
    return dec.quantize(_COST_QUANTUM, rounding=ROUND_HALF_UP)


def _to_utc(dt: datetime | None) -> datetime | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _normalize_datetime_filter(raw: datetime | str | None, field_name: str) -> datetime | None:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        return _to_utc(raw)
    return parse_utc_timestamp(raw, field_name, allow_none=False)


def resolve_analytics_filters(
    db: Session,
    *,
    organization_id: UUID,
    start_date: datetime | str | None = None,
    end_date: datetime | str | None = None,
    cloud_account_id: UUID | None = None,
    business_project_id: UUID | None = None,
    provider: str | None = None,
    currency: str | None = None,
) -> NormalizedAnalyticsFilters:
    """Validate query parameters and verify organization ownership of filter entities."""
    try:
        start_dt = _normalize_datetime_filter(start_date, "start_date")
        end_dt = _normalize_datetime_filter(end_date, "end_date")
    except ValueError as exc:
        raise AnalyticsValidationError(str(exc)) from exc

    if start_dt is not None and end_dt is not None and end_dt <= start_dt:
        raise AnalyticsValidationError(
            "end_date must be strictly greater than start_date."
        )

    normalized_provider: str | None = None
    if provider is not None:
        cleaned_provider = provider.strip().lower()
        if cleaned_provider:
            if cleaned_provider not in SUPPORTED_PROVIDERS:
                raise AnalyticsValidationError(
                    f"Unsupported cloud provider '{provider}'. Supported values: aws, azure, gcp."
                )
            normalized_provider = cleaned_provider

    normalized_currency: str | None = None
    if currency is not None and currency.strip():
        try:
            normalized_currency = validate_currency(currency)
        except ValueError as exc:
            raise AnalyticsValidationError(str(exc)) from exc

    if cloud_account_id is not None:
        owned_account = db.scalar(
            select(CloudAccount.id).where(
                CloudAccount.id == cloud_account_id,
                CloudAccount.organization_id == organization_id,
            )
        )
        if owned_account is None:
            raise AnalyticsFilterNotFoundError(
                "Cloud account not found in this organization."
            )

    if business_project_id is not None:
        owned_project = db.scalar(
            select(BusinessProject.id).where(
                BusinessProject.id == business_project_id,
                BusinessProject.organization_id == organization_id,
            )
        )
        if owned_project is None:
            raise AnalyticsFilterNotFoundError(
                "Business project not found in this organization."
            )

    return NormalizedAnalyticsFilters(
        organization_id=organization_id,
        start_date=start_dt,
        end_date=end_dt,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=normalized_provider,
        currency=normalized_currency,
    )


def _filters_metadata(filters: NormalizedAnalyticsFilters) -> AnalyticsFiltersMetadata:
    return AnalyticsFiltersMetadata(
        organization_id=filters.organization_id,
        start_date=filters.start_date,
        end_date=filters.end_date,
        cloud_account_id=filters.cloud_account_id,
        business_project_id=filters.business_project_id,
        provider=filters.provider,
        currency=filters.currency,
    )


def _billing_where_clauses(filters: NormalizedAnalyticsFilters) -> list[Any]:
    clauses: list[Any] = [BillingRecord.organization_id == filters.organization_id]
    if filters.start_date is not None:
        clauses.append(BillingRecord.billing_period_start >= filters.start_date)
    if filters.end_date is not None:
        clauses.append(BillingRecord.billing_period_start < filters.end_date)
    if filters.cloud_account_id is not None:
        clauses.append(BillingRecord.cloud_account_id == filters.cloud_account_id)
    if filters.business_project_id is not None:
        clauses.append(BillingRecord.business_project_id == filters.business_project_id)
    if filters.provider is not None:
        clauses.append(BillingRecord.provider == filters.provider)
    if filters.currency is not None:
        clauses.append(BillingRecord.currency == filters.currency)
    return clauses


def get_organization_cost_summary(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> OrganizationCostSummaryResponse:
    """Aggregate organization-level cost totals grouped by currency using SQL."""
    clauses = _billing_where_clauses(filters)

    gross_expr = func.coalesce(
        func.sum(
            case(
                (BillingRecord.cost_amount > 0, BillingRecord.cost_amount),
                else_=Decimal("0"),
            )
        ),
        Decimal("0"),
    )
    credits_expr = func.coalesce(
        func.sum(
            case(
                (BillingRecord.cost_amount < 0, BillingRecord.cost_amount),
                else_=Decimal("0"),
            )
        ),
        Decimal("0"),
    )

    currency_rows = db.execute(
        select(
            BillingRecord.currency.label("currency"),
            func.coalesce(func.sum(BillingRecord.cost_amount), Decimal("0")).label("net_cost"),
            gross_expr.label("gross_cost"),
            credits_expr.label("credits_and_refunds"),
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .where(*clauses)
        .group_by(BillingRecord.currency)
        .order_by(BillingRecord.currency.asc())
    ).all()

    totals_by_currency = [
        CurrencyCostTotal(
            currency=row.currency.strip(),
            net_cost=_quantize_cost(row.net_cost),
            gross_cost=_quantize_cost(row.gross_cost),
            credits_and_refunds=_quantize_cost(row.credits_and_refunds),
            billing_record_count=int(row.billing_record_count),
        )
        for row in currency_rows
    ]

    overview = db.execute(
        select(
            func.count(BillingRecord.id).label("total_billing_records"),
            func.count(distinct(BillingRecord.cloud_account_id)).label(
                "cloud_accounts_with_billing"
            ),
            func.count(distinct(BillingRecord.business_project_id)).label(
                "business_projects_with_billing"
            ),
            func.min(BillingRecord.billing_period_start).label("period_start"),
            func.max(BillingRecord.billing_period_end).label("period_end"),
        ).where(*clauses)
    ).one()

    return OrganizationCostSummaryResponse(
        filters=_filters_metadata(filters),
        totals_by_currency=totals_by_currency,
        total_billing_records=int(overview.total_billing_records or 0),
        cloud_accounts_with_billing=int(overview.cloud_accounts_with_billing or 0),
        business_projects_with_billing=int(overview.business_projects_with_billing or 0),
        period_start=_to_utc(overview.period_start),
        period_end=_to_utc(overview.period_end),
    )


def get_account_cost_breakdown(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> AccountCostBreakdownResponse:
    """Aggregate spending by cloud account and currency using SQL."""
    clauses = _billing_where_clauses(filters)
    total_expr = func.sum(BillingRecord.cost_amount).label("total_cost")

    rows = db.execute(
        select(
            CloudAccount.id.label("cloud_account_id"),
            CloudAccount.name.label("cloud_account_name"),
            CloudAccount.provider.label("provider"),
            BillingRecord.currency.label("currency"),
            total_expr,
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .join(
            CloudAccount,
            (CloudAccount.id == BillingRecord.cloud_account_id)
            & (CloudAccount.organization_id == BillingRecord.organization_id),
        )
        .where(*clauses)
        .group_by(
            CloudAccount.id,
            CloudAccount.name,
            CloudAccount.provider,
            BillingRecord.currency,
        )
        .order_by(
            total_expr.desc(),
            CloudAccount.name.asc(),
            BillingRecord.currency.asc(),
        )
    ).all()

    items = [
        AccountCostBreakdownItem(
            cloud_account_id=row.cloud_account_id,
            cloud_account_name=row.cloud_account_name,
            provider=row.provider,
            currency=row.currency.strip(),
            total_cost=_quantize_cost(row.total_cost),
            billing_record_count=int(row.billing_record_count),
        )
        for row in rows
    ]

    return AccountCostBreakdownResponse(
        filters=_filters_metadata(filters),
        items=items,
    )


def get_project_cost_breakdown(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> ProjectCostBreakdownResponse:
    """Aggregate spending by business project and currency, preserving Unassigned charges."""
    clauses = _billing_where_clauses(filters)
    total_expr = func.sum(BillingRecord.cost_amount).label("total_cost")

    rows = db.execute(
        select(
            BillingRecord.business_project_id.label("business_project_id"),
            BusinessProject.name.label("project_name"),
            BusinessProject.code.label("project_code"),
            BillingRecord.currency.label("currency"),
            total_expr,
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .outerjoin(
            BusinessProject,
            (BusinessProject.id == BillingRecord.business_project_id)
            & (BusinessProject.organization_id == BillingRecord.organization_id),
        )
        .where(*clauses)
        .group_by(
            BillingRecord.business_project_id,
            BusinessProject.name,
            BusinessProject.code,
            BillingRecord.currency,
        )
        .order_by(
            total_expr.desc(),
            BusinessProject.name.asc().nulls_last(),
            BillingRecord.currency.asc(),
        )
    ).all()

    items = [
        ProjectCostBreakdownItem(
            business_project_id=row.business_project_id,
            project_name=row.project_name if row.project_name is not None else "Unassigned",
            project_code=row.project_code,
            is_assigned=row.business_project_id is not None,
            currency=row.currency.strip(),
            total_cost=_quantize_cost(row.total_cost),
            billing_record_count=int(row.billing_record_count),
        )
        for row in rows
    ]

    return ProjectCostBreakdownResponse(
        filters=_filters_metadata(filters),
        items=items,
    )


def get_service_cost_breakdown(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> ServiceCostBreakdownResponse:
    """Aggregate spending by provider service and currency, highest cost first."""
    clauses = _billing_where_clauses(filters)
    total_expr = func.sum(BillingRecord.cost_amount).label("total_cost")

    rows = db.execute(
        select(
            BillingRecord.provider_service.label("provider_service"),
            BillingRecord.currency.label("currency"),
            total_expr,
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .where(*clauses)
        .group_by(BillingRecord.provider_service, BillingRecord.currency)
        .order_by(
            total_expr.desc(),
            BillingRecord.provider_service.asc(),
            BillingRecord.currency.asc(),
        )
    ).all()

    items = [
        ServiceCostBreakdownItem(
            provider_service=row.provider_service,
            currency=row.currency.strip(),
            total_cost=_quantize_cost(row.total_cost),
            billing_record_count=int(row.billing_record_count),
        )
        for row in rows
    ]

    return ServiceCostBreakdownResponse(
        filters=_filters_metadata(filters),
        items=items,
    )


def get_resource_cost_breakdown(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> ResourceCostBreakdownResponse:
    """Aggregate spending by cloud resource/provider ID and currency, separating resource-less rows."""
    clauses = _billing_where_clauses(filters)
    total_expr = func.sum(BillingRecord.cost_amount).label("total_cost")
    service_expr = func.coalesce(
        CloudResource.provider_service,
        func.min(BillingRecord.provider_service),
    ).label("provider_service")

    rows = db.execute(
        select(
            BillingRecord.cloud_resource_id.label("cloud_resource_id"),
            BillingRecord.provider_resource_id.label("provider_resource_id"),
            CloudResource.resource_name.label("resource_name"),
            CloudResource.resource_type.label("resource_type"),
            service_expr,
            BillingRecord.cloud_account_id.label("cloud_account_id"),
            CloudAccount.name.label("cloud_account_name"),
            CloudAccount.provider.label("provider"),
            BillingRecord.currency.label("currency"),
            total_expr,
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .join(
            CloudAccount,
            (CloudAccount.id == BillingRecord.cloud_account_id)
            & (CloudAccount.organization_id == BillingRecord.organization_id),
        )
        .outerjoin(
            CloudResource,
            (CloudResource.id == BillingRecord.cloud_resource_id)
            & (CloudResource.organization_id == BillingRecord.organization_id),
        )
        .where(*clauses)
        .group_by(
            BillingRecord.cloud_resource_id,
            BillingRecord.provider_resource_id,
            CloudResource.resource_name,
            CloudResource.resource_type,
            CloudResource.provider_service,
            BillingRecord.cloud_account_id,
            CloudAccount.name,
            CloudAccount.provider,
            BillingRecord.currency,
        )
        .order_by(
            total_expr.desc(),
            BillingRecord.provider_resource_id.asc().nulls_last(),
            BillingRecord.currency.asc(),
        )
    ).all()

    items = [
        ResourceCostBreakdownItem(
            cloud_resource_id=row.cloud_resource_id,
            provider_resource_id=row.provider_resource_id,
            resource_name=row.resource_name,
            resource_type=row.resource_type,
            provider_service=row.provider_service,
            cloud_account_id=row.cloud_account_id,
            cloud_account_name=row.cloud_account_name,
            provider=row.provider,
            is_unassigned=(
                row.cloud_resource_id is None and row.provider_resource_id is None
            ),
            currency=row.currency.strip(),
            total_cost=_quantize_cost(row.total_cost),
            billing_record_count=int(row.billing_record_count),
        )
        for row in rows
    ]

    return ResourceCostBreakdownResponse(
        filters=_filters_metadata(filters),
        items=items,
    )


def get_monthly_cost_trend(
    db: Session,
    *,
    filters: NormalizedAnalyticsFilters,
) -> MonthlyCostTrendResponse:
    """Aggregate monthly spending in UTC using billing_period_start, grouped by currency."""
    clauses = _billing_where_clauses(filters)
    month_bucket_expr = func.date_trunc(
        "month",
        func.timezone("UTC", BillingRecord.billing_period_start),
    ).label("month_bucket")

    rows = db.execute(
        select(
            month_bucket_expr,
            BillingRecord.currency.label("currency"),
            func.sum(BillingRecord.cost_amount).label("total_cost"),
            func.count(BillingRecord.id).label("billing_record_count"),
        )
        .where(*clauses)
        .group_by(month_bucket_expr, BillingRecord.currency)
        .order_by(month_bucket_expr.asc(), BillingRecord.currency.asc())
    ).all()

    items: list[MonthlyCostTrendItem] = []
    for row in rows:
        month_start_utc = _to_utc(row.month_bucket)
        assert month_start_utc is not None
        items.append(
            MonthlyCostTrendItem(
                month=month_start_utc.strftime("%Y-%m"),
                month_start=month_start_utc,
                currency=row.currency.strip(),
                total_cost=_quantize_cost(row.total_cost),
                billing_record_count=int(row.billing_record_count),
            )
        )

    return MonthlyCostTrendResponse(
        filters=_filters_metadata(filters),
        items=items,
    )
