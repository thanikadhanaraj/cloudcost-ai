from collections.abc import Callable
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import OrganizationAccessContext, get_organization_context
from app.db.session import get_db
from app.schemas.analytics import (
    AccountCostBreakdownResponse,
    MonthlyCostTrendResponse,
    OrganizationCostSummaryResponse,
    ProjectCostBreakdownResponse,
    ResourceCostBreakdownResponse,
    ServiceCostBreakdownResponse,
)
from app.services import analytics_service

router = APIRouter(
    prefix="/organizations/{organization_id}/analytics",
    tags=["Cost Analytics"],
)

_T = TypeVar("_T")


def get_analytics_filters(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    start_date: Annotated[
        str | None,
        Query(
            description="Inclusive start timestamp or date in UTC (billing_period_start >= start_date)."
        ),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(
            description="Exclusive end timestamp or date in UTC (billing_period_start < end_date)."
        ),
    ] = None,
    cloud_account_id: Annotated[
        UUID | None,
        Query(description="Optional cloud account UUID owned by this organization."),
    ] = None,
    business_project_id: Annotated[
        UUID | None,
        Query(description="Optional business project UUID owned by this organization."),
    ] = None,
    provider: Annotated[
        str | None,
        Query(description="Optional cloud provider filter (aws, azure, or gcp)."),
    ] = None,
    currency: Annotated[
        str | None,
        Query(description="Optional 3-letter ISO 4217 currency code (e.g., USD, INR, EUR)."),
    ] = None,
) -> analytics_service.NormalizedAnalyticsFilters:
    """Verify organization membership and parse shared analytics filters."""
    try:
        return analytics_service.resolve_analytics_filters(
            db,
            organization_id=context.organization.id,
            start_date=start_date,
            end_date=end_date,
            cloud_account_id=cloud_account_id,
            business_project_id=business_project_id,
            provider=provider,
            currency=currency,
        )
    except analytics_service.AnalyticsValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    except analytics_service.AnalyticsFilterNotFoundError as exc:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc


def _run_query(
    query_fn: Callable[..., _T],
    db: Session,
    filters: analytics_service.NormalizedAnalyticsFilters,
) -> _T:
    try:
        return query_fn(db, filters=filters)
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to compute cost analytics due to an internal error.",
        ) from exc


@router.get(
    "/cost-summary",
    response_model=OrganizationCostSummaryResponse,
    summary="Organization-level cost summary grouped by currency",
)
def read_cost_summary(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> OrganizationCostSummaryResponse:
    """Return net/gross cost and credits per currency, record counts, and billing period coverage.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_organization_cost_summary, db, filters)


@router.get(
    "/accounts",
    response_model=AccountCostBreakdownResponse,
    summary="Account-level cost breakdown grouped by account and currency",
)
def read_account_costs(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> AccountCostBreakdownResponse:
    """Return spending grouped by cloud account and explicit ISO 4217 currency.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_account_cost_breakdown, db, filters)


@router.get(
    "/projects",
    response_model=ProjectCostBreakdownResponse,
    summary="Business-project cost breakdown including Unassigned costs",
)
def read_project_costs(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> ProjectCostBreakdownResponse:
    """Return spending grouped by business project and currency, preserving unattributed costs as Unassigned.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_project_cost_breakdown, db, filters)


@router.get(
    "/services",
    response_model=ServiceCostBreakdownResponse,
    summary="Cloud-service cost breakdown ordered highest cost first",
)
def read_service_costs(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> ServiceCostBreakdownResponse:
    """Return spending grouped by provider service and currency, ordered highest cost first.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_service_cost_breakdown, db, filters)


@router.get(
    "/resources",
    response_model=ResourceCostBreakdownResponse,
    summary="Resource-level cost breakdown keeping resource-less charges separate",
)
def read_resource_costs(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> ResourceCostBreakdownResponse:
    """Return spending grouped by resource/provider ID and currency while separating resource-less charges.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_resource_cost_breakdown, db, filters)


@router.get(
    "/monthly-trend",
    response_model=MonthlyCostTrendResponse,
    summary="Monthly UTC cost trend grouped by month and currency",
)
def read_monthly_trend(
    filters: Annotated[
        analytics_service.NormalizedAnalyticsFilters,
        Depends(get_analytics_filters),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> MonthlyCostTrendResponse:
    """Return monthly spending series per currency in UTC based on billing_period_start.

    Date filtering uses an inclusive start_date (>=) and exclusive end_date (<) against billing_period_start.
    """
    return _run_query(analytics_service.get_monthly_cost_trend, db, filters)
