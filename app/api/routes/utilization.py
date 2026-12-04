from collections.abc import Callable
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import OrganizationAccessContext, get_organization_context
from app.db.session import get_db
from app.schemas.utilization import (
    ResourceFindingsResponse,
    ResourceFindingsSummaryResponse,
    ResourceUtilizationResponse,
)
from app.services import analytics_service, utilization_service

router = APIRouter(
    prefix="/organizations/{organization_id}/analytics",
    tags=["Resource Optimization Analysis"],
)

_T = TypeVar("_T")


def _run_utilization_query(
    query_fn: Callable[..., _T],
    **kwargs: object,
) -> _T:
    try:
        return query_fn(**kwargs)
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
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to analyze resource utilization due to an internal error.",
        ) from exc


@router.get(
    "/resource-utilization",
    response_model=ResourceUtilizationResponse,
    summary="Aggregated resource utilization metrics and associated costs",
)
def read_resource_utilization(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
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
    resource_type: Annotated[
        str | None,
        Query(description="Optional CloudResource.resource_type filter."),
    ] = None,
    start_date: Annotated[
        str | None,
        Query(description="Inclusive UTC window start (measured_at >= start_date)."),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(description="Exclusive UTC window end (measured_at < end_date)."),
    ] = None,
) -> ResourceUtilizationResponse:
    """Return SQL-aggregated resource telemetry statistics grouped by resource, metric, and unit."""
    return _run_utilization_query(
        utilization_service.get_resource_utilization_overview,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
    )


@router.get(
    "/resource-findings",
    response_model=ResourceFindingsResponse,
    summary="Detect idle, underutilized, overprovisioned, and schedulable cloud resources",
)
def read_resource_findings(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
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
    resource_type: Annotated[
        str | None,
        Query(description="Optional CloudResource.resource_type filter."),
    ] = None,
    classification: Annotated[
        str | None,
        Query(
            description=(
                "Optional finding classification filter "
                "(idle, underutilized, overprovisioned, or scheduling_opportunity)."
            )
        ),
    ] = None,
    start_date: Annotated[
        str | None,
        Query(description="Inclusive UTC window start (measured_at >= start_date)."),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(description="Exclusive UTC window end (measured_at < end_date)."),
    ] = None,
) -> ResourceFindingsResponse:
    """Analyze persisted telemetry in UTC to surface evidence-backed optimization findings."""
    return _run_utilization_query(
        utilization_service.detect_resource_findings,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        classification=classification,
    )


@router.get(
    "/resource-findings/summary",
    response_model=ResourceFindingsSummaryResponse,
    summary="Summarize resource utilization findings by category and currency",
)
def read_resource_findings_summary(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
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
    resource_type: Annotated[
        str | None,
        Query(description="Optional CloudResource.resource_type filter."),
    ] = None,
    classification: Annotated[
        str | None,
        Query(
            description=(
                "Optional finding classification filter "
                "(idle, underutilized, overprovisioned, or scheduling_opportunity)."
            )
        ),
    ] = None,
    start_date: Annotated[
        str | None,
        Query(description="Inclusive UTC window start (measured_at >= start_date)."),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(description="Exclusive UTC window end (measured_at < end_date)."),
    ] = None,
) -> ResourceFindingsSummaryResponse:
    """Return summary counts and currency-explicit associated spending for flagged resources."""
    return _run_utilization_query(
        utilization_service.get_resource_findings_summary,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        classification=classification,
    )
