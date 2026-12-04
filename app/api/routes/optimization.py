from collections.abc import Callable
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import OrganizationAccessContext, get_organization_context
from app.db.session import get_db
from app.schemas.optimization import (
    CrossProjectOpportunitiesResponse,
    OptimizationRecommendationsResponse,
    OptimizationSummaryResponse,
)
from app.services import analytics_service, optimization_service

router = APIRouter(
    prefix="/organizations/{organization_id}/optimization",
    tags=["Optimization & Savings"],
)

_T = TypeVar("_T")


def _run_optimization(query_fn: Callable[..., _T], **kwargs: object) -> _T:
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
            detail="Failed to compute optimization recommendations due to an internal error.",
        ) from exc


@router.get(
    "/recommendations",
    response_model=OptimizationRecommendationsResponse,
    summary="Generate evidence-backed same-project and cross-project optimization recommendations",
)
def read_optimization_recommendations(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    cloud_account_id: Annotated[UUID | None, Query()] = None,
    business_project_id: Annotated[UUID | None, Query()] = None,
    provider: Annotated[str | None, Query()] = None,
    resource_type: Annotated[str | None, Query()] = None,
    category: Annotated[str | None, Query()] = None,
    confidence: Annotated[str | None, Query()] = None,
    start_date: Annotated[str | None, Query()] = None,
    end_date: Annotated[str | None, Query()] = None,
) -> OptimizationRecommendationsResponse:
    """Return read-only recommendations with potential savings estimates and verification steps."""
    return _run_optimization(
        optimization_service.generate_optimization_recommendations,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        category=category,
        confidence=confidence,
    )


@router.get(
    "/recommendations/summary",
    response_model=OptimizationSummaryResponse,
    summary="Summarize optimization recommendations and potential portfolio savings by currency",
)
def read_optimization_summary(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    cloud_account_id: Annotated[UUID | None, Query()] = None,
    business_project_id: Annotated[UUID | None, Query()] = None,
    provider: Annotated[str | None, Query()] = None,
    resource_type: Annotated[str | None, Query()] = None,
    category: Annotated[str | None, Query()] = None,
    confidence: Annotated[str | None, Query()] = None,
    start_date: Annotated[str | None, Query()] = None,
    end_date: Annotated[str | None, Query()] = None,
) -> OptimizationSummaryResponse:
    """Return deduplicated portfolio savings summary grouped by currency."""
    return _run_optimization(
        optimization_service.get_optimization_summary,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        category=category,
        confidence=confidence,
    )


@router.get(
    "/cross-project-opportunities",
    response_model=CrossProjectOpportunitiesResponse,
    summary="Evaluate cross-project capacity reuse opportunities within the organization",
)
def read_cross_project_opportunities(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    cloud_account_id: Annotated[UUID | None, Query()] = None,
    business_project_id: Annotated[UUID | None, Query()] = None,
    provider: Annotated[str | None, Query()] = None,
    resource_type: Annotated[str | None, Query()] = None,
    confidence: Annotated[str | None, Query()] = None,
    start_date: Annotated[str | None, Query()] = None,
    end_date: Annotated[str | None, Query()] = None,
) -> CrossProjectOpportunitiesResponse:
    """Return compatible and verification-pending cross-project matches plus rejected candidates."""
    return _run_optimization(
        optimization_service.get_cross_project_opportunities,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        resource_type=resource_type,
        confidence=confidence,
    )
