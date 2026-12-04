from collections.abc import Callable
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status as http_status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import (
    OrganizationAccessContext,
    get_organization_context,
    require_organization_roles,
)
from app.db.session import get_db
from app.schemas.optimization import (
    OptimizationExecutionResponse,
    PersistedRecommendationListResponse,
    PersistedRecommendationResponse,
    RecommendationApproveRequest,
    RecommendationGenerateRequest,
    RecommendationGenerateResponse,
    RecommendationRejectRequest,
    RecommendationSimulateRequest,
)
from app.services import analytics_service, recommendation_service, simulation_service

router = APIRouter(
    prefix="/organizations/{organization_id}/recommendations",
    tags=["Optimization Recommendations"],
)

_T = TypeVar("_T")


def _run_recommendation_op(
    op_fn: Callable[..., _T],
    *,
    internal_error_detail: str,
    **kwargs: object,
) -> _T:
    try:
        return op_fn(**kwargs)
    except analytics_service.AnalyticsValidationError as exc:
        raise HTTPException(
            status_code=http_status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    except (
        analytics_service.AnalyticsFilterNotFoundError,
        recommendation_service.RecommendationNotFoundError,
        simulation_service.ExecutionNotFoundError,
    ) as exc:
        raise HTTPException(
            status_code=http_status.HTTP_404_NOT_FOUND,
            detail=str(exc),
        ) from exc
    except recommendation_service.RecommendationConflictError as exc:
        raise HTTPException(
            status_code=http_status.HTTP_409_CONFLICT,
            detail=str(exc),
        ) from exc
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=http_status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=internal_error_detail,
        ) from exc


@router.post(
    "/generate",
    response_model=RecommendationGenerateResponse,
    summary="Generate and persist deterministic optimization recommendations for an organization",
)
def generate_recommendations(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    payload: RecommendationGenerateRequest | None = None,
) -> RecommendationGenerateResponse:
    """Persist new optimization recommendations and record 'generated' audit log entries."""
    req = payload or RecommendationGenerateRequest()
    return _run_recommendation_op(
        recommendation_service.generate_and_persist_recommendations,
        internal_error_detail="Failed to generate and persist optimization recommendations due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        actor_user_id=context.membership.user_id,
        start_date=req.start_date,
        end_date=req.end_date,
        cloud_account_id=req.cloud_account_id,
        business_project_id=req.business_project_id,
        provider=req.provider,
        resource_type=req.resource_type,
        category=req.category,
        confidence=req.confidence,
        expires_in_days=req.expires_in_days,
    )


@router.get(
    "",
    response_model=PersistedRecommendationListResponse,
    summary="List persisted optimization recommendations for an organization",
)
def list_recommendations(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    status: Annotated[
        str | None,
        Query(description="Optional lifecycle status filter (e.g., pending, approved, rejected, expired, simulated, failed, stale)."),
    ] = None,
    category: Annotated[
        str | None,
        Query(description="Optional recommendation category filter."),
    ] = None,
    source_cloud_account_id: Annotated[
        UUID | None,
        Query(description="Optional source cloud account UUID owned by this organization."),
    ] = None,
    source_business_project_id: Annotated[
        UUID | None,
        Query(description="Optional source business project UUID owned by this organization."),
    ] = None,
    limit: Annotated[
        int,
        Query(ge=1, le=recommendation_service.MAX_LIST_LIMIT, description="Maximum items to return (1-100)."),
    ] = recommendation_service.DEFAULT_LIST_LIMIT,
    offset: Annotated[
        int,
        Query(ge=0, description="Zero-based pagination offset."),
    ] = 0,
) -> PersistedRecommendationListResponse:
    """Return paginated organization-scoped optimization recommendations."""
    return _run_recommendation_op(
        recommendation_service.list_persisted_recommendations,
        internal_error_detail="Failed to retrieve optimization recommendations due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        status_filter=status,
        category_filter=category,
        source_cloud_account_id=source_cloud_account_id,
        source_business_project_id=source_business_project_id,
        limit=limit,
        offset=offset,
    )


@router.get(
    "/{recommendation_id}",
    response_model=PersistedRecommendationResponse,
    summary="Retrieve a single persisted optimization recommendation by ID",
)
def get_recommendation(
    recommendation_id: UUID,
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> PersistedRecommendationResponse:
    """Return one persisted recommendation strictly if it belongs to the verified organization."""
    return _run_recommendation_op(
        recommendation_service.get_persisted_recommendation,
        internal_error_detail="Failed to retrieve optimization recommendation due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        recommendation_id=recommendation_id,
    )


@router.post(
    "/{recommendation_id}/approve",
    response_model=PersistedRecommendationResponse,
    summary="Approve a pending optimization recommendation (Owner/Admin)",
)
def approve_recommendation(
    recommendation_id: UUID,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
    payload: RecommendationApproveRequest | None = None,
) -> PersistedRecommendationResponse:
    """Approve an unexpired pending recommendation without executing or simulating cloud changes."""
    req = payload or RecommendationApproveRequest()
    return _run_recommendation_op(
        recommendation_service.approve_recommendation,
        internal_error_detail="Failed to approve optimization recommendation due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        recommendation_id=recommendation_id,
        actor_user_id=context.membership.user_id,
        reason=req.reason,
    )


@router.post(
    "/{recommendation_id}/reject",
    response_model=PersistedRecommendationResponse,
    summary="Reject a pending optimization recommendation with a mandatory reason (Owner/Admin)",
)
def reject_recommendation(
    recommendation_id: UUID,
    payload: RecommendationRejectRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> PersistedRecommendationResponse:
    """Reject a pending recommendation with an audited decision reason."""
    return _run_recommendation_op(
        recommendation_service.reject_recommendation,
        internal_error_detail="Failed to reject optimization recommendation due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        recommendation_id=recommendation_id,
        actor_user_id=context.membership.user_id,
        reason=payload.reason,
    )


@router.post(
    "/{recommendation_id}/simulate",
    response_model=OptimizationExecutionResponse,
    summary="Run a safe, deterministic simulation for an approved recommendation (Owner/Admin)",
)
def simulate_recommendation(
    recommendation_id: UUID,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
    payload: RecommendationSimulateRequest | None = None,
) -> OptimizationExecutionResponse:
    """Simulate an approved recommendation once without calling or mutating cloud providers."""
    # Payload is validated for extra="forbid" only; approved DB snapshots drive all simulation inputs.
    _ = payload or RecommendationSimulateRequest()
    return _run_recommendation_op(
        simulation_service.simulate_recommendation,
        internal_error_detail="Failed to simulate optimization recommendation due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        recommendation_id=recommendation_id,
        actor_user_id=context.membership.user_id,
    )


@router.get(
    "/{recommendation_id}/execution",
    response_model=OptimizationExecutionResponse,
    summary="Retrieve the simulated execution record for a recommendation",
)
def get_recommendation_execution(
    recommendation_id: UUID,
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> OptimizationExecutionResponse:
    """Return the persisted simulation execution strictly if scoped to the verified organization."""
    return _run_recommendation_op(
        simulation_service.get_recommendation_execution,
        internal_error_detail="Failed to retrieve optimization execution due to an internal error.",
        db=db,
        organization_id=context.organization.id,
        recommendation_id=recommendation_id,
    )
