from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import OrganizationAccessContext, get_organization_context
from app.db.session import get_db
from app.schemas.optimization import OptimizationAuditLogListResponse
from app.services import analytics_service, recommendation_service

router = APIRouter(
    prefix="/organizations/{organization_id}/audit-logs",
    tags=["Optimization Audit Logs"],
)


@router.get(
    "",
    response_model=OptimizationAuditLogListResponse,
    summary="List immutable optimization audit history for an organization",
)
def list_organization_audit_logs(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    page: Annotated[
        int,
        Query(ge=1, description="1-based page number."),
    ] = 1,
    page_size: Annotated[
        int,
        Query(
            ge=1,
            le=recommendation_service.MAX_LIST_LIMIT,
            description="Number of audit records per page (1-100).",
        ),
    ] = recommendation_service.DEFAULT_LIST_LIMIT,
    event_type: Annotated[
        str | None,
        Query(description="Optional audit event type filter."),
    ] = None,
    recommendation_id: Annotated[
        UUID | None,
        Query(description="Optional recommendation UUID filter."),
    ] = None,
    execution_id: Annotated[
        UUID | None,
        Query(description="Optional execution UUID filter."),
    ] = None,
    start_date: Annotated[
        str | None,
        Query(description="Optional inclusive UTC start date or timestamp (created_at >= start_date)."),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(description="Optional inclusive UTC end date or timestamp (created_at <= end_date)."),
    ] = None,
) -> OptimizationAuditLogListResponse:
    """Return read-only, paginated optimization audit logs strictly scoped to the verified organization."""
    try:
        return recommendation_service.list_audit_logs(
            db,
            organization_id=context.organization.id,
            page=page,
            page_size=page_size,
            event_type=event_type,
            recommendation_id=recommendation_id,
            execution_id=execution_id,
            start_date=start_date,
            end_date=end_date,
        )
    except analytics_service.AnalyticsValidationError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail=str(exc),
        ) from exc
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to retrieve optimization audit history due to an internal error.",
        ) from exc
