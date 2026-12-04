from collections.abc import Callable
from typing import Annotated, TypeVar
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, status
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import OrganizationAccessContext, get_organization_context
from app.db.session import get_db
from app.schemas.anomaly import AnomaliesResponse, AnomalySummaryResponse
from app.services import analytics_service, anomaly_service

router = APIRouter(
    prefix="/organizations/{organization_id}/analytics",
    tags=["Cost Anomalies"],
)

_T = TypeVar("_T")


def _execute_anomaly_query(
    query_fn: Callable[..., _T],
    *,
    db: Session,
    organization_id: UUID,
    start_date: str | None,
    end_date: str | None,
    cloud_account_id: UUID | None,
    business_project_id: UUID | None,
    provider: str | None,
    currency: str | None,
    severity: str | None,
) -> _T:
    try:
        return query_fn(
            db,
            organization_id=organization_id,
            start_date=start_date,
            end_date=end_date,
            cloud_account_id=cloud_account_id,
            business_project_id=business_project_id,
            provider=provider,
            currency=currency,
            severity=severity,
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
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to compute cost anomalies due to an internal error.",
        ) from exc


@router.get(
    "/anomalies",
    response_model=AnomaliesResponse,
    summary="Detect statistical cost anomalies across organization, account, project, and service scopes",
)
def read_cost_anomalies(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    start_date: Annotated[
        str | None,
        Query(
            description="Inclusive observation start date/timestamp in UTC (start_date >=)."
        ),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(
            description="Exclusive observation end date/timestamp in UTC (< end_date)."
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
        Query(description="Optional 3-letter ISO 4217 currency code (e.g., USD, INR)."),
    ] = None,
    severity: Annotated[
        str | None,
        Query(description="Optional severity filter (low, medium, high, or critical)."),
    ] = None,
) -> AnomaliesResponse:
    """Detect daily spending spikes against historical Median/MAD baselines in UTC."""
    return _execute_anomaly_query(
        anomaly_service.detect_cost_anomalies,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        currency=currency,
        severity=severity,
    )


@router.get(
    "/anomalies/summary",
    response_model=AnomalySummaryResponse,
    summary="Summarize detected cost anomalies by severity, scope, and currency",
)
def read_cost_anomaly_summary(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
    start_date: Annotated[
        str | None,
        Query(
            description="Inclusive observation start date/timestamp in UTC (start_date >=)."
        ),
    ] = None,
    end_date: Annotated[
        str | None,
        Query(
            description="Exclusive observation end date/timestamp in UTC (< end_date)."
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
        Query(description="Optional 3-letter ISO 4217 currency code (e.g., USD, INR)."),
    ] = None,
    severity: Annotated[
        str | None,
        Query(description="Optional severity filter (low, medium, high, or critical)."),
    ] = None,
) -> AnomalySummaryResponse:
    """Return severity, scope, and currency-explicit summary counts for detected cost anomalies."""
    return _execute_anomaly_query(
        anomaly_service.get_anomaly_summary,
        db=db,
        organization_id=context.organization.id,
        start_date=start_date,
        end_date=end_date,
        cloud_account_id=cloud_account_id,
        business_project_id=business_project_id,
        provider=provider,
        currency=currency,
        severity=severity,
    )
