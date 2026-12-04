from collections.abc import Callable
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Depends, File, HTTPException, Query, UploadFile, status
from fastapi.responses import JSONResponse
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.api.deps import (
    OrganizationAccessContext,
    require_organization_roles,
)
from app.core.config import settings
from app.db.session import get_db
from app.ingestion.exceptions import (
    EmptyCSVError,
    FileSizeLimitExceededError,
    IngestionAuthorizationError,
    IngestionPersistenceError,
    MalformedCSVError,
    MissingRequiredColumnsError,
    ProviderMismatchError,
    UnsupportedProviderError,
)
from app.models.cloud_account import CloudAccount
from app.schemas.ingestion import IngestionUploadResponse, ValidationErrorItem
from app.services import ingestion_service

router = APIRouter(
    prefix="/organizations/{organization_id}/cloud-accounts/{cloud_account_id}/ingestion",
    tags=["Ingestion"],
)

_UPLOAD_ERROR_RESPONSES: dict[int | str, dict[str, Any]] = {
    400: {"description": "Malformed CSV, empty CSV, missing required columns, or provider mismatch."},
    401: {"description": "Missing or invalid JWT bearer token."},
    403: {"description": "Caller is not an active Owner/Admin of the selected organization."},
    404: {"description": "Cloud account does not exist or does not belong to the organization."},
    413: {"description": "Uploaded CSV exceeds maximum configured file size."},
    422: {"description": "CSV row-level validation failed; returns structured validation summary."},
    500: {"description": "Internal persistence failure; batch marked failed with zero rows persisted."},
}


def _to_upload_response(
    result: ingestion_service.IngestionServiceResult,
) -> IngestionUploadResponse:
    return IngestionUploadResponse(
        batch_id=result.batch_id,
        organization_id=result.organization_id,
        cloud_account_id=result.cloud_account_id,
        data_type=result.data_type,
        provider=result.provider,
        status=result.status,
        source_file_name=result.source_file_name,
        file_sha256=result.file_sha256,
        file_size_bytes=result.file_size_bytes,
        total_rows=result.total_rows,
        inserted_rows=result.inserted_rows,
        duplicate_rows=result.duplicate_rows,
        error_rows=result.error_rows,
        errors=[
            ValidationErrorItem(row=err.row, field=err.field, message=err.message)
            for err in result.errors
        ],
        truncated_errors=result.truncated_errors,
        error_message=result.error_message,
    )


def _handle_csv_upload(
    *,
    service_fn: Callable[..., ingestion_service.IngestionServiceResult],
    context: OrganizationAccessContext,
    cloud_account_id: UUID,
    file: UploadFile,
    declared_provider: str | None,
    db: Session,
) -> IngestionUploadResponse | JSONResponse:
    organization_id = context.organization.id
    uploaded_by_user_id = context.membership.user_id

    account_id = db.scalar(
        select(CloudAccount.id).where(
            CloudAccount.id == cloud_account_id,
            CloudAccount.organization_id == organization_id,
            CloudAccount.is_active.is_(True),
        )
    )
    if account_id is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Cloud account not found in this organization.",
        )

    try:
        if (
            file.size is not None
            and file.size > settings.INGESTION_MAX_FILE_SIZE_BYTES
        ):
            raise FileSizeLimitExceededError(
                f"Uploaded CSV exceeds maximum allowed size of "
                f"{settings.INGESTION_MAX_FILE_SIZE_BYTES} bytes."
            )

        file.file.seek(0)
        result = service_fn(
            db,
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            uploaded_by_user_id=uploaded_by_user_id,
            source_file_name=file.filename or "upload.csv",
            file_stream=file.file,
            declared_provider=declared_provider,
        )
    except FileSizeLimitExceededError as exc:
        raise HTTPException(
            status_code=status.HTTP_413_CONTENT_TOO_LARGE,
            detail=str(exc),
        ) from exc
    except IngestionAuthorizationError as exc:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=str(exc),
        ) from exc
    except (
        EmptyCSVError,
        MalformedCSVError,
        MissingRequiredColumnsError,
        ProviderMismatchError,
        UnsupportedProviderError,
    ) as exc:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(exc),
        ) from exc
    except (IngestionPersistenceError, SQLAlchemyError) as exc:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="CSV ingestion failed due to an internal persistence error.",
        ) from exc
    finally:
        file.file.close()

    response_payload = _to_upload_response(result)
    if result.status == "failed":
        return JSONResponse(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            content=response_payload.model_dump(mode="json"),
        )
    return response_payload


@router.post(
    "/billing",
    response_model=IngestionUploadResponse,
    status_code=status.HTTP_201_CREATED,
    responses=_UPLOAD_ERROR_RESPONSES,
    summary="Upload a cloud billing CSV for an organization cloud account (Owner/Admin)",
)
def upload_billing_csv(
    cloud_account_id: UUID,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
    file: Annotated[UploadFile, File(description="Cloud billing CSV export file.")],
    declared_provider: Annotated[
        str | None,
        Query(description="Optional expected cloud provider (aws, azure, gcp)."),
    ] = None,
) -> IngestionUploadResponse | JSONResponse:
    """Validate, normalize, and persist a billing CSV upload into PostgreSQL."""
    return _handle_csv_upload(
        service_fn=ingestion_service.ingest_billing_csv,
        context=context,
        cloud_account_id=cloud_account_id,
        file=file,
        declared_provider=declared_provider,
        db=db,
    )


@router.post(
    "/utilization",
    response_model=IngestionUploadResponse,
    status_code=status.HTTP_201_CREATED,
    responses=_UPLOAD_ERROR_RESPONSES,
    summary="Upload a resource utilization CSV for an organization cloud account (Owner/Admin)",
)
def upload_utilization_csv(
    cloud_account_id: UUID,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
    file: Annotated[UploadFile, File(description="Cloud resource utilization CSV export file.")],
    declared_provider: Annotated[
        str | None,
        Query(description="Optional expected cloud provider (aws, azure, gcp)."),
    ] = None,
) -> IngestionUploadResponse | JSONResponse:
    """Validate, normalize, and persist a utilization CSV upload into PostgreSQL."""
    return _handle_csv_upload(
        service_fn=ingestion_service.ingest_utilization_csv,
        context=context,
        cloud_account_id=cloud_account_id,
        file=file,
        declared_provider=declared_provider,
        db=db,
    )
