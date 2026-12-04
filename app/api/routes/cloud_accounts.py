from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.deps import (
    OrganizationAccessContext,
    get_organization_context,
    require_organization_roles,
)
from app.db.session import get_db
from app.models.cloud_account import CloudAccount
from app.schemas.cloud_account import (
    CloudAccountCreateRequest,
    CloudAccountResponse,
    CloudAccountUpdateRequest,
)

router = APIRouter(
    prefix="/organizations/{organization_id}/cloud-accounts",
    tags=["Cloud Accounts"],
)


def _get_org_cloud_account(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
) -> CloudAccount:
    account = db.scalar(
        select(CloudAccount).where(
            CloudAccount.id == cloud_account_id,
            CloudAccount.organization_id == organization_id,
        )
    )
    if account is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Cloud account not found in this organization.",
        )
    return account


@router.post(
    "",
    response_model=CloudAccountResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Register a cloud account within an organization (Owner/Admin)",
)
def create_cloud_account(
    payload: CloudAccountCreateRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> CloudAccountResponse:
    """Create a cloud account record for AWS, Azure, or GCP without storing credentials."""
    org_id = context.organization.id

    duplicate_account = db.scalar(
        select(CloudAccount.id).where(
            CloudAccount.organization_id == org_id,
            CloudAccount.provider == payload.provider,
            CloudAccount.provider_account_id == payload.provider_account_id,
        )
    )
    if duplicate_account is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A cloud account with this provider and account identifier already exists in this organization.",
        )

    duplicate_name = db.scalar(
        select(CloudAccount.id).where(
            CloudAccount.organization_id == org_id,
            CloudAccount.name == payload.name,
        )
    )
    if duplicate_name is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A cloud account with this display name already exists in this organization.",
        )

    account = CloudAccount(
        organization_id=org_id,
        provider=payload.provider,
        provider_account_id=payload.provider_account_id,
        name=payload.name,
        environment=payload.environment,
        is_active=True,
    )
    db.add(account)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cloud account conflicts with an existing record in this organization.",
        ) from exc

    db.refresh(account)
    return CloudAccountResponse.model_validate(account)


@router.get(
    "",
    response_model=list[CloudAccountResponse],
    summary="List cloud accounts belonging to an organization",
)
def list_cloud_accounts(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> list[CloudAccountResponse]:
    """Return all cloud accounts owned by the verified organization."""
    accounts = db.scalars(
        select(CloudAccount)
        .where(CloudAccount.organization_id == context.organization.id)
        .order_by(CloudAccount.created_at.asc())
    ).all()
    return [CloudAccountResponse.model_validate(acc) for acc in accounts]


@router.get(
    "/{cloud_account_id}",
    response_model=CloudAccountResponse,
    summary="Retrieve a single cloud account in an organization",
)
def get_cloud_account(
    cloud_account_id: UUID,
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> CloudAccountResponse:
    """Return one cloud account strictly if it belongs to the verified organization."""
    account = _get_org_cloud_account(
        db,
        organization_id=context.organization.id,
        cloud_account_id=cloud_account_id,
    )
    return CloudAccountResponse.model_validate(account)


@router.patch(
    "/{cloud_account_id}",
    response_model=CloudAccountResponse,
    summary="Update a cloud account's display metadata or active status (Owner/Admin)",
)
def update_cloud_account(
    cloud_account_id: UUID,
    payload: CloudAccountUpdateRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> CloudAccountResponse:
    """Update permitted display fields and active status without changing org or provider identity."""
    org_id = context.organization.id
    account = _get_org_cloud_account(
        db,
        organization_id=org_id,
        cloud_account_id=cloud_account_id,
    )

    fields_set = payload.model_fields_set
    if "name" in fields_set:
        if payload.name is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Account name cannot be null.",
            )
        account.name = payload.name
    if "environment" in fields_set:
        account.environment = payload.environment
    if "is_active" in fields_set:
        if payload.is_active is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="is_active cannot be null.",
            )
        account.is_active = payload.is_active

    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A cloud account with this display name already exists in this organization.",
        ) from exc

    db.refresh(account)
    return CloudAccountResponse.model_validate(account)
