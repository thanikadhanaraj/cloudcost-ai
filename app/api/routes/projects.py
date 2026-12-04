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
from app.models.business_project import BusinessProject
from app.schemas.business_project import (
    BusinessProjectCreateRequest,
    BusinessProjectResponse,
    BusinessProjectUpdateRequest,
)

router = APIRouter(
    prefix="/organizations/{organization_id}/projects",
    tags=["Business Projects"],
)


def _get_org_project(
    db: Session,
    *,
    organization_id: UUID,
    project_id: UUID,
) -> BusinessProject:
    project = db.scalar(
        select(BusinessProject).where(
            BusinessProject.id == project_id,
            BusinessProject.organization_id == organization_id,
        )
    )
    if project is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Business project not found in this organization.",
        )
    return project


@router.post(
    "",
    response_model=BusinessProjectResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a business project within an organization (Owner/Admin)",
)
def create_business_project(
    payload: BusinessProjectCreateRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> BusinessProjectResponse:
    """Create a tenant-scoped business project with optional currency-aware monthly budget."""
    org_id = context.organization.id

    if db.scalar(
        select(BusinessProject.id).where(
            BusinessProject.organization_id == org_id,
            BusinessProject.name == payload.name,
        )
    ) is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A business project with this name already exists in this organization.",
        )

    if payload.code is not None and (
        db.scalar(
            select(BusinessProject.id).where(
                BusinessProject.organization_id == org_id,
                BusinessProject.code == payload.code,
            )
        )
        is not None
    ):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="A business project with this code already exists in this organization.",
        )

    project = BusinessProject(
        organization_id=org_id,
        name=payload.name,
        code=payload.code,
        description=payload.description,
        monthly_budget_amount=payload.monthly_budget_amount,
        budget_currency=payload.budget_currency,
        is_active=True,
    )
    db.add(project)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Business project conflicts with an existing record in this organization.",
        ) from exc

    db.refresh(project)
    return BusinessProjectResponse.model_validate(project)


@router.get(
    "",
    response_model=list[BusinessProjectResponse],
    summary="List business projects belonging to an organization",
)
def list_business_projects(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> list[BusinessProjectResponse]:
    """Return all business projects (active and archived) for the verified organization."""
    projects = db.scalars(
        select(BusinessProject)
        .where(BusinessProject.organization_id == context.organization.id)
        .order_by(BusinessProject.created_at.asc())
    ).all()
    return [BusinessProjectResponse.model_validate(project) for project in projects]


@router.get(
    "/{project_id}",
    response_model=BusinessProjectResponse,
    summary="Retrieve a single business project in an organization",
)
def get_business_project(
    project_id: UUID,
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> BusinessProjectResponse:
    """Return one business project strictly if it belongs to the verified organization."""
    project = _get_org_project(
        db,
        organization_id=context.organization.id,
        project_id=project_id,
    )
    return BusinessProjectResponse.model_validate(project)


@router.patch(
    "/{project_id}",
    response_model=BusinessProjectResponse,
    summary="Update or archive a business project (Owner/Admin)",
)
def update_business_project(
    project_id: UUID,
    payload: BusinessProjectUpdateRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner", "admin")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> BusinessProjectResponse:
    """Update business project attributes, monthly budget/currency, or archive via is_active=false."""
    org_id = context.organization.id
    project = _get_org_project(
        db,
        organization_id=org_id,
        project_id=project_id,
    )

    fields_set = payload.model_fields_set
    if "name" in fields_set:
        if payload.name is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="Project name cannot be null.",
            )
        project.name = payload.name
    if "code" in fields_set:
        project.code = payload.code
    if "description" in fields_set:
        project.description = payload.description
    if "is_active" in fields_set:
        if payload.is_active is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="is_active cannot be null.",
            )
        project.is_active = payload.is_active

    effective_amount = (
        payload.monthly_budget_amount
        if "monthly_budget_amount" in fields_set
        else project.monthly_budget_amount
    )
    effective_currency = (
        payload.budget_currency
        if "budget_currency" in fields_set
        else project.budget_currency
    )
    if (effective_amount is None) != (effective_currency is None):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="monthly_budget_amount and budget_currency must either both be set or both be null.",
        )
    project.monthly_budget_amount = effective_amount
    project.budget_currency = effective_currency

    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Business project name or code conflicts with an existing project in this organization.",
        ) from exc

    db.refresh(project)
    return BusinessProjectResponse.model_validate(project)
