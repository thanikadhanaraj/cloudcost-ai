import re
import secrets
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Response, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.api.deps import (
    OrganizationAccessContext,
    get_current_user,
    get_organization_context,
    require_organization_roles,
)
from app.db.session import get_db
from app.models.organization import Organization
from app.models.organization_membership import OrganizationMembership
from app.models.user import User
from app.schemas.organization import (
    OrganizationCreateRequest,
    OrganizationMemberResponse,
    OrganizationMemberRoleUpdateRequest,
    OrganizationResponse,
)

router = APIRouter(prefix="/organizations", tags=["Organizations"])


def _slugify_name(name: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", name.strip().lower()).strip("-")
    if not base:
        base = "workspace"
    return base[:90]


def _resolve_unique_slug(db: Session, name: str, explicit_slug: str | None) -> str:
    if explicit_slug is not None:
        existing = db.scalar(
            select(Organization.id).where(Organization.slug == explicit_slug)
        )
        if existing is not None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="An organization with this slug already exists.",
            )
        return explicit_slug

    candidate = _slugify_name(name)
    existing = db.scalar(select(Organization.id).where(Organization.slug == candidate))
    if existing is None:
        return candidate
    for _ in range(5):
        suffix = secrets.token_hex(3)
        numbered = f"{candidate[: 100 - len(suffix) - 1]}-{suffix}"
        if db.scalar(select(Organization.id).where(Organization.slug == numbered)) is None:
            return numbered
    raise HTTPException(
        status_code=status.HTTP_409_CONFLICT,
        detail="Could not allocate a unique organization slug; please provide one explicitly.",
    )


def _guard_final_active_owner(
    db: Session,
    *,
    organization_id: UUID,
    target_membership: OrganizationMembership,
    target_user_active: bool,
) -> None:
    """Prevent demotion or removal of the last active owner in an organization."""
    if target_membership.role != "owner" or not target_user_active:
        return

    active_owner_ids = db.scalars(
        select(OrganizationMembership.id)
        .join(User, User.id == OrganizationMembership.user_id)
        .where(
            OrganizationMembership.organization_id == organization_id,
            OrganizationMembership.role == "owner",
            User.is_active.is_(True),
        )
        .with_for_update()
    ).all()
    if len(active_owner_ids) <= 1:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cannot demote or remove the final active organization owner.",
        )


@router.post(
    "",
    response_model=OrganizationResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new organization workspace with initial owner membership",
)
def create_organization(
    payload: OrganizationCreateRequest,
    current_user: Annotated[User, Depends(get_current_user)],
    db: Annotated[Session, Depends(get_db)],
) -> OrganizationResponse:
    """Create an active organization and assign the creator as its initial owner."""
    slug = _resolve_unique_slug(db, payload.name, payload.slug)
    organization = Organization(
        name=payload.name,
        slug=slug,
        is_active=True,
    )
    db.add(organization)
    db.flush()

    membership = OrganizationMembership(
        organization_id=organization.id,
        user_id=current_user.id,
        role="owner",
    )
    db.add(membership)
    try:
        db.commit()
    except IntegrityError as exc:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="An organization with this slug already exists.",
        ) from exc

    db.refresh(organization)
    return OrganizationResponse(
        id=organization.id,
        name=organization.name,
        slug=organization.slug,
        is_active=organization.is_active,
        role=membership.role,
        created_at=organization.created_at,
    )


@router.get(
    "",
    response_model=list[OrganizationResponse],
    summary="List organizations accessible to the authenticated user",
)
def list_my_organizations(
    current_user: Annotated[User, Depends(get_current_user)],
    db: Annotated[Session, Depends(get_db)],
) -> list[OrganizationResponse]:
    """Return all active organizations where the authenticated user holds a membership."""
    rows = db.execute(
        select(Organization, OrganizationMembership.role)
        .join(
            OrganizationMembership,
            OrganizationMembership.organization_id == Organization.id,
        )
        .where(
            OrganizationMembership.user_id == current_user.id,
            Organization.is_active.is_(True),
        )
        .order_by(Organization.created_at.asc())
    ).all()
    return [
        OrganizationResponse(
            id=org.id,
            name=org.name,
            slug=org.slug,
            is_active=org.is_active,
            role=role,
            created_at=org.created_at,
        )
        for org, role in rows
    ]


@router.get(
    "/{organization_id}/members",
    response_model=list[OrganizationMemberResponse],
    summary="List members of an organization",
)
def list_organization_members(
    context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    db: Annotated[Session, Depends(get_db)],
) -> list[OrganizationMemberResponse]:
    """Return members belonging strictly to the verified organization."""
    rows = db.execute(
        select(OrganizationMembership, User)
        .join(User, User.id == OrganizationMembership.user_id)
        .where(OrganizationMembership.organization_id == context.organization.id)
        .order_by(OrganizationMembership.created_at.asc())
    ).all()
    return [
        OrganizationMemberResponse(
            membership_id=membership.id,
            user_id=user.id,
            email=user.email,
            full_name=user.full_name,
            role=membership.role,
            is_active=user.is_active,
            created_at=membership.created_at,
        )
        for membership, user in rows
    ]


@router.patch(
    "/{organization_id}/members/{member_user_id}",
    response_model=OrganizationMemberResponse,
    summary="Update an organization member role (Owner only)",
)
def update_member_role(
    member_user_id: UUID,
    payload: OrganizationMemberRoleUpdateRequest,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> OrganizationMemberResponse:
    """Update a member role while preventing demotion of the final active owner."""
    row = db.execute(
        select(OrganizationMembership, User)
        .join(User, User.id == OrganizationMembership.user_id)
        .where(
            OrganizationMembership.organization_id == context.organization.id,
            OrganizationMembership.user_id == member_user_id,
        )
    ).first()
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization membership not found.",
        )

    membership, user = row
    if payload.role != "owner":
        _guard_final_active_owner(
            db,
            organization_id=context.organization.id,
            target_membership=membership,
            target_user_active=user.is_active,
        )

    membership.role = payload.role
    db.commit()
    db.refresh(membership)
    return OrganizationMemberResponse(
        membership_id=membership.id,
        user_id=user.id,
        email=user.email,
        full_name=user.full_name,
        role=membership.role,
        is_active=user.is_active,
        created_at=membership.created_at,
    )


@router.delete(
    "/{organization_id}/members/{member_user_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Remove a member from an organization (Owner only)",
)
def remove_organization_member(
    member_user_id: UUID,
    context: Annotated[
        OrganizationAccessContext,
        Depends(require_organization_roles("owner")),
    ],
    db: Annotated[Session, Depends(get_db)],
) -> Response:
    """Remove a member while preventing removal of the final active owner."""
    row = db.execute(
        select(OrganizationMembership, User)
        .join(User, User.id == OrganizationMembership.user_id)
        .where(
            OrganizationMembership.organization_id == context.organization.id,
            OrganizationMembership.user_id == member_user_id,
        )
    ).first()
    if row is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Organization membership not found.",
        )

    membership, user = row
    _guard_final_active_owner(
        db,
        organization_id=context.organization.id,
        target_membership=membership,
        target_user_active=user.is_active,
    )

    db.delete(membership)
    db.commit()
    return Response(status_code=status.HTTP_204_NO_CONTENT)
