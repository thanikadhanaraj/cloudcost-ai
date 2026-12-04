from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.security import decode_access_token
from app.db.session import get_db
from app.models.organization import Organization
from app.models.organization_membership import OrganizationMembership
from app.models.user import User

oauth2_scheme = OAuth2PasswordBearer(
    tokenUrl="/auth/token",
    description="JWT Bearer access token obtained from /auth/token or /auth/login.",
)


@dataclass(frozen=True, slots=True)
class OrganizationAccessContext:
    """Verified organization workspace and active user membership."""

    organization: Organization
    membership: OrganizationMembership


def _credentials_exception(detail: str = "Could not validate authentication credentials.") -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=detail,
        headers={"WWW-Authenticate": "Bearer"},
    )


def get_current_user(
    token: Annotated[str, Depends(oauth2_scheme)],
    db: Annotated[Session, Depends(get_db)],
) -> User:
    """Decode Bearer JWT and return the active authenticated User."""
    try:
        user_id = decode_access_token(token)
    except ValueError as exc:
        raise _credentials_exception() from exc

    user = db.get(User, user_id)
    if user is None or not user.is_active:
        raise _credentials_exception()
    return user


def get_organization_context(
    organization_id: UUID,
    current_user: Annotated[User, Depends(get_current_user)],
    db: Annotated[Session, Depends(get_db)],
) -> OrganizationAccessContext:
    """Verify the authenticated user belongs to an active organization."""
    row = db.execute(
        select(Organization, OrganizationMembership)
        .join(
            OrganizationMembership,
            OrganizationMembership.organization_id == Organization.id,
        )
        .where(
            Organization.id == organization_id,
            Organization.is_active.is_(True),
            OrganizationMembership.user_id == current_user.id,
        )
    ).first()

    if row is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Access denied for this organization.",
        )

    organization, membership = row
    return OrganizationAccessContext(
        organization=organization,
        membership=membership,
    )


def require_organization_roles(
    *allowed_roles: str,
) -> Callable[..., OrganizationAccessContext]:
    """Build a dependency requiring one of the allowed organization roles."""

    def _dependency(
        context: Annotated[OrganizationAccessContext, Depends(get_organization_context)],
    ) -> OrganizationAccessContext:
        if context.membership.role not in allowed_roles:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Insufficient organization role permissions.",
            )
        return context

    return _dependency
