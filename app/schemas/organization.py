import re
from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

_SLUG_RE = re.compile(r"^[a-z0-9]+(?:-[a-z0-9]+)*$")


class OrganizationCreateRequest(BaseModel):
    """Payload for creating a new organization workspace."""

    name: str = Field(..., min_length=1, max_length=255, examples=["Acme Cloud Ops"])
    slug: str | None = Field(default=None, min_length=1, max_length=100, examples=["acme-cloud-ops"])

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Organization name must not be empty.")
        return cleaned

    @field_validator("slug")
    @classmethod
    def validate_slug(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip().lower()
        if not cleaned:
            return None
        if len(cleaned) > 100 or not _SLUG_RE.match(cleaned):
            raise ValueError(
                "Slug must contain lowercase letters, numbers, and single hyphens only."
            )
        return cleaned


class OrganizationResponse(BaseModel):
    """Organization workspace accessible to the authenticated user."""

    id: UUID
    name: str
    slug: str
    is_active: bool
    role: str
    created_at: datetime


class OrganizationMemberResponse(BaseModel):
    """Member entry for an organization."""

    membership_id: UUID
    user_id: UUID
    email: str
    full_name: str
    role: str
    is_active: bool
    created_at: datetime


class OrganizationMemberRoleUpdateRequest(BaseModel):
    """Payload for updating a member's organization role."""

    role: Literal["owner", "admin", "member"]
