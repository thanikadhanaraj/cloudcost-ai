from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator


class CloudAccountCreateRequest(BaseModel):
    """Payload for registering a cloud provider account inside an organization."""

    model_config = ConfigDict(extra="forbid")

    provider: Literal["aws", "azure", "gcp"]
    provider_account_id: str = Field(
        ..., min_length=1, max_length=128, examples=["123456789012"]
    )
    name: str = Field(
        ..., min_length=1, max_length=255, examples=["AWS Production"]
    )
    environment: str | None = Field(
        default=None, max_length=50, examples=["production"]
    )

    @field_validator("provider", mode="before")
    @classmethod
    def normalize_provider(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip().lower()
        return value

    @field_validator("provider_account_id", "name")
    @classmethod
    def validate_required_trimmed(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Field must not be empty.")
        return cleaned

    @field_validator("environment")
    @classmethod
    def normalize_environment(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None


class CloudAccountUpdateRequest(BaseModel):
    """Permitted mutable fields on a cloud account (immutable org and provider)."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=255)
    environment: str | None = Field(default=None, max_length=50)
    is_active: bool | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Account name must not be empty.")
        return cleaned

    @field_validator("environment")
    @classmethod
    def normalize_environment(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None


class CloudAccountResponse(BaseModel):
    """Organization-scoped cloud account representation (never stores credentials)."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    organization_id: UUID
    provider: str
    provider_account_id: str
    name: str
    environment: str | None
    is_active: bool
    created_at: datetime
    updated_at: datetime
