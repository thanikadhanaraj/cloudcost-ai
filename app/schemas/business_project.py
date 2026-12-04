from datetime import datetime
from decimal import Decimal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.ingestion.validators import validate_currency

_MAX_BUDGET_ABS = Decimal("1000000000000")  # 12 integer digits for NUMERIC(14, 2)


def _validate_budget_amount(value: Decimal | None) -> Decimal | None:
    if value is None:
        return None
    if not value.is_finite():
        raise ValueError("monthly_budget_amount must be a finite decimal number.")
    if value < Decimal("0"):
        raise ValueError("monthly_budget_amount must be greater than or equal to 0.")
    quantized = value.quantize(Decimal("0.01"))
    if abs(quantized) >= _MAX_BUDGET_ABS:
        raise ValueError("monthly_budget_amount exceeds NUMERIC(14, 2) range.")
    return quantized


def _validate_optional_currency(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    if not cleaned:
        return None
    return validate_currency(cleaned)


class BusinessProjectCreateRequest(BaseModel):
    """Payload for creating a business project inside an organization."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., min_length=1, max_length=255, examples=["Checkout API"])
    code: str | None = Field(default=None, max_length=64, examples=["CHK-01"])
    description: str | None = Field(default=None)
    monthly_budget_amount: Decimal | None = Field(default=None, examples=["2500.00"])
    budget_currency: str | None = Field(default=None, examples=["USD"])

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str) -> str:
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Project name must not be empty.")
        return cleaned

    @field_validator("code", "description")
    @classmethod
    def normalize_optional_text_field(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("monthly_budget_amount")
    @classmethod
    def validate_budget_amount(cls, value: Decimal | None) -> Decimal | None:
        return _validate_budget_amount(value)

    @field_validator("budget_currency")
    @classmethod
    def validate_budget_currency(cls, value: str | None) -> str | None:
        return _validate_optional_currency(value)

    @model_validator(mode="after")
    def validate_budget_pair(self) -> "BusinessProjectCreateRequest":
        has_amount = self.monthly_budget_amount is not None
        has_currency = self.budget_currency is not None
        if has_amount != has_currency:
            raise ValueError(
                "monthly_budget_amount and budget_currency must either both be set or both be null."
            )
        return self


class BusinessProjectUpdateRequest(BaseModel):
    """Payload for updating or archiving a business project."""

    model_config = ConfigDict(extra="forbid")

    name: str | None = Field(default=None, min_length=1, max_length=255)
    code: str | None = Field(default=None, max_length=64)
    description: str | None = None
    monthly_budget_amount: Decimal | None = None
    budget_currency: str | None = None
    is_active: bool | None = None

    @field_validator("name")
    @classmethod
    def validate_name(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        if not cleaned:
            raise ValueError("Project name must not be empty.")
        return cleaned

    @field_validator("code", "description")
    @classmethod
    def normalize_optional_text_field(cls, value: str | None) -> str | None:
        if value is None:
            return None
        cleaned = value.strip()
        return cleaned if cleaned else None

    @field_validator("monthly_budget_amount")
    @classmethod
    def validate_budget_amount(cls, value: Decimal | None) -> Decimal | None:
        return _validate_budget_amount(value)

    @field_validator("budget_currency")
    @classmethod
    def validate_budget_currency(cls, value: str | None) -> str | None:
        return _validate_optional_currency(value)


class BusinessProjectResponse(BaseModel):
    """Organization-scoped business project representation."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    organization_id: UUID
    name: str
    code: str | None
    description: str | None
    monthly_budget_amount: Decimal | None
    budget_currency: str | None
    is_active: bool
    created_at: datetime
    updated_at: datetime
