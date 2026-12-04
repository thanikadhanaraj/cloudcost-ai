from uuid import UUID

from pydantic import BaseModel


class ValidationErrorItem(BaseModel):
    """Row-numbered validation error summary item."""

    row: int
    field: str
    message: str


class IngestionUploadResponse(BaseModel):
    """Structured batch ingestion result returned by CSV upload endpoints."""

    batch_id: UUID
    organization_id: UUID
    cloud_account_id: UUID
    data_type: str
    provider: str
    status: str
    source_file_name: str
    file_sha256: str
    file_size_bytes: int
    total_rows: int
    inserted_rows: int
    duplicate_rows: int
    error_rows: int
    errors: list[ValidationErrorItem]
    truncated_errors: bool
    error_message: str | None = None
