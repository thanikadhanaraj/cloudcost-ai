from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class RowValidationError:
    """Structured, row-numbered validation error without sensitive payload data."""

    row: int
    field: str
    message: str


class IngestionError(Exception):
    """Base exception for CSV ingestion validation and normalization errors."""


class EmptyCSVError(IngestionError):
    """Raised when an uploaded CSV contains no header or no data rows."""


class MalformedCSVError(IngestionError):
    """Raised when CSV syntax, encoding, or column structure is malformed."""


class UnsupportedProviderError(IngestionError):
    """Raised when a cloud provider code is unsupported."""


class ProviderMismatchError(IngestionError):
    """Raised when CSV headers or declared provider conflict with the cloud account."""


class MissingRequiredColumnsError(IngestionError):
    """Raised when required CSV columns are missing or mapping headers are ambiguous."""


class FileSizeLimitExceededError(IngestionError):
    """Raised when an uploaded CSV file exceeds the configured maximum size."""


class IngestionAuthorizationError(IngestionError):
    """Raised when organization, uploader role, or account ownership checks fail."""


class IngestionPersistenceError(IngestionError):
    """Raised when database persistence fails and the batch transaction rolls back."""

    def __init__(self, message: str, *, batch_id: UUID | None = None) -> None:
        super().__init__(message)
        self.batch_id = batch_id
