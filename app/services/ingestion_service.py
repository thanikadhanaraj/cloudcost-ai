from __future__ import annotations

import hashlib
import io
import itertools
import posixpath
import tempfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import IO, Any, BinaryIO
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from app.core.config import settings
from app.ingestion.exceptions import (
    FileSizeLimitExceededError,
    IngestionAuthorizationError,
    IngestionError,
    IngestionPersistenceError,
    ProviderMismatchError,
)
from app.ingestion.mappings import ProviderMappingProfile
from app.ingestion.normalizers import (
    IngestionValidationResult,
    NormalizedBillingRecord,
    NormalizedUtilizationMetric,
    iter_billing_csv,
    iter_utilization_csv,
    validate_billing_csv_stream,
    validate_utilization_csv_stream,
)
from app.models.billing_record import BillingRecord
from app.models.cloud_account import CloudAccount
from app.models.cloud_resource import CloudResource
from app.models.ingestion_batch import IngestionBatch
from app.models.organization import Organization
from app.models.organization_membership import OrganizationMembership
from app.models.resource_utilization_metric import ResourceUtilizationMetric
from app.models.user import User

_STREAM_READ_BYTES = 65_536
_ALLOWED_UPLOADER_ROLES = frozenset({"owner", "admin"})
_SAFE_PERSISTENCE_ERROR_MESSAGE = (
    "Database persistence failed while saving normalized ingestion records; "
    "no data records were persisted."
)


@dataclass(frozen=True, slots=True)
class IngestionServiceResult:
    """Outcome summary returned after executing a CSV ingestion batch."""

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
    errors: list[Any] = field(default_factory=list)
    truncated_errors: bool = False
    error_message: str | None = None


def sanitize_source_file_name(raw_name: str | None) -> str:
    """Extract a safe CSV basename bounded to 255 characters without directory paths."""
    if raw_name is None:
        return "upload.csv"
    normalized = raw_name.replace("\\", "/")
    base = posixpath.basename(normalized)
    cleaned = "".join(
        ch for ch in base if ord(ch) >= 32 and ord(ch) != 127
    ).strip()
    if not cleaned or cleaned in {".", ".."}:
        return "upload.csv"
    if len(cleaned) <= 255:
        return cleaned
    root, ext = posixpath.splitext(cleaned)
    if ext and len(ext) < 32:
        return f"{root[: 255 - len(ext)]}{ext}"
    return cleaned[:255]


def _spool_csv_bytes(
    file_stream: BinaryIO,
    *,
    max_file_size_bytes: int,
    spool_memory_limit_bytes: int,
) -> tuple[tempfile.SpooledTemporaryFile[bytes], str, int]:
    """Stream uploaded bytes into a seekable spooled temp file while computing SHA-256."""
    spool: tempfile.SpooledTemporaryFile[bytes] = tempfile.SpooledTemporaryFile(
        max_size=spool_memory_limit_bytes,
        mode="w+b",
    )
    hasher = hashlib.sha256()
    total_bytes = 0
    try:
        while True:
            chunk = file_stream.read(_STREAM_READ_BYTES)
            if not chunk:
                break
            if isinstance(chunk, str):
                raise TypeError("file_stream must be opened in binary mode.")
            total_bytes += len(chunk)
            if total_bytes > max_file_size_bytes:
                raise FileSizeLimitExceededError(
                    f"Uploaded CSV exceeds maximum allowed size of {max_file_size_bytes} bytes."
                )
            hasher.update(chunk)
            spool.write(chunk)
        spool.seek(0)
        return spool, hasher.hexdigest(), total_bytes
    except Exception:
        spool.close()
        raise


@contextmanager
def _open_spooled_text_stream(
    spool: tempfile.SpooledTemporaryFile[bytes],
) -> Iterator[IO[str]]:
    """Open a UTF-8 text wrapper over a spooled binary file without closing the spool."""
    spool.seek(0)
    wrapper = io.TextIOWrapper(spool, encoding="utf-8", errors="strict", newline="")
    try:
        yield wrapper
    finally:
        wrapper.detach()


def _iter_chunks(iterator: Iterator[Any], chunk_size: int) -> Iterator[list[Any]]:
    """Yield bounded lists of at most chunk_size items from a lazy iterator."""
    while True:
        chunk = list(itertools.islice(iterator, chunk_size))
        if not chunk:
            break
        yield chunk


def _verify_ingestion_context(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    uploaded_by_user_id: UUID,
    declared_provider: str | None,
) -> str:
    """Verify active organization, owner/admin uploader membership, and account ownership."""
    org_active = db.execute(
        select(Organization.id).where(
            Organization.id == organization_id,
            Organization.is_active.is_(True),
        )
    ).scalar_one_or_none()
    if org_active is None:
        raise IngestionAuthorizationError(
            "Organization was not found or is inactive."
        )

    membership_role = db.execute(
        select(OrganizationMembership.role)
        .join(User, User.id == OrganizationMembership.user_id)
        .where(
            OrganizationMembership.organization_id == organization_id,
            OrganizationMembership.user_id == uploaded_by_user_id,
            User.is_active.is_(True),
        )
    ).scalar_one_or_none()
    if membership_role not in _ALLOWED_UPLOADER_ROLES:
        raise IngestionAuthorizationError(
            "Uploader is not an active owner or admin of this organization."
        )

    account_provider = db.execute(
        select(CloudAccount.provider).where(
            CloudAccount.id == cloud_account_id,
            CloudAccount.organization_id == organization_id,
            CloudAccount.is_active.is_(True),
        )
    ).scalar_one_or_none()
    if account_provider is None:
        raise IngestionAuthorizationError(
            "Cloud account was not found, is inactive, or does not belong to this organization."
        )

    if (
        declared_provider is not None
        and declared_provider.strip().lower() != account_provider
    ):
        raise ProviderMismatchError(
            f"Declared provider '{declared_provider}' does not match "
            f"cloud account provider '{account_provider}'."
        )

    return account_provider


def _lookup_registered_resources(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    provider_resource_ids: set[str],
) -> dict[str, tuple[UUID, UUID | None]]:
    """Resolve existing CloudResource IDs within the organization and account (read-only)."""
    if not provider_resource_ids:
        return {}
    rows = db.execute(
        select(
            CloudResource.provider_resource_id,
            CloudResource.id,
            CloudResource.business_project_id,
        ).where(
            CloudResource.organization_id == organization_id,
            CloudResource.cloud_account_id == cloud_account_id,
            CloudResource.provider_resource_id.in_(provider_resource_ids),
        )
    ).all()
    return {
        row.provider_resource_id: (row.id, row.business_project_id) for row in rows
    }


def _to_billing_insert_row(
    record: NormalizedBillingRecord,
    resource_map: dict[str, tuple[UUID, UUID | None]],
) -> dict[str, Any]:
    cloud_resource_id, business_project_id = (
        resource_map.get(record.provider_resource_id, (None, None))
        if record.provider_resource_id is not None
        else (None, None)
    )
    return {
        "id": uuid4(),
        "organization_id": record.organization_id,
        "cloud_account_id": record.cloud_account_id,
        "business_project_id": business_project_id,
        "cloud_resource_id": cloud_resource_id,
        "source_batch_id": record.source_batch_id,
        "source_row_number": record.source_row_number,
        "provider_resource_id": record.provider_resource_id,
        "provider": record.provider,
        "provider_service": record.provider_service,
        "region": record.region,
        "billing_period_start": record.billing_period_start,
        "billing_period_end": record.billing_period_end,
        "usage_start_at": record.usage_start_at,
        "usage_end_at": record.usage_end_at,
        "usage_type": record.usage_type,
        "usage_quantity": record.usage_quantity,
        "usage_unit": record.usage_unit,
        "cost_amount": record.cost_amount,
        "currency": record.currency,
        "pricing_model": record.pricing_model,
        "source_line_item_id": record.source_line_item_id,
        "idempotency_key": record.idempotency_key,
        "raw_payload": record.raw_payload,
    }


def _to_utilization_insert_row(
    metric: NormalizedUtilizationMetric,
    resource_map: dict[str, tuple[UUID, UUID | None]],
) -> dict[str, Any]:
    cloud_resource_id, business_project_id = resource_map.get(
        metric.provider_resource_id, (None, None)
    )
    return {
        "id": uuid4(),
        "organization_id": metric.organization_id,
        "cloud_account_id": metric.cloud_account_id,
        "business_project_id": business_project_id,
        "cloud_resource_id": cloud_resource_id,
        "source_batch_id": metric.source_batch_id,
        "source_row_number": metric.source_row_number,
        "provider_resource_id": metric.provider_resource_id,
        "provider": metric.provider,
        "metric_name": metric.metric_name,
        "metric_value": metric.metric_value,
        "unit": metric.unit,
        "measured_at": metric.measured_at,
        "window_start_at": metric.window_start_at,
        "window_end_at": metric.window_end_at,
        "aggregation_type": metric.aggregation_type,
        "idempotency_key": metric.idempotency_key,
        "raw_payload": metric.raw_payload,
    }


def _insert_chunk_on_conflict_do_nothing(
    db: Session,
    *,
    model: type[BillingRecord] | type[ResourceUtilizationMetric],
    rows: list[dict[str, Any]],
) -> int:
    """Insert one bounded chunk using PostgreSQL ON CONFLICT DO NOTHING and return inserted count."""
    stmt = (
        pg_insert(model)
        .values(rows)
        .on_conflict_do_nothing(
            index_elements=["cloud_account_id", "idempotency_key"]
        )
        .returning(model.id)
    )
    inserted_ids = db.execute(stmt).scalars().all()
    return len(inserted_ids)


def _mark_batch_failed(
    db: Session,
    *,
    batch_id: UUID,
    total_rows: int,
    error_rows: int,
    error_summary: list[dict[str, Any]],
    error_message: str,
) -> None:
    """Update an existing IngestionBatch to status='failed' and commit."""
    batch = db.get(IngestionBatch, batch_id)
    if batch is None:
        return
    batch.status = "failed"
    batch.total_rows = total_rows
    batch.inserted_rows = 0
    batch.duplicate_rows = 0
    batch.error_rows = error_rows
    batch.error_summary = error_summary
    batch.error_message = error_message
    batch.completed_at = datetime.now(timezone.utc)
    db.commit()


def _ingest_csv(
    db: Session,
    *,
    data_type: str,
    model: type[BillingRecord] | type[ResourceUtilizationMetric],
    validator_fn: Callable[..., IngestionValidationResult],
    iterator_fn: Callable[..., Iterator[Any]],
    row_mapper_fn: Callable[[Any, dict[str, tuple[UUID, UUID | None]]], dict[str, Any]],
    organization_id: UUID,
    cloud_account_id: UUID,
    uploaded_by_user_id: UUID,
    source_file_name: str,
    file_stream: BinaryIO,
    declared_provider: str | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    chunk_size: int | None = None,
    max_file_size_bytes: int | None = None,
    spool_memory_limit_bytes: int | None = None,
    max_errors: int = 100,
) -> IngestionServiceResult:
    """Execute the two-pass atomic CSV ingestion workflow for billing or utilization data."""
    effective_chunk_size = (
        settings.INGESTION_CHUNK_SIZE if chunk_size is None else chunk_size
    )
    effective_max_size = (
        settings.INGESTION_MAX_FILE_SIZE_BYTES
        if max_file_size_bytes is None
        else max_file_size_bytes
    )
    effective_spool_limit = (
        settings.INGESTION_SPOOL_MEMORY_LIMIT_BYTES
        if spool_memory_limit_bytes is None
        else spool_memory_limit_bytes
    )

    if effective_chunk_size < 1:
        raise ValueError("chunk_size must be at least 1.")
    if effective_max_size < 1:
        raise ValueError("max_file_size_bytes must be at least 1.")
    if effective_spool_limit < 0:
        raise ValueError("spool_memory_limit_bytes must be non-negative.")
    if max_errors < 1:
        raise ValueError("max_errors must be at least 1.")

    account_provider = _verify_ingestion_context(
        db,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        uploaded_by_user_id=uploaded_by_user_id,
        declared_provider=declared_provider,
    )
    safe_file_name = sanitize_source_file_name(source_file_name)

    spool, file_sha256, file_size_bytes = _spool_csv_bytes(
        file_stream,
        max_file_size_bytes=effective_max_size,
        spool_memory_limit_bytes=effective_spool_limit,
    )

    try:
        # Stage A: Persist processing batch immediately so upload attempts remain auditable.
        batch = IngestionBatch(
            id=uuid4(),
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            uploaded_by_user_id=uploaded_by_user_id,
            data_type=data_type,
            source_file_name=safe_file_name,
            file_sha256=file_sha256,
            file_size_bytes=file_size_bytes,
            status="processing",
        )
        db.add(batch)
        db.commit()
        batch_id = batch.id

        # Stage B: First pass - stream complete CSV for validation with zero data inserts.
        try:
            with _open_spooled_text_stream(spool) as text_stream:
                validation_result = validator_fn(
                    text_stream,
                    organization_id=organization_id,
                    cloud_account_id=cloud_account_id,
                    account_provider=account_provider,
                    source_batch_id=batch_id,
                    declared_provider=declared_provider,
                    custom_profile=custom_profile,
                    max_errors=max_errors,
                )
        except IngestionError as exc:
            _mark_batch_failed(
                db,
                batch_id=batch_id,
                total_rows=0,
                error_rows=0,
                error_summary=[],
                error_message=str(exc),
            )
            raise

        if not validation_result.is_valid:
            error_summary = [
                {"row": err.row, "field": err.field, "message": err.message}
                for err in validation_result.errors
            ]
            error_message = (
                f"CSV validation failed for {validation_result.error_rows} invalid row(s)."
            )
            _mark_batch_failed(
                db,
                batch_id=batch_id,
                total_rows=validation_result.total_rows,
                error_rows=validation_result.error_rows,
                error_summary=error_summary,
                error_message=error_message,
            )
            return IngestionServiceResult(
                batch_id=batch_id,
                organization_id=organization_id,
                cloud_account_id=cloud_account_id,
                data_type=data_type,
                provider=account_provider,
                status="failed",
                source_file_name=safe_file_name,
                file_sha256=file_sha256,
                file_size_bytes=file_size_bytes,
                total_rows=validation_result.total_rows,
                inserted_rows=0,
                duplicate_rows=0,
                error_rows=validation_result.error_rows,
                errors=validation_result.errors,
                truncated_errors=validation_result.truncated_errors,
                error_message=error_message,
            )

        # Stage C: Second pass - normalize chunks and persist atomically in one transaction.
        inserted_rows = 0
        duplicate_rows = 0
        try:
            with _open_spooled_text_stream(spool) as text_stream:
                record_iter = iterator_fn(
                    text_stream,
                    organization_id=organization_id,
                    cloud_account_id=cloud_account_id,
                    account_provider=account_provider,
                    source_batch_id=batch_id,
                    declared_provider=declared_provider,
                    registered_resources=None,
                    custom_profile=custom_profile,
                )
                for chunk in _iter_chunks(record_iter, effective_chunk_size):
                    resource_ids = {
                        item.provider_resource_id
                        for item in chunk
                        if item.provider_resource_id is not None
                    }
                    resource_map = _lookup_registered_resources(
                        db,
                        organization_id=organization_id,
                        cloud_account_id=cloud_account_id,
                        provider_resource_ids=resource_ids,
                    )
                    rows = [row_mapper_fn(item, resource_map) for item in chunk]
                    chunk_inserted = _insert_chunk_on_conflict_do_nothing(
                        db,
                        model=model,
                        rows=rows,
                    )
                    inserted_rows += chunk_inserted
                    duplicate_rows += len(rows) - chunk_inserted

            batch_in_tx = db.get(IngestionBatch, batch_id)
            if batch_in_tx is None:
                raise RuntimeError("IngestionBatch disappeared during persistence.")
            batch_in_tx.status = "completed"
            batch_in_tx.total_rows = validation_result.total_rows
            batch_in_tx.inserted_rows = inserted_rows
            batch_in_tx.duplicate_rows = duplicate_rows
            batch_in_tx.error_rows = 0
            batch_in_tx.error_summary = []
            batch_in_tx.error_message = None
            batch_in_tx.completed_at = datetime.now(timezone.utc)
            db.commit()
        except Exception:
            # Stage D: Roll back all Stage C writes, then mark batch failed separately.
            db.rollback()
            try:
                _mark_batch_failed(
                    db,
                    batch_id=batch_id,
                    total_rows=validation_result.total_rows,
                    error_rows=0,
                    error_summary=[],
                    error_message=_SAFE_PERSISTENCE_ERROR_MESSAGE,
                )
            except Exception:
                db.rollback()
            raise IngestionPersistenceError(
                _SAFE_PERSISTENCE_ERROR_MESSAGE,
                batch_id=batch_id,
            ) from None

        return IngestionServiceResult(
            batch_id=batch_id,
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            data_type=data_type,
            provider=account_provider,
            status="completed",
            source_file_name=safe_file_name,
            file_sha256=file_sha256,
            file_size_bytes=file_size_bytes,
            total_rows=validation_result.total_rows,
            inserted_rows=inserted_rows,
            duplicate_rows=duplicate_rows,
            error_rows=0,
            errors=[],
            truncated_errors=False,
            error_message=None,
        )
    finally:
        spool.close()


def ingest_billing_csv(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    uploaded_by_user_id: UUID,
    source_file_name: str,
    file_stream: BinaryIO,
    declared_provider: str | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    chunk_size: int | None = None,
    max_file_size_bytes: int | None = None,
    spool_memory_limit_bytes: int | None = None,
    max_errors: int = 100,
) -> IngestionServiceResult:
    """Validate, normalize, and atomically persist a billing CSV upload into PostgreSQL."""
    return _ingest_csv(
        db,
        data_type="billing",
        model=BillingRecord,
        validator_fn=validate_billing_csv_stream,
        iterator_fn=iter_billing_csv,
        row_mapper_fn=_to_billing_insert_row,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        uploaded_by_user_id=uploaded_by_user_id,
        source_file_name=source_file_name,
        file_stream=file_stream,
        declared_provider=declared_provider,
        custom_profile=custom_profile,
        chunk_size=chunk_size,
        max_file_size_bytes=max_file_size_bytes,
        spool_memory_limit_bytes=spool_memory_limit_bytes,
        max_errors=max_errors,
    )


def ingest_utilization_csv(
    db: Session,
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    uploaded_by_user_id: UUID,
    source_file_name: str,
    file_stream: BinaryIO,
    declared_provider: str | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    chunk_size: int | None = None,
    max_file_size_bytes: int | None = None,
    spool_memory_limit_bytes: int | None = None,
    max_errors: int = 100,
) -> IngestionServiceResult:
    """Validate, normalize, and atomically persist a utilization CSV upload into PostgreSQL."""
    return _ingest_csv(
        db,
        data_type="utilization",
        model=ResourceUtilizationMetric,
        validator_fn=validate_utilization_csv_stream,
        iterator_fn=iter_utilization_csv,
        row_mapper_fn=_to_utilization_insert_row,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        uploaded_by_user_id=uploaded_by_user_id,
        source_file_name=source_file_name,
        file_stream=file_stream,
        declared_provider=declared_provider,
        custom_profile=custom_profile,
        chunk_size=chunk_size,
        max_file_size_bytes=max_file_size_bytes,
        spool_memory_limit_bytes=spool_memory_limit_bytes,
        max_errors=max_errors,
    )
