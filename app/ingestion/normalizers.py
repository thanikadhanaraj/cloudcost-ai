import hashlib
import json
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from typing import IO, Any
from uuid import UUID

from app.ingestion.exceptions import (
    EmptyCSVError,
    MissingRequiredColumnsError,
    ProviderMismatchError,
    RowValidationError,
)
from app.ingestion.mappings import (
    ALL_BILLING_PROFILES,
    ALL_UTILIZATION_PROFILES,
    ProviderMappingProfile,
    get_billing_profile,
    get_utilization_profile,
    resolve_csv_headers,
)
from app.ingestion.validators import (
    ALLOWED_AGGREGATION_TYPES,
    DECIMAL_QUANTUM,
    ErrorCollector,
    open_csv_stream,
    parse_decimal,
    parse_invoice_month_period,
    parse_optional_text,
    parse_positive_int,
    parse_required_text,
    parse_utc_timestamp,
    validate_billing_period,
    validate_currency,
    validate_time_window,
)

ISO_DURATION_MINUTES_RE = re.compile(r"^PT(\d+)M$", re.IGNORECASE)
ISO_DURATION_SECONDS_RE = re.compile(r"^PT(\d+)S$", re.IGNORECASE)


@dataclass(frozen=True, slots=True)
class NormalizedBillingRecord:
    """Provider-independent normalized billing line item matching Section 5.1."""

    organization_id: UUID
    cloud_account_id: UUID
    business_project_id: UUID | None
    cloud_resource_id: UUID | None
    source_batch_id: UUID
    source_row_number: int
    provider_resource_id: str | None
    provider: str
    provider_service: str
    region: str | None
    billing_period_start: datetime
    billing_period_end: datetime
    usage_start_at: datetime | None
    usage_end_at: datetime | None
    usage_type: str | None
    usage_quantity: Decimal | None
    usage_unit: str | None
    cost_amount: Decimal
    currency: str
    pricing_model: str | None
    source_line_item_id: str | None
    idempotency_key: str
    raw_payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class NormalizedUtilizationMetric:
    """Provider-independent normalized utilization metric matching Section 6.1."""

    organization_id: UUID
    cloud_account_id: UUID
    business_project_id: UUID | None
    cloud_resource_id: UUID | None
    source_batch_id: UUID
    source_row_number: int
    provider_resource_id: str
    provider: str
    metric_name: str
    metric_value: Decimal
    unit: str
    measured_at: datetime
    window_start_at: datetime | None
    window_end_at: datetime | None
    aggregation_type: str | None
    idempotency_key: str
    raw_payload: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class IngestionValidationResult:
    """Result of streaming CSV validation and normalization for a single batch."""

    data_type: str
    provider: str
    total_rows: int
    records: list[NormalizedBillingRecord] | list[NormalizedUtilizationMetric]
    errors: list[RowValidationError]
    error_rows: int
    truncated_errors: bool

    @property
    def is_valid(self) -> bool:
        return self.error_rows == 0


@dataclass(slots=True)
class _StreamingPassStats:
    """Mutable counters updated while streaming CSV validation/normalization."""

    total_rows: int = 0
    invalid_rows: int = 0


def format_utc_iso(dt: datetime | None) -> str | None:
    """Serialize a timezone-aware datetime to deterministic UTC ISO-8601."""
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def format_decimal(value: Decimal | None) -> str | None:
    """Serialize a Decimal to a fixed 6-decimal-place string without exponent."""
    if value is None:
        return None
    quantized = value.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_UP)
    if quantized == 0:
        quantized = Decimal("0.000000")
    return format(quantized, "f")


def canonical_json(fields: list[Any]) -> str:
    """Serialize an ordered field list into compact JSON distinguishing null vs empty string."""
    return json.dumps(fields, separators=(",", ":"), ensure_ascii=False)


def _sha256_hex(payload: str) -> str:
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _billing_row_base_fields(
    *,
    version_prefix: str,
    organization_id: UUID,
    cloud_account_id: UUID,
    provider: str,
    provider_resource_id: str | None,
    provider_service: str,
    region: str | None,
    billing_period_start: datetime,
    billing_period_end: datetime,
    usage_start_at: datetime | None,
    usage_end_at: datetime | None,
    usage_type: str | None,
    usage_quantity: Decimal | None,
    usage_unit: str | None,
    cost_amount: Decimal,
    currency: str,
    pricing_model: str | None,
    source_line_item_id: str | None = None,
) -> list[Any]:
    base: list[Any] = [
        version_prefix,
        str(organization_id),
        str(cloud_account_id),
        provider,
    ]
    if source_line_item_id is not None:
        base.append(source_line_item_id)
    base.extend(
        [
            provider_resource_id,
            provider_service,
            region,
            format_utc_iso(billing_period_start),
            format_utc_iso(billing_period_end),
            format_utc_iso(usage_start_at),
            format_utc_iso(usage_end_at),
            usage_type,
            format_decimal(usage_quantity),
            usage_unit,
            format_decimal(cost_amount),
            currency,
            pricing_model,
        ]
    )
    return base


def compute_billing_idempotency_key(
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    provider: str,
    source_line_item_id: str | None,
    provider_resource_id: str | None,
    provider_service: str,
    region: str | None,
    billing_period_start: datetime,
    billing_period_end: datetime,
    usage_start_at: datetime | None,
    usage_end_at: datetime | None,
    usage_type: str | None,
    usage_quantity: Decimal | None,
    usage_unit: str | None,
    cost_amount: Decimal,
    currency: str,
    pricing_model: str | None,
    intra_file_occurrence_index: int | None = None,
) -> str:
    """Compute the deterministic SHA-256 idempotency key for a billing record."""
    if source_line_item_id is not None:
        fields = _billing_row_base_fields(
            version_prefix="billing_line_v1",
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            provider=provider,
            source_line_item_id=source_line_item_id,
            provider_resource_id=provider_resource_id,
            provider_service=provider_service,
            region=region,
            billing_period_start=billing_period_start,
            billing_period_end=billing_period_end,
            usage_start_at=usage_start_at,
            usage_end_at=usage_end_at,
            usage_type=usage_type,
            usage_quantity=usage_quantity,
            usage_unit=usage_unit,
            cost_amount=cost_amount,
            currency=currency,
            pricing_model=pricing_model,
        )
        return _sha256_hex(canonical_json(fields))

    if intra_file_occurrence_index is None:
        raise ValueError(
            "intra_file_occurrence_index is required when source_line_item_id is None."
        )
    fields = _billing_row_base_fields(
        version_prefix="billing_row_v1",
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        provider=provider,
        provider_resource_id=provider_resource_id,
        provider_service=provider_service,
        region=region,
        billing_period_start=billing_period_start,
        billing_period_end=billing_period_end,
        usage_start_at=usage_start_at,
        usage_end_at=usage_end_at,
        usage_type=usage_type,
        usage_quantity=usage_quantity,
        usage_unit=usage_unit,
        cost_amount=cost_amount,
        currency=currency,
        pricing_model=pricing_model,
    )
    fields.append(intra_file_occurrence_index)
    return _sha256_hex(canonical_json(fields))


def compute_utilization_idempotency_key(
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    provider: str,
    provider_resource_id: str,
    metric_name: str,
    measured_at: datetime,
    window_start_at: datetime | None,
    window_end_at: datetime | None,
    aggregation_type: str | None,
    metric_value: Decimal,
    unit: str,
) -> str:
    """Compute the deterministic SHA-256 idempotency key for a utilization observation."""
    fields: list[Any] = [
        "util_v1",
        str(organization_id),
        str(cloud_account_id),
        provider,
        provider_resource_id,
        metric_name,
        format_utc_iso(measured_at),
        format_utc_iso(window_start_at),
        format_utc_iso(window_end_at),
        aggregation_type,
        format_decimal(metric_value),
        unit,
    ]
    return _sha256_hex(canonical_json(fields))


def _resolve_profile(
    account_provider: str,
    declared_provider: str | None,
    *,
    data_type: str,
    custom_profile: ProviderMappingProfile | None,
) -> ProviderMappingProfile:
    normalized_account_provider = account_provider.strip().lower()
    if declared_provider is not None:
        normalized_declared = declared_provider.strip().lower()
        if normalized_declared != normalized_account_provider:
            raise ProviderMismatchError(
                f"Declared provider '{declared_provider}' does not match "
                f"cloud account provider '{normalized_account_provider}'."
            )

    profile = (
        custom_profile
        if custom_profile is not None
        else (
            get_billing_profile(normalized_account_provider)
            if data_type == "billing"
            else get_utilization_profile(normalized_account_provider)
        )
    )
    if profile.provider != normalized_account_provider:
        raise ProviderMismatchError(
            f"Mapping profile provider '{profile.provider}' does not match "
            f"cloud account provider '{normalized_account_provider}'."
        )
    if profile.data_type != data_type:
        raise ValueError(
            f"Mapping profile data_type '{profile.data_type}' does not match '{data_type}'."
        )
    return profile


def _extract_raw_payload(
    row: Mapping[str, str],
    columns: tuple[str, ...],
) -> dict[str, Any]:
    payload: dict[str, Any] = {}
    for col in columns:
        val = parse_optional_text(row.get(col))
        if val is not None:
            payload[col] = val
    return payload


def _parse_iso_duration(raw_value: str) -> timedelta | None:
    cleaned = raw_value.strip()
    match_min = ISO_DURATION_MINUTES_RE.match(cleaned)
    if match_min:
        return timedelta(minutes=int(match_min.group(1)))
    match_sec = ISO_DURATION_SECONDS_RE.match(cleaned)
    if match_sec:
        return timedelta(seconds=int(match_sec.group(1)))
    return None


def _resolve_registered_resource(
    provider_resource_id: str | None,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None,
) -> tuple[UUID | None, UUID | None]:
    if provider_resource_id is None or registered_resources is None:
        return None, None
    match = registered_resources.get(provider_resource_id)
    if match is None:
        return None, None
    return match[0], match[1]


def _stream_billing_rows(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    profile: ProviderMappingProfile,
    source_batch_id: UUID,
    collector: ErrorCollector,
    stats: _StreamingPassStats,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    yield_records: bool = True,
) -> Iterator[NormalizedBillingRecord]:
    """Stream, validate, and optionally yield normalized billing records row-by-row."""
    headers, row_iter = open_csv_stream(stream)
    resolved = resolve_csv_headers(headers, profile, ALL_BILLING_PROFILES)

    has_explicit_period = (
        "billing_period_start" in resolved and "billing_period_end" in resolved
    )
    has_invoice_month = "invoice_month" in resolved
    if not has_explicit_period and not has_invoice_month:
        raise MissingRequiredColumnsError(
            f"Missing billing period columns for '{profile.provider}' billing CSV: "
            "provide billing_period_start and billing_period_end (or invoice.month)."
        )

    occurrence_counts: dict[str, int] = {}

    for row_number, row in row_iter:
        stats.total_rows += 1
        row_has_error = False

        if "provider" in resolved:
            row_provider = parse_optional_text(row.get(resolved["provider"]))
            if row_provider is not None and row_provider.lower() != profile.provider:
                collector.add(
                    row_number,
                    "provider",
                    f"Row provider '{row_provider}' mismatches account provider '{profile.provider}'.",
                )
                row_has_error = True

        provider_service: str | None = None
        try:
            provider_service = parse_required_text(
                row.get(resolved["provider_service"]), "provider_service"
            )
        except ValueError as exc:
            collector.add(row_number, "provider_service", str(exc))
            row_has_error = True

        billing_period_start: datetime | None = None
        billing_period_end: datetime | None = None
        if has_explicit_period:
            try:
                billing_period_start = parse_utc_timestamp(
                    row.get(resolved["billing_period_start"]),
                    "billing_period_start",
                )
            except ValueError as exc:
                collector.add(row_number, "billing_period_start", str(exc))
                row_has_error = True

            try:
                billing_period_end = parse_utc_timestamp(
                    row.get(resolved["billing_period_end"]),
                    "billing_period_end",
                )
            except ValueError as exc:
                collector.add(row_number, "billing_period_end", str(exc))
                row_has_error = True

            if billing_period_start is not None and billing_period_end is not None:
                try:
                    validate_billing_period(billing_period_start, billing_period_end)
                except ValueError as exc:
                    collector.add(row_number, "billing_period_end", str(exc))
                    row_has_error = True
        else:
            try:
                billing_period_start, billing_period_end = parse_invoice_month_period(
                    row.get(resolved["invoice_month"])
                )
            except ValueError as exc:
                collector.add(row_number, "invoice.month", str(exc))
                row_has_error = True

        usage_start_at: datetime | None = None
        usage_end_at: datetime | None = None
        usage_start_col = resolved.get("usage_start_at")
        if usage_start_col is not None:
            raw_usage_start = parse_optional_text(row.get(usage_start_col))
            if raw_usage_start is not None:
                try:
                    usage_start_at = parse_utc_timestamp(
                        raw_usage_start, "usage_start_at", allow_none=True
                    )
                except ValueError as exc:
                    collector.add(row_number, "usage_start_at", str(exc))
                    row_has_error = True

                if (
                    usage_start_at is not None
                    and "usage_end_at" not in resolved
                    and usage_start_col == "Date"
                ):
                    try:
                        usage_end_at = parse_utc_timestamp(
                            raw_usage_start,
                            "usage_end_at",
                            allow_none=True,
                            end_of_day_if_date_only=True,
                        )
                    except ValueError as exc:
                        collector.add(row_number, "usage_end_at", str(exc))
                        row_has_error = True

        if "usage_end_at" in resolved:
            try:
                usage_end_at = parse_utc_timestamp(
                    row.get(resolved["usage_end_at"]),
                    "usage_end_at",
                    allow_none=True,
                )
            except ValueError as exc:
                collector.add(row_number, "usage_end_at", str(exc))
                row_has_error = True

        try:
            validate_time_window(usage_start_at, usage_end_at)
        except ValueError as exc:
            collector.add(row_number, "usage_end_at", str(exc))
            row_has_error = True

        usage_quantity: Decimal | None = None
        if "usage_quantity" in resolved:
            try:
                usage_quantity = parse_decimal(
                    row.get(resolved["usage_quantity"]),
                    "usage_quantity",
                    allow_none=True,
                )
            except ValueError as exc:
                collector.add(row_number, "usage_quantity", str(exc))
                row_has_error = True

        cost_amount: Decimal | None = None
        try:
            cost_amount = parse_decimal(
                row.get(resolved["cost_amount"]), "cost_amount", allow_none=False
            )
        except ValueError as exc:
            collector.add(row_number, "cost_amount", str(exc))
            row_has_error = True

        currency: str | None = None
        try:
            currency = validate_currency(row.get(resolved["currency"]))
        except ValueError as exc:
            collector.add(row_number, "currency", str(exc))
            row_has_error = True

        provider_resource_id = (
            parse_optional_text(row.get(resolved["provider_resource_id"]))
            if "provider_resource_id" in resolved
            else None
        )
        region = (
            parse_optional_text(row.get(resolved["region"]))
            if "region" in resolved
            else None
        )
        usage_type = (
            parse_optional_text(row.get(resolved["usage_type"]))
            if "usage_type" in resolved
            else None
        )
        raw_usage_unit = (
            parse_optional_text(row.get(resolved["usage_unit"]))
            if "usage_unit" in resolved
            else None
        )
        usage_unit = (
            profile.unit_map.get(raw_usage_unit.lower(), raw_usage_unit.lower())
            if raw_usage_unit is not None
            else None
        )

        raw_pricing_model = (
            parse_optional_text(row.get(resolved["pricing_model"]))
            if "pricing_model" in resolved
            else None
        )
        pricing_model: str | None = None
        if raw_pricing_model is not None:
            pricing_model = profile.pricing_model_map.get(
                raw_pricing_model.lower(), "other"
            )

        source_line_item_id = (
            parse_optional_text(row.get(resolved["source_line_item_id"]))
            if "source_line_item_id" in resolved
            else None
        )

        if row_has_error:
            stats.invalid_rows += 1
            continue

        if not yield_records or collector.has_errors:
            continue

        assert provider_service is not None
        assert billing_period_start is not None
        assert billing_period_end is not None
        assert cost_amount is not None
        assert currency is not None

        raw_payload = _extract_raw_payload(row, profile.raw_payload_columns)
        if raw_pricing_model is not None and pricing_model == "other":
            raw_payload["raw_pricing_model"] = raw_pricing_model

        occurrence_index: int | None = None
        if source_line_item_id is None:
            fingerprint = canonical_json(
                _billing_row_base_fields(
                    version_prefix="billing_row_v1",
                    organization_id=organization_id,
                    cloud_account_id=cloud_account_id,
                    provider=profile.provider,
                    provider_resource_id=provider_resource_id,
                    provider_service=provider_service,
                    region=region,
                    billing_period_start=billing_period_start,
                    billing_period_end=billing_period_end,
                    usage_start_at=usage_start_at,
                    usage_end_at=usage_end_at,
                    usage_type=usage_type,
                    usage_quantity=usage_quantity,
                    usage_unit=usage_unit,
                    cost_amount=cost_amount,
                    currency=currency,
                    pricing_model=pricing_model,
                )
            )
            occurrence_index = occurrence_counts.get(fingerprint, 0)
            occurrence_counts[fingerprint] = occurrence_index + 1

        idempotency_key = compute_billing_idempotency_key(
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            provider=profile.provider,
            source_line_item_id=source_line_item_id,
            provider_resource_id=provider_resource_id,
            provider_service=provider_service,
            region=region,
            billing_period_start=billing_period_start,
            billing_period_end=billing_period_end,
            usage_start_at=usage_start_at,
            usage_end_at=usage_end_at,
            usage_type=usage_type,
            usage_quantity=usage_quantity,
            usage_unit=usage_unit,
            cost_amount=cost_amount,
            currency=currency,
            pricing_model=pricing_model,
            intra_file_occurrence_index=occurrence_index,
        )

        cloud_resource_id, business_project_id = _resolve_registered_resource(
            provider_resource_id, registered_resources
        )

        yield NormalizedBillingRecord(
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            business_project_id=business_project_id,
            cloud_resource_id=cloud_resource_id,
            source_batch_id=source_batch_id,
            source_row_number=row_number,
            provider_resource_id=provider_resource_id,
            provider=profile.provider,
            provider_service=provider_service,
            region=region,
            billing_period_start=billing_period_start,
            billing_period_end=billing_period_end,
            usage_start_at=usage_start_at,
            usage_end_at=usage_end_at,
            usage_type=usage_type,
            usage_quantity=usage_quantity,
            usage_unit=usage_unit,
            cost_amount=cost_amount,
            currency=currency,
            pricing_model=pricing_model,
            source_line_item_id=source_line_item_id,
            idempotency_key=idempotency_key,
            raw_payload=raw_payload,
        )

    if stats.total_rows == 0:
        raise EmptyCSVError("CSV file contains headers but no data rows.")


def validate_billing_csv_stream(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    max_errors: int = 100,
) -> IngestionValidationResult:
    """Stream and validate a billing CSV export in bounded O(1) row memory."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="billing",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=max_errors)
    stats = _StreamingPassStats()
    for _ in _stream_billing_rows(
        stream,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        profile=profile,
        source_batch_id=source_batch_id,
        collector=collector,
        stats=stats,
        yield_records=False,
    ):
        pass

    return IngestionValidationResult(
        data_type="billing",
        provider=profile.provider,
        total_rows=stats.total_rows,
        records=[],
        errors=collector.errors,
        error_rows=stats.invalid_rows,
        truncated_errors=collector.truncated,
    )


def iter_billing_csv(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    custom_profile: ProviderMappingProfile | None = None,
) -> Iterator[NormalizedBillingRecord]:
    """Lazily yield validated, normalized billing records one row at a time."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="billing",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=1)
    stats = _StreamingPassStats()
    for record in _stream_billing_rows(
        stream,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        profile=profile,
        source_batch_id=source_batch_id,
        collector=collector,
        stats=stats,
        registered_resources=registered_resources,
        yield_records=True,
    ):
        yield record


def process_billing_csv(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    max_errors: int = 100,
) -> IngestionValidationResult:
    """Stream, validate, and normalize a billing CSV export into provider-independent records."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="billing",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=max_errors)
    stats = _StreamingPassStats()
    records = [
        record
        for record in _stream_billing_rows(
            stream,
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            profile=profile,
            source_batch_id=source_batch_id,
            collector=collector,
            stats=stats,
            registered_resources=registered_resources,
            yield_records=True,
        )
    ]

    if collector.has_errors:
        records = []

    return IngestionValidationResult(
        data_type="billing",
        provider=profile.provider,
        total_rows=stats.total_rows,
        records=records,
        errors=collector.errors,
        error_rows=collector.total_errors,
        truncated_errors=collector.truncated,
    )


def _stream_utilization_rows(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    profile: ProviderMappingProfile,
    source_batch_id: UUID,
    collector: ErrorCollector,
    stats: _StreamingPassStats,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    yield_records: bool = True,
) -> Iterator[NormalizedUtilizationMetric]:
    """Stream, validate, and optionally yield normalized utilization metrics row-by-row."""
    headers, row_iter = open_csv_stream(stream)
    resolved = resolve_csv_headers(headers, profile, ALL_UTILIZATION_PROFILES)

    for row_number, row in row_iter:
        stats.total_rows += 1
        row_has_error = False

        if "provider" in resolved:
            row_provider = parse_optional_text(row.get(resolved["provider"]))
            if row_provider is not None and row_provider.lower() != profile.provider:
                collector.add(
                    row_number,
                    "provider",
                    f"Row provider '{row_provider}' mismatches account provider '{profile.provider}'.",
                )
                row_has_error = True

        provider_resource_id: str | None = None
        try:
            provider_resource_id = parse_required_text(
                row.get(resolved["provider_resource_id"]), "provider_resource_id"
            )
        except ValueError as exc:
            collector.add(row_number, "provider_resource_id", str(exc))
            row_has_error = True

        raw_metric_name: str | None = None
        metric_name: str | None = None
        try:
            raw_metric_name = parse_required_text(
                row.get(resolved["metric_name"]), "metric_name"
            )
            metric_name = profile.metric_name_map.get(
                raw_metric_name.lower(),
                re.sub(r"[^a-z0-9]+", "_", raw_metric_name.lower()).strip("_"),
            )
            if not metric_name:
                raise ValueError(f"Invalid metric_name '{raw_metric_name}'.")
        except ValueError as exc:
            collector.add(row_number, "metric_name", str(exc))
            row_has_error = True

        raw_unit: str | None = None
        unit: str | None = None
        try:
            raw_unit = parse_required_text(row.get(resolved["unit"]), "unit")
            unit = profile.unit_map.get(raw_unit.lower(), raw_unit.lower())
        except ValueError as exc:
            collector.add(row_number, "unit", str(exc))
            row_has_error = True

        metric_value: Decimal | None = None
        try:
            metric_value = parse_decimal(
                row.get(resolved["metric_value"]), "metric_value", allow_none=False
            )
            if (
                metric_value is not None
                and raw_unit is not None
                and raw_unit.lower() in profile.ratio_units
            ):
                metric_value = (metric_value * Decimal("100")).quantize(
                    DECIMAL_QUANTUM, rounding=ROUND_HALF_UP
                )
        except ValueError as exc:
            collector.add(row_number, "metric_value", str(exc))
            row_has_error = True

        measured_at: datetime | None = None
        try:
            measured_at = parse_utc_timestamp(
                row.get(resolved["measured_at"]), "measured_at"
            )
        except ValueError as exc:
            collector.add(row_number, "measured_at", str(exc))
            row_has_error = True

        window_start_at: datetime | None = None
        window_end_at: datetime | None = None
        if "window_start_at" in resolved:
            try:
                window_start_at = parse_utc_timestamp(
                    row.get(resolved["window_start_at"]),
                    "window_start_at",
                    allow_none=True,
                )
            except ValueError as exc:
                collector.add(row_number, "window_start_at", str(exc))
                row_has_error = True

        if "window_end_at" in resolved:
            try:
                window_end_at = parse_utc_timestamp(
                    row.get(resolved["window_end_at"]),
                    "window_end_at",
                    allow_none=True,
                )
            except ValueError as exc:
                collector.add(row_number, "window_end_at", str(exc))
                row_has_error = True

        if (
            measured_at is not None
            and window_start_at is None
            and window_end_at is None
        ):
            if "period_seconds" in resolved:
                raw_period = row.get(resolved["period_seconds"])
                if parse_optional_text(raw_period) is not None:
                    try:
                        period_seconds = parse_positive_int(
                            raw_period, "Period", allow_none=False
                        )
                        assert period_seconds is not None
                        window_start_at = measured_at - timedelta(
                            seconds=period_seconds
                        )
                        window_end_at = measured_at
                    except ValueError as exc:
                        collector.add(row_number, "Period", str(exc))
                        row_has_error = True
            elif "time_grain" in resolved:
                raw_grain = parse_optional_text(row.get(resolved["time_grain"]))
                if raw_grain is not None:
                    delta = _parse_iso_duration(raw_grain)
                    if delta is not None:
                        window_start_at = measured_at - delta
                        window_end_at = measured_at

        try:
            validate_time_window(window_start_at, window_end_at)
        except ValueError as exc:
            collector.add(row_number, "window_end_at", str(exc))
            row_has_error = True

        aggregation_type: str | None = None
        if "aggregation_type" in resolved:
            raw_agg = parse_optional_text(row.get(resolved["aggregation_type"]))
            if raw_agg is not None:
                mapped_agg = profile.aggregation_type_map.get(
                    raw_agg.lower(), raw_agg.lower()
                )
                if mapped_agg not in ALLOWED_AGGREGATION_TYPES:
                    collector.add(
                        row_number,
                        "aggregation_type",
                        f"Unsupported aggregation_type '{raw_agg}'.",
                    )
                    row_has_error = True
                else:
                    aggregation_type = mapped_agg

        if row_has_error:
            stats.invalid_rows += 1
            continue

        if not yield_records or collector.has_errors:
            continue

        assert provider_resource_id is not None
        assert metric_name is not None
        assert metric_value is not None
        assert unit is not None
        assert measured_at is not None

        raw_payload = _extract_raw_payload(row, profile.raw_payload_columns)
        if raw_metric_name is not None:
            raw_payload.setdefault("raw_metric", raw_metric_name)
        if raw_unit is not None and raw_unit.lower() in profile.ratio_units:
            raw_payload["raw_unit"] = raw_unit

        idempotency_key = compute_utilization_idempotency_key(
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            provider=profile.provider,
            provider_resource_id=provider_resource_id,
            metric_name=metric_name,
            measured_at=measured_at,
            window_start_at=window_start_at,
            window_end_at=window_end_at,
            aggregation_type=aggregation_type,
            metric_value=metric_value,
            unit=unit,
        )

        cloud_resource_id, business_project_id = _resolve_registered_resource(
            provider_resource_id, registered_resources
        )

        yield NormalizedUtilizationMetric(
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            business_project_id=business_project_id,
            cloud_resource_id=cloud_resource_id,
            source_batch_id=source_batch_id,
            source_row_number=row_number,
            provider_resource_id=provider_resource_id,
            provider=profile.provider,
            metric_name=metric_name,
            metric_value=metric_value,
            unit=unit,
            measured_at=measured_at,
            window_start_at=window_start_at,
            window_end_at=window_end_at,
            aggregation_type=aggregation_type,
            idempotency_key=idempotency_key,
            raw_payload=raw_payload,
        )

    if stats.total_rows == 0:
        raise EmptyCSVError("CSV file contains headers but no data rows.")


def validate_utilization_csv_stream(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    max_errors: int = 100,
) -> IngestionValidationResult:
    """Stream and validate a utilization CSV export in bounded O(1) row memory."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="utilization",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=max_errors)
    stats = _StreamingPassStats()
    for _ in _stream_utilization_rows(
        stream,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        profile=profile,
        source_batch_id=source_batch_id,
        collector=collector,
        stats=stats,
        yield_records=False,
    ):
        pass

    return IngestionValidationResult(
        data_type="utilization",
        provider=profile.provider,
        total_rows=stats.total_rows,
        records=[],
        errors=collector.errors,
        error_rows=stats.invalid_rows,
        truncated_errors=collector.truncated,
    )


def iter_utilization_csv(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    custom_profile: ProviderMappingProfile | None = None,
) -> Iterator[NormalizedUtilizationMetric]:
    """Lazily yield validated, normalized utilization metrics one row at a time."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="utilization",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=1)
    stats = _StreamingPassStats()
    for metric in _stream_utilization_rows(
        stream,
        organization_id=organization_id,
        cloud_account_id=cloud_account_id,
        profile=profile,
        source_batch_id=source_batch_id,
        collector=collector,
        stats=stats,
        registered_resources=registered_resources,
        yield_records=True,
    ):
        yield metric


def process_utilization_csv(
    stream: IO[str],
    *,
    organization_id: UUID,
    cloud_account_id: UUID,
    account_provider: str,
    source_batch_id: UUID,
    declared_provider: str | None = None,
    registered_resources: Mapping[str, tuple[UUID, UUID | None]] | None = None,
    custom_profile: ProviderMappingProfile | None = None,
    max_errors: int = 100,
) -> IngestionValidationResult:
    """Stream, validate, and normalize a utilization CSV export into provider-independent rows."""
    profile = _resolve_profile(
        account_provider,
        declared_provider,
        data_type="utilization",
        custom_profile=custom_profile,
    )
    collector = ErrorCollector(max_errors=max_errors)
    stats = _StreamingPassStats()
    records = [
        metric
        for metric in _stream_utilization_rows(
            stream,
            organization_id=organization_id,
            cloud_account_id=cloud_account_id,
            profile=profile,
            source_batch_id=source_batch_id,
            collector=collector,
            stats=stats,
            registered_resources=registered_resources,
            yield_records=True,
        )
    ]

    if collector.has_errors:
        records = []

    return IngestionValidationResult(
        data_type="utilization",
        provider=profile.provider,
        total_rows=stats.total_rows,
        records=records,
        errors=collector.errors,
        error_rows=collector.total_errors,
        truncated_errors=collector.truncated,
    )
