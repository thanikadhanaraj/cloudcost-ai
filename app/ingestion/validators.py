import csv
import re
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import IO

import pycountry

from app.ingestion.exceptions import (
    EmptyCSVError,
    MalformedCSVError,
    RowValidationError,
)

DECIMAL_QUANTUM = Decimal("0.000001")
MAX_NUMERIC_ABS = Decimal("1000000000000")  # 12 integer digits for NUMERIC(18, 6)
CURRENCY_RE = re.compile(r"^[A-Z]{3}$")
ISO_4217_CURRENCY_CODES: frozenset[str] = frozenset(
    currency.alpha_3.upper() for currency in pycountry.currencies
)
DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
INVOICE_MONTH_RE = re.compile(r"^(\d{4})-?(\d{2})$")

ALLOWED_PRICING_MODELS = frozenset(
    {"on_demand", "reserved", "savings_plan", "spot", "committed_use", "other"}
)
ALLOWED_AGGREGATION_TYPES = frozenset(
    {"average", "maximum", "minimum", "sum", "p95", "sample"}
)


@dataclass
class ErrorCollector:
    """Bounded collector for row-numbered validation errors."""

    max_errors: int = 100
    errors: list[RowValidationError] = field(default_factory=list)
    total_errors: int = 0
    truncated: bool = False

    def __post_init__(self) -> None:
        if self.max_errors < 1:
            raise ValueError("max_errors must be at least 1.")

    def add(self, row: int, field_name: str, message: str) -> None:
        """Record a validation error while bounding stored error objects."""
        self.total_errors += 1
        if len(self.errors) < self.max_errors:
            self.errors.append(
                RowValidationError(row=row, field=field_name, message=message)
            )
        else:
            self.truncated = True

    @property
    def has_errors(self) -> bool:
        return self.total_errors > 0


def open_csv_stream(
    stream: IO[str],
) -> tuple[list[str], Iterator[tuple[int, dict[str, str]]]]:
    """Open a CSV text stream, validate headers, and yield (row_number, row_dict) lazily.

    Reads line-by-line in bounded memory without loading the full file into RAM.
    """
    reader = csv.reader(stream)
    try:
        raw_headers = next(reader)
    except StopIteration as exc:
        raise EmptyCSVError("CSV file is empty.") from exc
    except (csv.Error, UnicodeDecodeError, ValueError) as exc:
        raise MalformedCSVError(f"Failed to parse CSV header: {exc}") from exc

    if any("\x00" in cell for cell in raw_headers):
        raise MalformedCSVError("CSV header contains invalid null bytes.")

    headers: list[str] = []
    seen_headers: set[str] = set()
    for idx, cell in enumerate(raw_headers):
        header = cell.strip()
        if idx == 0:
            header = header.lstrip("\ufeff")
        if not header:
            raise MalformedCSVError(
                f"CSV contains an empty column header at position {idx + 1}."
            )
        if header in seen_headers:
            raise MalformedCSVError(f"CSV contains duplicate column header '{header}'.")
        seen_headers.add(header)
        headers.append(header)

    expected_len = len(headers)

    def _iter_rows() -> Iterator[tuple[int, dict[str, str]]]:
        data_row_index = 0
        try:
            for raw_row in reader:
                if not raw_row:
                    continue
                if any("\x00" in cell for cell in raw_row):
                    raise MalformedCSVError(
                        f"Row {data_row_index + 1} contains invalid null bytes."
                    )
                data_row_index += 1
                if len(raw_row) != expected_len:
                    raise MalformedCSVError(
                        f"Row {data_row_index} has {len(raw_row)} columns; "
                        f"expected {expected_len}."
                    )
                yield data_row_index, dict(zip(headers, raw_row, strict=True))
        except (csv.Error, UnicodeDecodeError) as exc:
            raise MalformedCSVError(
                f"Malformed CSV near data row {data_row_index + 1}: {exc}"
            ) from exc

    return headers, _iter_rows()


def parse_optional_text(raw_value: str | None) -> str | None:
    """Return stripped non-empty string or None."""
    if raw_value is None:
        return None
    stripped = raw_value.strip()
    return stripped if stripped else None


def parse_required_text(raw_value: str | None, field_name: str) -> str:
    """Return stripped non-empty string or raise ValueError."""
    value = parse_optional_text(raw_value)
    if value is None:
        raise ValueError(f"Missing required value for '{field_name}'.")
    return value


def parse_decimal(
    raw_value: str | None,
    field_name: str,
    *,
    allow_none: bool = False,
) -> Decimal | None:
    """Parse a finite fixed-precision Decimal compatible with NUMERIC(18, 6)."""
    cleaned = parse_optional_text(raw_value)
    if cleaned is None:
        if allow_none:
            return None
        raise ValueError(f"Missing required decimal value for '{field_name}'.")

    try:
        value = Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(
            f"Invalid decimal value '{cleaned}' for '{field_name}'."
        ) from exc

    if not value.is_finite():
        raise ValueError(
            f"Non-finite decimal value '{cleaned}' is not allowed for '{field_name}'."
        )

    quantized = value.quantize(DECIMAL_QUANTUM, rounding=ROUND_HALF_UP)
    if abs(quantized) >= MAX_NUMERIC_ABS:
        raise ValueError(
            f"Decimal value for '{field_name}' exceeds NUMERIC(18, 6) range."
        )
    return quantized


def parse_positive_int(
    raw_value: str | None,
    field_name: str,
    *,
    allow_none: bool = False,
) -> int | None:
    """Parse a positive integer value."""
    cleaned = parse_optional_text(raw_value)
    if cleaned is None:
        if allow_none:
            return None
        raise ValueError(f"Missing required integer value for '{field_name}'.")
    try:
        value = int(cleaned)
    except ValueError as exc:
        raise ValueError(
            f"Invalid integer value '{cleaned}' for '{field_name}'."
        ) from exc
    if value <= 0:
        raise ValueError(f"'{field_name}' must be greater than zero.")
    return value


def parse_utc_timestamp(
    raw_value: str | None,
    field_name: str,
    *,
    allow_none: bool = False,
    end_of_day_if_date_only: bool = False,
) -> datetime | None:
    """Parse an ISO-8601 timestamp or date and normalize it to timezone-aware UTC."""
    cleaned = parse_optional_text(raw_value)
    if cleaned is None:
        if allow_none:
            return None
        raise ValueError(f"Missing required timestamp for '{field_name}'.")

    if DATE_ONLY_RE.match(cleaned):
        try:
            parsed_date = date.fromisoformat(cleaned)
        except ValueError as exc:
            raise ValueError(
                f"Invalid date '{cleaned}' for '{field_name}'."
            ) from exc
        if end_of_day_if_date_only:
            return datetime(
                parsed_date.year,
                parsed_date.month,
                parsed_date.day,
                23,
                59,
                59,
                999999,
                tzinfo=timezone.utc,
            )
        return datetime(
            parsed_date.year,
            parsed_date.month,
            parsed_date.day,
            0,
            0,
            0,
            tzinfo=timezone.utc,
        )

    try:
        dt = datetime.fromisoformat(cleaned)
    except ValueError as exc:
        raise ValueError(
            f"Invalid timestamp '{cleaned}' for '{field_name}'."
        ) from exc

    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def parse_invoice_month_period(raw_value: str | None) -> tuple[datetime, datetime]:
    """Parse a GCP invoice.month value (YYYYMM or YYYY-MM) into a UTC period."""
    cleaned = parse_required_text(raw_value, "invoice.month")
    match = INVOICE_MONTH_RE.match(cleaned)
    if not match:
        raise ValueError(
            f"Invalid invoice.month '{cleaned}'; expected YYYYMM or YYYY-MM."
        )
    year = int(match.group(1))
    month = int(match.group(2))
    if month < 1 or month > 12:
        raise ValueError(f"Invalid month '{month}' in invoice.month '{cleaned}'.")
    start = datetime(year, month, 1, 0, 0, 0, tzinfo=timezone.utc)
    if month == 12:
        end = datetime(year + 1, 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    else:
        end = datetime(year, month + 1, 1, 0, 0, 0, tzinfo=timezone.utc)
    return start, end


def validate_currency(raw_value: str | None) -> str:
    """Validate and normalize a 3-letter ISO 4217 currency code."""
    cleaned = parse_required_text(raw_value, "currency").upper()
    preview = cleaned if len(cleaned) <= 16 else f"{cleaned[:16]}..."
    if not CURRENCY_RE.match(cleaned):
        raise ValueError(
            f"Invalid currency code '{preview}'; expected a 3-letter ISO 4217 code."
        )
    if cleaned not in ISO_4217_CURRENCY_CODES:
        raise ValueError(
            f"Invalid currency code '{preview}'; not a recognized ISO 4217 currency code."
        )
    return cleaned


def validate_billing_period(start: datetime, end: datetime) -> None:
    """Ensure billing_period_end is strictly greater than billing_period_start."""
    if end <= start:
        raise ValueError("billing_period_end must be greater than billing_period_start.")


def validate_time_window(start: datetime | None, end: datetime | None) -> None:
    """Ensure optional window end is >= window start when both are provided."""
    if start is not None and end is not None and end < start:
        raise ValueError("Window end timestamp must be >= window start timestamp.")
