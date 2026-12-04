import io
from pathlib import Path
from uuid import uuid4

import pytest

from app.ingestion import (
    EmptyCSVError,
    MalformedCSVError,
    MissingRequiredColumnsError,
    ProviderMismatchError,
    UnsupportedProviderError,
    process_billing_csv,
    process_utilization_csv,
)
from app.ingestion.validators import validate_currency

FIXTURES_DIR = Path(__file__).parent / "fixtures"
ORG_ID = uuid4()
ACCOUNT_ID = uuid4()
BATCH_ID = uuid4()


def test_empty_csv_files() -> None:
    """Reject empty files, whitespace-only files, and header-only CSVs."""
    with pytest.raises(EmptyCSVError):
        process_billing_csv(
            io.StringIO(""),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )

    header_only = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,"
        "bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
    )
    with pytest.raises(EmptyCSVError):
        process_billing_csv(
            io.StringIO(header_only),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )

    util_header_only = "InstanceId,MetricName,Average,Unit,Timestamp\n"
    with pytest.raises(EmptyCSVError):
        process_utilization_csv(
            io.StringIO(util_header_only),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )


def test_malformed_csv_files() -> None:
    """Reject duplicate headers, null bytes, unbalanced quotes, and ragged rows."""
    dup_headers = (
        "lineItem/ProductCode,lineItem/ProductCode,bill/BillingPeriodStartDate,"
        "bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        "AmazonEC2,AmazonEC2,2026-11-01,2026-12-01,1.0,USD\n"
    )
    with pytest.raises(MalformedCSVError, match="duplicate"):
        process_billing_csv(
            io.StringIO(dup_headers),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )

    null_bytes = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,"
        "bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        "AmazonEC2,2026-11-01,2026-12-01,1.0\x00,USD\n"
    )
    with pytest.raises(MalformedCSVError, match="null bytes"):
        process_billing_csv(
            io.StringIO(null_bytes),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )

    ragged_row = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,"
        "bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        "AmazonEC2,2026-11-01,2026-12-01,1.0\n"
    )
    with pytest.raises(MalformedCSVError, match="expected 5"):
        process_billing_csv(
            io.StringIO(ragged_row),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )


def test_missing_required_columns() -> None:
    """Reject billing and utilization CSVs missing required canonical columns."""
    missing_cost = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,"
        "bill/BillingPeriodEndDate,lineItem/CurrencyCode\n"
        "AmazonEC2,2026-11-01,2026-12-01,USD\n"
    )
    with pytest.raises(MissingRequiredColumnsError, match="cost_amount"):
        process_billing_csv(
            io.StringIO(missing_cost),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )

    missing_resource = "MetricName,Average,Unit,Timestamp\nCPUUtilization,4.2,Percent,2026-11-15T10:00:00Z\n"
    with pytest.raises(MissingRequiredColumnsError, match="provider_resource_id"):
        process_utilization_csv(
            io.StringIO(missing_resource),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )


def test_ambiguous_provider_mapping_columns_rejected() -> None:
    """Reject CSVs containing multiple candidate columns for one canonical field."""
    ambiguous_azure = (
        "BillingPeriodStartDate,BillingPeriodEndDate,MeterCategory,"
        "CostInBillingCurrency,PreTaxCost,BillingCurrencyCode\n"
        "2026-11-01,2026-12-01,Support,10.00,10.00,USD\n"
    )
    with pytest.raises(MissingRequiredColumnsError, match="Ambiguous mapping"):
        process_billing_csv(
            io.StringIO(ambiguous_azure),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="azure",
            source_batch_id=BATCH_ID,
        )


def test_provider_mismatch_and_unsupported_provider() -> None:
    """Reject unsupported providers, declared mismatches, and cross-provider CSV headers."""
    with pytest.raises(UnsupportedProviderError):
        process_billing_csv(
            io.StringIO("a,b\n1,2\n"),
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="oracle",
            source_batch_id=BATCH_ID,
        )

    with (FIXTURES_DIR / "aws_billing.csv").open(encoding="utf-8") as handle:
        with pytest.raises(ProviderMismatchError):
            process_billing_csv(
                handle,
                organization_id=ORG_ID,
                cloud_account_id=ACCOUNT_ID,
                account_provider="aws",
                source_batch_id=BATCH_ID,
                declared_provider="azure",
            )

    with (FIXTURES_DIR / "aws_billing.csv").open(encoding="utf-8") as handle:
        with pytest.raises(ProviderMismatchError, match="appear to belong to 'aws'"):
            process_billing_csv(
                handle,
                organization_id=ORG_ID,
                cloud_account_id=ACCOUNT_ID,
                account_provider="azure",
                source_batch_id=BATCH_ID,
            )


def test_missing_required_values_and_invalid_decimals_timestamps_currency() -> None:
    """Collect row-numbered errors for missing values, NaN/Inf decimals, bad dates, and currency."""
    csv_content = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
        "lineItem/UsageStartDate,lineItem/UsageEndDate,lineItem/UsageAmount,"
        "lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        ",2026-11-01,2026-12-01,,,1.0,5.00,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,,,1.0,NaN,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,,,Infinity,5.00,USD\n"
        "AmazonEC2,not-a-date,2026-12-01,,,1.0,5.00,USD\n"
        "AmazonEC2,2026-12-01,2026-11-01,,,1.0,5.00,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,2026-11-15T12:00:00Z,2026-11-15T11:00:00Z,1.0,5.00,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,,,1.0,5.00,US\n"
        "AmazonEC2,2026-11-01,2026-12-01,,,1.0,abc,123\n"
    )
    result = process_billing_csv(
        io.StringIO(csv_content),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
    )

    assert not result.is_valid
    assert result.total_rows == 8
    assert result.records == []
    assert result.error_rows == 9
    assert [(e.row, e.field) for e in result.errors] == [
        (1, "provider_service"),
        (2, "cost_amount"),
        (3, "usage_quantity"),
        (4, "billing_period_start"),
        (5, "billing_period_end"),
        (6, "usage_end_at"),
        (7, "currency"),
        (8, "cost_amount"),
        (8, "currency"),
    ]


def test_utilization_validation_errors_and_bounded_error_collection() -> None:
    """Validate required utilization fields and bound stored errors to max_errors."""
    csv_content = (
        "InstanceId,MetricName,Average,Unit,Timestamp,window_start_at,window_end_at\n"
        ",CPUUtilization,10.0,Percent,2026-11-15T10:00:00Z,,\n"
        "i-1,CPUUtilization,Infinity,Percent,2026-11-15T10:00:00Z,,\n"
        "i-1,CPUUtilization,10.0,,2026-11-15T10:00:00Z,,\n"
        "i-1,CPUUtilization,10.0,Percent,bad-ts,,\n"
        "i-1,CPUUtilization,10.0,Percent,2026-11-15T10:00:00Z,2026-11-15T10:10:00Z,2026-11-15T10:00:00Z\n"
    )
    result = process_utilization_csv(
        io.StringIO(csv_content),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
        max_errors=3,
    )

    assert not result.is_valid
    assert result.total_rows == 5
    assert result.records == []
    assert result.error_rows == 5
    assert len(result.errors) == 3
    assert result.truncated_errors is True
    assert [(e.row, e.field) for e in result.errors] == [
        (1, "provider_resource_id"),
        (2, "metric_value"),
        (3, "unit"),
    ]


def test_row_level_provider_column_mismatch() -> None:
    """Reject rows whose inline provider column disagrees with the cloud account provider."""
    csv_content = (
        "provider,InstanceId,MetricName,Average,Unit,Timestamp\n"
        "gcp,i-1,CPUUtilization,10.0,Percent,2026-11-15T10:00:00Z\n"
    )
    result = process_utilization_csv(
        io.StringIO(csv_content),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
    )
    assert not result.is_valid
    assert result.errors[0].row == 1
    assert result.errors[0].field == "provider"


@pytest.mark.parametrize(
    ("raw_currency", "expected"),
    [
        ("USD", "USD"),
        ("INR", "INR"),
        ("EUR", "EUR"),
        ("inr", "INR"),
        ("  usd  ", "USD"),
        ("\t eur \n", "EUR"),
    ],
)
def test_validate_currency_accepts_and_normalizes_iso_4217_codes(
    raw_currency: str, expected: str
) -> None:
    """Accept valid ISO 4217 currency codes, trimming whitespace and uppercasing."""
    assert validate_currency(raw_currency) == expected


@pytest.mark.parametrize(
    "invalid_currency",
    [
        "ZZZ",
        "ABC",
        "US",
        "USDD",
        "",
        "   ",
        None,
    ],
)
def test_validate_currency_rejects_non_iso_invalid_length_and_empty_codes(
    invalid_currency: str | None,
) -> None:
    """Reject unknown 3-letter codes, wrong lengths, and empty/missing currencies."""
    with pytest.raises(ValueError):
        validate_currency(invalid_currency)


def test_billing_csv_currency_validation_accepts_iso_and_rejects_unknown_codes() -> None:
    """Verify ISO 4217 currency normalization and rejection in billing CSV ingestion."""
    csv_content = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
        "lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,  inr \n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,EUR\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,ZZZ\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,ABC\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,US\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,USDD\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,\n"
    )
    result = process_billing_csv(
        io.StringIO(csv_content),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
    )

    assert not result.is_valid
    assert result.total_rows == 8
    assert [(r.cost_amount, r.currency) for r in result.records] == []
    assert [(e.row, e.field) for e in result.errors] == [
        (4, "currency"),
        (5, "currency"),
        (6, "currency"),
        (7, "currency"),
        (8, "currency"),
    ]

    valid_csv = (
        "lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
        "lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,USD\n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,  inr \n"
        "AmazonEC2,2026-11-01,2026-12-01,10.00,EUR\n"
    )
    valid_result = process_billing_csv(
        io.StringIO(valid_csv),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
    )
    assert valid_result.is_valid
    assert [r.currency for r in valid_result.records] == ["USD", "INR", "EUR"]
