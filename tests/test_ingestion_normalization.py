import io
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from app.ingestion import (
    NormalizedBillingRecord,
    NormalizedUtilizationMetric,
    process_billing_csv,
    process_utilization_csv,
)

FIXTURES_DIR = Path(__file__).parent / "fixtures"
ORG_ID = uuid4()
ACCOUNT_ID = uuid4()
BATCH_ID = uuid4()


def test_aws_billing_normalization_with_registered_and_unregistered_resources() -> None:
    """Normalize AWS billing fixture using Decimal precision and UTC conversion."""
    registered_resource_id = uuid4()
    registered_project_id = uuid4()
    registered = {
        "i-0abc123def4567890": (registered_resource_id, registered_project_id)
    }

    with (FIXTURES_DIR / "aws_billing.csv").open(encoding="utf-8") as handle:
        result = process_billing_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
            registered_resources=registered,
        )

    assert result.is_valid
    assert result.total_rows == 2
    assert len(result.records) == 2

    first = result.records[0]
    assert isinstance(first, NormalizedBillingRecord)
    assert first.organization_id == ORG_ID
    assert first.cloud_account_id == ACCOUNT_ID
    assert first.cloud_resource_id == registered_resource_id
    assert first.business_project_id == registered_project_id
    assert first.provider == "aws"
    assert first.provider_service == "AmazonEC2"
    assert first.cost_amount == Decimal("0.041600")
    assert isinstance(first.cost_amount, Decimal)
    assert first.usage_quantity == Decimal("1.000000")
    assert first.usage_unit == "hours"
    assert first.currency == "USD"
    assert first.pricing_model == "on_demand"
    assert first.source_line_item_id == "cur-line-987654321"
    assert first.raw_payload["product/instanceType"] == "t3.medium"

    second = result.records[1]
    assert second.cloud_resource_id is None
    assert second.business_project_id is None
    assert second.provider_resource_id == "arn:aws:rds:us-east-1:123456789012:db:orders-db"
    assert second.currency == "USD"
    assert second.pricing_model == "reserved"
    assert second.usage_start_at == datetime(2026, 11, 15, 5, 0, 0, tzinfo=timezone.utc)


def test_azure_billing_account_level_support_fee_nullable_fields() -> None:
    """Allow nullable resource and usage fields without fabricating values."""
    with (FIXTURES_DIR / "azure_billing_support_fee.csv").open(
        encoding="utf-8"
    ) as handle:
        result = process_billing_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="azure",
            source_batch_id=BATCH_ID,
        )

    assert result.is_valid
    assert len(result.records) == 2

    support_fee = result.records[0]
    assert support_fee.provider == "azure"
    assert support_fee.provider_service == "Support"
    assert support_fee.provider_resource_id is None
    assert support_fee.cloud_resource_id is None
    assert support_fee.region is None
    assert support_fee.usage_start_at is None
    assert support_fee.usage_end_at is None
    assert support_fee.usage_type is None
    assert support_fee.usage_quantity is None
    assert support_fee.usage_unit is None
    assert support_fee.pricing_model is None
    assert support_fee.cost_amount == Decimal("2400.000000")
    assert support_fee.currency == "INR"
    assert support_fee.raw_payload == {"ChargeType": "Fee"}

    vm_row = result.records[1]
    assert vm_row.usage_quantity == Decimal("24.000000")
    assert vm_row.usage_unit == "hours"
    assert vm_row.usage_start_at == datetime(2026, 11, 15, 0, 0, 0, tzinfo=timezone.utc)
    assert vm_row.usage_end_at == datetime(
        2026, 11, 15, 23, 59, 59, 999999, tzinfo=timezone.utc
    )


def test_gcp_billing_invoice_month_and_negative_credit_normalization() -> None:
    """Derive UTC billing periods from GCP invoice.month and support negative credits."""
    with (FIXTURES_DIR / "gcp_billing.csv").open(encoding="utf-8") as handle:
        result = process_billing_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="gcp",
            source_batch_id=BATCH_ID,
        )

    assert result.is_valid
    assert len(result.records) == 2

    nov_row, dec_row = result.records
    assert nov_row.billing_period_start == datetime(
        2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc
    )
    assert nov_row.billing_period_end == datetime(
        2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc
    )
    assert nov_row.usage_unit == "gb_month"
    assert nov_row.raw_payload["sku.id"] == "9F12-ABCD-3456"

    assert dec_row.billing_period_start == datetime(
        2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc
    )
    assert dec_row.billing_period_end == datetime(
        2027, 1, 1, 0, 0, 0, tzinfo=timezone.utc
    )
    assert dec_row.cost_amount == Decimal("-0.500000")
    assert dec_row.pricing_model == "committed_use"


def test_utilization_normalization_across_aws_azure_and_gcp() -> None:
    """Normalize AWS, Azure, and GCP utilization CSVs including ratio-to-percent scaling."""
    with (FIXTURES_DIR / "aws_utilization.csv").open(encoding="utf-8") as handle:
        aws_res = process_utilization_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="aws",
            source_batch_id=BATCH_ID,
        )
    assert aws_res.is_valid
    aws_cpu = aws_res.records[0]
    assert isinstance(aws_cpu, NormalizedUtilizationMetric)
    assert aws_cpu.metric_name == "cpu_utilization"
    assert aws_cpu.metric_value == Decimal("4.250000")
    assert aws_cpu.unit == "percent"
    assert aws_cpu.aggregation_type == "average"
    assert aws_cpu.window_start_at == datetime(2026, 11, 15, 10, 0, 0, tzinfo=timezone.utc)
    assert aws_cpu.window_end_at == datetime(2026, 11, 15, 10, 5, 0, tzinfo=timezone.utc)

    with (FIXTURES_DIR / "azure_utilization.csv").open(encoding="utf-8") as handle:
        az_res = process_utilization_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="azure",
            source_batch_id=BATCH_ID,
        )
    assert az_res.is_valid
    assert az_res.records[0].metric_name == "cpu_utilization"
    assert az_res.records[1].metric_name == "network_out_bytes"
    assert az_res.records[1].aggregation_type == "sum"

    with (FIXTURES_DIR / "gcp_utilization.csv").open(encoding="utf-8") as handle:
        gcp_res = process_utilization_csv(
            handle,
            organization_id=ORG_ID,
            cloud_account_id=ACCOUNT_ID,
            account_provider="gcp",
            source_batch_id=BATCH_ID,
        )
    assert gcp_res.is_valid
    gcp_cpu = gcp_res.records[0]
    assert gcp_cpu.metric_name == "cpu_utilization"
    assert gcp_cpu.metric_value == Decimal("18.500000")
    assert gcp_cpu.unit == "percent"
    assert gcp_cpu.aggregation_type == "average"
    assert gcp_cpu.raw_payload["raw_unit"] == "10^2.%"


def test_duplicate_looking_billing_rows_and_batch_independent_idempotency() -> None:
    """Preserve identical summarized rows within one file and keep keys batch-independent."""
    summarized_csv = (
        "MeterCategory,BillingPeriodStartDate,BillingPeriodEndDate,"
        "CostInBillingCurrency,BillingCurrencyCode\n"
        "Storage,2026-11-01,2026-12-01,1.20,USD\n"
        "Storage,2026-11-01,2026-12-01,1.20,USD\n"
    )
    batch_1 = process_billing_csv(
        io.StringIO(summarized_csv),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="azure",
        source_batch_id=uuid4(),
    )
    batch_2 = process_billing_csv(
        io.StringIO(summarized_csv),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="azure",
        source_batch_id=uuid4(),
    )

    assert batch_1.is_valid and batch_2.is_valid
    assert len(batch_1.records) == 2
    assert batch_1.records[0].idempotency_key != batch_1.records[1].idempotency_key
    assert batch_1.records[0].idempotency_key == batch_2.records[0].idempotency_key
    assert batch_1.records[1].idempotency_key == batch_2.records[1].idempotency_key


def test_untrusted_csv_tenant_columns_ignored() -> None:
    """Ignore organization_id or uploader columns if present inside CSV data."""
    malicious_csv = (
        "organization_id,uploaded_by_user_id,lineItem/ProductCode,"
        "bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
        "lineItem/UnblendedCost,lineItem/CurrencyCode\n"
        f"{uuid4()},{uuid4()},AmazonS3,2026-11-01,2026-12-01,3.50,USD\n"
    )
    result = process_billing_csv(
        io.StringIO(malicious_csv),
        organization_id=ORG_ID,
        cloud_account_id=ACCOUNT_ID,
        account_provider="aws",
        source_batch_id=BATCH_ID,
    )
    assert result.is_valid
    assert result.records[0].organization_id == ORG_ID
    assert result.records[0].cloud_account_id == ACCOUNT_ID
