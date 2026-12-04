from __future__ import annotations

import io
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Iterator
from uuid import UUID, uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session

import app.services.ingestion_service as ingestion_service
from app.db.session import SessionLocal
from app.ingestion.exceptions import (
    FileSizeLimitExceededError,
    IngestionAuthorizationError,
    IngestionPersistenceError,
    ProviderMismatchError,
)
from app.models import (
    BillingRecord,
    BusinessProject,
    CloudAccount,
    CloudResource,
    IngestionBatch,
    Organization,
    OrganizationMembership,
    ResourceUtilizationMetric,
    User,
)
from app.services import ingest_billing_csv, ingest_utilization_csv

FIXTURES_DIR = Path(__file__).parent / "fixtures"


@dataclass
class TenantFixture:
    """Isolated PostgreSQL tenant entities created for a single integration test."""

    org_id: UUID
    user_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    gcp_account_id: UUID
    project_id: UUID
    ec2_resource_id: UUID
    vm_resource_id: UUID
    extra_org_ids: list[UUID] = field(default_factory=list)
    extra_user_ids: list[UUID] = field(default_factory=list)


@contextmanager
def isolated_pg_tenant(*, uploader_role: str = "admin") -> Iterator[tuple[Session, TenantFixture]]:
    """Provision isolated PostgreSQL tenant fixtures and cascade-clean them on exit."""
    suffix = uuid4().hex[:12]
    setup_db = SessionLocal()
    org = Organization(name=f"Test Org {suffix}", slug=f"test-org-{suffix}")
    user = User(
        email=f"uploader-{suffix}@example.com",
        full_name="Test Uploader",
        password_hash="not-a-real-secret-hash",
    )
    setup_db.add_all([org, user])
    setup_db.flush()

    membership = OrganizationMembership(
        organization_id=org.id,
        user_id=user.id,
        role=uploader_role,
    )
    aws_acc = CloudAccount(
        organization_id=org.id,
        provider="aws",
        provider_account_id=f"aws-{suffix}",
        name=f"AWS Account {suffix}",
    )
    azure_acc = CloudAccount(
        organization_id=org.id,
        provider="azure",
        provider_account_id=f"az-{suffix}",
        name=f"Azure Account {suffix}",
    )
    gcp_acc = CloudAccount(
        organization_id=org.id,
        provider="gcp",
        provider_account_id=f"gcp-{suffix}",
        name=f"GCP Account {suffix}",
    )
    project = BusinessProject(
        organization_id=org.id,
        name=f"Core Platform {suffix}",
        code=f"CORE-{suffix[:6]}",
    )
    setup_db.add_all([membership, aws_acc, azure_acc, gcp_acc, project])
    setup_db.flush()

    ec2_resource = CloudResource(
        organization_id=org.id,
        cloud_account_id=aws_acc.id,
        business_project_id=project.id,
        provider_resource_id="i-0abc123def4567890",
        resource_name="api-node-01",
        resource_type="compute_instance",
        provider_service="AmazonEC2",
        region="us-east-1",
    )
    vm_resource = CloudResource(
        organization_id=org.id,
        cloud_account_id=azure_acc.id,
        business_project_id=project.id,
        provider_resource_id="/subscriptions/sub-1/resourceGroups/rg/providers/Microsoft.Compute/virtualMachines/vm-01",
        resource_name="vm-01",
        resource_type="compute_instance",
        provider_service="Virtual Machines",
        region="eastus",
    )
    setup_db.add_all([ec2_resource, vm_resource])
    setup_db.commit()

    fixture = TenantFixture(
        org_id=org.id,
        user_id=user.id,
        aws_account_id=aws_acc.id,
        azure_account_id=azure_acc.id,
        gcp_account_id=gcp_acc.id,
        project_id=project.id,
        ec2_resource_id=ec2_resource.id,
        vm_resource_id=vm_resource.id,
    )
    setup_db.close()

    work_db = SessionLocal()
    try:
        yield work_db, fixture
    finally:
        work_db.rollback()
        work_db.close()

        cleanup_db = SessionLocal()
        try:
            for extra_org_id in fixture.extra_org_ids:
                obj = cleanup_db.get(Organization, extra_org_id)
                if obj is not None:
                    cleanup_db.delete(obj)
            main_org = cleanup_db.get(Organization, fixture.org_id)
            if main_org is not None:
                cleanup_db.delete(main_org)
            for extra_user_id in fixture.extra_user_ids:
                usr = cleanup_db.get(User, extra_user_id)
                if usr is not None:
                    cleanup_db.delete(usr)
            main_user = cleanup_db.get(User, fixture.user_id)
            if main_user is not None:
                cleanup_db.delete(main_user)
            cleanup_db.commit()
        finally:
            cleanup_db.close()


def test_valid_billing_csv_persists_records_and_batch_metadata() -> None:
    """Persist AWS billing CSV into PostgreSQL, linking registered resources only."""
    with isolated_pg_tenant() as (db, ctx):
        with (FIXTURES_DIR / "aws_billing.csv").open("rb") as handle:
            result = ingest_billing_csv(
                db,
                organization_id=ctx.org_id,
                cloud_account_id=ctx.aws_account_id,
                uploaded_by_user_id=ctx.user_id,
                source_file_name=r"C:\fakepath\exports\aws_billing.csv",
                file_stream=handle,
            )

        assert result.status == "completed"
        assert result.source_file_name == "aws_billing.csv"
        assert result.provider == "aws"
        assert result.total_rows == 2
        assert result.inserted_rows == 2
        assert result.duplicate_rows == 0
        assert result.error_rows == 0
        assert len(result.file_sha256) == 64
        assert result.file_size_bytes > 0

        batch = db.get(IngestionBatch, result.batch_id)
        assert batch is not None
        assert batch.status == "completed"
        assert batch.source_file_name == "aws_billing.csv"
        assert batch.total_rows == 2
        assert batch.inserted_rows == 2
        assert batch.duplicate_rows == 0
        assert batch.error_rows == 0
        assert batch.completed_at is not None

        rows = db.scalars(
            select(BillingRecord)
            .where(BillingRecord.organization_id == ctx.org_id)
            .order_by(BillingRecord.source_row_number)
        ).all()
        assert len(rows) == 2

        assert rows[0].cloud_resource_id == ctx.ec2_resource_id
        assert rows[0].business_project_id == ctx.project_id
        assert rows[0].cost_amount == Decimal("0.041600")
        assert rows[0].currency == "USD"
        assert rows[0].source_batch_id == batch.id

        # Second row references an unregistered RDS ARN -> NULL cloud_resource_id
        assert rows[1].cloud_resource_id is None
        assert rows[1].business_project_id is None
        assert rows[1].provider_resource_id == "arn:aws:rds:us-east-1:123456789012:db:orders-db"


def test_valid_utilization_csv_persists_observations() -> None:
    """Persist GCP utilization observations into PostgreSQL with ratio scaling."""
    with isolated_pg_tenant() as (db, ctx):
        with (FIXTURES_DIR / "gcp_utilization.csv").open("rb") as handle:
            result = ingest_utilization_csv(
                db,
                organization_id=ctx.org_id,
                cloud_account_id=ctx.gcp_account_id,
                uploaded_by_user_id=ctx.user_id,
                source_file_name="/tmp/gcp_utilization.csv",
                file_stream=handle,
            )

        assert result.status == "completed"
        assert result.source_file_name == "gcp_utilization.csv"
        assert result.total_rows == 2
        assert result.inserted_rows == 2
        assert result.duplicate_rows == 0
        assert result.error_rows == 0

        metrics = db.scalars(
            select(ResourceUtilizationMetric)
            .where(ResourceUtilizationMetric.organization_id == ctx.org_id)
            .order_by(ResourceUtilizationMetric.source_row_number)
        ).all()
        assert len(metrics) == 2
        assert metrics[0].metric_name == "cpu_utilization"
        assert metrics[0].metric_value == Decimal("18.500000")
        assert metrics[0].unit == "percent"
        assert metrics[0].cloud_resource_id is None


def test_invalid_row_fails_batch_and_persists_zero_data_records() -> None:
    """Reject entire batch atomically when any CSV row fails validation."""
    with isolated_pg_tenant() as (db, ctx):
        bad_billing_csv = (
            b"lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
            b"lineItem/UnblendedCost,lineItem/CurrencyCode\n"
            b"AmazonEC2,2026-11-01,2026-12-01,10.00,USD\n"
            b"AmazonS3,2026-11-01,2026-12-01,4.50,ZZZ\n"
        )
        result = ingest_billing_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.aws_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="bad_currency.csv",
            file_stream=io.BytesIO(bad_billing_csv),
        )

        assert result.status == "failed"
        assert result.total_rows == 2
        assert result.inserted_rows == 0
        assert result.duplicate_rows == 0
        assert result.error_rows == 1
        assert len(result.errors) == 1
        assert result.errors[0].row == 2
        assert result.errors[0].field == "currency"

        batch = db.get(IngestionBatch, result.batch_id)
        assert batch is not None
        assert batch.status == "failed"
        assert batch.total_rows == 2
        assert batch.inserted_rows == 0
        assert batch.duplicate_rows == 0
        assert batch.error_rows == 1
        assert batch.completed_at is not None
        assert batch.error_summary[0]["row"] == 2
        assert batch.error_summary[0]["field"] == "currency"

        persisted_count = db.scalar(
            select(func.count(BillingRecord.id)).where(
                BillingRecord.organization_id == ctx.org_id
            )
        )
        assert persisted_count == 0


def test_duplicate_upload_skips_duplicates_and_preserves_legitimate_repeats_and_revisions() -> None:
    """Verify PostgreSQL ON CONFLICT DO NOTHING idempotency, repeated rows, and revisions."""
    with isolated_pg_tenant() as (db, ctx):
        summarized_csv = (
            b"MeterCategory,BillingPeriodStartDate,BillingPeriodEndDate,"
            b"CostInBillingCurrency,BillingCurrencyCode\n"
            b"Storage,2026-11-01,2026-12-01,1.20,USD\n"
            b"Storage,2026-11-01,2026-12-01,1.20,USD\n"
        )
        first = ingest_billing_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.azure_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="azure_nov_v1.csv",
            file_stream=io.BytesIO(summarized_csv),
        )
        assert first.status == "completed"
        assert first.total_rows == 2
        assert first.inserted_rows == 2
        assert first.duplicate_rows == 0

        # Re-upload the same content with a different filename -> 0 inserted, 2 skipped
        second = ingest_billing_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.azure_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="azure_nov_reupload.csv",
            file_stream=io.BytesIO(summarized_csv),
        )
        assert second.status == "completed"
        assert second.total_rows == 2
        assert second.inserted_rows == 0
        assert second.duplicate_rows == 2

        # Upload a revised charge (1.50 instead of 1.20) -> preserved as distinct row
        revised_csv = (
            b"MeterCategory,BillingPeriodStartDate,BillingPeriodEndDate,"
            b"CostInBillingCurrency,BillingCurrencyCode\n"
            b"Storage,2026-11-01,2026-12-01,1.50,USD\n"
        )
        third = ingest_billing_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.azure_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="azure_nov_revised.csv",
            file_stream=io.BytesIO(revised_csv),
        )
        assert third.status == "completed"
        assert third.inserted_rows == 1
        assert third.duplicate_rows == 0

        total_rows = db.scalar(
            select(func.count(BillingRecord.id)).where(
                BillingRecord.cloud_account_id == ctx.azure_account_id
            )
        )
        assert total_rows == 3


def test_unknown_provider_resource_id_never_creates_cloud_resource() -> None:
    """Unknown provider_resource_id stays NULL on BillingRecord without creating CloudResource."""
    with isolated_pg_tenant() as (db, ctx):
        initial_resource_count = db.scalar(
            select(func.count(CloudResource.id)).where(
                CloudResource.organization_id == ctx.org_id
            )
        )

        unknown_res_csv = (
            b"lineItem/ResourceId,lineItem/ProductCode,bill/BillingPeriodStartDate,"
            b"bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
            b"i-doesnotexist999,AmazonEC2,2026-11-01,2026-12-01,7.25,USD\n"
        )
        result = ingest_billing_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.aws_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="unknown_resource.csv",
            file_stream=io.BytesIO(unknown_res_csv),
        )

        assert result.status == "completed"
        assert result.inserted_rows == 1

        after_resource_count = db.scalar(
            select(func.count(CloudResource.id)).where(
                CloudResource.organization_id == ctx.org_id
            )
        )
        assert after_resource_count == initial_resource_count

        record = db.scalar(
            select(BillingRecord).where(
                BillingRecord.source_batch_id == result.batch_id
            )
        )
        assert record is not None
        assert record.provider_resource_id == "i-doesnotexist999"
        assert record.cloud_resource_id is None
        assert record.business_project_id is None


def test_account_and_provider_mismatch_rejected() -> None:
    """Reject declared provider mismatch pre-flight and CSV header mismatch during Stage B."""
    with isolated_pg_tenant() as (db, ctx):
        with (FIXTURES_DIR / "aws_billing.csv").open("rb") as handle:
            with pytest.raises(ProviderMismatchError):
                ingest_billing_csv(
                    db,
                    organization_id=ctx.org_id,
                    cloud_account_id=ctx.aws_account_id,
                    uploaded_by_user_id=ctx.user_id,
                    source_file_name="aws_billing.csv",
                    file_stream=handle,
                    declared_provider="azure",
                )

        pre_flight_batches = db.scalar(
            select(func.count(IngestionBatch.id)).where(
                IngestionBatch.organization_id == ctx.org_id
            )
        )
        assert pre_flight_batches == 0

        with (FIXTURES_DIR / "gcp_billing.csv").open("rb") as handle:
            with pytest.raises(ProviderMismatchError):
                ingest_billing_csv(
                    db,
                    organization_id=ctx.org_id,
                    cloud_account_id=ctx.aws_account_id,
                    uploaded_by_user_id=ctx.user_id,
                    source_file_name="gcp_billing.csv",
                    file_stream=handle,
                )

        failed_batch = db.scalar(
            select(IngestionBatch).where(
                IngestionBatch.organization_id == ctx.org_id
            )
        )
        assert failed_batch is not None
        assert failed_batch.status == "failed"
        assert failed_batch.error_message is not None


def test_cross_organization_account_member_role_and_resource_isolation() -> None:
    """Enforce org/account ownership, owner/admin uploader role, and resource isolation."""
    with isolated_pg_tenant() as (db, ctx_a):
        suffix = uuid4().hex[:12]
        setup_b = SessionLocal()
        org_b = Organization(name=f"Org B {suffix}", slug=f"org-b-{suffix}")
        user_b = User(
            email=f"user-b-{suffix}@example.com",
            full_name="User B",
            password_hash="not-a-real-secret-hash",
        )
        member_only_user = User(
            email=f"member-{suffix}@example.com",
            full_name="ReadOnly Member",
            password_hash="not-a-real-secret-hash",
        )
        setup_b.add_all([org_b, user_b, member_only_user])
        setup_b.flush()

        ctx_a.extra_org_ids.append(org_b.id)
        ctx_a.extra_user_ids.extend([user_b.id, member_only_user.id])

        setup_b.add_all(
            [
                OrganizationMembership(
                    organization_id=org_b.id,
                    user_id=user_b.id,
                    role="owner",
                ),
                OrganizationMembership(
                    organization_id=ctx_a.org_id,
                    user_id=member_only_user.id,
                    role="member",
                ),
            ]
        )
        account_b = CloudAccount(
            organization_id=org_b.id,
            provider="aws",
            provider_account_id=f"aws-b-{suffix}",
            name=f"Org B AWS {suffix}",
        )
        project_b = BusinessProject(
            organization_id=org_b.id,
            name=f"Org B Project {suffix}",
        )
        setup_b.add_all([account_b, project_b])
        setup_b.flush()

        # Org B owns a resource with a distinct provider_resource_id
        foreign_res = CloudResource(
            organization_id=org_b.id,
            cloud_account_id=account_b.id,
            business_project_id=project_b.id,
            provider_resource_id="i-foreign-org-b-only",
            resource_name="foreign-ec2",
            resource_type="compute_instance",
        )
        setup_b.add(foreign_res)
        setup_b.commit()
        account_b_id = account_b.id
        member_only_id = member_only_user.id
        setup_b.close()

        # 1. Cross-organization cloud account rejected
        with (FIXTURES_DIR / "aws_billing.csv").open("rb") as handle:
            with pytest.raises(IngestionAuthorizationError):
                ingest_billing_csv(
                    db,
                    organization_id=ctx_a.org_id,
                    cloud_account_id=account_b_id,
                    uploaded_by_user_id=ctx_a.user_id,
                    source_file_name="aws_billing.csv",
                    file_stream=handle,
                )

        # 2. Non-admin/non-owner ('member') uploader rejected
        with (FIXTURES_DIR / "aws_billing.csv").open("rb") as handle:
            with pytest.raises(IngestionAuthorizationError):
                ingest_billing_csv(
                    db,
                    organization_id=ctx_a.org_id,
                    cloud_account_id=ctx_a.aws_account_id,
                    uploaded_by_user_id=member_only_id,
                    source_file_name="aws_billing.csv",
                    file_stream=handle,
                )

        # 3. Matching provider_resource_id owned by Org B never links to Org A billing record
        cross_res_csv = (
            b"lineItem/ResourceId,lineItem/ProductCode,bill/BillingPeriodStartDate,"
            b"bill/BillingPeriodEndDate,lineItem/UnblendedCost,lineItem/CurrencyCode\n"
            b"i-foreign-org-b-only,AmazonEC2,2026-11-01,2026-12-01,5.00,USD\n"
        )
        result = ingest_billing_csv(
            db,
            organization_id=ctx_a.org_id,
            cloud_account_id=ctx_a.aws_account_id,
            uploaded_by_user_id=ctx_a.user_id,
            source_file_name="cross_res_check.csv",
            file_stream=io.BytesIO(cross_res_csv),
        )
        assert result.status == "completed"
        row = db.scalar(
            select(BillingRecord).where(BillingRecord.source_batch_id == result.batch_id)
        )
        assert row is not None
        assert row.cloud_resource_id is None
        assert row.business_project_id is None


def test_database_failure_during_chunked_insert_rolls_back_all_records(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """If chunk 2 fails inside Stage C, roll back chunk 1 and mark batch failed safely."""
    with isolated_pg_tenant() as (db, ctx):
        multi_row_csv = (
            b"lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
            b"lineItem/UnblendedCost,lineItem/CurrencyCode\n"
            b"AmazonEC2,2026-11-01,2026-12-01,1.00,USD\n"
            b"AmazonS3,2026-11-01,2026-12-01,2.00,USD\n"
            b"AmazonRDS,2026-11-01,2026-12-01,3.00,USD\n"
        )

        original_insert = ingestion_service._insert_chunk_on_conflict_do_nothing
        call_count = 0

        def flaky_insert(session: Session, *, model: type, rows: list[dict]) -> int:
            nonlocal call_count
            call_count += 1
            if call_count == 2:
                raise OperationalError(
                    "INSERT INTO billing_records VALUES (...)",
                    {},
                    RuntimeError("simulated connection drop with secret=postgres://pw"),
                )
            return original_insert(session, model=model, rows=rows)

        monkeypatch.setattr(
            ingestion_service,
            "_insert_chunk_on_conflict_do_nothing",
            flaky_insert,
        )

        with pytest.raises(IngestionPersistenceError) as exc_info:
            ingest_billing_csv(
                db,
                organization_id=ctx.org_id,
                cloud_account_id=ctx.aws_account_id,
                uploaded_by_user_id=ctx.user_id,
                source_file_name="rollback_test.csv",
                file_stream=io.BytesIO(multi_row_csv),
                chunk_size=1,
            )

        assert call_count == 2
        batch_id = exc_info.value.batch_id
        assert batch_id is not None

        # Chunk 1 must have been rolled back completely
        persisted_count = db.scalar(
            select(func.count(BillingRecord.id)).where(
                BillingRecord.organization_id == ctx.org_id
            )
        )
        assert persisted_count == 0

        # Batch must remain auditable with status='failed' and a safe error_message
        batch = db.get(IngestionBatch, batch_id)
        assert batch is not None
        assert batch.status == "failed"
        assert batch.inserted_rows == 0
        assert batch.total_rows == 3
        assert batch.completed_at is not None
        assert batch.error_message is not None
        assert "postgres://" not in batch.error_message
        assert "INSERT INTO" not in batch.error_message


def test_bounded_chunking_disk_spooling_and_file_size_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify bounded chunked inserts, single atomic commit, disk spooling, and size limits."""
    with isolated_pg_tenant() as (db, ctx):
        five_rows_csv = (
            b"InstanceId,MetricName,Average,Unit,Timestamp\n"
            b"i-1,CPUUtilization,10.0,Percent,2026-11-15T10:00:00Z\n"
            b"i-1,CPUUtilization,20.0,Percent,2026-11-15T10:05:00Z\n"
            b"i-1,CPUUtilization,30.0,Percent,2026-11-15T10:10:00Z\n"
            b"i-1,CPUUtilization,40.0,Percent,2026-11-15T10:15:00Z\n"
            b"i-1,CPUUtilization,50.0,Percent,2026-11-15T10:20:00Z\n"
        )

        chunk_sizes_seen: list[int] = []
        original_insert = ingestion_service._insert_chunk_on_conflict_do_nothing

        def spy_insert(session: Session, *, model: type, rows: list[dict]) -> int:
            chunk_sizes_seen.append(len(rows))
            return original_insert(session, model=model, rows=rows)

        monkeypatch.setattr(
            ingestion_service,
            "_insert_chunk_on_conflict_do_nothing",
            spy_insert,
        )

        # Force disk spooling via spool_memory_limit_bytes=1 and chunk_size=2
        result = ingest_utilization_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.aws_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="five_metrics.csv",
            file_stream=io.BytesIO(five_rows_csv),
            chunk_size=2,
            spool_memory_limit_bytes=1,
        )

        assert result.status == "completed"
        assert result.total_rows == 5
        assert result.inserted_rows == 5
        assert chunk_sizes_seen == [2, 2, 1]

        # Enforce configurable upload size limit before creating batch
        with pytest.raises(FileSizeLimitExceededError):
            ingest_utilization_csv(
                db,
                organization_id=ctx.org_id,
                cloud_account_id=ctx.aws_account_id,
                uploaded_by_user_id=ctx.user_id,
                source_file_name="too_large.csv",
                file_stream=io.BytesIO(five_rows_csv),
                max_file_size_bytes=50,
            )


def test_utilization_intra_chunk_duplicate_is_deduplicated_by_postgres() -> None:
    """Duplicate utilization observations within the same chunk trigger ON CONFLICT DO NOTHING."""
    with isolated_pg_tenant() as (db, ctx):
        dup_util_csv = (
            b"InstanceId,MetricName,Average,Unit,Timestamp\n"
            b"i-dup,CPUUtilization,15.0,Percent,2026-11-15T10:00:00Z\n"
            b"i-dup,CPUUtilization,15.0,Percent,2026-11-15T10:00:00Z\n"
        )
        result = ingest_utilization_csv(
            db,
            organization_id=ctx.org_id,
            cloud_account_id=ctx.aws_account_id,
            uploaded_by_user_id=ctx.user_id,
            source_file_name="dup_util.csv",
            file_stream=io.BytesIO(dup_util_csv),
            chunk_size=10,
        )

        assert result.status == "completed"
        assert result.total_rows == 2
        assert result.inserted_rows == 1
        assert result.duplicate_rows == 1
