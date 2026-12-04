from __future__ import annotations

import hashlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient

from app.core.security import create_access_token, hash_password
from app.db.session import SessionLocal
from app.main import app
from app.models import (
    BillingRecord,
    BusinessProject,
    CloudAccount,
    IngestionBatch,
    Organization,
    OrganizationMembership,
    User,
)
from app.services import detect_cost_anomalies, get_anomaly_summary

client = TestClient(app)


@dataclass
class AnomalyTestWorkspace:
    """Isolated PostgreSQL workspace for anomaly detection tests."""

    org_a_id: UUID
    org_b_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    org_b_account_id: UUID
    project_id: UUID
    org_b_project_id: UUID
    batch_aws_id: UUID
    batch_az_id: UUID
    batch_org_b_id: UUID
    member_token: str
    org_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


def _make_daily_record(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    service: str,
    day_utc: datetime,
    cost: Decimal,
    currency: str,
    project_id: UUID | None = None,
) -> BillingRecord:
    month_start = day_utc.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if month_start.month == 12:
        month_end = datetime(month_start.year + 1, 1, 1, tzinfo=timezone.utc)
    else:
        month_end = datetime(month_start.year, month_start.month + 1, 1, tzinfo=timezone.utc)

    seed = f"{org_id}:{account_id}:{batch_id}:{day_utc.isoformat()}:{row_num}:{uuid4()}"
    return BillingRecord(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider=provider,
        provider_service=service,
        billing_period_start=month_start,
        billing_period_end=month_end,
        usage_start_at=day_utc,
        usage_end_at=day_utc + timedelta(hours=23),
        cost_amount=cost,
        currency=currency,
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def isolated_anomaly_workspace() -> Iterator[AnomalyTestWorkspace]:
    """Create isolated PostgreSQL orgs, accounts, projects, and batches with cleanup."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("AnomalyPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Anom Org A {suffix}", slug=f"anom-a-{suffix}")
    org_b = Organization(name=f"Anom Org B {suffix}", slug=f"anom-b-{suffix}")
    member = User(email=f"member-{suffix}@example.com", full_name="Member A", password_hash=pw_hash)
    org_b_owner = User(email=f"owner-b-{suffix}@example.com", full_name="Owner B", password_hash=pw_hash)

    db.add_all([org_a, org_b, member, org_b_owner])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(organization_id=org_a.id, user_id=member.id, role="member"),
            OrganizationMembership(organization_id=org_b.id, user_id=org_b_owner.id, role="owner"),
        ]
    )

    aws_acc = CloudAccount(
        organization_id=org_a.id,
        provider="aws",
        provider_account_id=f"aws-{suffix}",
        name="AWS Prod",
    )
    azure_acc = CloudAccount(
        organization_id=org_a.id,
        provider="azure",
        provider_account_id=f"az-{suffix}",
        name="Azure India",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="Org B AWS",
    )
    project_a = BusinessProject(organization_id=org_a.id, name="Checkout Platform")
    project_b = BusinessProject(organization_id=org_b.id, name="Secret B")

    db.add_all([aws_acc, azure_acc, org_b_acc, project_a, project_b])
    db.flush()

    batch_aws = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=member.id,
        data_type="billing",
        source_file_name="aws.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    batch_az = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=azure_acc.id,
        uploaded_by_user_id=member.id,
        data_type="billing",
        source_file_name="az.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    batch_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=org_b_owner.id,
        data_type="billing",
        source_file_name="b.csv",
        file_sha256="c" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([batch_aws, batch_az, batch_b])
    db.commit()

    member_token, _ = create_access_token(member.id)
    org_b_token, _ = create_access_token(org_b_owner.id)

    ws = AnomalyTestWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        aws_account_id=aws_acc.id,
        azure_account_id=azure_acc.id,
        org_b_account_id=org_b_acc.id,
        project_id=project_a.id,
        org_b_project_id=project_b.id,
        batch_aws_id=batch_aws.id,
        batch_az_id=batch_az.id,
        batch_org_b_id=batch_b.id,
        member_token=member_token,
        org_b_token=org_b_token,
        cleanup_orgs=[org_a.id, org_b.id],
        cleanup_users=[member.id, org_b_owner.id],
    )
    db.close()

    try:
        yield ws
    finally:
        cleanup = SessionLocal()
        try:
            for org_id in ws.cleanup_orgs:
                o = cleanup.get(Organization, org_id)
                if o is not None:
                    cleanup.delete(o)
            for user_id in ws.cleanup_users:
                u = cleanup.get(User, user_id)
                if u is not None:
                    cleanup.delete(u)
            cleanup.commit()
        finally:
            cleanup.close()


def test_normal_spending_small_increase_and_cost_drop_produce_zero_anomalies() -> None:
    """Ignore normal daily variance, small absolute deltas, and negative cost drops."""
    with isolated_anomaly_workspace() as ws:
        db = SessionLocal()
        try:
            base_day = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
            # 8 baseline days around USD 10.00 (8, 9, 10, 11, 10, 9, 10, 11)
            # Day 9 jumps to USD 25.00 (+150%, high Z-score, but diff = $15 < $25 min_abs_diff)
            # Day 10 drops to USD 1.00 (must not be flagged as high spending)
            costs = [
                Decimal("8.00"),
                Decimal("9.00"),
                Decimal("10.00"),
                Decimal("11.00"),
                Decimal("10.00"),
                Decimal("9.00"),
                Decimal("10.00"),
                Decimal("11.00"),
                Decimal("25.00"),
                Decimal("1.00"),
            ]
            for idx, cost in enumerate(costs, start=1):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=idx,
                        provider="aws",
                        service="AmazonEC2",
                        day_utc=base_day + timedelta(days=idx - 1),
                        cost=cost,
                        currency="USD",
                        project_id=ws.project_id,
                    )
                )
            db.commit()
        finally:
            db.close()

        resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies",
            headers={"Authorization": f"Bearer {ws.member_token}"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "ok"
        assert body["evaluated_series_count"] == 4
        assert body["items"] == []


def test_spending_spike_detected_across_all_four_scopes_filters_and_determinism() -> None:
    """Detect USD spike across org, account, project, and service with filters and determinism."""
    with isolated_anomaly_workspace() as ws:
        db = SessionLocal()
        try:
            base_day = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
            # 9 baseline days: 145..155 (median=150, MAD=2..3)
            # Day 10: gross 470 + credit -50 = net 420.00 (180% increase above 150!)
            daily_vals = [
                Decimal("146.00"),
                Decimal("152.00"),
                Decimal("148.00"),
                Decimal("154.00"),
                Decimal("150.00"),
                Decimal("149.00"),
                Decimal("151.00"),
                Decimal("150.00"),
                Decimal("147.00"),
            ]
            row_counter = 1
            for idx, cost in enumerate(daily_vals):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=row_counter,
                        provider="aws",
                        service="AmazonEC2",
                        day_utc=base_day + timedelta(days=idx),
                        cost=cost,
                        currency="USD",
                        project_id=ws.project_id,
                    )
                )
                row_counter += 1

            # Day 10 has a gross charge AND a credit/refund on the same day
            spike_day = base_day + timedelta(days=9)
            db.add(
                _make_daily_record(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=row_counter,
                    provider="aws",
                    service="AmazonEC2",
                    day_utc=spike_day,
                    cost=Decimal("470.00"),
                    currency="USD",
                    project_id=ws.project_id,
                )
            )
            db.add(
                _make_daily_record(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=row_counter + 1,
                    provider="aws",
                    service="AmazonEC2",
                    day_utc=spike_day,
                    cost=Decimal("-50.00"),
                    currency="USD",
                    project_id=ws.project_id,
                )
            )

            # Separate INR series on Azure with normal constant 1000 INR/day (no anomaly)
            for idx in range(10):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.azure_account_id,
                        batch_id=ws.batch_az_id,
                        row_num=idx + 1,
                        provider="azure",
                        service="Virtual Machines",
                        day_utc=base_day + timedelta(days=idx),
                        cost=Decimal("1000.00"),
                        currency="INR",
                    )
                )

            # Org B outlier data (must stay isolated)
            db.add(
                _make_daily_record(
                    org_id=ws.org_b_id,
                    account_id=ws.org_b_account_id,
                    batch_id=ws.batch_org_b_id,
                    row_num=1,
                    provider="aws",
                    service="AmazonEC2",
                    day_utc=spike_day,
                    cost=Decimal("99999.00"),
                    currency="USD",
                    project_id=ws.org_b_project_id,
                )
            )
            db.commit()
        finally:
            db.close()

        headers = {"Authorization": f"Bearer {ws.member_token}"}
        first = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies",
            headers=headers,
        )
        second = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies",
            headers=headers,
        )
        assert first.status_code == 200
        assert first.json() == second.json()  # Deterministic repeated execution

        body = first.json()
        assert body["status"] == "ok"
        items = body["items"]
        assert {item["scope"] for item in items} == {
            "organization",
            "account",
            "project",
            "service",
        }
        assert all(item["currency"] == "USD" for item in items)

        for item in items:
            # Net cost on spike day = 470 - 50 = 420.000000; baseline median = 150.000000
            assert item["observed_cost"] == "420.000000"
            assert item["historical_baseline"] == "150.000000"
            assert item["absolute_difference"] == "270.000000"
            assert item["percentage_change"] == "180.00"
            assert item["detection_method"] == "median_mad"
            assert item["severity"] == "critical"
            assert "USD 420.00" in item["explanation"]
            assert "180%" in item["explanation"]

        # Account scope returns exact account details
        acc_item = next(i for i in items if i["scope"] == "account")
        assert acc_item["cloud_account_id"] == str(ws.aws_account_id)
        assert acc_item["cloud_account_name"] == "AWS Prod"

        # Project scope returns exact project details
        proj_item = next(i for i in items if i["scope"] == "project")
        assert proj_item["business_project_id"] == str(ws.project_id)
        assert proj_item["project_name"] == "Checkout Platform"

        # Service scope returns exact service details
        svc_item = next(i for i in items if i["scope"] == "service")
        assert svc_item["provider_service"] == "AmazonEC2"

        # Summary endpoint agrees cleanly
        summary = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies/summary",
            headers=headers,
        )
        assert summary.status_code == 200
        s_body = summary.json()
        assert s_body["total_anomalies"] == 4
        assert s_body["max_severity"] == "critical"
        assert s_body["counts_by_severity"]["critical"] == 4
        assert len(s_body["counts_by_currency"]) == 1
        assert s_body["counts_by_currency"][0]["currency"] == "USD"

        # Date + provider + severity filters
        filtered = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies"
            "?start_date=2026-11-10&end_date=2026-11-11&provider=aws&severity=critical",
            headers=headers,
        )
        assert filtered.status_code == 200
        assert {i["scope"] for i in filtered.json()["items"]} == {
            "account",
            "project",
            "service",
        }

        # Severity filter excluding critical returns empty items
        low_only = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies?severity=low",
            headers=headers,
        )
        assert low_only.status_code == 200
        assert low_only.json()["items"] == []

        # Provider filter azure (INR constant baseline) returns zero anomalies
        azure_only = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies?provider=azure&currency=INR",
            headers=headers,
        )
        assert azure_only.status_code == 200
        assert azure_only.json()["items"] == []


def test_zero_mad_zero_baseline_and_credit_offset_behavior() -> None:
    """Handle zero-MAD and zero-baseline series safely without division by zero."""
    with isolated_anomaly_workspace() as ws:
        db = SessionLocal()
        try:
            base_day = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
            # Constant USD 100.00 for 7 days (MAD = 0), then Day 8 spikes to USD 220.00
            for idx in range(7):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=idx + 1,
                        provider="aws",
                        service="AmazonRDS",
                        day_utc=base_day + timedelta(days=idx),
                        cost=Decimal("100.00"),
                        currency="USD",
                        project_id=ws.project_id,
                    )
                )
            db.add(
                _make_daily_record(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=8,
                    provider="aws",
                    service="AmazonRDS",
                    day_utc=base_day + timedelta(days=7),
                    cost=Decimal("220.00"),
                    currency="USD",
                    project_id=ws.project_id,
                )
            )

            # Separate zero-baseline series in INR: 0.00 for 7 days, then 80.00 on Day 8
            for idx in range(7):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.azure_account_id,
                        batch_id=ws.batch_az_id,
                        row_num=idx + 1,
                        provider="azure",
                        service="Storage",
                        day_utc=base_day + timedelta(days=idx),
                        cost=Decimal("0.00"),
                        currency="INR",
                    )
                )
            db.add(
                _make_daily_record(
                    org_id=ws.org_a_id,
                    account_id=ws.azure_account_id,
                    batch_id=ws.batch_az_id,
                    row_num=8,
                    provider="azure",
                    service="Storage",
                    day_utc=base_day + timedelta(days=7),
                    cost=Decimal("80.00"),
                    currency="INR",
                )
            )
            db.commit()

            result = detect_cost_anomalies(
                db,
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                currency="USD",
            )
            assert result.status == "ok"
            svc_anom = next(i for i in result.items if i.scope == "service")
            assert svc_anom.baseline_mad == Decimal("0.000000")
            assert svc_anom.deviation_score is None
            assert svc_anom.detection_method == "zero_mad_threshold"
            assert svc_anom.percentage_change == Decimal("120.00")
            assert svc_anom.severity == "medium"

            # Verify zero-baseline INR series omits percentage_change (no division by zero)
            inr_res = detect_cost_anomalies(
                db,
                organization_id=ws.org_a_id,
                cloud_account_id=ws.azure_account_id,
                currency="INR",
            )
            inr_svc = next(i for i in inr_res.items if i.scope == "service")
            assert inr_svc.historical_baseline == Decimal("0.000000")
            assert inr_svc.percentage_change is None
            assert inr_svc.absolute_difference == Decimal("80.000000")
        finally:
            db.close()


def test_insufficient_history_incomplete_today_exclusion_and_cross_org_isolation() -> None:
    """Return insufficient_data with short history, exclude today's partial day, and block cross-org."""
    with isolated_anomaly_workspace() as ws:
        db = SessionLocal()
        try:
            now_utc = datetime.now(timezone.utc)
            today_start = now_utc.replace(hour=0, minute=0, second=0, microsecond=0)

            # Only 4 historical complete days + today's partial day (must not qualify for min_history=7)
            for days_ago in (4, 3, 2, 1):
                db.add(
                    _make_daily_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=days_ago,
                        provider="aws",
                        service="AmazonEC2",
                        day_utc=today_start - timedelta(days=days_ago),
                        cost=Decimal("50.00"),
                        currency="USD",
                    )
                )
            # Current incomplete day with huge spike: must be excluded cleanly
            db.add(
                _make_daily_record(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=99,
                    provider="aws",
                    service="AmazonEC2",
                    day_utc=today_start + timedelta(hours=1),
                    cost=Decimal("5000.00"),
                    currency="USD",
                )
            )
            db.commit()

            summary = get_anomaly_summary(db, organization_id=ws.org_a_id)
            assert summary.status == "insufficient_data"
            assert summary.total_anomalies == 0
            assert summary.evaluated_series_count == 0
            assert summary.insufficient_data_count >= 1
        finally:
            db.close()

        resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/anomalies",
            headers={"Authorization": f"Bearer {ws.member_token}"},
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "insufficient_data"
        assert resp.json()["items"] == []
        assert resp.json()["insufficient_data_count"] >= 1

        # Cross-organization isolation
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/anomalies",
                headers={"Authorization": f"Bearer {ws.org_b_token}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/anomalies"
                f"?cloud_account_id={ws.org_b_account_id}",
                headers={"Authorization": f"Bearer {ws.member_token}"},
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/anomalies"
                f"?business_project_id={ws.org_b_project_id}",
                headers={"Authorization": f"Bearer {ws.member_token}"},
            ).status_code
            == 404
        )
