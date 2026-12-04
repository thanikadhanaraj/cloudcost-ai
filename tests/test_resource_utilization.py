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
    CloudResource,
    IngestionBatch,
    Organization,
    OrganizationMembership,
    ResourceUtilizationMetric,
    User,
)
from app.services import (
    detect_resource_findings,
    get_resource_findings_summary,
    get_resource_utilization_overview,
)

client = TestClient(app)


@dataclass
class UtilWorkspace:
    """Isolated PostgreSQL fixtures for resource utilization & findings tests."""

    org_a_id: UUID
    org_b_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    org_b_account_id: UUID
    project_alpha_id: UUID
    project_beta_id: UUID
    org_b_project_id: UUID
    batch_aws_id: UUID
    batch_az_id: UUID
    batch_org_b_id: UUID
    member_token: str
    org_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


def _util_metric(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    provider_resource_id: str,
    metric_name: str,
    metric_value: Decimal,
    unit: str,
    measured_at: datetime,
    resource_id: UUID | None = None,
    project_id: UUID | None = None,
) -> ResourceUtilizationMetric:
    seed = f"{org_id}:{account_id}:{provider_resource_id}:{metric_name}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
    return ResourceUtilizationMetric(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider=provider,
        metric_name=metric_name,
        metric_value=metric_value,
        unit=unit,
        measured_at=measured_at,
        aggregation_type="average",
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


def _bill_record(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    provider_resource_id: str,
    cost: Decimal,
    currency: str,
    period_start: datetime,
    period_end: datetime,
    resource_id: UUID | None = None,
    project_id: UUID | None = None,
) -> BillingRecord:
    seed = f"bill:{org_id}:{account_id}:{provider_resource_id}:{currency}:{row_num}:{uuid4()}"
    return BillingRecord(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider=provider,
        provider_service="AmazonEC2" if provider == "aws" else "Virtual Machines",
        billing_period_start=period_start,
        billing_period_end=period_end,
        cost_amount=cost,
        currency=currency,
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def isolated_util_workspace() -> Iterator[UtilWorkspace]:
    """Create isolated PostgreSQL orgs, accounts, projects, and batches with cleanup."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("UtilPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Util Org A {suffix}", slug=f"util-a-{suffix}")
    org_b = Organization(name=f"Util Org B {suffix}", slug=f"util-b-{suffix}")
    member = User(email=f"member-{suffix}@example.com", full_name="Member Viewer", password_hash=pw_hash)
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
        name="Azure Dev",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="Org B AWS",
    )
    proj_alpha = BusinessProject(organization_id=org_a.id, name="Alpha Core")
    proj_beta = BusinessProject(organization_id=org_a.id, name="Beta Jobs")
    proj_b = BusinessProject(organization_id=org_b.id, name="Secret B")

    db.add_all([aws_acc, azure_acc, org_b_acc, proj_alpha, proj_beta, proj_b])
    db.flush()

    batch_aws = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=member.id,
        data_type="utilization",
        source_file_name="aws_u.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    batch_az = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=azure_acc.id,
        uploaded_by_user_id=member.id,
        data_type="utilization",
        source_file_name="az_u.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    batch_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=org_b_owner.id,
        data_type="utilization",
        source_file_name="b_u.csv",
        file_sha256="c" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([batch_aws, batch_az, batch_b])
    db.commit()

    member_token, _ = create_access_token(member.id)
    org_b_token, _ = create_access_token(org_b_owner.id)

    ws = UtilWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        aws_account_id=aws_acc.id,
        azure_account_id=azure_acc.id,
        org_b_account_id=org_b_acc.id,
        project_alpha_id=proj_alpha.id,
        project_beta_id=proj_beta.id,
        org_b_project_id=proj_b.id,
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


def test_idle_underutilized_overprovisioned_capacity_and_cost_association() -> None:
    """Verify idle, underutilized (without capacity), overprovisioned (with capacity), and multi-currency cost links."""
    with isolated_util_workspace() as ws:
        db = SessionLocal()
        try:
            # Resource 1: Idle EC2 across 6 days (USD 120 + INR 500 associated cost)
            res_idle = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_alpha_id,
                provider_resource_id="i-idle-01",
                resource_name="idle-worker",
                resource_type="compute_instance",
                provider_service="AmazonEC2",
            )
            # Resource 2: Low CPU WITH known vcpus=8 -> overprovisioned (no billing -> unavailable)
            res_overprov = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_alpha_id,
                provider_resource_id="i-overprov-01",
                resource_name="oversized-api",
                resource_type="compute_instance",
                provider_service="AmazonEC2",
                tags={"provisioned_vcpus": 8},
            )
            # Resource 3: Low CPU WITHOUT capacity metadata -> underutilized (NEVER overprovisioned)
            res_under = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.azure_account_id,
                business_project_id=ws.project_beta_id,
                provider_resource_id="/subs/1/vms/under-vm",
                resource_name="under-vm",
                resource_type="compute_instance",
                provider_service="Virtual Machines",
                tags={},
            )
            # Resource 4: Scheduling opportunity (low 00:00..05:00 UTC across 3 days, 60% daytime)
            res_sched = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_beta_id,
                provider_resource_id="i-sched-01",
                resource_name="dev-runner",
                resource_type="compute_instance",
                provider_service="AmazonEC2",
            )
            db.add_all([res_idle, res_overprov, res_under, res_sched])
            db.flush()

            window_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
            window_start = window_end - timedelta(days=7)
            row_seq = 1

            for day_offset in range(6):
                ts = window_start + timedelta(days=day_offset, hours=12)
                db.add_all(
                    [
                        _util_metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=row_seq,
                            provider="aws",
                            provider_resource_id="i-idle-01",
                            resource_id=res_idle.id,
                            project_id=ws.project_alpha_id,
                            metric_name="cpu_utilization",
                            metric_value=Decimal("0.800000"),
                            unit="percent",
                            measured_at=ts,
                        ),
                        _util_metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=row_seq + 1,
                            provider="aws",
                            provider_resource_id="i-overprov-01",
                            resource_id=res_overprov.id,
                            project_id=ws.project_alpha_id,
                            metric_name="cpu_utilization",
                            metric_value=Decimal("10.000000"),
                            unit="percent",
                            measured_at=ts,
                        ),
                        _util_metric(
                            org_id=ws.org_a_id,
                            account_id=ws.azure_account_id,
                            batch_id=ws.batch_az_id,
                            row_num=row_seq + 2,
                            provider="azure",
                            provider_resource_id="/subs/1/vms/under-vm",
                            resource_id=res_under.id,
                            project_id=ws.project_beta_id,
                            metric_name="cpu_utilization",
                            metric_value=Decimal("12.000000"),
                            unit="percent",
                            measured_at=ts,
                        ),
                    ]
                )
                row_seq += 3

            # Seed hourly pattern for scheduling opportunity across 4 recent days up to window_end
            for day_offset in range(3, 7):
                day_base = window_start + timedelta(days=day_offset)
                for q_hour in range(6):  # 00:00..05:00 UTC quiet
                    db.add(
                        _util_metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=row_seq,
                            provider="aws",
                            provider_resource_id="i-sched-01",
                            resource_id=res_sched.id,
                            project_id=ws.project_beta_id,
                            metric_name="cpu_utilization",
                            metric_value=Decimal("1.500000"),
                            unit="percent",
                            measured_at=day_base + timedelta(hours=q_hour),
                        )
                    )
                    row_seq += 1
                for active_hour in (9, 10, 11, 14, 15, 16):  # busy work hours
                    db.add(
                        _util_metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=row_seq,
                            provider="aws",
                            provider_resource_id="i-sched-01",
                            resource_id=res_sched.id,
                            project_id=ws.project_beta_id,
                            metric_name="cpu_utilization",
                            metric_value=Decimal("62.000000"),
                            unit="percent",
                            measured_at=day_base + timedelta(hours=active_hour),
                        )
                    )
                    row_seq += 1

            # Associate billing records (USD + INR) ONLY for i-idle-01; leave i-overprov-01 without billing
            p_start = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
            p_end = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
            db.add_all(
                [
                    _bill_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=1,
                        provider="aws",
                        provider_resource_id="i-idle-01",
                        resource_id=res_idle.id,
                        project_id=ws.project_alpha_id,
                        cost=Decimal("120.500000"),
                        currency="USD",
                        period_start=p_start,
                        period_end=p_end,
                    ),
                    _bill_record(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=2,
                        provider="aws",
                        provider_resource_id="i-idle-01",
                        resource_id=res_idle.id,
                        project_id=ws.project_alpha_id,
                        cost=Decimal("500.000000"),
                        currency="INR",
                        period_start=p_start,
                        period_end=p_end,
                    ),
                ]
            )
            db.commit()
        finally:
            db.close()

        headers = {"Authorization": f"Bearer {ws.member_token}"}
        qs = "start_date=2026-11-13T00:00:00Z&end_date=2026-11-20T00:00:00Z"

        # Repeated calls are deterministic
        r1 = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resource-findings?{qs}",
            headers=headers,
        )
        r2 = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resource-findings?{qs}",
            headers=headers,
        )
        assert r1.status_code == 200
        assert r1.json() == r2.json()

        items = r1.json()["items"]
        by_res = {i["provider_resource_id"]: i for i in items}

        assert by_res["i-idle-01"]["classification"] == "idle"
        assert by_res["i-idle-01"]["cost_availability"] == "available"
        costs = {c["currency"]: c["total_cost"] for c in by_res["i-idle-01"]["associated_costs"]}
        assert costs == {"INR": "500.000000", "USD": "120.500000"}

        assert by_res["i-overprov-01"]["classification"] == "overprovisioned"
        assert by_res["i-overprov-01"]["known_capacity_used"] is not None
        assert by_res["i-overprov-01"]["cost_availability"] == "unavailable"
        assert by_res["i-overprov-01"]["associated_costs"] == []

        assert by_res["/subs/1/vms/under-vm"]["classification"] == "underutilized"
        assert "overprovisioned" not in by_res["/subs/1/vms/under-vm"]["classification"]

        assert by_res["i-sched-01"]["classification"] == "scheduling_opportunity"

        # Check summary endpoint counts & multi-currency cost totals
        sum_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resource-findings/summary?{qs}",
            headers=headers,
        )
        assert sum_resp.status_code == 200
        s_body = sum_resp.json()
        assert s_body["total_findings"] == 4
        assert s_body["counts_by_classification"] == {
            "idle": 1,
            "underutilized": 1,
            "overprovisioned": 1,
            "scheduling_opportunity": 1,
        }
        assert {c["currency"]: c["total_cost"] for c in s_body["associated_costs_by_currency"]} == {
            "INR": "500.000000",
            "USD": "120.500000",
        }

        # Account & project filters
        proj_alpha_only = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resource-findings"
            f"?{qs}&cloud_account_id={ws.aws_account_id}&business_project_id={ws.project_alpha_id}",
            headers=headers,
        )
        assert proj_alpha_only.status_code == 200
        assert {i["provider_resource_id"] for i in proj_alpha_only.json()["items"]} == {
            "i-idle-01",
            "i-overprov-01",
        }

        # Utilization overview endpoint also reflects all stats cleanly
        util_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resource-utilization?{qs}",
            headers=headers,
        )
        assert util_resp.status_code == 200
        assert len(util_resp.json()["items"]) == 4


def test_single_zero_insufficient_obs_coverage_stale_and_incompatible_metrics() -> None:
    """Reject single zeros, insufficient counts/coverage, stale telemetry, and incompatible units."""
    with isolated_util_workspace() as ws:
        db = SessionLocal()
        try:
            ref_now = datetime(2026, 11, 20, 12, 0, tzinfo=timezone.utc)
            win_start = ref_now - timedelta(days=7)

            # 1. Single zero reading -> insufficient observations (NOT idle)
            db.add(
                _util_metric(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=1,
                    provider="aws",
                    provider_resource_id="i-single-zero",
                    metric_name="cpu_utilization",
                    metric_value=Decimal("0.000000"),
                    unit="percent",
                    measured_at=ref_now - timedelta(hours=2),
                )
            )

            # 2. 6 zero readings ALL on 1 single day -> insufficient coverage (1/7 < 0.40)
            for minute in range(6):
                db.add(
                    _util_metric(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=10 + minute,
                        provider="aws",
                        provider_resource_id="i-low-coverage",
                        metric_name="cpu_utilization",
                        metric_value=Decimal("0.000000"),
                        unit="percent",
                        measured_at=ref_now - timedelta(hours=1, minutes=minute * 5),
                    )
                )

            # 3. 6 zero readings across 6 days, but latest is > 48h old -> stale telemetry
            # Use a 10-day window so 6 consecutive early days fall > 48h before end_date
            for d_idx in range(6):
                db.add(
                    _util_metric(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=30 + d_idx,
                        provider="aws",
                        provider_resource_id="i-stale-01",
                        metric_name="cpu_utilization",
                        metric_value=Decimal("0.500000"),
                        unit="percent",
                        measured_at=win_start + timedelta(days=d_idx),
                    )
                )

            # 4. Incompatible unit ('bytes' for cpu_utilization) + unsupported metric name
            for d_idx in range(6):
                db.add(
                    _util_metric(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=50 + d_idx,
                        provider="aws",
                        provider_resource_id="i-bad-unit",
                        metric_name="cpu_utilization",
                        metric_value=Decimal("1.000000"),
                        unit="bytes",
                        measured_at=win_start + timedelta(days=d_idx, hours=23),
                    )
                )
            db.add(
                _util_metric(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=90,
                    provider="aws",
                    provider_resource_id="i-unknown-metric",
                    metric_name="gpu_temperature_celsius",
                    metric_value=Decimal("32.0"),
                    unit="celsius",
                    measured_at=ref_now - timedelta(hours=1),
                )
            )
            db.commit()

            # Wait: i-stale-01 latest is win_start + 5d = ref_now - 2d (48h) -> set stale_after_hours=24 so it's strictly stale
            findings = detect_resource_findings(
                db,
                organization_id=ws.org_a_id,
                start_date=win_start,
                end_date=ref_now,
                stale_after_hours=24,
                reference_now=ref_now,
            )
            assert findings.items == []
            assert findings.insufficient_data_count >= 2
            assert findings.stale_series_count >= 1
            reasons = {
                (s.provider_resource_id, s.reason_code) for s in findings.skipped_series
            }
            assert ("i-single-zero", "insufficient_observations") in reasons
            assert ("i-low-coverage", "insufficient_coverage") in reasons
            assert ("i-stale-01", "stale_metrics") in reasons
            assert ("i-bad-unit", "unsupported_metric") in reasons
            assert ("i-unknown-metric", "unsupported_metric") in reasons

            unsupported_pairs = {
                (u.metric_name, u.unit) for u in findings.unsupported_metrics
            }
            assert ("cpu_utilization", "bytes") in unsupported_pairs
            assert ("gpu_temperature_celsius", "celsius") in unsupported_pairs
        finally:
            db.close()


def test_cross_organization_isolation_and_empty_utilization_results() -> None:
    """Reject cross-org utilization/finding queries and return clean empty structures."""
    with isolated_util_workspace() as ws:
        # Cross-org member rejected (403)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/resource-findings",
                headers={"Authorization": f"Bearer {ws.org_b_token}"},
            ).status_code
            == 403
        )
        # Foreign cloud account filter rejected (404)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/resource-utilization"
                f"?cloud_account_id={ws.org_b_account_id}",
                headers={"Authorization": f"Bearer {ws.member_token}"},
            ).status_code
            == 404
        )
        # Org B has no utilization data -> clean empty structures
        empty_resp = client.get(
            f"/organizations/{ws.org_b_id}/analytics/resource-findings",
            headers={"Authorization": f"Bearer {ws.org_b_token}"},
        )
        assert empty_resp.status_code == 200
        assert empty_resp.json()["status"] == "no_data"
        assert empty_resp.json()["items"] == []

        # Verify service summary directly returns zero counts when empty
        db = SessionLocal()
        try:
            summary = get_resource_findings_summary(db, organization_id=ws.org_b_id)
            assert summary.status == "no_data"
            assert summary.total_findings == 0
        finally:
            db.close()
