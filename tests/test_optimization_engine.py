from __future__ import annotations

import hashlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from sqlalchemy import func, select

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

client = TestClient(app)


@dataclass
class OptWorkspace:
    """Isolated PostgreSQL fixtures for optimization & cross-project matching tests."""

    org_a_id: UUID
    org_b_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    org_b_account_id: UUID
    project_source_id: UUID
    project_target_id: UUID
    project_extra_id: UUID
    org_b_project_id: UUID
    batch_aws_id: UUID
    batch_az_id: UUID
    batch_org_b_id: UUID
    member_token: str
    org_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


def _metric(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    provider_resource_id: str,
    resource_id: UUID,
    project_id: UUID | None,
    val: Decimal,
    measured_at: datetime,
) -> ResourceUtilizationMetric:
    seed = f"optm:{org_id}:{account_id}:{provider_resource_id}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
    return ResourceUtilizationMetric(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider=provider,
        metric_name="cpu_utilization",
        metric_value=val,
        unit="percent",
        measured_at=measured_at,
        aggregation_type="average",
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


def _bill(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    provider_resource_id: str,
    resource_id: UUID,
    project_id: UUID | None,
    cost: Decimal,
    currency: str,
    p_start: datetime,
    p_end: datetime,
) -> BillingRecord:
    seed = f"optb:{org_id}:{account_id}:{provider_resource_id}:{currency}:{row_num}:{uuid4()}"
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
        billing_period_start=p_start,
        billing_period_end=p_end,
        cost_amount=cost,
        currency=currency,
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def isolated_opt_workspace() -> Iterator[OptWorkspace]:
    """Create isolated PostgreSQL orgs, accounts, projects, and batches with cascade cleanup."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("OptPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Opt Org A {suffix}", slug=f"opt-a-{suffix}")
    org_b = Organization(name=f"Opt Org B {suffix}", slug=f"opt-b-{suffix}")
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
        name="AWS Shared",
    )
    azure_acc = CloudAccount(
        organization_id=org_a.id,
        provider="azure",
        provider_account_id=f"az-{suffix}",
        name="Azure Core",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="Org B AWS",
    )
    p_src = BusinessProject(organization_id=org_a.id, name="Project Alpha")
    p_tgt = BusinessProject(organization_id=org_a.id, name="Project Beta")
    p_ext = BusinessProject(organization_id=org_a.id, name="Project Gamma")
    p_b = BusinessProject(organization_id=org_b.id, name="Secret B")

    db.add_all([aws_acc, azure_acc, org_b_acc, p_src, p_tgt, p_ext, p_b])
    db.flush()

    b_aws = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=member.id,
        data_type="utilization",
        source_file_name="aws.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_az = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=azure_acc.id,
        uploaded_by_user_id=member.id,
        data_type="utilization",
        source_file_name="az.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=org_b_owner.id,
        data_type="utilization",
        source_file_name="b.csv",
        file_sha256="c" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([b_aws, b_az, b_b])
    db.commit()

    member_token, _ = create_access_token(member.id)
    org_b_token, _ = create_access_token(org_b_owner.id)

    ws = OptWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        aws_account_id=aws_acc.id,
        azure_account_id=azure_acc.id,
        org_b_account_id=org_b_acc.id,
        project_source_id=p_src.id,
        project_target_id=p_tgt.id,
        project_extra_id=p_ext.id,
        org_b_project_id=p_b.id,
        batch_aws_id=b_aws.id,
        batch_az_id=b_az.id,
        batch_org_b_id=b_b.id,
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


def test_same_project_recommendations_savings_currencies_and_transition_costs() -> None:
    """Verify idle, rightsizing, scheduling, Decimal precision, multi-currency, transition costs, and no-billing behavior."""
    with isolated_opt_workspace() as ws:
        db = SessionLocal()
        try:
            # 1. Idle resource with USD + INR billing AND USD transition cost
            res_idle = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_source_id,
                provider_resource_id="i-idle-opt",
                resource_name="idle-box",
                resource_type="compute_instance",
                region="us-east-1",
                tags={
                    "estimated_transition_cost": "10.00",
                    "transition_cost_currency": "USD",
                },
            )
            # 2. Overprovisioned resource with known vcpus=8 and NO billing -> savings unavailable
            res_over = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_source_id,
                provider_resource_id="i-over-opt",
                resource_name="big-node",
                resource_type="compute_instance",
                region="us-east-1",
                tags={"provisioned_vcpus": 8},
            )
            # 3. Scheduling resource with quiet UTC hours 00..05 and USD billing
            res_sched = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_source_id,
                provider_resource_id="i-sched-opt",
                resource_name="dev-box",
                resource_type="compute_instance",
                region="us-east-1",
            )
            db.add_all([res_idle, res_over, res_sched])
            db.flush()

            win_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
            win_start = win_end - timedelta(days=7)
            seq = 1
            for d in range(6):
                ts = win_start + timedelta(days=d, hours=12)
                db.add_all(
                    [
                        _metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=seq,
                            provider="aws",
                            provider_resource_id="i-idle-opt",
                            resource_id=res_idle.id,
                            project_id=ws.project_source_id,
                            val=Decimal("0.50"),
                            measured_at=ts,
                        ),
                        _metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=seq + 1,
                            provider="aws",
                            provider_resource_id="i-over-opt",
                            resource_id=res_over.id,
                            project_id=ws.project_source_id,
                            val=Decimal("10.00"),
                            measured_at=ts,
                        ),
                    ]
                )
                seq += 2

            for d in range(3, 7):
                day_base = win_start + timedelta(days=d)
                for h in range(6):
                    db.add(
                        _metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=seq,
                            provider="aws",
                            provider_resource_id="i-sched-opt",
                            resource_id=res_sched.id,
                            project_id=ws.project_source_id,
                            val=Decimal("1.00"),
                            measured_at=day_base + timedelta(hours=h),
                        )
                    )
                    seq += 1
                for h in (9, 10, 11, 14, 15, 16):
                    db.add(
                        _metric(
                            org_id=ws.org_a_id,
                            account_id=ws.aws_account_id,
                            batch_id=ws.batch_aws_id,
                            row_num=seq,
                            provider="aws",
                            provider_resource_id="i-sched-opt",
                            resource_id=res_sched.id,
                            project_id=ws.project_source_id,
                            val=Decimal("65.00"),
                            measured_at=day_base + timedelta(hours=h),
                        )
                    )
                    seq += 1

            p_start = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
            p_end = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
            db.add_all(
                [
                    _bill(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=1,
                        provider="aws",
                        provider_resource_id="i-idle-opt",
                        resource_id=res_idle.id,
                        project_id=ws.project_source_id,
                        cost=Decimal("100.000000"),
                        currency="USD",
                        p_start=p_start,
                        p_end=p_end,
                    ),
                    _bill(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=2,
                        provider="aws",
                        provider_resource_id="i-idle-opt",
                        resource_id=res_idle.id,
                        project_id=ws.project_source_id,
                        cost=Decimal("1000.000000"),
                        currency="INR",
                        p_start=p_start,
                        p_end=p_end,
                    ),
                    _bill(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=3,
                        provider="aws",
                        provider_resource_id="i-sched-opt",
                        resource_id=res_sched.id,
                        project_id=ws.project_source_id,
                        cost=Decimal("200.000000"),
                        currency="USD",
                        p_start=p_start,
                        p_end=p_end,
                    ),
                ]
            )
            db.commit()
        finally:
            db.close()

        headers = {"Authorization": f"Bearer {ws.member_token}"}
        qs = "start_date=2026-11-13T00:00:00Z&end_date=2026-11-20T00:00:00Z"

        # Verify determinism and read-only execution
        r1 = client.get(f"/organizations/{ws.org_a_id}/optimization/recommendations?{qs}", headers=headers)
        r2 = client.get(f"/organizations/{ws.org_a_id}/optimization/recommendations?{qs}", headers=headers)
        assert r1.status_code == 200
        assert r1.json() == r2.json()

        items = r1.json()["items"]
        # Ensure zero fabricated cross-project demand when no destination has demand!
        assert all(i["category"] != "cross_project_capacity_reuse" for i in items)

        by_src = {i["source"]["provider_resource_id"]: i for i in items}

        idle_rec = by_src["i-idle-opt"]
        assert idle_rec["category"] == "idle_resource_shutdown"
        assert idle_rec["savings_availability"] == "available"
        est_by_curr = {e["currency"]: e for e in idle_rec["savings_estimates"]}
        # USD: gross = 100 * 0.85 = 85.000000; net = 85 - 10 transition = 75.000000
        assert est_by_curr["USD"]["gross_potential_savings"] == "85.000000"
        assert est_by_curr["USD"]["estimated_transition_cost"] == "10.000000"
        assert est_by_curr["USD"]["estimated_net_savings"] == "75.000000"
        # INR: gross = 1000 * 0.85 = 850.000000; USD transition cost NOT subtracted from INR
        assert est_by_curr["INR"]["gross_potential_savings"] == "850.000000"
        assert est_by_curr["INR"]["estimated_transition_cost"] == "0.000000"
        assert est_by_curr["INR"]["estimated_net_savings"] == "850.000000"

        over_rec = by_src["i-over-opt"]
        assert over_rec["category"] == "rightsizing_downscale"
        assert over_rec["savings_availability"] == "unavailable"
        assert over_rec["savings_estimates"] == []

        sched_rec = by_src["i-sched-opt"]
        assert sched_rec["category"] == "workload_scheduling"
        assert sched_rec["savings_availability"] == "available"
        # 6/24 * 0.70 = 0.1750 -> 200 * 0.1750 = 35.000000
        assert sched_rec["savings_estimates"][0]["estimated_net_savings"] == "35.000000"

        # Summary keeps USD and INR separate
        sum_resp = client.get(
            f"/organizations/{ws.org_a_id}/optimization/recommendations/summary?{qs}",
            headers=headers,
        )
        assert sum_resp.status_code == 200
        by_curr_sum = {
            c["currency"]: c["total_estimated_net_savings"]
            for c in sum_resp.json()["savings_by_currency"]
        }
        assert by_curr_sum == {"INR": "850.000000", "USD": "110.000000"}


def test_cross_project_compatibility_allocations_and_rejections() -> None:
    """Test compatible match, no double-allocation, provider/region/capacity rejections, and unknown metadata."""
    with isolated_opt_workspace() as ws:
        db = SessionLocal()
        try:
            # Source host in Project Alpha: 8 vCPUs @ 10% peak -> safety=2.0, usable=6.0, used=0.8 -> available=5.2 vCPUs
            src_host = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_source_id,
                provider_resource_id="i-src-shared-8v",
                resource_name="alpha-host-8v",
                resource_type="compute_instance",
                region="us-east-1",
                tags={
                    "provisioned_vcpus": 8,
                    "architecture": "x86_64",
                    "vpc_id": "vpc-main",
                },
            )
            # Demand 1 (Project Beta): compatible, needs 4 vCPUs (leaves 1.2 vCPUs!)
            tgt_compatible = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_target_id,
                provider_resource_id="i-tgt-compat-4v",
                resource_name="beta-demand-1",
                resource_type="compute_instance",
                region="us-east-1",
                tags={
                    "requested_vcpus": 4,
                    "architecture": "x86_64",
                    "vpc_id": "vpc-main",
                    "estimated_expansion_cost": "160.00",
                    "expansion_cost_currency": "USD",
                    "estimated_transition_cost": "20.00",
                    "transition_cost_currency": "USD",
                },
            )
            # Demand 2 (Project Gamma): ALSO compatible metadata, needs 3 vCPUs -> must fail due to no double-allocation!
            tgt_second = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_extra_id,
                provider_resource_id="i-tgt-overflow-3v",
                resource_name="gamma-demand-2",
                resource_type="compute_instance",
                region="us-east-1",
                tags={
                    "requested_vcpus": 3,
                    "architecture": "x86_64",
                    "vpc_id": "vpc-main",
                },
            )
            # Demand 3: Incompatible region (eu-west-1)
            tgt_bad_region = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_target_id,
                provider_resource_id="i-tgt-bad-region",
                resource_name="eu-workload",
                resource_type="compute_instance",
                region="eu-west-1",
                tags={"requested_vcpus": 1, "architecture": "x86_64", "vpc_id": "vpc-main"},
            )
            # Demand 4: Incompatible provider (Azure)
            tgt_bad_provider = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.azure_account_id,
                business_project_id=ws.project_target_id,
                provider_resource_id="/subs/1/vms/az-demand",
                resource_name="az-workload",
                resource_type="compute_instance",
                region="us-east-1",
                tags={"requested_vcpus": 1},
            )
            # Demand 5: Unknown compatibility metadata (missing region, arch, vpc) needing 1 vCPU (fits remaining 1.2)
            tgt_unknown_meta = CloudResource(
                organization_id=ws.org_a_id,
                cloud_account_id=ws.aws_account_id,
                business_project_id=ws.project_extra_id,
                provider_resource_id="i-tgt-unknown-1v",
                resource_name="unknown-meta-workload",
                resource_type="compute_instance",
                region=None,
                tags={"requested_vcpus": 1},
            )
            db.add_all(
                [
                    src_host,
                    tgt_compatible,
                    tgt_second,
                    tgt_bad_region,
                    tgt_bad_provider,
                    tgt_unknown_meta,
                ]
            )
            db.flush()

            win_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
            win_start = win_end - timedelta(days=7)
            for d in range(6):
                db.add(
                    _metric(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=d + 1,
                        provider="aws",
                        provider_resource_id="i-src-shared-8v",
                        resource_id=src_host.id,
                        project_id=ws.project_source_id,
                        val=Decimal("10.00"),
                        measured_at=win_start + timedelta(days=d, hours=12),
                    )
                )
            db.commit()
        finally:
            db.close()

        headers = {"Authorization": f"Bearer {ws.member_token}"}
        qs = "start_date=2026-11-13T00:00:00Z&end_date=2026-11-20T00:00:00Z"

        # Capture DB row counts before endpoint call to prove read-only non-execution
        check_db = SessionLocal()
        try:
            res_before = check_db.scalar(
                select(func.count(CloudResource.id)).where(
                    CloudResource.organization_id == ws.org_a_id
                )
            )
            bill_before = check_db.scalar(
                select(func.count(BillingRecord.id)).where(
                    BillingRecord.organization_id == ws.org_a_id
                )
            )
        finally:
            check_db.close()

        resp = client.get(
            f"/organizations/{ws.org_a_id}/optimization/cross-project-opportunities?{qs}",
            headers=headers,
        )
        assert resp.status_code == 200
        body = resp.json()

        items = {i["target"]["provider_resource_id"]: i for i in body["items"]}
        assert "i-tgt-compat-4v" in items
        compat_item = items["i-tgt-compat-4v"]
        assert compat_item["compatibility"]["status"] == "compatible"
        assert compat_item["confidence"] == "high"
        assert compat_item["capacity_evaluation"]["target_estimated_demand"] == "4.00"
        assert compat_item["capacity_evaluation"]["remaining_capacity_after_match"] == "1.20"
        assert compat_item["savings_estimates"][0]["gross_potential_savings"] == "160.000000"
        assert compat_item["savings_estimates"][0]["estimated_transition_cost"] == "20.000000"
        assert compat_item["savings_estimates"][0]["estimated_net_savings"] == "140.000000"

        # Unknown compatibility metadata -> never assumed compatible ("requires_verification")
        assert "i-tgt-unknown-1v" in items
        unk_item = items["i-tgt-unknown-1v"]
        assert unk_item["compatibility"]["status"] == "requires_verification"
        assert unk_item["confidence"] == "low"
        assert set(unk_item["compatibility"]["unknown_fields"]) == {
            "region",
            "architecture",
            "network_vpc_id",
        }

        # Verify rejected pairs include no double-allocation, region mismatch, and provider mismatch
        rejected = {(r["target_provider_resource_id"], r["reason_code"]) for r in body["rejected_candidates"]}
        assert ("i-tgt-overflow-3v", "capacity_already_allocated") in rejected
        assert ("i-tgt-bad-region", "incompatible_region") in rejected
        assert ("/subs/1/vms/az-demand", "incompatible_provider") in rejected

        # Confirm zero cloud/DB state mutations occurred
        verify_db = SessionLocal()
        try:
            assert (
                verify_db.scalar(
                    select(func.count(CloudResource.id)).where(
                        CloudResource.organization_id == ws.org_a_id
                    )
                )
                == res_before
            )
            assert (
                verify_db.scalar(
                    select(func.count(BillingRecord.id)).where(
                        BillingRecord.organization_id == ws.org_a_id
                    )
                )
                == bill_before
            )
        finally:
            verify_db.close()

        # Cross-organization isolation enforced
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/optimization/recommendations",
                headers={"Authorization": f"Bearer {ws.org_b_token}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/optimization/recommendations"
                f"?cloud_account_id={ws.org_b_account_id}",
                headers=headers,
            ).status_code
            == 404
        )
