from __future__ import annotations

import hashlib
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from sqlalchemy import delete, func, select

from app.core.security import create_access_token, hash_password
from app.db.session import SessionLocal
from app.main import app
from app.models import (
    BillingRecord,
    BusinessProject,
    CloudAccount,
    CloudResource,
    IngestionBatch,
    OptimizationAuditLog,
    OptimizationExecution,
    OptimizationRecommendation,
    Organization,
    OrganizationMembership,
    ResourceUtilizationMetric,
    User,
)
from app.services import recommendation_service

client = TestClient(app)


@dataclass
class RecWorkspace:
    """Isolated PostgreSQL fixtures for recommendation persistence & retrieval tests."""

    org_a_id: UUID
    org_b_id: UUID
    member_a_id: UUID
    owner_b_id: UUID
    inactive_user_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    org_b_account_id: UUID
    project_alpha_id: UUID
    project_beta_id: UUID
    org_b_project_id: UUID
    batch_aws_id: UUID
    batch_az_id: UUID
    batch_b_id: UUID
    member_a_token: str
    owner_b_token: str
    inactive_token: str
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
    seed = f"recm:{org_id}:{account_id}:{provider_resource_id}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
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
    seed = f"recb:{org_id}:{account_id}:{provider_resource_id}:{currency}:{row_num}:{uuid4()}"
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
def isolated_rec_workspace() -> Iterator[RecWorkspace]:
    """Create isolated orgs, users, accounts, projects, and batches with safe RESTRICT teardown."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("RecPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Rec Org A {suffix}", slug=f"rec-a-{suffix}")
    org_b = Organization(name=f"Rec Org B {suffix}", slug=f"rec-b-{suffix}")
    member_a = User(
        email=f"rec-member-a-{suffix}@example.com",
        full_name="Member A",
        password_hash=pw_hash,
    )
    owner_b = User(
        email=f"rec-owner-b-{suffix}@example.com",
        full_name="Owner B",
        password_hash=pw_hash,
    )
    inactive_user = User(
        email=f"rec-inactive-{suffix}@example.com",
        full_name="Inactive User",
        password_hash=pw_hash,
        is_active=False,
    )
    db.add_all([org_a, org_b, member_a, owner_b, inactive_user])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(
                organization_id=org_a.id, user_id=member_a.id, role="member"
            ),
            OrganizationMembership(
                organization_id=org_a.id, user_id=inactive_user.id, role="member"
            ),
            OrganizationMembership(
                organization_id=org_b.id, user_id=owner_b.id, role="owner"
            ),
        ]
    )

    aws_acc = CloudAccount(
        organization_id=org_a.id,
        provider="aws",
        provider_account_id=f"aws-{suffix}",
        name="AWS Primary",
    )
    az_acc = CloudAccount(
        organization_id=org_a.id,
        provider="azure",
        provider_account_id=f"az-{suffix}",
        name="Azure Secondary",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="Org B AWS",
    )
    p_alpha = BusinessProject(organization_id=org_a.id, name="Alpha Project")
    p_beta = BusinessProject(organization_id=org_a.id, name="Beta Project")
    p_b = BusinessProject(organization_id=org_b.id, name="Org B Project")
    db.add_all([aws_acc, az_acc, org_b_acc, p_alpha, p_beta, p_b])
    db.flush()

    b_aws = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=member_a.id,
        data_type="utilization",
        source_file_name="aws.csv",
        file_sha256="1" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_az = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=az_acc.id,
        uploaded_by_user_id=member_a.id,
        data_type="utilization",
        source_file_name="az.csv",
        file_sha256="2" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=owner_b.id,
        data_type="utilization",
        source_file_name="b.csv",
        file_sha256="3" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([b_aws, b_az, b_b])
    db.commit()

    member_a_token, _ = create_access_token(member_a.id)
    owner_b_token, _ = create_access_token(owner_b.id)
    inactive_token, _ = create_access_token(inactive_user.id)

    ws = RecWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        member_a_id=member_a.id,
        owner_b_id=owner_b.id,
        inactive_user_id=inactive_user.id,
        aws_account_id=aws_acc.id,
        azure_account_id=az_acc.id,
        org_b_account_id=org_b_acc.id,
        project_alpha_id=p_alpha.id,
        project_beta_id=p_beta.id,
        org_b_project_id=p_b.id,
        batch_aws_id=b_aws.id,
        batch_az_id=b_az.id,
        batch_b_id=b_b.id,
        member_a_token=member_a_token,
        owner_b_token=owner_b_token,
        inactive_token=inactive_token,
        cleanup_orgs=[org_a.id, org_b.id],
        cleanup_users=[member_a.id, owner_b.id, inactive_user.id],
    )
    db.close()

    try:
        yield ws
    finally:
        cleanup = SessionLocal()
        try:
            # Remove audit/execution/recommendation rows before deleting orgs (RESTRICT-safe).
            cleanup.execute(
                delete(OptimizationAuditLog).where(
                    OptimizationAuditLog.organization_id.in_(ws.cleanup_orgs)
                )
            )
            cleanup.execute(
                delete(OptimizationExecution).where(
                    OptimizationExecution.organization_id.in_(ws.cleanup_orgs)
                )
            )
            cleanup.execute(
                delete(OptimizationRecommendation).where(
                    OptimizationRecommendation.organization_id.in_(ws.cleanup_orgs)
                )
            )
            cleanup.flush()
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


def _seed_sample_resources(ws: RecWorkspace) -> dict[str, UUID]:
    """Seed idle (USD+INR), overprovisioned (no billing), cross-project pair, and Org B idle."""
    db = SessionLocal()
    try:
        res_idle = CloudResource(
            organization_id=ws.org_a_id,
            cloud_account_id=ws.aws_account_id,
            business_project_id=ws.project_alpha_id,
            provider_resource_id="i-idle-persist",
            resource_name="idle-worker",
            resource_type="compute_instance",
            region="us-east-1",
            tags={
                "estimated_transition_cost": "10.00",
                "transition_cost_currency": "USD",
            },
        )
        res_over = CloudResource(
            organization_id=ws.org_a_id,
            cloud_account_id=ws.azure_account_id,
            business_project_id=ws.project_beta_id,
            provider_resource_id="/subs/1/vms/over-node",
            resource_name="over-node",
            resource_type="compute_instance",
            region="eastus",
            tags={"provisioned_vcpus": 8},
        )
        res_src_shared = CloudResource(
            organization_id=ws.org_a_id,
            cloud_account_id=ws.aws_account_id,
            business_project_id=ws.project_alpha_id,
            provider_resource_id="i-src-share-8v",
            resource_name="shared-host",
            resource_type="compute_instance",
            region="us-east-1",
            tags={
                "provisioned_vcpus": 8,
                "architecture": "x86_64",
                "vpc_id": "vpc-1",
            },
        )
        res_tgt_demand = CloudResource(
            organization_id=ws.org_a_id,
            cloud_account_id=ws.aws_account_id,
            business_project_id=ws.project_beta_id,
            provider_resource_id="i-tgt-demand-4v",
            resource_name="beta-app",
            resource_type="compute_instance",
            region="us-east-1",
            tags={
                "requested_vcpus": 4,
                "architecture": "x86_64",
                "vpc_id": "vpc-1",
                "estimated_expansion_cost": "160.00",
                "expansion_cost_currency": "USD",
                "estimated_transition_cost": "20.00",
                "transition_cost_currency": "USD",
            },
        )
        res_org_b = CloudResource(
            organization_id=ws.org_b_id,
            cloud_account_id=ws.org_b_account_id,
            business_project_id=ws.org_b_project_id,
            provider_resource_id="i-org-b-idle",
            resource_name="secret-b-node",
            resource_type="compute_instance",
            region="us-east-1",
        )
        db.add_all([res_idle, res_over, res_src_shared, res_tgt_demand, res_org_b])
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
                        provider_resource_id="i-idle-persist",
                        resource_id=res_idle.id,
                        project_id=ws.project_alpha_id,
                        val=Decimal("0.50"),
                        measured_at=ts,
                    ),
                    _metric(
                        org_id=ws.org_a_id,
                        account_id=ws.azure_account_id,
                        batch_id=ws.batch_az_id,
                        row_num=seq + 1,
                        provider="azure",
                        provider_resource_id="/subs/1/vms/over-node",
                        resource_id=res_over.id,
                        project_id=ws.project_beta_id,
                        val=Decimal("10.00"),
                        measured_at=ts,
                    ),
                    _metric(
                        org_id=ws.org_a_id,
                        account_id=ws.aws_account_id,
                        batch_id=ws.batch_aws_id,
                        row_num=seq + 2,
                        provider="aws",
                        provider_resource_id="i-src-share-8v",
                        resource_id=res_src_shared.id,
                        project_id=ws.project_alpha_id,
                        val=Decimal("10.00"),
                        measured_at=ts,
                    ),
                    _metric(
                        org_id=ws.org_b_id,
                        account_id=ws.org_b_account_id,
                        batch_id=ws.batch_b_id,
                        row_num=seq + 3,
                        provider="aws",
                        provider_resource_id="i-org-b-idle",
                        resource_id=res_org_b.id,
                        project_id=ws.org_b_project_id,
                        val=Decimal("0.40"),
                        measured_at=ts,
                    ),
                ]
            )
            seq += 4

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
                    provider_resource_id="i-idle-persist",
                    resource_id=res_idle.id,
                    project_id=ws.project_alpha_id,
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
                    provider_resource_id="i-idle-persist",
                    resource_id=res_idle.id,
                    project_id=ws.project_alpha_id,
                    cost=Decimal("1000.000000"),
                    currency="INR",
                    p_start=p_start,
                    p_end=p_end,
                ),
            ]
        )
        db.commit()
        return {
            "idle": res_idle.id,
            "over": res_over.id,
            "src_shared": res_src_shared.id,
            "tgt_demand": res_tgt_demand.id,
            "org_b": res_org_b.id,
        }
    finally:
        db.close()


def test_persist_recommendations_mapping_snapshots_decimals_and_audit_log() -> None:
    """Verify ORM field mapping, JSONB snapshots, Decimal/multi-currency preservation, and generated audit logs."""
    with isolated_rec_workspace() as ws:
        res_ids = _seed_sample_resources(ws)
        headers_a = {"Authorization": f"Bearer {ws.member_a_token}"}
        payload = {
            "start_date": "2026-11-13T00:00:00Z",
            "end_date": "2026-11-20T00:00:00Z",
            "expires_in_days": 14,
        }

        resp = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=payload,
            headers=headers_a,
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["organization_id"] == str(ws.org_a_id)
        # Expected: 1 cross_project_capacity_reuse + 1 idle + 1 rightsizing_downscale (over-node) + 1 rightsizing_downscale (shared-host) = 4
        assert body["generated_count"] == 4
        assert body["existing_count"] == 0
        assert body["total_evaluated"] == 4
        assert len(body["items"]) == 4

        by_key = {
            (item["category"], item["source_provider_resource_id"]): item
            for item in body["items"]
        }

        # 1. Idle resource with multi-currency (USD + INR): never combined across currencies!
        idle_item = by_key[("idle_resource_shutdown", "i-idle-persist")]
        assert idle_item["status"] == "pending"
        assert len(idle_item["recommendation_fingerprint"]) == 64
        assert idle_item["source_cloud_account_id"] == str(ws.aws_account_id)
        assert idle_item["source_business_project_id"] == str(ws.project_alpha_id)
        assert idle_item["source_cloud_resource_id"] == str(res_ids["idle"])
        assert idle_item["target_cloud_account_id"] is None
        assert idle_item["savings_availability"] == "available"
        assert idle_item["primary_currency"] == "USD"
        assert idle_item["gross_potential_savings"] == "85.000000"
        assert idle_item["estimated_transition_cost"] == "10.000000"
        assert idle_item["estimated_net_savings"] == "75.000000"
        assert len(idle_item["savings_estimates_snapshot"]) == 2
        snap_by_curr = {e["currency"]: e for e in idle_item["savings_estimates_snapshot"]}
        assert snap_by_curr["USD"]["estimated_net_savings"] == "75.000000"
        assert snap_by_curr["INR"]["gross_potential_savings"] == "850.000000"
        assert snap_by_curr["INR"]["estimated_transition_cost"] == "0.000000"
        assert snap_by_curr["INR"]["estimated_net_savings"] == "850.000000"
        assert idle_item["compatibility_snapshot"]["status"] == "not_applicable"
        assert idle_item["evidence_snapshot"]["current_observed_utilization"]["metric_name"] == "cpu_utilization"
        assert idle_item["action_parameters"]["execution_mode"] == "simulation"
        assert len(idle_item["required_verification_steps"]) >= 1
        assert len(idle_item["calculation_assumptions"]) >= 1

        # 2. Overprovisioned node with NO billing -> savings unavailable
        over_item = by_key[("rightsizing_downscale", "/subs/1/vms/over-node")]
        assert over_item["savings_availability"] == "unavailable"
        assert over_item["primary_currency"] is None
        assert over_item["gross_potential_savings"] is None
        assert over_item["estimated_transition_cost"] is None
        assert over_item["estimated_net_savings"] is None
        assert over_item["savings_estimates_snapshot"] == []

        # 3. Cross-project capacity reuse: verify target refs & compatibility snapshot
        cross_item = by_key[("cross_project_capacity_reuse", "i-src-share-8v")]
        assert cross_item["source_cloud_resource_id"] == str(res_ids["src_shared"])
        assert cross_item["target_cloud_account_id"] == str(ws.aws_account_id)
        assert cross_item["target_business_project_id"] == str(ws.project_beta_id)
        assert cross_item["target_cloud_resource_id"] == str(res_ids["tgt_demand"])
        assert cross_item["target_provider_resource_id"] == "i-tgt-demand-4v"
        assert cross_item["compatibility_snapshot"]["status"] == "compatible"
        assert cross_item["gross_potential_savings"] == "160.000000"
        assert cross_item["estimated_transition_cost"] == "20.000000"
        assert cross_item["estimated_net_savings"] == "140.000000"
        assert cross_item["evidence_snapshot"]["capacity_evaluation"]["target_estimated_demand"] == "4.00"

        # Verify ORM & AuditLog directly in DB
        db = SessionLocal()
        try:
            orm_rows = db.scalars(
                select(OptimizationRecommendation).where(
                    OptimizationRecommendation.organization_id == ws.org_a_id
                )
            ).all()
            assert len(orm_rows) == 4
            orm_idle = next(r for r in orm_rows if r.id == UUID(idle_item["id"]))
            assert isinstance(orm_idle.gross_potential_savings, Decimal)
            assert orm_idle.gross_potential_savings == Decimal("85.000000")
            assert orm_idle.expires_at > orm_idle.generated_at

            audits = db.scalars(
                select(OptimizationAuditLog).where(
                    OptimizationAuditLog.organization_id == ws.org_a_id
                )
            ).all()
            assert len(audits) == 4
            assert {a.recommendation_id for a in audits} == {r.id for r in orm_rows}
            for audit in audits:
                assert audit.event_type == "generated"
                assert audit.previous_status is None
                assert audit.new_status == "pending"
                assert audit.execution_id is None
                assert audit.actor_user_id == ws.member_a_id
        finally:
            db.close()


def test_duplicate_fingerprint_preserves_snapshot_and_re_generates_after_non_active_status() -> None:
    """Active duplicate fingerprints are returned untouched with zero new audits; non-active allows regeneration."""
    with isolated_rec_workspace() as ws:
        res_ids = _seed_sample_resources(ws)
        headers_a = {"Authorization": f"Bearer {ws.member_a_token}"}
        payload = {
            "start_date": "2026-11-13T00:00:00Z",
            "end_date": "2026-11-20T00:00:00Z",
        }

        first = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=payload,
            headers=headers_a,
        )
        assert first.status_code == 200
        assert first.json()["generated_count"] == 4
        first_by_id = {item["id"]: item for item in first.json()["items"]}
        idle_first = next(
            i
            for i in first.json()["items"]
            if i["source_provider_resource_id"] == "i-idle-persist"
        )

        # Mutate billing on i-idle-persist & mark one active recommendation as 'approved'
        db = SessionLocal()
        try:
            db.add(
                _bill(
                    org_id=ws.org_a_id,
                    account_id=ws.aws_account_id,
                    batch_id=ws.batch_aws_id,
                    row_num=99,
                    provider="aws",
                    provider_resource_id="i-idle-persist",
                    resource_id=res_ids["idle"],
                    project_id=ws.project_alpha_id,
                    cost=Decimal("500.000000"),
                    currency="USD",
                    p_start=datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc),
                    p_end=datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc),
                )
            )
            idle_row = db.get(OptimizationRecommendation, UUID(idle_first["id"]))
            assert idle_row is not None
            idle_row.status = "approved"
            db.commit()
        finally:
            db.close()

        # Re-run generation while all 4 remain active (3 pending + 1 approved)
        second = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=payload,
            headers=headers_a,
        )
        assert second.status_code == 200
        s_body = second.json()
        assert s_body["generated_count"] == 0
        assert s_body["existing_count"] == 4
        assert {i["id"] for i in s_body["items"]} == set(first_by_id.keys())

        idle_second = next(
            i for i in s_body["items"] if i["id"] == idle_first["id"]
        )
        # Historical snapshot must NOT be overwritten despite new $500 billing row!
        assert idle_second["status"] == "approved"
        assert idle_second["gross_potential_savings"] == "85.000000"
        assert idle_second["generated_at"] == idle_first["generated_at"]

        db = SessionLocal()
        try:
            audit_count = db.scalar(
                select(func.count(OptimizationAuditLog.id)).where(
                    OptimizationAuditLog.organization_id == ws.org_a_id
                )
            )
            assert audit_count == 4

            # Transition i-idle-persist to non-active ('rejected') -> regeneration creates a new row!
            idle_row = db.get(OptimizationRecommendation, UUID(idle_first["id"]))
            assert idle_row is not None
            idle_row.status = "rejected"
            db.commit()
        finally:
            db.close()

        third = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=payload,
            headers=headers_a,
        )
        assert third.status_code == 200
        t_body = third.json()
        assert t_body["generated_count"] == 1
        assert t_body["existing_count"] == 3

        new_idle = next(
            i
            for i in t_body["items"]
            if i["source_provider_resource_id"] == "i-idle-persist"
        )
        assert new_idle["id"] != idle_first["id"]
        assert new_idle["status"] == "pending"
        # Newly generated snapshot reflects updated $600 USD spend (600 * 0.85 = 510 gross, 500 net)
        assert new_idle["gross_potential_savings"] == "510.000000"
        assert new_idle["estimated_net_savings"] == "500.000000"


def test_concurrent_generation_handles_fingerprint_conflicts_safely() -> None:
    """Simultaneous generation across threads produces one active row and one audit log per fingerprint."""
    with isolated_rec_workspace() as ws:
        _seed_sample_resources(ws)
        barrier = threading.Barrier(2)

        def _worker() -> tuple[int, int, list[UUID]]:
            db = SessionLocal()
            try:
                barrier.wait(timeout=10)
                res = recommendation_service.generate_and_persist_recommendations(
                    db,
                    organization_id=ws.org_a_id,
                    actor_user_id=ws.member_a_id,
                    start_date="2026-11-13T00:00:00Z",
                    end_date="2026-11-20T00:00:00Z",
                )
                return (
                    res.generated_count,
                    res.existing_count,
                    [item.id for item in res.items],
                )
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker)
            f2 = pool.submit(_worker)
            r1 = f1.result(timeout=20)
            r2 = f2.result(timeout=20)

        assert r1[0] + r2[0] == 4
        assert r1[1] + r2[1] == 4
        assert set(r1[2]) == set(r2[2])
        assert len(set(r1[2])) == 4

        db = SessionLocal()
        try:
            rec_count = db.scalar(
                select(func.count(OptimizationRecommendation.id)).where(
                    OptimizationRecommendation.organization_id == ws.org_a_id
                )
            )
            audit_count = db.scalar(
                select(func.count(OptimizationAuditLog.id)).where(
                    OptimizationAuditLog.organization_id == ws.org_a_id,
                    OptimizationAuditLog.event_type == "generated",
                )
            )
            assert rec_count == 4
            assert audit_count == 4
        finally:
            db.close()


def test_list_filter_pagination_retrieve_and_cross_org_security() -> None:
    """Verify filtering, pagination, single-item GET, inactive user rejection, and cross-tenant isolation."""
    with isolated_rec_workspace() as ws:
        _seed_sample_resources(ws)
        headers_a = {"Authorization": f"Bearer {ws.member_a_token}"}
        headers_b = {"Authorization": f"Bearer {ws.owner_b_token}"}
        gen_payload = {
            "start_date": "2026-11-13T00:00:00Z",
            "end_date": "2026-11-20T00:00:00Z",
        }

        gen_a = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=gen_payload,
            headers=headers_a,
        )
        gen_b = client.post(
            f"/organizations/{ws.org_b_id}/recommendations/generate",
            json=gen_payload,
            headers=headers_b,
        )
        assert gen_a.status_code == 200
        assert gen_b.status_code == 200
        assert gen_b.json()["generated_count"] == 1
        rec_b_id = gen_b.json()["items"][0]["id"]

        # Pagination: 4 total items across pages of size 2
        p1 = client.get(
            f"/organizations/{ws.org_a_id}/recommendations?limit=2&offset=0",
            headers=headers_a,
        )
        p2 = client.get(
            f"/organizations/{ws.org_a_id}/recommendations?limit=2&offset=2",
            headers=headers_a,
        )
        assert p1.status_code == 200 and p2.status_code == 200
        assert p1.json()["total"] == 4
        assert p1.json()["limit"] == 2
        assert p1.json()["offset"] == 0
        assert p1.json()["has_more"] is True
        assert p2.json()["has_more"] is False
        ids_p1 = {i["id"] for i in p1.json()["items"]}
        ids_p2 = {i["id"] for i in p2.json()["items"]}
        assert len(ids_p1) == 2 and len(ids_p2) == 2 and ids_p1.isdisjoint(ids_p2)

        # Filtering by status, category, source account, and source project
        by_cat = client.get(
            f"/organizations/{ws.org_a_id}/recommendations?category=idle_resource_shutdown",
            headers=headers_a,
        )
        assert by_cat.status_code == 200
        assert by_cat.json()["total"] == 1
        idle_id = by_cat.json()["items"][0]["id"]

        by_acc = client.get(
            f"/organizations/{ws.org_a_id}/recommendations?source_cloud_account_id={ws.azure_account_id}",
            headers=headers_a,
        )
        assert by_acc.status_code == 200
        assert by_acc.json()["total"] == 1
        assert by_acc.json()["items"][0]["source_provider_resource_id"] == "/subs/1/vms/over-node"

        by_proj = client.get(
            f"/organizations/{ws.org_a_id}/recommendations?source_business_project_id={ws.project_alpha_id}&status=pending",
            headers=headers_a,
        )
        assert by_proj.status_code == 200
        assert by_proj.json()["total"] == 3

        # Single-item retrieval
        one = client.get(
            f"/organizations/{ws.org_a_id}/recommendations/{idle_id}",
            headers=headers_a,
        )
        assert one.status_code == 200
        assert one.json()["id"] == idle_id
        assert one.json()["gross_potential_savings"] == "85.000000"

        # Validation errors (422)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations?status=invalid_status",
                headers=headers_a,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations?limit=200",
                headers=headers_a,
            ).status_code
            == 422
        )
        # Reject untrusted organization_id in POST body (extra='forbid' -> 422)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/generate",
                json={"organization_id": str(ws.org_b_id)},
                headers=headers_a,
            ).status_code
            == 422
        )

        # Auth & Tenant isolation checks
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations",
            ).status_code
            == 401
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations",
                headers={"Authorization": f"Bearer {ws.inactive_token}"},
            ).status_code
            == 401
        )
        # Cross-organization user rejected (403)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/generate",
                json=gen_payload,
                headers=headers_b,
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations",
                headers=headers_b,
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{idle_id}",
                headers=headers_b,
            ).status_code
            == 403
        )
        # Org A user requesting Org B recommendation ID or Org B filter ID -> 404
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_b_id}",
                headers=headers_a,
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations?source_cloud_account_id={ws.org_b_account_id}",
                headers=headers_a,
            ).status_code
            == 404
        )
