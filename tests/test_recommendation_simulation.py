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
from app.services import recommendation_service, simulation_service

client = TestClient(app)


@dataclass
class SimWorkspace:
    """Isolated PostgreSQL fixtures for simulation and execution retrieval tests."""

    org_a_id: UUID
    org_b_id: UUID
    owner_a_id: UUID
    admin_a_id: UUID
    member_a_id: UUID
    inactive_owner_id: UUID
    owner_b_id: UUID
    aws_account_id: UUID
    org_b_account_id: UUID
    project_alpha_id: UUID
    project_beta_id: UUID
    org_b_project_id: UUID
    owner_a_token: str
    admin_a_token: str
    member_a_token: str
    inactive_owner_token: str
    owner_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


def _metric(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider_resource_id: str,
    resource_id: UUID,
    project_id: UUID | None,
    val: Decimal,
    measured_at: datetime,
) -> ResourceUtilizationMetric:
    seed = f"simm:{org_id}:{account_id}:{provider_resource_id}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
    return ResourceUtilizationMetric(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider="aws",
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
    provider_resource_id: str,
    resource_id: UUID,
    project_id: UUID | None,
    cost: Decimal,
    currency: str,
    p_start: datetime,
    p_end: datetime,
) -> BillingRecord:
    seed = f"simb:{org_id}:{account_id}:{provider_resource_id}:{currency}:{row_num}:{uuid4()}"
    return BillingRecord(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider="aws",
        provider_service="AmazonEC2",
        billing_period_start=p_start,
        billing_period_end=p_end,
        cost_amount=cost,
        currency=currency,
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def isolated_sim_workspace() -> Iterator[SimWorkspace]:
    """Create isolated orgs, roles, multi-currency resources, and cross-project pairs."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("SimPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Sim Org A {suffix}", slug=f"sim-a-{suffix}")
    org_b = Organization(name=f"Sim Org B {suffix}", slug=f"sim-b-{suffix}")
    owner_a = User(
        email=f"sim-owner-a-{suffix}@example.com",
        full_name="Owner A",
        password_hash=pw_hash,
    )
    admin_a = User(
        email=f"sim-admin-a-{suffix}@example.com",
        full_name="Admin A",
        password_hash=pw_hash,
    )
    member_a = User(
        email=f"sim-member-a-{suffix}@example.com",
        full_name="Member A",
        password_hash=pw_hash,
    )
    inactive_owner = User(
        email=f"sim-inactive-{suffix}@example.com",
        full_name="Inactive Owner",
        password_hash=pw_hash,
        is_active=False,
    )
    owner_b = User(
        email=f"sim-owner-b-{suffix}@example.com",
        full_name="Owner B",
        password_hash=pw_hash,
    )
    db.add_all([org_a, org_b, owner_a, admin_a, member_a, inactive_owner, owner_b])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(
                organization_id=org_a.id, user_id=owner_a.id, role="owner"
            ),
            OrganizationMembership(
                organization_id=org_a.id, user_id=admin_a.id, role="admin"
            ),
            OrganizationMembership(
                organization_id=org_a.id, user_id=member_a.id, role="member"
            ),
            OrganizationMembership(
                organization_id=org_a.id, user_id=inactive_owner.id, role="owner"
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
        name="AWS Sim A",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="AWS Sim B",
    )
    p_alpha = BusinessProject(organization_id=org_a.id, name="Alpha Sim")
    p_beta = BusinessProject(organization_id=org_a.id, name="Beta Sim")
    p_b = BusinessProject(organization_id=org_b.id, name="Org B Sim")
    db.add_all([aws_acc, org_b_acc, p_alpha, p_beta, p_b])
    db.flush()

    b_a = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=owner_a.id,
        data_type="utilization",
        source_file_name="sim-a.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=owner_b.id,
        data_type="utilization",
        source_file_name="sim-b.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([b_a, b_b])
    db.flush()

    # 1. Idle with multi-currency billing (USD + INR) + USD transition cost
    res_idle_multi = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=p_alpha.id,
        provider_resource_id="i-sim-idle-multi",
        resource_name="idle-multi",
        resource_type="compute_instance",
        region="us-east-1",
        tags={
            "estimated_transition_cost": "10.00",
            "transition_cost_currency": "USD",
        },
    )
    # 2. Overprovisioned with NO billing (savings unavailable)
    res_over_nobill = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=p_beta.id,
        provider_resource_id="i-sim-over-nobill",
        resource_name="over-nobill",
        resource_type="compute_instance",
        region="us-east-1",
        tags={"provisioned_vcpus": 8},
    )
    # 3. Cross-project source + target
    res_src_shared = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=p_alpha.id,
        provider_resource_id="i-sim-src-8v",
        resource_name="shared-host",
        resource_type="compute_instance",
        region="us-east-1",
        tags={"provisioned_vcpus": 8, "architecture": "x86_64", "vpc_id": "vpc-sim"},
    )
    res_tgt_demand = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=p_beta.id,
        provider_resource_id="i-sim-tgt-4v",
        resource_name="demand-app",
        resource_type="compute_instance",
        region="us-east-1",
        tags={
            "requested_vcpus": 4,
            "architecture": "x86_64",
            "vpc_id": "vpc-sim",
            "estimated_expansion_cost": "160.00",
            "expansion_cost_currency": "USD",
        },
    )
    # 4. Extra idle resource for extra approval/failure scenarios
    res_extra = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=p_alpha.id,
        provider_resource_id="i-sim-extra",
        resource_name="extra-node",
        resource_type="compute_instance",
        region="us-east-1",
    )
    # 5. Org B idle resource
    res_b = CloudResource(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        business_project_id=p_b.id,
        provider_resource_id="i-sim-org-b",
        resource_name="org-b-node",
        resource_type="compute_instance",
        region="us-east-1",
    )
    db.add_all(
        [res_idle_multi, res_over_nobill, res_src_shared, res_tgt_demand, res_extra, res_b]
    )
    db.flush()

    win_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
    win_start = win_end - timedelta(days=7)
    seq = 1
    for d in range(6):
        ts = win_start + timedelta(days=d, hours=12)
        db.add_all(
            [
                _metric(
                    org_id=org_a.id,
                    account_id=aws_acc.id,
                    batch_id=b_a.id,
                    row_num=seq,
                    provider_resource_id="i-sim-idle-multi",
                    resource_id=res_idle_multi.id,
                    project_id=p_alpha.id,
                    val=Decimal("0.50"),
                    measured_at=ts,
                ),
                _metric(
                    org_id=org_a.id,
                    account_id=aws_acc.id,
                    batch_id=b_a.id,
                    row_num=seq + 1,
                    provider_resource_id="i-sim-over-nobill",
                    resource_id=res_over_nobill.id,
                    project_id=p_beta.id,
                    val=Decimal("10.00"),
                    measured_at=ts,
                ),
                _metric(
                    org_id=org_a.id,
                    account_id=aws_acc.id,
                    batch_id=b_a.id,
                    row_num=seq + 2,
                    provider_resource_id="i-sim-src-8v",
                    resource_id=res_src_shared.id,
                    project_id=p_alpha.id,
                    val=Decimal("10.00"),
                    measured_at=ts,
                ),
                _metric(
                    org_id=org_a.id,
                    account_id=aws_acc.id,
                    batch_id=b_a.id,
                    row_num=seq + 3,
                    provider_resource_id="i-sim-extra",
                    resource_id=res_extra.id,
                    project_id=p_alpha.id,
                    val=Decimal("0.40"),
                    measured_at=ts,
                ),
                _metric(
                    org_id=org_b.id,
                    account_id=org_b_acc.id,
                    batch_id=b_b.id,
                    row_num=seq + 4,
                    provider_resource_id="i-sim-org-b",
                    resource_id=res_b.id,
                    project_id=p_b.id,
                    val=Decimal("0.50"),
                    measured_at=ts,
                ),
            ]
        )
        seq += 5

    p_start = datetime(2026, 11, 1, 0, 0, tzinfo=timezone.utc)
    p_end = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    db.add_all(
        [
            _bill(
                org_id=org_a.id,
                account_id=aws_acc.id,
                batch_id=b_a.id,
                row_num=1,
                provider_resource_id="i-sim-idle-multi",
                resource_id=res_idle_multi.id,
                project_id=p_alpha.id,
                cost=Decimal("100.000000"),
                currency="USD",
                p_start=p_start,
                p_end=p_end,
            ),
            _bill(
                org_id=org_a.id,
                account_id=aws_acc.id,
                batch_id=b_a.id,
                row_num=2,
                provider_resource_id="i-sim-idle-multi",
                resource_id=res_idle_multi.id,
                project_id=p_alpha.id,
                cost=Decimal("1000.000000"),
                currency="INR",
                p_start=p_start,
                p_end=p_end,
            ),
        ]
    )
    db.commit()

    owner_a_token, _ = create_access_token(owner_a.id)
    admin_a_token, _ = create_access_token(admin_a.id)
    member_a_token, _ = create_access_token(member_a.id)
    inactive_owner_token, _ = create_access_token(inactive_owner.id)
    owner_b_token, _ = create_access_token(owner_b.id)

    ws = SimWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        owner_a_id=owner_a.id,
        admin_a_id=admin_a.id,
        member_a_id=member_a.id,
        inactive_owner_id=inactive_owner.id,
        owner_b_id=owner_b.id,
        aws_account_id=aws_acc.id,
        org_b_account_id=org_b_acc.id,
        project_alpha_id=p_alpha.id,
        project_beta_id=p_beta.id,
        org_b_project_id=p_b.id,
        owner_a_token=owner_a_token,
        admin_a_token=admin_a_token,
        member_a_token=member_a_token,
        inactive_owner_token=inactive_owner_token,
        owner_b_token=owner_b_token,
        cleanup_orgs=[org_a.id, org_b.id],
        cleanup_users=[
            owner_a.id,
            admin_a.id,
            member_a.id,
            inactive_owner.id,
            owner_b.id,
        ],
    )
    db.close()

    try:
        yield ws
    finally:
        cleanup = SessionLocal()
        try:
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


def _generate_recs(ws: SimWorkspace) -> tuple[dict[tuple[str, str], dict], dict]:
    payload = {
        "start_date": "2026-11-13T00:00:00Z",
        "end_date": "2026-11-20T00:00:00Z",
    }
    ra = client.post(
        f"/organizations/{ws.org_a_id}/recommendations/generate",
        json=payload,
        headers={"Authorization": f"Bearer {ws.owner_a_token}"},
    )
    rb = client.post(
        f"/organizations/{ws.org_b_id}/recommendations/generate",
        json=payload,
        headers={"Authorization": f"Bearer {ws.owner_b_token}"},
    )
    assert ra.status_code == 200 and rb.status_code == 200
    by_key = {
        (item["category"], item["source_provider_resource_id"]): item
        for item in ra.json()["items"]
    }
    return by_key, rb.json()["items"][0]


def test_owner_and_admin_simulate_multi_currency_cross_project_and_retrieve_execution() -> None:
    """Verify Owner/Admin simulation, multi-currency Decimal preservation, snapshots, audits, and member GET execution."""
    with isolated_sim_workspace() as ws:
        by_key, _ = _generate_recs(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        admin_hdr = {"Authorization": f"Bearer {ws.admin_a_token}"}
        member_hdr = {"Authorization": f"Bearer {ws.member_a_token}"}

        idle_id = by_key[("idle_resource_shutdown", "i-sim-idle-multi")]["id"]
        cross_id = by_key[("cross_project_capacity_reuse", "i-sim-src-8v")]["id"]
        nobill_id = by_key[("rightsizing_downscale", "i-sim-over-nobill")]["id"]

        for rid in (idle_id, cross_id, nobill_id):
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{rid}/approve",
                    headers=owner_hdr,
                ).status_code
                == 200
            )

        # Capture cloud resource count before simulation to verify non-destructive simulation
        db = SessionLocal()
        try:
            res_count_before = db.scalar(
                select(func.count(CloudResource.id)).where(
                    CloudResource.organization_id == ws.org_a_id
                )
            )
            bill_count_before = db.scalar(
                select(func.count(BillingRecord.id)).where(
                    BillingRecord.organization_id == ws.org_a_id
                )
            )
        finally:
            db.close()

        # 1. Owner simulates multi-currency idle recommendation
        r_idle_sim = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{idle_id}/simulate",
            headers=owner_hdr,
        )
        assert r_idle_sim.status_code == 200
        ex_idle = r_idle_sim.json()
        assert ex_idle["execution_mode"] == "simulation"
        assert ex_idle["status"] == "completed"
        assert ex_idle["initiated_by_user_id"] == str(ws.owner_a_id)
        assert ex_idle["before_state"]["cloud_changes_applied"] is False
        assert ex_idle["after_state"]["cloud_changes_applied"] is False
        assert (
            ex_idle["after_state"]["simulated_operational_state"]
            == "stopped_or_decommissioned_simulated"
        )
        res_body = ex_idle["execution_result"]
        assert res_body["is_simulated"] is True
        assert res_body["simulation_only"] is True
        assert res_body["realized_savings"] is False
        assert res_body["cloud_changes_applied"] is False
        assert "SIMULATED ESTIMATE ONLY" in res_body["disclaimer"]
        assert len(res_body["assumptions"]) >= 1
        assert len(res_body["limitations"]) >= 1

        by_curr = {s["currency"]: s for s in res_body["savings_by_currency"]}
        assert set(by_curr.keys()) == {"USD", "INR"}
        assert by_curr["USD"]["gross_potential_savings"] == "85.000000"
        assert by_curr["USD"]["estimated_transition_cost"] == "10.000000"
        assert by_curr["USD"]["estimated_net_savings"] == "75.000000"
        assert by_curr["USD"]["projected_post_action_period_cost"] == "15.000000"
        assert by_curr["INR"]["gross_potential_savings"] == "850.000000"
        assert by_curr["INR"]["estimated_net_savings"] == "850.000000"
        assert by_curr["INR"]["projected_post_action_period_cost"] == "150.000000"

        # 2. Admin simulates cross-project recommendation
        r_cross_sim = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{cross_id}/simulate",
            headers=admin_hdr,
        )
        assert r_cross_sim.status_code == 200
        ex_cross = r_cross_sim.json()
        assert ex_cross["initiated_by_user_id"] == str(ws.admin_a_id)
        assert ex_cross["status"] == "completed"
        assert ex_cross["after_state"]["simulated_capacity_impact"]["target_estimated_demand"] == "4.00"
        assert ex_cross["execution_result"]["savings_by_currency"][0]["estimated_net_savings"] == "160.000000"

        # 3. No-billing recommendation preserves unavailable savings (never invents pricing)
        r_nobill_sim = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{nobill_id}/simulate",
            headers=owner_hdr,
        )
        assert r_nobill_sim.status_code == 200
        ex_nobill = r_nobill_sim.json()
        assert ex_nobill["execution_result"]["savings_availability"] == "unavailable"
        assert ex_nobill["execution_result"]["savings_by_currency"] == []
        assert any("unavailable" in w.lower() for w in ex_nobill["execution_result"]["warnings"])

        # Member can retrieve execution via GET /execution
        r_get = client.get(
            f"/organizations/{ws.org_a_id}/recommendations/{idle_id}/execution",
            headers=member_hdr,
        )
        assert r_get.status_code == 200
        assert r_get.json()["id"] == ex_idle["id"]

        # Verify recommendation status = simulated, audit events, and zero cloud DB mutations
        db = SessionLocal()
        try:
            assert (
                db.scalar(
                    select(func.count(CloudResource.id)).where(
                        CloudResource.organization_id == ws.org_a_id
                    )
                )
                == res_count_before
            )
            assert (
                db.scalar(
                    select(func.count(BillingRecord.id)).where(
                        BillingRecord.organization_id == ws.org_a_id
                    )
                )
                == bill_count_before
            )

            idle_row = db.get(OptimizationRecommendation, UUID(idle_id))
            assert idle_row is not None and idle_row.status == "simulated"

            exec_cnt = db.scalar(
                select(func.count(OptimizationExecution.id)).where(
                    OptimizationExecution.recommendation_id == UUID(idle_id)
                )
            )
            assert exec_cnt == 1

            audits = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == UUID(idle_id))
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [
                (a.event_type, a.previous_status, a.new_status, a.execution_id)
                for a in audits
            ] == [
                ("generated", None, "pending", None),
                ("approved", "pending", "approved", None),
                ("simulation_started", "approved", "approved", UUID(ex_idle["id"])),
                ("simulation_completed", "approved", "simulated", UUID(ex_idle["id"])),
            ]
        finally:
            db.close()


def test_simulation_authorization_lifecycle_override_and_missing_evidence_guards() -> None:
    """Verify Member 403, Auth 401, Cross-Org 403/404, Non-Approved 409, Override 422, Missing Evidence 422."""
    with isolated_sim_workspace() as ws:
        by_key, org_b_rec = _generate_recs(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        member_hdr = {"Authorization": f"Bearer {ws.member_a_token}"}
        inactive_hdr = {"Authorization": f"Bearer {ws.inactive_owner_token}"}
        org_b_hdr = {"Authorization": f"Bearer {ws.owner_b_token}"}

        pending_id = by_key[("idle_resource_shutdown", "i-sim-idle-multi")]["id"]
        rejected_id = by_key[("idle_resource_shutdown", "i-sim-extra")]["id"]
        expired_id = by_key[("rightsizing_downscale", "i-sim-over-nobill")]["id"]
        missing_ev_id = by_key[("cross_project_capacity_reuse", "i-sim-src-8v")]["id"]

        # Reject one recommendation, approve+expire another, approve missing_ev_id
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rejected_id}/reject",
                json={"reason": "Not needed"},
                headers=owner_hdr,
            ).status_code
            == 200
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 200
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 200
        )

        # Backdate expires_at on expired_id & strip evidence_snapshot on missing_ev_id
        db = SessionLocal()
        try:
            exp_row = db.get(OptimizationRecommendation, UUID(expired_id))
            assert exp_row is not None
            exp_row.generated_at = datetime.now(timezone.utc) - timedelta(days=20)
            exp_row.expires_at = datetime.now(timezone.utc) - timedelta(minutes=5)

            miss_row = db.get(OptimizationRecommendation, UUID(missing_ev_id))
            assert miss_row is not None
            miss_row.evidence_snapshot = {}
            db.commit()
        finally:
            db.close()

        # Member cannot simulate (403)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
                headers=member_hdr,
            ).status_code
            == 403
        )
        # Unauthenticated & Inactive cannot simulate or read execution (401)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
            ).status_code
            == 401
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
                headers=inactive_hdr,
            ).status_code
            == 401
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/execution",
            ).status_code
            == 401
        )
        # Cross-organization access rejected (403 / 404)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
                headers=org_b_hdr,
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/execution",
                headers=org_b_hdr,
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{org_b_rec['id']}/simulate",
                headers=owner_hdr,
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{org_b_rec['id']}/execution",
                headers=owner_hdr,
            ).status_code
            == 404
        )

        # GET /execution before simulation -> 404
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/recommendations/{pending_id}/execution",
                headers=owner_hdr,
            ).status_code
            == 404
        )

        # Pending, rejected, and expired approved recommendations cannot be simulated -> 409
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{pending_id}/simulate",
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rejected_id}/simulate",
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/simulate",
                headers=owner_hdr,
            ).status_code
            == 409
        )

        # Client cannot override approved action parameters -> 422
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
                json={"action_parameters": {"category": "idle_resource_shutdown"}},
                headers=owner_hdr,
            ).status_code
            == 422
        )

        # Missing required evidence fails cleanly (422) BEFORE creating execution or audit logs
        r_miss = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{missing_ev_id}/simulate",
            headers=owner_hdr,
        )
        assert r_miss.status_code == 422

        db = SessionLocal()
        try:
            assert (
                db.scalar(
                    select(func.count(OptimizationExecution.id)).where(
                        OptimizationExecution.organization_id == ws.org_a_id
                    )
                )
                == 0
            )
            exp_refreshed = db.get(OptimizationRecommendation, UUID(expired_id))
            assert exp_refreshed is not None and exp_refreshed.status == "expired"
        finally:
            db.close()


def test_failed_simulation_persists_history_and_blocks_retry(monkeypatch) -> None:
    """Verify SimulationExecutionError persists failed execution, sets rec='failed', logs audit, and blocks retry."""
    with isolated_sim_workspace() as ws:
        by_key, _ = _generate_recs(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        rec_id = by_key[("idle_resource_shutdown", "i-sim-idle-multi")]["id"]

        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 200
        )

        def _failing_sim(**kwargs):
            raise simulation_service.SimulationExecutionError(
                "Deterministic capacity projection invariant violated."
            )

        monkeypatch.setattr(
            simulation_service,
            "_execute_deterministic_simulation",
            _failing_sim,
        )

        r_fail = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/simulate",
            headers=owner_hdr,
        )
        assert r_fail.status_code == 200
        fail_body = r_fail.json()
        assert fail_body["status"] == "failed"
        assert (
            fail_body["failure_reason"]
            == "Simulation failed during deterministic evaluation."
        )
        assert fail_body["completed_at"] is not None

        # Failed execution is retrievable via GET /execution and cannot be retried (409)
        r_get = client.get(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/execution",
            headers=owner_hdr,
        )
        assert r_get.status_code == 200
        assert r_get.json()["status"] == "failed"

        r_retry = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/simulate",
            headers=owner_hdr,
        )
        assert r_retry.status_code == 409

        db = SessionLocal()
        try:
            row = db.get(OptimizationRecommendation, UUID(rec_id))
            assert row is not None and row.status == "failed"
            exec_cnt = db.scalar(
                select(func.count(OptimizationExecution.id)).where(
                    OptimizationExecution.recommendation_id == UUID(rec_id)
                )
            )
            assert exec_cnt == 1

            audits = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == UUID(rec_id))
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [(a.event_type, a.previous_status, a.new_status) for a in audits] == [
                ("generated", None, "pending"),
                ("approved", "pending", "approved"),
                ("simulation_started", "approved", "approved"),
                ("simulation_failed", "approved", "failed"),
            ]
        finally:
            db.close()


def test_database_outcome_failure_rolls_back_atomically_and_concurrent_simulate_allows_one(
    monkeypatch,
) -> None:
    """Verify DB rollback leaves no misleading simulated state, and concurrent /simulate allows strictly one execution."""
    with isolated_sim_workspace() as ws:
        by_key, _ = _generate_recs(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        rec_a_id = by_key[("idle_resource_shutdown", "i-sim-idle-multi")]["id"]
        rec_b_id = by_key[("idle_resource_shutdown", "i-sim-extra")]["id"]

        for rid in (rec_a_id, rec_b_id):
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{rid}/approve",
                    headers=owner_hdr,
                ).status_code
                == 200
            )

        # Case 1: DB failure when writing final simulation_completed audit event rolls back everything
        real_audit_builder = recommendation_service._build_decision_audit_log

        def _break_completion_audit(**kwargs):
            audit = real_audit_builder(**kwargs)
            if audit.event_type == "simulation_completed":
                audit.event_type = "invalid_event_forces_db_rollback"
            return audit

        monkeypatch.setattr(
            recommendation_service,
            "_build_decision_audit_log",
            _break_completion_audit,
        )

        r_err = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_a_id}/simulate",
            headers=owner_hdr,
        )
        assert r_err.status_code == 500
        monkeypatch.setattr(
            recommendation_service,
            "_build_decision_audit_log",
            real_audit_builder,
        )

        db = SessionLocal()
        try:
            row_a = db.get(OptimizationRecommendation, UUID(rec_a_id))
            assert row_a is not None and row_a.status == "approved"
            assert (
                db.scalar(
                    select(func.count(OptimizationExecution.id)).where(
                        OptimizationExecution.recommendation_id == UUID(rec_a_id)
                    )
                )
                == 0
            )
            audits_a = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == UUID(rec_a_id))
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [a.event_type for a in audits_a] == ["generated", "approved"]
        finally:
            db.close()

        # Case 2: Concurrent simulation requests on rec_b_id -> strictly 1 winner + 1 conflict
        barrier = threading.Barrier(2)

        def _worker(actor_id: UUID) -> str:
            w_db = SessionLocal()
            try:
                barrier.wait(timeout=10)
                simulation_service.simulate_recommendation(
                    w_db,
                    organization_id=ws.org_a_id,
                    recommendation_id=UUID(rec_b_id),
                    actor_user_id=actor_id,
                )
                return "completed"
            except recommendation_service.RecommendationConflictError:
                return "conflict"
            finally:
                w_db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(_worker, ws.owner_a_id)
            f2 = pool.submit(_worker, ws.admin_a_id)
            outcomes = sorted([f1.result(timeout=20), f2.result(timeout=20)])

        assert outcomes == ["completed", "conflict"]

        # Subsequent sequential retry also returns 409
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_b_id}/simulate",
                headers=owner_hdr,
            ).status_code
            == 409
        )

        db = SessionLocal()
        try:
            row_b = db.get(OptimizationRecommendation, UUID(rec_b_id))
            assert row_b is not None and row_b.status == "simulated"
            assert (
                db.scalar(
                    select(func.count(OptimizationExecution.id)).where(
                        OptimizationExecution.recommendation_id == UUID(rec_b_id)
                    )
                )
                == 1
            )
            audits_b = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == UUID(rec_b_id))
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [a.event_type for a in audits_b] == [
                "generated",
                "approved",
                "simulation_started",
                "simulation_completed",
            ]
        finally:
            db.close()


def test_unexpected_simulation_exception_persists_sanitized_failure_and_blocks_retry(
    monkeypatch,
) -> None:
    """Computation exceptions (SimulationExecutionError and unexpected) persist sanitized failures without leaking secrets."""
    with isolated_sim_workspace() as ws:
        by_key, _ = _generate_recs(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        rec_arith_id = by_key[("idle_resource_shutdown", "i-sim-idle-multi")]["id"]
        rec_sim_err_id = by_key[("idle_resource_shutdown", "i-sim-extra")]["id"]

        for rid in (rec_arith_id, rec_sim_err_id):
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{rid}/approve",
                    headers=owner_hdr,
                ).status_code
                == 200
            )

        sensitive_arith_msg = (
            "ZeroDivisionError in internal_calc: postgres://secret:pass@db:5432"
        )
        sensitive_sim_msg = (
            "postgresql+psycopg://admin:SuperSecretPass!123@prod-db.internal:5432/cloudcost_ai"
        )

        # 1. Unexpected ArithmeticError
        def _unexpected_arith_error(**kwargs):
            raise ArithmeticError(sensitive_arith_msg)

        monkeypatch.setattr(
            simulation_service,
            "_execute_deterministic_simulation",
            _unexpected_arith_error,
        )
        r_arith = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_arith_id}/simulate",
            headers=owner_hdr,
        )
        assert r_arith.status_code == 200

        # 2. Explicit SimulationExecutionError carrying sensitive DB credentials
        def _sensitive_sim_error(**kwargs):
            raise simulation_service.SimulationExecutionError(sensitive_sim_msg)

        monkeypatch.setattr(
            simulation_service,
            "_execute_deterministic_simulation",
            _sensitive_sim_error,
        )
        r_sim_err = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_sim_err_id}/simulate",
            headers=owner_hdr,
        )
        assert r_sim_err.status_code == 200

        expected_safe_msg = "Simulation failed during deterministic evaluation."
        sensitive_tokens = (
            "postgres://",
            "postgresql+psycopg://",
            "SuperSecretPass!123",
            "prod-db.internal",
            "secret",
            "internal_calc",
        )

        for rid, resp in ((rec_arith_id, r_arith), (rec_sim_err_id, r_sim_err)):
            body = resp.json()
            serialized_body = str(body)
            assert body["status"] == "failed"
            assert body["completed_at"] is not None
            assert body["failure_reason"] == expected_safe_msg
            assert body["execution_result"]["failure_reason"] == expected_safe_msg
            for tok in sensitive_tokens:
                assert tok not in serialized_body

            # Subsequent attempt must return 409 Conflict
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{rid}/simulate",
                    headers=owner_hdr,
                ).status_code
                == 409
            )

        db = SessionLocal()
        try:
            for rid in (rec_arith_id, rec_sim_err_id):
                rec = db.get(OptimizationRecommendation, UUID(rid))
                assert rec is not None and rec.status == "failed"

                executions = db.scalars(
                    select(OptimizationExecution).where(
                        OptimizationExecution.recommendation_id == UUID(rid)
                    )
                ).all()
                assert len(executions) == 1
                assert executions[0].status == "failed"
                assert executions[0].completed_at is not None
                assert executions[0].failure_reason == expected_safe_msg
                for tok in sensitive_tokens:
                    assert tok not in (executions[0].failure_reason or "")
                    assert tok not in str(executions[0].execution_result)

                audits = db.scalars(
                    select(OptimizationAuditLog)
                    .where(OptimizationAuditLog.recommendation_id == UUID(rid))
                    .order_by(OptimizationAuditLog.created_at.asc())
                ).all()
                assert [
                    (a.event_type, a.previous_status, a.new_status) for a in audits
                ] == [
                    ("generated", None, "pending"),
                    ("approved", "pending", "approved"),
                    ("simulation_started", "approved", "approved"),
                    ("simulation_failed", "approved", "failed"),
                ]
                assert audits[-1].reason == expected_safe_msg
                for tok in sensitive_tokens:
                    assert tok not in (audits[-1].reason or "")
        finally:
            db.close()
