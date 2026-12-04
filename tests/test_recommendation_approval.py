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
from sqlalchemy.exc import SQLAlchemyError

from app.core.security import create_access_token, hash_password
from app.db.session import SessionLocal
from app.main import app
from app.models import (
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
class ApprovalWorkspace:
    """Isolated PostgreSQL fixtures with Owner, Admin, Member, Inactive Owner, and Org B."""

    org_a_id: UUID
    org_b_id: UUID
    owner_a_id: UUID
    admin_a_id: UUID
    member_a_id: UUID
    inactive_owner_a_id: UUID
    owner_b_id: UUID
    aws_account_id: UUID
    org_b_account_id: UUID
    project_a_id: UUID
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
    seed = f"appm:{org_id}:{account_id}:{provider_resource_id}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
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


@contextmanager
def isolated_approval_workspace() -> Iterator[ApprovalWorkspace]:
    """Create isolated multi-role organizations with RESTRICT-safe teardown."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("AppPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Approve Org A {suffix}", slug=f"app-a-{suffix}")
    org_b = Organization(name=f"Approve Org B {suffix}", slug=f"app-b-{suffix}")
    owner_a = User(
        email=f"owner-a-{suffix}@example.com",
        full_name="Owner A",
        password_hash=pw_hash,
    )
    admin_a = User(
        email=f"admin-a-{suffix}@example.com",
        full_name="Admin A",
        password_hash=pw_hash,
    )
    member_a = User(
        email=f"member-a-{suffix}@example.com",
        full_name="Member A",
        password_hash=pw_hash,
    )
    inactive_owner_a = User(
        email=f"inactive-owner-{suffix}@example.com",
        full_name="Inactive Owner",
        password_hash=pw_hash,
        is_active=False,
    )
    owner_b = User(
        email=f"owner-b-{suffix}@example.com",
        full_name="Owner B",
        password_hash=pw_hash,
    )
    db.add_all([org_a, org_b, owner_a, admin_a, member_a, inactive_owner_a, owner_b])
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
                organization_id=org_a.id, user_id=inactive_owner_a.id, role="owner"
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
        name="AWS Org A",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="AWS Org B",
    )
    proj_a = BusinessProject(organization_id=org_a.id, name="Project A")
    proj_b = BusinessProject(organization_id=org_b.id, name="Project B")
    db.add_all([aws_acc, org_b_acc, proj_a, proj_b])
    db.flush()

    b_a = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        uploaded_by_user_id=owner_a.id,
        data_type="utilization",
        source_file_name="a.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    b_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=owner_b.id,
        data_type="utilization",
        source_file_name="b.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([b_a, b_b])
    db.flush()

    win_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
    win_start = win_end - timedelta(days=7)

    # Seed 4 idle resources in Org A and 1 in Org B so multiple independent pending recs exist.
    for idx in range(1, 5):
        res = CloudResource(
            organization_id=org_a.id,
            cloud_account_id=aws_acc.id,
            business_project_id=proj_a.id,
            provider_resource_id=f"i-app-idle-{idx}",
            resource_name=f"idle-node-{idx}",
            resource_type="compute_instance",
            region="us-east-1",
        )
        db.add(res)
        db.flush()
        for d in range(6):
            db.add(
                _metric(
                    org_id=org_a.id,
                    account_id=aws_acc.id,
                    batch_id=b_a.id,
                    row_num=idx * 10 + d,
                    provider_resource_id=res.provider_resource_id,
                    resource_id=res.id,
                    project_id=proj_a.id,
                    val=Decimal("0.50"),
                    measured_at=win_start + timedelta(days=d, hours=12),
                )
            )

    res_b = CloudResource(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        business_project_id=proj_b.id,
        provider_resource_id="i-org-b-idle",
        resource_name="org-b-node",
        resource_type="compute_instance",
        region="us-east-1",
    )
    db.add(res_b)
    db.flush()
    for d in range(6):
        db.add(
            _metric(
                org_id=org_b.id,
                account_id=org_b_acc.id,
                batch_id=b_b.id,
                row_num=d + 1,
                provider_resource_id="i-org-b-idle",
                resource_id=res_b.id,
                project_id=proj_b.id,
                val=Decimal("0.50"),
                measured_at=win_start + timedelta(days=d, hours=12),
            )
        )

    db.commit()

    owner_a_token, _ = create_access_token(owner_a.id)
    admin_a_token, _ = create_access_token(admin_a.id)
    member_a_token, _ = create_access_token(member_a.id)
    inactive_owner_token, _ = create_access_token(inactive_owner_a.id)
    owner_b_token, _ = create_access_token(owner_b.id)

    ws = ApprovalWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        owner_a_id=owner_a.id,
        admin_a_id=admin_a.id,
        member_a_id=member_a.id,
        inactive_owner_a_id=inactive_owner_a.id,
        owner_b_id=owner_b.id,
        aws_account_id=aws_acc.id,
        org_b_account_id=org_b_acc.id,
        project_a_id=proj_a.id,
        org_b_project_id=proj_b.id,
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
            inactive_owner_a.id,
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


def _generate_pending_ids(ws: ApprovalWorkspace) -> tuple[list[str], str]:
    gen_payload = {
        "start_date": "2026-11-13T00:00:00Z",
        "end_date": "2026-11-20T00:00:00Z",
    }
    ra = client.post(
        f"/organizations/{ws.org_a_id}/recommendations/generate",
        json=gen_payload,
        headers={"Authorization": f"Bearer {ws.owner_a_token}"},
    )
    rb = client.post(
        f"/organizations/{ws.org_b_id}/recommendations/generate",
        json=gen_payload,
        headers={"Authorization": f"Bearer {ws.owner_b_token}"},
    )
    assert ra.status_code == 200 and rb.status_code == 200
    a_ids = [item["id"] for item in ra.json()["items"]]
    b_id = rb.json()["items"][0]["id"]
    assert len(a_ids) == 4
    return a_ids, b_id


def test_owner_and_admin_approve_and_reject_with_audit_logs_and_no_execution() -> None:
    """Verify Owner/Admin can approve and reject, creating one audit event each and zero execution records."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        admin_hdr = {"Authorization": f"Bearer {ws.admin_a_token}"}

        # 1. Owner approves without body (optional reason)
        r_own_app = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_ids[0]}/approve",
            headers=owner_hdr,
        )
        assert r_own_app.status_code == 200
        b0 = r_own_app.json()
        assert b0["status"] == "approved"
        assert b0["decided_by_user_id"] == str(ws.owner_a_id)
        assert b0["decided_at"] is not None
        assert b0["decision_reason"] is None

        # 2. Admin approves with trimmed optional reason
        r_adm_app = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_ids[1]}/approve",
            json={"reason": "  Approved during maintenance window.  "},
            headers=admin_hdr,
        )
        assert r_adm_app.status_code == 200
        b1 = r_adm_app.json()
        assert b1["status"] == "approved"
        assert b1["decided_by_user_id"] == str(ws.admin_a_id)
        assert b1["decided_at"] is not None
        assert b1["decision_reason"] == "Approved during maintenance window."

        # 3. Owner rejects with trimmed reason
        r_own_rej = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_ids[2]}/reject",
            json={"reason": "  Warm standby required for DR failover.  "},
            headers=owner_hdr,
        )
        assert r_own_rej.status_code == 200
        b2 = r_own_rej.json()
        assert b2["status"] == "rejected"
        assert b2["decided_by_user_id"] == str(ws.owner_a_id)
        assert b2["decision_reason"] == "Warm standby required for DR failover."

        # 4. Admin rejects with reason
        r_adm_rej = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_ids[3]}/reject",
            json={"reason": "Scheduled batch workload starts next week."},
            headers=admin_hdr,
        )
        assert r_adm_rej.status_code == 200
        b3 = r_adm_rej.json()
        assert b3["status"] == "rejected"
        assert b3["decided_by_user_id"] == str(ws.admin_a_id)

        # Verify exactly one decision audit event per transition, immutable 'generated' logs, and 0 execution rows
        db = SessionLocal()
        try:
            exec_cnt = db.scalar(
                select(func.count(OptimizationExecution.id)).where(
                    OptimizationExecution.organization_id == ws.org_a_id
                )
            )
            assert exec_cnt == 0

            audits = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.organization_id == ws.org_a_id)
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            # 4 generated + 2 approved + 2 rejected = 8
            assert len(audits) == 8

            by_rec: dict[UUID, list[OptimizationAuditLog]] = {}
            for a in audits:
                by_rec.setdefault(a.recommendation_id, []).append(a)

            for idx, expected_evt, expected_actor in (
                (0, "approved", ws.owner_a_id),
                (1, "approved", ws.admin_a_id),
                (2, "rejected", ws.owner_a_id),
                (3, "rejected", ws.admin_a_id),
            ):
                rec_audits = by_rec[UUID(rec_ids[idx])]
                assert [a.event_type for a in rec_audits] == ["generated", expected_evt]
                decision_audit = rec_audits[1]
                assert decision_audit.previous_status == "pending"
                assert decision_audit.new_status == expected_evt
                assert decision_audit.actor_user_id == expected_actor
                assert decision_audit.execution_id is None
        finally:
            db.close()


def test_role_auth_cross_org_missing_and_validation_errors() -> None:
    """Verify Member 403, Auth 401, Inactive 401, Cross-Org 403/404, Missing 404, and Payload 422."""
    with isolated_approval_workspace() as ws:
        rec_ids, rec_b_id = _generate_pending_ids(ws)
        rec_id = rec_ids[0]
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        member_hdr = {"Authorization": f"Bearer {ws.member_a_token}"}
        inactive_hdr = {"Authorization": f"Bearer {ws.inactive_owner_token}"}
        org_b_hdr = {"Authorization": f"Bearer {ws.owner_b_token}"}

        # Member rejected (403)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
                headers=member_hdr,
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "Member attempt"},
                headers=member_hdr,
            ).status_code
            == 403
        )

        # Unauthenticated (401)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
            ).status_code
            == 401
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "Anon attempt"},
            ).status_code
            == 401
        )

        # Inactive user even with owner role (401)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
                headers=inactive_hdr,
            ).status_code
            == 401
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "Inactive attempt"},
                headers=inactive_hdr,
            ).status_code
            == 401
        )

        # Cross-organization user rejected (403)
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
                headers=org_b_hdr,
            ).status_code
            == 403
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "Cross org"},
                headers=org_b_hdr,
            ).status_code
            == 403
        )

        # Cross-organization recommendation ID or unknown UUID -> 404
        for bad_id in (rec_b_id, str(uuid4())):
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{bad_id}/approve",
                    headers=owner_hdr,
                ).status_code
                == 404
            )
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{bad_id}/reject",
                    json={"reason": "Missing check"},
                    headers=owner_hdr,
                ).status_code
                == 404
            )

        # Invalid rejection/approval payloads -> 422
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                headers=owner_hdr,
            ).status_code
            == 422
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": ""},
                headers=owner_hdr,
            ).status_code
            == 422
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "   \t\n  "},
                headers=owner_hdr,
            ).status_code
            == 422
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "x" * 1001},
                headers=owner_hdr,
            ).status_code
            == 422
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/reject",
                json={"reason": "Valid reason", "unexpected_field": True},
                headers=owner_hdr,
            ).status_code
            == 422
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
                json={"reason": "Valid", "organization_id": str(ws.org_b_id)},
                headers=owner_hdr,
            ).status_code
            == 422
        )

        # Confirm recommendation is still pending and only the original 'generated' audit log exists
        db = SessionLocal()
        try:
            row = db.get(OptimizationRecommendation, UUID(rec_id))
            assert row is not None
            assert row.status == "pending"
            audits = db.scalars(
                select(OptimizationAuditLog).where(
                    OptimizationAuditLog.recommendation_id == UUID(rec_id)
                )
            ).all()
            assert [a.event_type for a in audits] == ["generated"]
        finally:
            db.close()


def test_expired_and_already_decided_transitions_return_409() -> None:
    """Verify expired recommendations transition to expired on approve and decided/non-pending return 409."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}

        # 1. Expired recommendation cannot be approved -> transitions to expired + records 'expired' audit
        expired_id = UUID(rec_ids[0])
        db = SessionLocal()
        try:
            row = db.get(OptimizationRecommendation, expired_id)
            assert row is not None
            row.generated_at = datetime.now(timezone.utc) - timedelta(days=20)
            row.expires_at = datetime.now(timezone.utc) - timedelta(minutes=5)
            db.commit()
        finally:
            db.close()

        r_exp = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/approve",
            headers=owner_hdr,
        )
        assert r_exp.status_code == 409

        # Second attempt on now-expired row still returns 409 and creates NO duplicate expired audit log
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/reject",
                json={"reason": "Late rejection"},
                headers=owner_hdr,
            ).status_code
            == 409
        )

        db = SessionLocal()
        try:
            refreshed = db.get(OptimizationRecommendation, expired_id)
            assert refreshed is not None
            assert refreshed.status == "expired"
            assert refreshed.decided_at is None
            audits = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == expired_id)
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [(a.event_type, a.previous_status, a.new_status) for a in audits] == [
                ("generated", None, "pending"),
                ("expired", "pending", "expired"),
            ]
        finally:
            db.close()

        # 2. Already approved or rejected -> 409 on both approve and reject
        approved_id = rec_ids[1]
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{approved_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 200
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{approved_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{approved_id}/reject",
                json={"reason": "Too late"},
                headers=owner_hdr,
            ).status_code
            == 409
        )

        rejected_id = rec_ids[2]
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rejected_id}/reject",
                json={"reason": "Keep running"},
                headers=owner_hdr,
            ).status_code
            == 200
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rejected_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rejected_id}/reject",
                json={"reason": "Duplicate reject"},
                headers=owner_hdr,
            ).status_code
            == 409
        )

        # 3. Non-pending statuses ('simulated', 'failed', 'stale') -> 409 on approve and reject
        non_pending_id = UUID(rec_ids[3])
        for blocked_status in ("simulated", "failed", "stale"):
            db = SessionLocal()
            try:
                rec_row = db.get(OptimizationRecommendation, non_pending_id)
                assert rec_row is not None
                rec_row.status = blocked_status
                db.commit()
            finally:
                db.close()

            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{non_pending_id}/approve",
                    headers=owner_hdr,
                ).status_code
                == 409
            )
            assert (
                client.post(
                    f"/organizations/{ws.org_a_id}/recommendations/{non_pending_id}/reject",
                    json={"reason": "Should fail"},
                    headers=owner_hdr,
                ).status_code
                == 409
            )


def test_atomic_rollback_when_audit_persistence_fails(monkeypatch) -> None:
    """Verify status change and audit insert roll back together if DB commit/flush fails."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        rec_id = UUID(rec_ids[0])
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}

        original_build = recommendation_service._build_decision_audit_log

        def _broken_audit_log(**kwargs):
            # Trigger check constraint failure on OptimizationAuditLog insert after status mutation.
            audit = original_build(**kwargs)
            audit.event_type = "invalid_event_type_to_force_rollback"
            return audit

        monkeypatch.setattr(
            recommendation_service,
            "_build_decision_audit_log",
            _broken_audit_log,
        )

        # Avoid FastAPI TestClient re-raising unhandled exception; service catches SQLAlchemyError -> 500
        r_fail = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_id}/approve",
            json={"reason": "Should roll back atomically"},
            headers=owner_hdr,
        )
        assert r_fail.status_code == 500

        db = SessionLocal()
        try:
            row = db.get(OptimizationRecommendation, rec_id)
            assert row is not None
            assert row.status == "pending"
            assert row.decided_by_user_id is None
            assert row.decided_at is None
            assert row.decision_reason is None
            audits = db.scalars(
                select(OptimizationAuditLog).where(
                    OptimizationAuditLog.recommendation_id == rec_id
                )
            ).all()
            assert [a.event_type for a in audits] == ["generated"]
        finally:
            db.close()


def test_concurrent_approve_and_reject_cannot_both_succeed() -> None:
    """Simultaneous approve and reject (and dual approve) under FOR UPDATE allow strictly one winner."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        rec_compete_id = UUID(rec_ids[0])
        rec_dual_approve_id = UUID(rec_ids[1])

        # Case 1: Concurrent approve vs reject on the same pending recommendation
        barrier_1 = threading.Barrier(2)

        def _do_approve(target_id: UUID, actor_id: UUID) -> str:
            db = SessionLocal()
            try:
                barrier_1.wait(timeout=10)
                recommendation_service.approve_recommendation(
                    db,
                    organization_id=ws.org_a_id,
                    recommendation_id=target_id,
                    actor_user_id=actor_id,
                    reason="Concurrent approval",
                )
                return "approved"
            except recommendation_service.RecommendationConflictError:
                return "conflict"
            finally:
                db.close()

        def _do_reject(target_id: UUID, actor_id: UUID) -> str:
            db = SessionLocal()
            try:
                barrier_1.wait(timeout=10)
                recommendation_service.reject_recommendation(
                    db,
                    organization_id=ws.org_a_id,
                    recommendation_id=target_id,
                    actor_user_id=actor_id,
                    reason="Concurrent rejection",
                )
                return "rejected"
            except recommendation_service.RecommendationConflictError:
                return "conflict"
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f_app = pool.submit(_do_approve, rec_compete_id, ws.owner_a_id)
            f_rej = pool.submit(_do_reject, rec_compete_id, ws.admin_a_id)
            outcomes = {f_app.result(timeout=20), f_rej.result(timeout=20)}

        assert len(outcomes) == 2
        assert "conflict" in outcomes
        winner_status = (outcomes - {"conflict"}).pop()
        assert winner_status in {"approved", "rejected"}

        # Case 2: Concurrent dual approve on another pending recommendation
        barrier_2 = threading.Barrier(2)

        def _dual_approve(actor_id: UUID) -> str:
            db = SessionLocal()
            try:
                barrier_2.wait(timeout=10)
                recommendation_service.approve_recommendation(
                    db,
                    organization_id=ws.org_a_id,
                    recommendation_id=rec_dual_approve_id,
                    actor_user_id=actor_id,
                    reason="Dual approve race",
                )
                return "approved"
            except recommendation_service.RecommendationConflictError:
                return "conflict"
            finally:
                db.close()

        with ThreadPoolExecutor(max_workers=2) as pool:
            fa1 = pool.submit(_dual_approve, ws.owner_a_id)
            fa2 = pool.submit(_dual_approve, ws.admin_a_id)
            dual_outcomes = sorted([fa1.result(timeout=20), fa2.result(timeout=20)])

        assert dual_outcomes == ["approved", "conflict"]

        db = SessionLocal()
        try:
            r1 = db.get(OptimizationRecommendation, rec_compete_id)
            assert r1 is not None and r1.status == winner_status
            a1 = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == rec_compete_id)
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [a.event_type for a in a1] == ["generated", winner_status]

            r2 = db.get(OptimizationRecommendation, rec_dual_approve_id)
            assert r2 is not None and r2.status == "approved"
            a2 = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == rec_dual_approve_id)
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [a.event_type for a in a2] == ["generated", "approved"]
        finally:
            db.close()


def test_expired_pending_recommendation_cannot_be_rejected_and_records_expiry_audit() -> None:
    """Expired pending recommendation transitions to expired on reject with single audit log and 409."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        expired_id = UUID(rec_ids[0])
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}

        db = SessionLocal()
        try:
            row = db.get(OptimizationRecommendation, expired_id)
            assert row is not None
            row.generated_at = datetime.now(timezone.utc) - timedelta(days=20)
            row.expires_at = datetime.now(timezone.utc) - timedelta(minutes=5)
            db.commit()
        finally:
            db.close()

        # First reject on expired pending -> HTTP 409 and transitions to expired
        r_rej = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/reject",
            json={"reason": "Attempted rejection after expiration"},
            headers=owner_hdr,
        )
        assert r_rej.status_code == 409

        db = SessionLocal()
        try:
            refreshed = db.get(OptimizationRecommendation, expired_id)
            assert refreshed is not None
            assert refreshed.status == "expired"
            assert refreshed.decided_at is None
            assert refreshed.decided_by_user_id is None
            assert refreshed.decision_reason is None

            audits = db.scalars(
                select(OptimizationAuditLog)
                .where(OptimizationAuditLog.recommendation_id == expired_id)
                .order_by(OptimizationAuditLog.created_at.asc())
            ).all()
            assert [(a.event_type, a.previous_status, a.new_status) for a in audits] == [
                ("generated", None, "pending"),
                ("expired", "pending", "expired"),
            ]
            exp_audit = audits[1]
            assert exp_audit.actor_user_id == ws.owner_a_id
            assert exp_audit.details["triggered_by_action"] == "reject"
            assert "expires_at" in exp_audit.details
            assert "checked_at" in exp_audit.details
        finally:
            db.close()

        # Repeated reject and approve return 409 and create zero duplicate audit logs
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/reject",
                json={"reason": "Repeated rejection attempt"},
                headers=owner_hdr,
            ).status_code
            == 409
        )
        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{expired_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 409
        )

        db = SessionLocal()
        try:
            audit_count = db.scalar(
                select(func.count(OptimizationAuditLog.id)).where(
                    OptimizationAuditLog.recommendation_id == expired_id
                )
            )
            assert audit_count == 2
        finally:
            db.close()


def test_expiration_timestamp_is_evaluated_after_row_lock_acquisition(monkeypatch) -> None:
    """A request waiting on FOR UPDATE while the recommendation expires must transition it to expired."""
    with isolated_approval_workspace() as ws:
        rec_ids, _ = _generate_pending_ids(ws)
        approve_rec_id = UUID(rec_ids[0])
        reject_rec_id = UUID(rec_ids[1])
        expiry_at = datetime(2026, 11, 25, 12, 0, 0, tzinfo=timezone.utc)

        db = SessionLocal()
        try:
            for rid in (approve_rec_id, reject_rec_id):
                row = db.get(OptimizationRecommendation, rid)
                assert row is not None
                row.generated_at = expiry_at - timedelta(days=7)
                row.expires_at = expiry_at
            db.commit()
        finally:
            db.close()

        class _ControlledDateTime:
            def __init__(self, initial: datetime) -> None:
                self.current = initial

            def now(self, tz: timezone | None = None) -> datetime:
                if tz is not None:
                    return self.current.astimezone(tz)
                return self.current

        clock = _ControlledDateTime(expiry_at - timedelta(minutes=5))
        monkeypatch.setattr(recommendation_service, "datetime", clock)

        real_lock_fn = recommendation_service._lock_org_recommendation

        def _run_waiting_decision_across_lock_expiry(
            target_id: UUID,
            action: str,
        ) -> None:
            # Start pre-expiry before any request enters the decision function
            clock.current = expiry_at - timedelta(minutes=5)
            holder_locked = threading.Event()
            waiter_entering_lock = threading.Event()

            def _wrapped_lock(
                session,
                *,
                organization_id: UUID,
                recommendation_id: UUID,
            ):
                waiter_entering_lock.set()
                return real_lock_fn(
                    session,
                    organization_id=organization_id,
                    recommendation_id=recommendation_id,
                )

            def _hold_lock_until_expired() -> None:
                holder_db = SessionLocal()
                try:
                    real_lock_fn(
                        holder_db,
                        organization_id=ws.org_a_id,
                        recommendation_id=target_id,
                    )
                    holder_locked.set()
                    # Wait until the worker has entered the service and is about to wait on FOR UPDATE
                    assert waiter_entering_lock.wait(timeout=10)
                    # Advance wall-clock past expiry BEFORE releasing the PostgreSQL lock
                    clock.current = expiry_at + timedelta(minutes=5)
                    holder_db.rollback()
                finally:
                    holder_db.close()

            def _waiter_decision() -> str:
                assert holder_locked.wait(timeout=10)
                waiter_db = SessionLocal()
                try:
                    monkeypatch.setattr(
                        recommendation_service,
                        "_lock_org_recommendation",
                        _wrapped_lock,
                    )
                    if action == "approve":
                        recommendation_service.approve_recommendation(
                            waiter_db,
                            organization_id=ws.org_a_id,
                            recommendation_id=target_id,
                            actor_user_id=ws.owner_a_id,
                            reason="Should expire after lock wait",
                        )
                    else:
                        recommendation_service.reject_recommendation(
                            waiter_db,
                            organization_id=ws.org_a_id,
                            recommendation_id=target_id,
                            actor_user_id=ws.admin_a_id,
                            reason="Should expire after lock wait",
                        )
                    return "unexpected_success"
                except recommendation_service.RecommendationConflictError:
                    return "conflict"
                finally:
                    monkeypatch.setattr(
                        recommendation_service,
                        "_lock_org_recommendation",
                        real_lock_fn,
                    )
                    waiter_db.close()

            with ThreadPoolExecutor(max_workers=2) as pool:
                f_holder = pool.submit(_hold_lock_until_expired)
                f_waiter = pool.submit(_waiter_decision)
                f_holder.result(timeout=15)
                assert f_waiter.result(timeout=15) == "conflict"

        _run_waiting_decision_across_lock_expiry(approve_rec_id, "approve")
        _run_waiting_decision_across_lock_expiry(reject_rec_id, "reject")

        db = SessionLocal()
        try:
            for rid, expected_action in (
                (approve_rec_id, "approve"),
                (reject_rec_id, "reject"),
            ):
                rec = db.get(OptimizationRecommendation, rid)
                assert rec is not None
                assert rec.status == "expired"
                assert rec.decided_at is None
                assert rec.decided_by_user_id is None
                assert rec.decision_reason is None

                audits = db.scalars(
                    select(OptimizationAuditLog)
                    .where(OptimizationAuditLog.recommendation_id == rid)
                    .order_by(OptimizationAuditLog.created_at.asc())
                ).all()
                assert [(a.event_type, a.previous_status, a.new_status) for a in audits] == [
                    ("generated", None, "pending"),
                    ("expired", "pending", "expired"),
                ]
                assert audits[1].details["triggered_by_action"] == expected_action
                assert audits[1].details["checked_at"] == (
                    expiry_at + timedelta(minutes=5)
                ).isoformat()
        finally:
            db.close()
