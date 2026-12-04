from __future__ import annotations

import hashlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from sqlalchemy import delete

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

client = TestClient(app)


@dataclass
class AuditWorkspace:
    """Isolated multi-tenant PostgreSQL fixtures for audit-history API tests."""

    org_a_id: UUID
    org_b_id: UUID
    org_empty_id: UUID
    owner_a_id: UUID
    admin_a_id: UUID
    member_a_id: UUID
    owner_b_id: UUID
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
    measured_at: datetime,
) -> ResourceUtilizationMetric:
    seed = f"audm:{org_id}:{account_id}:{provider_resource_id}:{measured_at.isoformat()}:{row_num}:{uuid4()}"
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
        metric_value=Decimal("0.50"),
        unit="percent",
        measured_at=measured_at,
        aggregation_type="average",
        idempotency_key=hashlib.sha256(seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def isolated_audit_workspace() -> Iterator[AuditWorkspace]:
    """Create isolated Org A (Owner/Admin/Member/Inactive), Org B, and empty Org."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("AuditPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Audit Org A {suffix}", slug=f"aud-a-{suffix}")
    org_b = Organization(name=f"Audit Org B {suffix}", slug=f"aud-b-{suffix}")
    org_empty = Organization(name=f"Audit Org Empty {suffix}", slug=f"aud-e-{suffix}")
    owner_a = User(
        email=f"aud-owner-a-{suffix}@example.com",
        full_name="Owner A",
        password_hash=pw_hash,
    )
    admin_a = User(
        email=f"aud-admin-a-{suffix}@example.com",
        full_name="Admin A",
        password_hash=pw_hash,
    )
    member_a = User(
        email=f"aud-member-a-{suffix}@example.com",
        full_name="Member A",
        password_hash=pw_hash,
    )
    inactive_owner = User(
        email=f"aud-inactive-{suffix}@example.com",
        full_name="Inactive Owner",
        password_hash=pw_hash,
        is_active=False,
    )
    owner_b = User(
        email=f"aud-owner-b-{suffix}@example.com",
        full_name="Owner B",
        password_hash=pw_hash,
    )
    db.add_all(
        [org_a, org_b, org_empty, owner_a, admin_a, member_a, inactive_owner, owner_b]
    )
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
            OrganizationMembership(
                organization_id=org_empty.id, user_id=owner_a.id, role="owner"
            ),
        ]
    )

    acc_a = CloudAccount(
        organization_id=org_a.id,
        provider="aws",
        provider_account_id=f"aws-a-{suffix}",
        name="AWS Audit A",
    )
    acc_b = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="AWS Audit B",
    )
    proj_a = BusinessProject(organization_id=org_a.id, name="Audit Proj A")
    proj_b = BusinessProject(organization_id=org_b.id, name="Audit Proj B")
    db.add_all([acc_a, acc_b, proj_a, proj_b])
    db.flush()

    batch_a = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=acc_a.id,
        uploaded_by_user_id=owner_a.id,
        data_type="utilization",
        source_file_name="aud-a.csv",
        file_sha256="a" * 64,
        file_size_bytes=100,
        status="completed",
    )
    batch_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=acc_b.id,
        uploaded_by_user_id=owner_b.id,
        data_type="utilization",
        source_file_name="aud-b.csv",
        file_sha256="b" * 64,
        file_size_bytes=100,
        status="completed",
    )
    db.add_all([batch_a, batch_b])
    db.flush()

    win_end = datetime(2026, 11, 20, 0, 0, tzinfo=timezone.utc)
    win_start = win_end - timedelta(days=7)

    for idx in (1, 2):
        res = CloudResource(
            organization_id=org_a.id,
            cloud_account_id=acc_a.id,
            business_project_id=proj_a.id,
            provider_resource_id=f"i-aud-a-{idx}",
            resource_name=f"aud-node-a-{idx}",
            resource_type="compute_instance",
            region="us-east-1",
        )
        db.add(res)
        db.flush()
        for d in range(6):
            db.add(
                _metric(
                    org_id=org_a.id,
                    account_id=acc_a.id,
                    batch_id=batch_a.id,
                    row_num=idx * 10 + d,
                    provider_resource_id=res.provider_resource_id,
                    resource_id=res.id,
                    project_id=proj_a.id,
                    measured_at=win_start + timedelta(days=d, hours=12),
                )
            )

    res_b = CloudResource(
        organization_id=org_b.id,
        cloud_account_id=acc_b.id,
        business_project_id=proj_b.id,
        provider_resource_id="i-aud-b-1",
        resource_name="aud-node-b-1",
        resource_type="compute_instance",
        region="us-east-1",
    )
    db.add(res_b)
    db.flush()
    for d in range(6):
        db.add(
            _metric(
                org_id=org_b.id,
                account_id=acc_b.id,
                batch_id=batch_b.id,
                row_num=d + 1,
                provider_resource_id=res_b.provider_resource_id,
                resource_id=res_b.id,
                project_id=proj_b.id,
                measured_at=win_start + timedelta(days=d, hours=12),
            )
        )

    db.commit()

    owner_a_token, _ = create_access_token(owner_a.id)
    admin_a_token, _ = create_access_token(admin_a.id)
    member_a_token, _ = create_access_token(member_a.id)
    inactive_owner_token, _ = create_access_token(inactive_owner.id)
    owner_b_token, _ = create_access_token(owner_b.id)

    ws = AuditWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        org_empty_id=org_empty.id,
        owner_a_id=owner_a.id,
        admin_a_id=admin_a.id,
        member_a_id=member_a.id,
        owner_b_id=owner_b.id,
        owner_a_token=owner_a_token,
        admin_a_token=admin_a_token,
        member_a_token=member_a_token,
        inactive_owner_token=inactive_owner_token,
        owner_b_token=owner_b_token,
        cleanup_orgs=[org_a.id, org_b.id, org_empty.id],
        cleanup_users=[owner_a.id, admin_a.id, member_a.id, inactive_owner.id, owner_b.id],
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


def test_audit_logs_roles_auth_cross_org_isolation_and_empty_results() -> None:
    """Verify Owner/Admin/Member read access, 401/403 security, read-only methods, empty org, and zero cross-org leakage."""
    with isolated_audit_workspace() as ws:
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        admin_hdr = {"Authorization": f"Bearer {ws.admin_a_token}"}
        member_hdr = {"Authorization": f"Bearer {ws.member_a_token}"}
        inactive_hdr = {"Authorization": f"Bearer {ws.inactive_owner_token}"}
        org_b_hdr = {"Authorization": f"Bearer {ws.owner_b_token}"}

        gen_payload = {
            "start_date": "2026-11-13T00:00:00Z",
            "end_date": "2026-11-20T00:00:00Z",
        }
        ra = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json=gen_payload,
            headers=owner_hdr,
        )
        rb = client.post(
            f"/organizations/{ws.org_b_id}/recommendations/generate",
            json=gen_payload,
            headers=org_b_hdr,
        )
        assert ra.status_code == 200 and rb.status_code == 200
        rec_a1_id = ra.json()["items"][0]["id"]
        rec_b_id = rb.json()["items"][0]["id"]

        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec_a1_id}/approve",
                headers=admin_hdr,
            ).status_code
            == 200
        )
        r_sim = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec_a1_id}/simulate",
            headers=owner_hdr,
        )
        assert r_sim.status_code == 200
        exec_a1_id = r_sim.json()["id"]

        # Approve + simulate Org B recommendation too (must never appear in Org A queries)
        assert (
            client.post(
                f"/organizations/{ws.org_b_id}/recommendations/{rec_b_id}/approve",
                headers=org_b_hdr,
            ).status_code
            == 200
        )
        rb_sim = client.post(
            f"/organizations/{ws.org_b_id}/recommendations/{rec_b_id}/simulate",
            headers=org_b_hdr,
        )
        assert rb_sim.status_code == 200
        exec_b_id = rb_sim.json()["id"]

        # 1. Owner, Admin, and Member can all read Org A's audit logs
        for hdr in (owner_hdr, admin_hdr, member_hdr):
            resp = client.get(
                f"/organizations/{ws.org_a_id}/audit-logs",
                headers=hdr,
            )
            assert resp.status_code == 200
            body = resp.json()
            assert body["total_count"] == 5  # 2 generated + 1 approved + 2 sim events
            assert body["page"] == 1
            assert body["page_size"] == 20
            assert body["total_pages"] == 1
            assert len(body["items"]) == 5
            assert all(item["organization_id"] == str(ws.org_a_id) for item in body["items"])
            # Ensure no Org B records or sensitive fields appear
            assert all(item["recommendation_id"] != rec_b_id for item in body["items"])

        # 2. Unauthenticated & Inactive user -> 401
        assert (
            client.get(f"/organizations/{ws.org_a_id}/audit-logs").status_code == 401
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs",
                headers=inactive_hdr,
            ).status_code
            == 401
        )

        # 3. Cross-organization access rejected -> 403
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs",
                headers=org_b_hdr,
            ).status_code
            == 403
        )

        # 4. Org A filtering by Org B recommendation_id or execution_id -> empty, never leaks Org B
        cross_rec = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?recommendation_id={rec_b_id}",
            headers=member_hdr,
        )
        assert cross_rec.status_code == 200
        assert cross_rec.json() == {
            "items": [],
            "total_count": 0,
            "page": 1,
            "page_size": 20,
            "total_pages": 0,
        }

        cross_exec = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?execution_id={exec_b_id}",
            headers=member_hdr,
        )
        assert cross_exec.status_code == 200
        assert cross_exec.json()["total_count"] == 0
        assert cross_exec.json()["items"] == []

        # 5. Empty organization returns valid empty paginated response
        empty_resp = client.get(
            f"/organizations/{ws.org_empty_id}/audit-logs",
            headers=owner_hdr,
        )
        assert empty_resp.status_code == 200
        assert empty_resp.json() == {
            "items": [],
            "total_count": 0,
            "page": 1,
            "page_size": 20,
            "total_pages": 0,
        }

        # 6. Write HTTP methods are disallowed (endpoint strictly read-only)
        for method in (client.post, client.put, client.patch, client.delete):
            assert (
                method(
                    f"/organizations/{ws.org_a_id}/audit-logs",
                    headers=owner_hdr,
                ).status_code
                == 405
            )
        # Confirm exec_a1_id exists when filtered on Org A
        exec_hit = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?execution_id={exec_a1_id}",
            headers=member_hdr,
        )
        assert exec_hit.status_code == 200
        assert exec_hit.json()["total_count"] == 2


def test_audit_logs_pagination_deterministic_ordering_filters_and_date_validation() -> None:
    """Verify deterministic created_at DESC / id ASC ordering, pagination, all filters, and date validation."""
    with isolated_audit_workspace() as ws:
        owner_hdr = {"Authorization": f"Bearer {ws.owner_a_token}"}
        member_hdr = {"Authorization": f"Bearer {ws.member_a_token}"}

        ra = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/generate",
            json={
                "start_date": "2026-11-13T00:00:00Z",
                "end_date": "2026-11-20T00:00:00Z",
            },
            headers=owner_hdr,
        )
        assert ra.status_code == 200
        rec1_id = ra.json()["items"][0]["id"]
        rec2_id = ra.json()["items"][1]["id"]

        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec1_id}/approve",
                headers=owner_hdr,
            ).status_code
            == 200
        )
        r_sim = client.post(
            f"/organizations/{ws.org_a_id}/recommendations/{rec1_id}/simulate",
            headers=owner_hdr,
        )
        assert r_sim.status_code == 200
        exec1_id = r_sim.json()["id"]

        assert (
            client.post(
                f"/organizations/{ws.org_a_id}/recommendations/{rec2_id}/reject",
                json={"reason": "Keep node active"},
                headers=owner_hdr,
            ).status_code
            == 200
        )

        # Assign explicit deterministic timestamps (including a tie on two records)
        t1 = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 12, 2, 10, 0, 0, tzinfo=timezone.utc)
        t3 = datetime(2026, 12, 3, 10, 0, 0, tzinfo=timezone.utc)

        db = SessionLocal()
        try:
            rows = (
                db.query(OptimizationAuditLog)
                .filter(OptimizationAuditLog.organization_id == ws.org_a_id)
                .order_by(OptimizationAuditLog.id.asc())
                .all()
            )
            # 6 total logs: generated(r1), generated(r2), approved(r1), sim_started(r1), sim_completed(r1), rejected(r2)
            assert len(rows) == 6
            # Set timestamps cleanly to exercise newest-first + tie-breaker ordering
            rows[0].created_at = t1
            rows[1].created_at = t1  # tie at t1 -> id ASC!
            rows[2].created_at = t2
            rows[3].created_at = t2  # tie at t2 -> id ASC!
            rows[4].created_at = t3
            rows[5].created_at = t3 + timedelta(hours=1)
            db.commit()

            expected_order = [
                str(r.id)
                for r in sorted(rows, key=lambda r: (-r.created_at.timestamp(), str(r.id)))
            ]
        finally:
            db.close()

        # 1. Pagination across 3 pages of size 2
        collected_ids: list[str] = []
        for page_num in (1, 2, 3):
            p = client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?page={page_num}&page_size=2",
                headers=member_hdr,
            )
            assert p.status_code == 200
            pb = p.json()
            assert pb["total_count"] == 6
            assert pb["page"] == page_num
            assert pb["page_size"] == 2
            assert pb["total_pages"] == 3
            assert len(pb["items"]) == 2
            collected_ids.extend(item["id"] for item in pb["items"])

        assert collected_ids == expected_order

        # Page beyond total_pages returns empty items with accurate metadata
        beyond = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?page=4&page_size=2",
            headers=member_hdr,
        )
        assert beyond.status_code == 200
        assert beyond.json()["items"] == []
        assert beyond.json()["total_count"] == 6
        assert beyond.json()["total_pages"] == 3

        # 2. Optional filters: event_type, recommendation_id, execution_id
        by_evt = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?event_type=rejected",
            headers=member_hdr,
        )
        assert by_evt.status_code == 200
        assert by_evt.json()["total_count"] == 1
        assert by_evt.json()["items"][0]["recommendation_id"] == rec2_id
        assert by_evt.json()["items"][0]["reason"] == "Keep node active"

        by_rec = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?recommendation_id={rec1_id}",
            headers=member_hdr,
        )
        assert by_rec.status_code == 200
        assert by_rec.json()["total_count"] == 4

        by_exec = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?execution_id={exec1_id}&event_type=simulation_completed",
            headers=member_hdr,
        )
        assert by_exec.status_code == 200
        assert by_exec.json()["total_count"] == 1
        assert by_exec.json()["items"][0]["new_status"] == "simulated"

        # 3. Date filtering (exact UTC window and date-only inclusive same-day window)
        exact_win = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs"
            f"?start_date=2026-12-02T00:00:00Z&end_date=2026-12-02T23:59:59Z",
            headers=member_hdr,
        )
        assert exact_win.status_code == 200
        assert exact_win.json()["total_count"] == 2

        same_day = client.get(
            f"/organizations/{ws.org_a_id}/audit-logs?start_date=2026-12-03&end_date=2026-12-03",
            headers=member_hdr,
        )
        assert same_day.status_code == 200
        assert same_day.json()["total_count"] == 2

        # 4. Invalid filters & invalid date ranges -> 422
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?start_date=2026-12-05T00:00:00Z&end_date=2026-12-01T00:00:00Z",
                headers=member_hdr,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?start_date=not-a-date",
                headers=member_hdr,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?event_type=unknown_event",
                headers=member_hdr,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?page=0",
                headers=member_hdr,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/audit-logs?page_size=101",
                headers=member_hdr,
            ).status_code
            == 422
        )
