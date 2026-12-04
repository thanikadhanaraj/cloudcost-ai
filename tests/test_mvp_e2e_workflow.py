from __future__ import annotations

from pathlib import Path
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from sqlalchemy import delete

from app.db.session import SessionLocal
from app.main import app
from app.models import (
    OptimizationAuditLog,
    OptimizationExecution,
    OptimizationRecommendation,
    Organization,
    User,
)

client = TestClient(app)

_SAMPLES_DIR = Path(__file__).resolve().parent.parent / "docs" / "samples"
_BILLING_CSV = _SAMPLES_DIR / "demo_aws_billing.csv"
_UTILIZATION_CSV = _SAMPLES_DIR / "demo_aws_utilization.csv"


def test_complete_mvp_api_journey_from_registration_to_audit_logs() -> None:
    """Verify the full MVP demo workflow end-to-end using the sample CSV files."""
    suffix = uuid4().hex[:10]
    email = f"demo-owner-{suffix}@acme-cloud.io"
    password = "DemoPassword!2026"
    created_org_id: UUID | None = None
    created_user_id: UUID | None = None

    try:
        # 1. Register user & login
        reg_resp = client.post(
            "/auth/register",
            json={
                "email": email,
                "full_name": "Demo Cloud Owner",
                "password": password,
            },
        )
        assert reg_resp.status_code == 201
        created_user_id = UUID(reg_resp.json()["id"])

        login_resp = client.post(
            "/auth/login",
            json={"email": email, "password": password},
        )
        assert login_resp.status_code == 200
        token = login_resp.json()["access_token"]
        headers = {"Authorization": f"Bearer {token}"}

        # 2. Create organization, cloud account, and business project
        org_resp = client.post(
            "/organizations",
            json={"name": f"Acme Demo Org {suffix}", "slug": f"acme-demo-{suffix}"},
            headers=headers,
        )
        assert org_resp.status_code == 201
        org_id = org_resp.json()["id"]
        created_org_id = UUID(org_id)

        acc_resp = client.post(
            f"/organizations/{org_id}/cloud-accounts",
            json={
                "provider": "aws",
                "provider_account_id": f"123456{suffix[:6]}",
                "name": "AWS Production Demo",
                "environment": "production",
            },
            headers=headers,
        )
        assert acc_resp.status_code == 201
        account_id = acc_resp.json()["id"]

        proj_resp = client.post(
            f"/organizations/{org_id}/projects",
            json={
                "name": "Checkout Platform",
                "code": f"CHK-{suffix[:4]}",
                "monthly_budget_amount": "500.00",
                "budget_currency": "USD",
            },
            headers=headers,
        )
        assert proj_resp.status_code == 201

        # 3. Upload sample billing and utilization CSVs
        with _BILLING_CSV.open("rb") as f_bill:
            bill_up = client.post(
                f"/organizations/{org_id}/cloud-accounts/{account_id}/ingestion/billing?declared_provider=aws",
                files={"file": ("demo_aws_billing.csv", f_bill, "text/csv")},
                headers=headers,
            )
        assert bill_up.status_code == 201
        assert bill_up.json()["status"] == "completed"
        assert bill_up.json()["inserted_rows"] == 11

        with _UTILIZATION_CSV.open("rb") as f_util:
            util_up = client.post(
                f"/organizations/{org_id}/cloud-accounts/{account_id}/ingestion/utilization?declared_provider=aws",
                files={"file": ("demo_aws_utilization.csv", f_util, "text/csv")},
                headers=headers,
            )
        assert util_up.status_code == 201
        assert util_up.json()["status"] == "completed"
        assert util_up.json()["inserted_rows"] == 15

        # 4. Cost analytics, anomaly detection, utilization, and resource findings
        cost_resp = client.get(
            f"/organizations/{org_id}/analytics/cost-summary",
            headers=headers,
        )
        assert cost_resp.status_code == 200
        assert cost_resp.json()["totals_by_currency"][0]["currency"] == "USD"
        assert cost_resp.json()["totals_by_currency"][0]["net_cost"] == "480.000000"

        anom_resp = client.get(
            f"/organizations/{org_id}/analytics/anomalies?start_date=2026-11-17T00:00:00Z&end_date=2026-11-18T00:00:00Z",
            headers=headers,
        )
        assert anom_resp.status_code == 200
        assert len(anom_resp.json()["items"]) >= 1
        assert any(
            item["scope"] == "organization" and item["observed_cost"] == "300.000000"
            for item in anom_resp.json()["items"]
        )

        win_qs = "start_date=2026-11-10T00:00:00Z&end_date=2026-11-18T00:00:00Z"
        util_resp = client.get(
            f"/organizations/{org_id}/analytics/resource-utilization?{win_qs}",
            headers=headers,
        )
        assert util_resp.status_code == 200
        assert len(util_resp.json()["items"]) == 2

        findings_resp = client.get(
            f"/organizations/{org_id}/analytics/resource-findings?{win_qs}",
            headers=headers,
        )
        assert findings_resp.status_code == 200
        classifications = {
            item["provider_resource_id"]: item["classification"]
            for item in findings_resp.json()["items"]
        }
        assert classifications == {
            "i-0demo111idle0001": "idle",
            "i-0demo222under002": "underutilized",
        }

        # 5. Generate and persist recommendations, then retrieve them
        gen_resp = client.post(
            f"/organizations/{org_id}/recommendations/generate",
            json={
                "start_date": "2026-11-10T00:00:00Z",
                "end_date": "2026-11-18T00:00:00Z",
                "expires_in_days": 14,
            },
            headers=headers,
        )
        assert gen_resp.status_code == 200
        gen_body = gen_resp.json()
        assert gen_body["generated_count"] == 2
        assert gen_body["existing_count"] == 0

        list_resp = client.get(
            f"/organizations/{org_id}/recommendations",
            headers=headers,
        )
        assert list_resp.status_code == 200
        assert list_resp.json()["total"] == 2

        by_src = {
            item["source_provider_resource_id"]: item
            for item in list_resp.json()["items"]
        }
        idle_rec = by_src["i-0demo111idle0001"]
        under_rec = by_src["i-0demo222under002"]
        assert idle_rec["category"] == "idle_resource_shutdown"
        assert idle_rec["primary_currency"] == "USD"
        assert under_rec["category"] == "rightsizing_review"

        # 6. Approve idle recommendation and reject rightsizing_review recommendation
        app_resp = client.post(
            f"/organizations/{org_id}/recommendations/{idle_rec['id']}/approve",
            json={"reason": "Approved for snapshot and stop during demo window."},
            headers=headers,
        )
        assert app_resp.status_code == 200
        assert app_resp.json()["status"] == "approved"

        rej_resp = client.post(
            f"/organizations/{org_id}/recommendations/{under_rec['id']}/reject",
            json={"reason": "Retaining m5.xlarge headroom for peak batch traffic."},
            headers=headers,
        )
        assert rej_resp.status_code == 200
        assert rej_resp.json()["status"] == "rejected"

        # 7. Simulate the approved recommendation & verify execution retrieval
        sim_resp = client.post(
            f"/organizations/{org_id}/recommendations/{idle_rec['id']}/simulate",
            headers=headers,
        )
        assert sim_resp.status_code == 200
        sim_body = sim_resp.json()
        assert sim_body["status"] == "completed"
        assert sim_body["execution_mode"] == "simulation"
        assert sim_body["execution_result"]["is_simulated"] is True
        assert sim_body["execution_result"]["cloud_changes_applied"] is False

        exec_resp = client.get(
            f"/organizations/{org_id}/recommendations/{idle_rec['id']}/execution",
            headers=headers,
        )
        assert exec_resp.status_code == 200
        assert exec_resp.json()["id"] == sim_body["id"]

        # 8. Retrieve complete audit history
        audit_resp = client.get(
            f"/organizations/{org_id}/audit-logs",
            headers=headers,
        )
        assert audit_resp.status_code == 200
        audit_body = audit_resp.json()
        assert audit_body["total_count"] == 6
        event_types = {item["event_type"] for item in audit_body["items"]}
        assert event_types == {
            "generated",
            "approved",
            "rejected",
            "simulation_started",
            "simulation_completed",
        }
    finally:
        if created_org_id is not None or created_user_id is not None:
            cleanup = SessionLocal()
            try:
                if created_org_id is not None:
                    cleanup.execute(
                        delete(OptimizationAuditLog).where(
                            OptimizationAuditLog.organization_id == created_org_id
                        )
                    )
                    cleanup.execute(
                        delete(OptimizationExecution).where(
                            OptimizationExecution.organization_id == created_org_id
                        )
                    )
                    cleanup.execute(
                        delete(OptimizationRecommendation).where(
                            OptimizationRecommendation.organization_id == created_org_id
                        )
                    )
                    cleanup.flush()
                    org = cleanup.get(Organization, created_org_id)
                    if org is not None:
                        cleanup.delete(org)
                if created_user_id is not None:
                    user = cleanup.get(User, created_user_id)
                    if user is not None:
                        cleanup.delete(user)
                cleanup.commit()
            finally:
                cleanup.close()
