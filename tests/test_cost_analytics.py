from __future__ import annotations

import hashlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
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
    User,
)

client = TestClient(app)


@dataclass
class AnalyticsWorkspace:
    """Isolated PostgreSQL datasets for cost analytics integration tests."""

    org_a_id: UUID
    org_b_id: UUID
    empty_org_id: UUID
    aws_account_id: UUID
    azure_account_id: UUID
    gcp_account_id: UUID
    org_b_account_id: UUID
    project_alpha_id: UUID
    project_beta_id: UUID
    org_b_project_id: UUID
    ec2_resource_id: UUID
    member_token: str
    inactive_token: str
    org_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


def _billing_row(
    *,
    org_id: UUID,
    account_id: UUID,
    batch_id: UUID,
    row_num: int,
    provider: str,
    service: str,
    period_start: datetime,
    period_end: datetime,
    cost: Decimal,
    currency: str,
    project_id: UUID | None = None,
    resource_id: UUID | None = None,
    provider_resource_id: str | None = None,
) -> BillingRecord:
    key_seed = f"{org_id}:{account_id}:{batch_id}:{row_num}:{uuid4()}"
    return BillingRecord(
        organization_id=org_id,
        cloud_account_id=account_id,
        business_project_id=project_id,
        cloud_resource_id=resource_id,
        source_batch_id=batch_id,
        source_row_number=row_num,
        provider_resource_id=provider_resource_id,
        provider=provider,
        provider_service=service,
        billing_period_start=period_start,
        billing_period_end=period_end,
        cost_amount=cost,
        currency=currency,
        idempotency_key=hashlib.sha256(key_seed.encode("utf-8")).hexdigest(),
    )


@contextmanager
def seeded_analytics_workspace() -> Iterator[AnalyticsWorkspace]:
    """Seed multi-account, multi-currency, multi-month PostgreSQL billing data and clean up."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("AnalyticsPass!123")
    db = SessionLocal()

    org_a = Organization(name=f"Analytics A {suffix}", slug=f"ana-a-{suffix}")
    org_b = Organization(name=f"Analytics B {suffix}", slug=f"ana-b-{suffix}")
    empty_org = Organization(name=f"Empty Org {suffix}", slug=f"empty-{suffix}")

    member = User(email=f"member-{suffix}@example.com", full_name="Member Viewer", password_hash=pw_hash)
    inactive_user = User(
        email=f"inactive-{suffix}@example.com",
        full_name="Inactive User",
        password_hash=pw_hash,
        is_active=False,
    )
    org_b_user = User(email=f"orgb-{suffix}@example.com", full_name="Org B Owner", password_hash=pw_hash)

    db.add_all([org_a, org_b, empty_org, member, inactive_user, org_b_user])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(organization_id=org_a.id, user_id=member.id, role="member"),
            OrganizationMembership(organization_id=org_a.id, user_id=inactive_user.id, role="member"),
            OrganizationMembership(organization_id=empty_org.id, user_id=member.id, role="member"),
            OrganizationMembership(organization_id=org_b.id, user_id=org_b_user.id, role="owner"),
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
        name="Azure Billing",
    )
    gcp_acc = CloudAccount(
        organization_id=org_a.id,
        provider="gcp",
        provider_account_id=f"gcp-{suffix}",
        name="GCP Data",
    )
    org_b_acc = CloudAccount(
        organization_id=org_b.id,
        provider="aws",
        provider_account_id=f"aws-b-{suffix}",
        name="Org B AWS",
    )

    proj_alpha = BusinessProject(organization_id=org_a.id, name="Alpha Platform", code="ALP")
    proj_beta = BusinessProject(organization_id=org_a.id, name="Beta ML", code="BET")
    org_b_proj = BusinessProject(organization_id=org_b.id, name="Secret Project", code="SEC")

    db.add_all([aws_acc, azure_acc, gcp_acc, org_b_acc, proj_alpha, proj_beta, org_b_proj])
    db.flush()

    ec2_res = CloudResource(
        organization_id=org_a.id,
        cloud_account_id=aws_acc.id,
        business_project_id=proj_alpha.id,
        provider_resource_id="i-alpha-01",
        resource_name="alpha-web-1",
        resource_type="compute_instance",
        provider_service="AmazonEC2",
    )
    db.add(ec2_res)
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
        total_rows=3,
        inserted_rows=3,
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
        total_rows=1,
        inserted_rows=1,
    )
    batch_gcp = IngestionBatch(
        organization_id=org_a.id,
        cloud_account_id=gcp_acc.id,
        uploaded_by_user_id=member.id,
        data_type="billing",
        source_file_name="gcp.csv",
        file_sha256="c" * 64,
        file_size_bytes=100,
        status="completed",
        total_rows=2,
        inserted_rows=2,
    )
    batch_org_b = IngestionBatch(
        organization_id=org_b.id,
        cloud_account_id=org_b_acc.id,
        uploaded_by_user_id=org_b_user.id,
        data_type="billing",
        source_file_name="b.csv",
        file_sha256="d" * 64,
        file_size_bytes=100,
        status="completed",
        total_rows=1,
        inserted_rows=1,
    )
    db.add_all([batch_aws, batch_az, batch_gcp, batch_org_b])
    db.flush()

    nov_start = datetime(2026, 11, 1, 0, 0, 0, tzinfo=timezone.utc)
    nov_end = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    dec_start = datetime(2026, 12, 1, 0, 0, 0, tzinfo=timezone.utc)
    dec_end = datetime(2027, 1, 1, 0, 0, 0, tzinfo=timezone.utc)

    # Org A billing records:
    # Nov AWS (USD):
    #   1) Alpha EC2 registered resource: +10.000001 USD
    #   2) Beta S3 unregistered resource: +5.000002 USD
    #   3) AWS credit (no project, no resource): -2.500000 USD
    # Nov Azure (INR):
    #   4) Azure Support fee (account-level, no project, no resource): +2400.000000 INR
    # Dec GCP (USD):
    #   5) BigQuery (Alpha project, unregistered table): +20.000000 USD
    #   6) BigQuery committed-use credit (Alpha project, no resource): -3.000000 USD
    # Org B billing records (must stay isolated):
    #   7) +9999.000000 USD
    db.add_all(
        [
            _billing_row(
                org_id=org_a.id,
                account_id=aws_acc.id,
                batch_id=batch_aws.id,
                row_num=1,
                provider="aws",
                service="AmazonEC2",
                period_start=nov_start,
                period_end=nov_end,
                cost=Decimal("10.000001"),
                currency="USD",
                project_id=proj_alpha.id,
                resource_id=ec2_res.id,
                provider_resource_id="i-alpha-01",
            ),
            _billing_row(
                org_id=org_a.id,
                account_id=aws_acc.id,
                batch_id=batch_aws.id,
                row_num=2,
                provider="aws",
                service="AmazonS3",
                period_start=nov_start,
                period_end=nov_end,
                cost=Decimal("5.000002"),
                currency="USD",
                project_id=proj_beta.id,
                resource_id=None,
                provider_resource_id="arn:aws:s3:::beta-bucket",
            ),
            _billing_row(
                org_id=org_a.id,
                account_id=aws_acc.id,
                batch_id=batch_aws.id,
                row_num=3,
                provider="aws",
                service="AmazonEC2",
                period_start=nov_start,
                period_end=nov_end,
                cost=Decimal("-2.500000"),
                currency="USD",
                project_id=None,
                resource_id=None,
                provider_resource_id=None,
            ),
            _billing_row(
                org_id=org_a.id,
                account_id=azure_acc.id,
                batch_id=batch_az.id,
                row_num=1,
                provider="azure",
                service="Support",
                period_start=nov_start,
                period_end=nov_end,
                cost=Decimal("2400.000000"),
                currency="INR",
                project_id=None,
                resource_id=None,
                provider_resource_id=None,
            ),
            _billing_row(
                org_id=org_a.id,
                account_id=gcp_acc.id,
                batch_id=batch_gcp.id,
                row_num=1,
                provider="gcp",
                service="BigQuery",
                period_start=dec_start,
                period_end=dec_end,
                cost=Decimal("20.000000"),
                currency="USD",
                project_id=proj_alpha.id,
                resource_id=None,
                provider_resource_id="projects/data/datasets/analytics",
            ),
            _billing_row(
                org_id=org_a.id,
                account_id=gcp_acc.id,
                batch_id=batch_gcp.id,
                row_num=2,
                provider="gcp",
                service="BigQuery",
                period_start=dec_start,
                period_end=dec_end,
                cost=Decimal("-3.000000"),
                currency="USD",
                project_id=proj_alpha.id,
                resource_id=None,
                provider_resource_id=None,
            ),
            _billing_row(
                org_id=org_b.id,
                account_id=org_b_acc.id,
                batch_id=batch_org_b.id,
                row_num=1,
                provider="aws",
                service="AmazonEC2",
                period_start=nov_start,
                period_end=nov_end,
                cost=Decimal("9999.000000"),
                currency="USD",
                project_id=org_b_proj.id,
            ),
        ]
    )
    db.commit()

    member_token, _ = create_access_token(member.id)
    inactive_token, _ = create_access_token(inactive_user.id)
    org_b_token, _ = create_access_token(org_b_user.id)

    ws = AnalyticsWorkspace(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        empty_org_id=empty_org.id,
        aws_account_id=aws_acc.id,
        azure_account_id=azure_acc.id,
        gcp_account_id=gcp_acc.id,
        org_b_account_id=org_b_acc.id,
        project_alpha_id=proj_alpha.id,
        project_beta_id=proj_beta.id,
        org_b_project_id=org_b_proj.id,
        ec2_resource_id=ec2_res.id,
        member_token=member_token,
        inactive_token=inactive_token,
        org_b_token=org_b_token,
        cleanup_orgs=[org_a.id, org_b.id, empty_org.id],
        cleanup_users=[member.id, inactive_user.id, org_b_user.id],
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


def test_cost_summary_currencies_credits_and_decimal_precision() -> None:
    """Verify multi-currency separation, net/gross/credits distinction, and Decimal precision."""
    with seeded_analytics_workspace() as ws:
        resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/cost-summary",
            headers={"Authorization": f"Bearer {ws.member_token}"},
        )
        assert resp.status_code == 200
        body = resp.json()

        assert body["total_billing_records"] == 6
        assert body["cloud_accounts_with_billing"] == 3
        assert body["business_projects_with_billing"] == 2
        assert body["period_start"].startswith("2026-11-01T00:00:00")
        assert body["period_end"].startswith("2027-01-01T00:00:00")

        by_curr = {item["currency"]: item for item in body["totals_by_currency"]}
        assert set(by_curr.keys()) == {"INR", "USD"}

        # INR: 2400.000000 net, 2400.000000 gross, 0 credits
        assert by_curr["INR"]["net_cost"] == "2400.000000"
        assert by_curr["INR"]["gross_cost"] == "2400.000000"
        assert by_curr["INR"]["credits_and_refunds"] == "0.000000"
        assert by_curr["INR"]["billing_record_count"] == 1

        # USD: gross = 10.000001 + 5.000002 + 20.000000 = 35.000003
        # credits = -2.500000 + -3.000000 = -5.500000
        # net = 29.500003 (exact 6-decimal precision preserved)
        assert by_curr["USD"]["gross_cost"] == "35.000003"
        assert by_curr["USD"]["credits_and_refunds"] == "-5.500000"
        assert by_curr["USD"]["net_cost"] == "29.500003"
        assert by_curr["USD"]["billing_record_count"] == 5


def test_account_project_service_resource_and_monthly_trend_breakdowns() -> None:
    """Verify SQL aggregations across accounts, projects (Unassigned), services, resources, and months."""
    with seeded_analytics_workspace() as ws:
        headers = {"Authorization": f"Bearer {ws.member_token}"}

        # 1. Account breakdown
        acc_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/accounts",
            headers=headers,
        )
        assert acc_resp.status_code == 200
        acc_items = {(i["cloud_account_id"], i["currency"]): i for i in acc_resp.json()["items"]}
        assert acc_items[(str(ws.azure_account_id), "INR")]["total_cost"] == "2400.000000"
        assert acc_items[(str(ws.gcp_account_id), "USD")]["total_cost"] == "17.000000"
        assert acc_items[(str(ws.aws_account_id), "USD")]["total_cost"] == "12.500003"

        # 2. Project breakdown including Unassigned
        proj_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/projects",
            headers=headers,
        )
        assert proj_resp.status_code == 200
        proj_items = {(i["project_name"], i["currency"]): i for i in proj_resp.json()["items"]}
        assert proj_items[("Alpha Platform", "USD")]["total_cost"] == "27.000001"
        assert proj_items[("Alpha Platform", "USD")]["is_assigned"] is True
        assert proj_items[("Beta ML", "USD")]["total_cost"] == "5.000002"
        assert proj_items[("Unassigned", "INR")]["total_cost"] == "2400.000000"
        assert proj_items[("Unassigned", "INR")]["is_assigned"] is False
        assert proj_items[("Unassigned", "INR")]["business_project_id"] is None
        assert proj_items[("Unassigned", "USD")]["total_cost"] == "-2.500000"
        assert proj_items[("Unassigned", "USD")]["is_assigned"] is False

        # 3. Service breakdown (highest cost first)
        svc_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/services",
            headers=headers,
        )
        assert svc_resp.status_code == 200
        svc_items = svc_resp.json()["items"]
        assert [(i["provider_service"], i["currency"], i["total_cost"]) for i in svc_items] == [
            ("Support", "INR", "2400.000000"),
            ("BigQuery", "USD", "17.000000"),
            ("AmazonEC2", "USD", "7.500001"),
            ("AmazonS3", "USD", "5.000002"),
        ]

        # 4. Resource breakdown (registered, unregistered, and resource-less kept separate)
        res_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/resources",
            headers=headers,
        )
        assert res_resp.status_code == 200
        res_items = res_resp.json()["items"]
        assert len(res_items) == 6

        registered = next(
            i for i in res_items if i["cloud_resource_id"] == str(ws.ec2_resource_id)
        )
        assert registered["resource_name"] == "alpha-web-1"
        assert registered["resource_type"] == "compute_instance"
        assert registered["total_cost"] == "10.000001"
        assert registered["is_unassigned"] is False

        unregistered = next(
            i for i in res_items if i["provider_resource_id"] == "arn:aws:s3:::beta-bucket"
        )
        assert unregistered["cloud_resource_id"] is None
        assert unregistered["total_cost"] == "5.000002"
        assert unregistered["is_unassigned"] is False

        unassigned_rows = [i for i in res_items if i["is_unassigned"] is True]
        assert len(unassigned_rows) == 3
        assert all(i["provider_resource_id"] is None for i in unassigned_rows)

        # 5. Monthly trend grouped by UTC month and currency
        trend_resp = client.get(
            f"/organizations/{ws.org_a_id}/analytics/monthly-trend",
            headers=headers,
        )
        assert trend_resp.status_code == 200
        trend_items = [
            (i["month"], i["currency"], i["total_cost"], i["billing_record_count"])
            for i in trend_resp.json()["items"]
        ]
        assert trend_items == [
            ("2026-11", "INR", "2400.000000", 1),
            ("2026-11", "USD", "12.500003", 3),
            ("2026-12", "USD", "17.000000", 2),
        ]


def test_analytics_filters_date_boundaries_and_validation() -> None:
    """Verify inclusive start_date, exclusive end_date, account/project/provider/currency filters."""
    with seeded_analytics_workspace() as ws:
        headers = {"Authorization": f"Bearer {ws.member_token}"}

        # Date window: start=2026-11-01 (inclusive), end=2026-12-01 (exclusive) -> Nov only
        nov_only = client.get(
            f"/organizations/{ws.org_a_id}/analytics/cost-summary"
            "?start_date=2026-11-01&end_date=2026-12-01",
            headers=headers,
        )
        assert nov_only.status_code == 200
        assert nov_only.json()["total_billing_records"] == 4
        nov_by_curr = {
            c["currency"]: c["net_cost"]
            for c in nov_only.json()["totals_by_currency"]
        }
        assert nov_by_curr == {"INR": "2400.000000", "USD": "12.500003"}

        # Cloud account + business project + provider + currency filters
        filtered = client.get(
            f"/organizations/{ws.org_a_id}/analytics/services"
            f"?cloud_account_id={ws.gcp_account_id}"
            f"&business_project_id={ws.project_alpha_id}"
            "&provider=GCP&currency=usd",
            headers=headers,
        )
        assert filtered.status_code == 200
        assert filtered.json()["items"] == [
            {
                "provider_service": "BigQuery",
                "currency": "USD",
                "total_cost": "17.000000",
                "billing_record_count": 2,
            }
        ]
        assert filtered.json()["filters"]["provider"] == "gcp"
        assert filtered.json()["filters"]["currency"] == "USD"

        # Invalid date order, provider, and currency rejected (422)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary"
                "?start_date=2026-12-01&end_date=2026-12-01",
                headers=headers,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary?provider=oracle",
                headers=headers,
            ).status_code
            == 422
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary?currency=ZZZ",
                headers=headers,
            ).status_code
            == 422
        )

        # Foreign cloud_account_id or business_project_id rejected (404)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary"
                f"?cloud_account_id={ws.org_b_account_id}",
                headers=headers,
            ).status_code
            == 404
        )
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary"
                f"?business_project_id={ws.org_b_project_id}",
                headers=headers,
            ).status_code
            == 404
        )


def test_cross_org_isolation_inactive_user_and_empty_org_results() -> None:
    """Verify tenant isolation, inactive user rejection, and clean empty-org structures."""
    with seeded_analytics_workspace() as ws:
        # Cross-org member rejected (403)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary",
                headers={"Authorization": f"Bearer {ws.org_b_token}"},
            ).status_code
            == 403
        )

        # Inactive user rejected (401)
        assert (
            client.get(
                f"/organizations/{ws.org_a_id}/analytics/cost-summary",
                headers={"Authorization": f"Bearer {ws.inactive_token}"},
            ).status_code
            == 401
        )

        # Empty organization returns valid empty structures across all 6 endpoints
        headers = {"Authorization": f"Bearer {ws.member_token}"}
        summary = client.get(
            f"/organizations/{ws.empty_org_id}/analytics/cost-summary",
            headers=headers,
        )
        assert summary.status_code == 200
        assert summary.json()["totals_by_currency"] == []
        assert summary.json()["total_billing_records"] == 0
        assert summary.json()["cloud_accounts_with_billing"] == 0
        assert summary.json()["business_projects_with_billing"] == 0
        assert summary.json()["period_start"] is None
        assert summary.json()["period_end"] is None

        for suffix in ("accounts", "projects", "services", "resources", "monthly-trend"):
            resp = client.get(
                f"/organizations/{ws.empty_org_id}/analytics/{suffix}",
                headers=headers,
            )
            assert resp.status_code == 200
            assert resp.json()["items"] == []
