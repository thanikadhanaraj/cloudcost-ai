from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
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
    Organization,
    OrganizationMembership,
    User,
)

client = TestClient(app)
FIXTURES_DIR = Path(__file__).parent / "fixtures"


@dataclass
class WorkspaceContext:
    """Isolated PostgreSQL organizations and role-scoped users for API tests."""

    org_a_id: UUID
    org_b_id: UUID
    owner_id: UUID
    admin_id: UUID
    member_id: UUID
    org_b_owner_id: UUID
    owner_token: str
    admin_token: str
    member_token: str
    org_b_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


@contextmanager
def isolated_workspaces() -> Iterator[WorkspaceContext]:
    """Provision two isolated PostgreSQL organizations and clean them on exit."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("TestPassword!123")
    db = SessionLocal()

    org_a = Organization(name=f"Workspace A {suffix}", slug=f"ws-a-{suffix}")
    org_b = Organization(name=f"Workspace B {suffix}", slug=f"ws-b-{suffix}")
    owner = User(email=f"owner-a-{suffix}@example.com", full_name="Owner A", password_hash=pw_hash)
    admin = User(email=f"admin-a-{suffix}@example.com", full_name="Admin A", password_hash=pw_hash)
    member = User(email=f"member-a-{suffix}@example.com", full_name="Member A", password_hash=pw_hash)
    org_b_owner = User(
        email=f"owner-b-{suffix}@example.com", full_name="Owner B", password_hash=pw_hash
    )
    db.add_all([org_a, org_b, owner, admin, member, org_b_owner])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(organization_id=org_a.id, user_id=owner.id, role="owner"),
            OrganizationMembership(organization_id=org_a.id, user_id=admin.id, role="admin"),
            OrganizationMembership(organization_id=org_a.id, user_id=member.id, role="member"),
            OrganizationMembership(organization_id=org_b.id, user_id=org_b_owner.id, role="owner"),
        ]
    )
    db.commit()

    owner_token, _ = create_access_token(owner.id)
    admin_token, _ = create_access_token(admin.id)
    member_token, _ = create_access_token(member.id)
    org_b_token, _ = create_access_token(org_b_owner.id)

    ctx = WorkspaceContext(
        org_a_id=org_a.id,
        org_b_id=org_b.id,
        owner_id=owner.id,
        admin_id=admin.id,
        member_id=member.id,
        org_b_owner_id=org_b_owner.id,
        owner_token=owner_token,
        admin_token=admin_token,
        member_token=member_token,
        org_b_token=org_b_token,
        cleanup_orgs=[org_a.id, org_b.id],
        cleanup_users=[owner.id, admin.id, member.id, org_b_owner.id],
    )
    db.close()

    try:
        yield ctx
    finally:
        cleanup = SessionLocal()
        try:
            for org_id in ctx.cleanup_orgs:
                o = cleanup.get(Organization, org_id)
                if o is not None:
                    cleanup.delete(o)
            for user_id in ctx.cleanup_users:
                u = cleanup.get(User, user_id)
                if u is not None:
                    cleanup.delete(u)
            cleanup.commit()
        finally:
            cleanup.close()


def test_create_aws_azure_gcp_accounts_and_reject_invalid_or_duplicate() -> None:
    """Create AWS/Azure/GCP accounts, reject invalid providers, and enforce org duplicates."""
    with isolated_workspaces() as ctx:
        base_url = f"/organizations/{ctx.org_a_id}/cloud-accounts"

        # Create AWS, Azure, and GCP accounts
        for provider, ext_id, name in [
            ("aws", "111122223333", "AWS Production"),
            ("AZURE", "sub-9999-aaaa", "Azure Core"),
            ("gcp", "my-gcp-project-01", "GCP Analytics"),
        ]:
            resp = client.post(
                base_url,
                headers={"Authorization": f"Bearer {ctx.owner_token}"},
                json={
                    "provider": provider,
                    "provider_account_id": ext_id,
                    "name": name,
                    "environment": "production",
                },
            )
            assert resp.status_code == 201
            body = resp.json()
            assert body["provider"] == provider.lower()
            assert body["provider_account_id"] == ext_id
            assert body["name"] == name
            assert body["organization_id"] == str(ctx.org_a_id)
            assert body["is_active"] is True

        # Reject invalid provider
        bad_provider = client.post(
            base_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={
                "provider": "oracle",
                "provider_account_id": "oci-1",
                "name": "Oracle Cloud",
            },
        )
        assert bad_provider.status_code == 422

        # Duplicate (organization_id, provider, provider_account_id) rejected with 409
        dup_ext = client.post(
            base_url,
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            json={
                "provider": "aws",
                "provider_account_id": "111122223333",
                "name": "AWS Duplicate ID",
            },
        )
        assert dup_ext.status_code == 409

        # Duplicate (organization_id, name) rejected with 409
        dup_name = client.post(
            base_url,
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            json={
                "provider": "aws",
                "provider_account_id": "444455556666",
                "name": "AWS Production",
            },
        )
        assert dup_name.status_code == 409

        # Separate organization CAN register the same external account ID and name
        org_b_resp = client.post(
            f"/organizations/{ctx.org_b_id}/cloud-accounts",
            headers={"Authorization": f"Bearer {ctx.org_b_token}"},
            json={
                "provider": "aws",
                "provider_account_id": "111122223333",
                "name": "AWS Production",
            },
        )
        assert org_b_resp.status_code == 201


def test_list_get_update_accounts_and_cross_org_rejection() -> None:
    """List org-scoped accounts, reject cross-org access, and guard immutable fields on PATCH."""
    with isolated_workspaces() as ctx:
        url_a = f"/organizations/{ctx.org_a_id}/cloud-accounts"
        url_b = f"/organizations/{ctx.org_b_id}/cloud-accounts"

        acc_a = client.post(
            url_a,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={"provider": "aws", "provider_account_id": "111", "name": "OrgA AWS"},
        ).json()
        acc_b = client.post(
            url_b,
            headers={"Authorization": f"Bearer {ctx.org_b_token}"},
            json={"provider": "gcp", "provider_account_id": "gcp-b", "name": "OrgB GCP"},
        ).json()

        # List returns only Org A accounts
        list_a = client.get(
            url_a,
            headers={"Authorization": f"Bearer {ctx.member_token}"},
        )
        assert list_a.status_code == 200
        assert [a["id"] for a in list_a.json()] == [acc_a["id"]]

        # Member can GET single account in Org A
        get_a = client.get(
            f"{url_a}/{acc_a['id']}",
            headers={"Authorization": f"Bearer {ctx.member_token}"},
        )
        assert get_a.status_code == 200
        assert get_a.json()["name"] == "OrgA AWS"

        # Cross-org access rejected (403 on Org B URL; 404 for Org B account ID under Org A)
        assert (
            client.get(
                url_b,
                headers={"Authorization": f"Bearer {ctx.owner_token}"},
            ).status_code
            == 403
        )
        assert (
            client.get(
                f"{url_a}/{acc_b['id']}",
                headers={"Authorization": f"Bearer {ctx.owner_token}"},
            ).status_code
            == 404
        )
        assert (
            client.patch(
                f"{url_a}/{acc_b['id']}",
                headers={"Authorization": f"Bearer {ctx.owner_token}"},
                json={"name": "Hijacked"},
            ).status_code
            == 404
        )

        # Admin can update display name, environment, and active status
        patch_ok = client.patch(
            f"{url_a}/{acc_a['id']}",
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            json={"name": "OrgA AWS Primary", "environment": "staging", "is_active": False},
        )
        assert patch_ok.status_code == 200
        assert patch_ok.json()["name"] == "OrgA AWS Primary"
        assert patch_ok.json()["environment"] == "staging"
        assert patch_ok.json()["is_active"] is False

        # Attempting to change provider or organization_id is rejected (422)
        for immutable_patch in [
            {"provider": "gcp"},
            {"provider_account_id": "999"},
            {"organization_id": str(ctx.org_b_id)},
        ]:
            assert (
                client.patch(
                    f"{url_a}/{acc_a['id']}",
                    headers={"Authorization": f"Bearer {ctx.owner_token}"},
                    json=immutable_patch,
                ).status_code
                == 422
            )


def test_business_projects_crud_budget_validation_and_member_permissions() -> None:
    """Create, list, update projects; enforce ISO 4217 budgets and Owner/Admin RBAC."""
    with isolated_workspaces() as ctx:
        proj_url = f"/organizations/{ctx.org_a_id}/projects"
        acc_url = f"/organizations/{ctx.org_a_id}/cloud-accounts"

        # Member cannot create cloud account or business project
        assert (
            client.post(
                acc_url,
                headers={"Authorization": f"Bearer {ctx.member_token}"},
                json={"provider": "aws", "provider_account_id": "222", "name": "Denied"},
            ).status_code
            == 403
        )
        assert (
            client.post(
                proj_url,
                headers={"Authorization": f"Bearer {ctx.member_token}"},
                json={"name": "Member Project"},
            ).status_code
            == 403
        )

        # Create business project without budget, and one with budget
        p1 = client.post(
            proj_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={"name": "Checkout API", "code": "CHK-01", "description": "Payments"},
        )
        assert p1.status_code == 201
        p1_id = p1.json()["id"]
        assert p1.json()["monthly_budget_amount"] is None
        assert p1.json()["budget_currency"] is None

        p2 = client.post(
            proj_url,
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            json={
                "name": "ML Inference",
                "monthly_budget_amount": "5000.00",
                "budget_currency": " inr ",
            },
        )
        assert p2.status_code == 201
        assert p2.json()["budget_currency"] == "INR"
        assert p2.json()["monthly_budget_amount"] == "5000.00"

        # Member cannot update cloud accounts or business projects
        assert (
            client.patch(
                f"{proj_url}/{p1_id}",
                headers={"Authorization": f"Bearer {ctx.member_token}"},
                json={"name": "Member Rename"},
            ).status_code
            == 403
        )

        # Member CAN list and retrieve projects
        list_resp = client.get(
            proj_url,
            headers={"Authorization": f"Bearer {ctx.member_token}"},
        )
        assert list_resp.status_code == 200
        assert len(list_resp.json()) == 2

        get_resp = client.get(
            f"{proj_url}/{p1_id}",
            headers={"Authorization": f"Bearer {ctx.member_token}"},
        )
        assert get_resp.status_code == 200
        assert get_resp.json()["code"] == "CHK-01"

        # Update budget and currency cleanly
        upd_budget = client.patch(
            f"{proj_url}/{p1_id}",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={"monthly_budget_amount": "1250.50", "budget_currency": "eur"},
        )
        assert upd_budget.status_code == 200
        assert upd_budget.json()["monthly_budget_amount"] == "1250.50"
        assert upd_budget.json()["budget_currency"] == "EUR"

        # Reject invalid budget/currency combinations
        for invalid_payload in [
            {"name": "BadNeg", "monthly_budget_amount": "-10.00", "budget_currency": "USD"},
            {"name": "BadIso", "monthly_budget_amount": "100.00", "budget_currency": "ZZZ"},
            {"name": "AmountOnly", "monthly_budget_amount": "100.00"},
            {"name": "CurrencyOnly", "budget_currency": "USD"},
        ]:
            assert (
                client.post(
                    proj_url,
                    headers={"Authorization": f"Bearer {ctx.owner_token}"},
                    json=invalid_payload,
                ).status_code
                == 422
            )

        # Reject clearing only one side of budget pair on PATCH
        assert (
            client.patch(
                f"{proj_url}/{p1_id}",
                headers={"Authorization": f"Bearer {ctx.owner_token}"},
                json={"monthly_budget_amount": None},
            ).status_code
            == 422
        )

        # Cross-organization project access rejected
        assert (
            client.get(
                f"{proj_url}/{p1_id}",
                headers={"Authorization": f"Bearer {ctx.org_b_token}"},
            ).status_code
            == 403
        )


def test_archiving_project_preserves_records_and_ingestion_works_with_new_account() -> None:
    """Create account+project via API, ingest CSV, archive project, verify records remain intact."""
    with isolated_workspaces() as ctx:
        # 1. Create AWS account via Milestone 3D API
        acc_resp = client.post(
            f"/organizations/{ctx.org_a_id}/cloud-accounts",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={
                "provider": "aws",
                "provider_account_id": "999888777666",
                "name": "API Created AWS",
            },
        )
        assert acc_resp.status_code == 201
        account_id = UUID(acc_resp.json()["id"])

        # 2. Create Business Project via Milestone 3D API
        proj_resp = client.post(
            f"/organizations/{ctx.org_a_id}/projects",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={
                "name": "Legacy Checkout",
                "monthly_budget_amount": "1000.00",
                "budget_currency": "USD",
            },
        )
        assert proj_resp.status_code == 201
        project_id = UUID(proj_resp.json()["id"])

        # 3. Register a CloudResource linked to the new account and project
        db = SessionLocal()
        try:
            resource = CloudResource(
                organization_id=ctx.org_a_id,
                cloud_account_id=account_id,
                business_project_id=project_id,
                provider_resource_id="i-0abc123def4567890",
                resource_name="checkout-worker",
                resource_type="compute_instance",
            )
            db.add(resource)
            db.commit()
        finally:
            db.close()

        # 4. Run authenticated ingestion against the newly created cloud account
        ingest_resp = client.post(
            f"/organizations/{ctx.org_a_id}/cloud-accounts/{account_id}/ingestion/billing",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={
                "file": (
                    "aws_billing.csv",
                    (FIXTURES_DIR / "aws_billing.csv").read_bytes(),
                    "text/csv",
                )
            },
        )
        assert ingest_resp.status_code == 201
        assert ingest_resp.json()["inserted_rows"] == 2

        # 5. Archive the project via PATCH is_active=false (no hard delete)
        archive_resp = client.patch(
            f"/organizations/{ctx.org_a_id}/projects/{project_id}",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            json={"is_active": False},
        )
        assert archive_resp.status_code == 200
        assert archive_resp.json()["is_active"] is False

        # 6. Confirm project, linked CloudResource, and BillingRecord references remain intact
        verify_db = SessionLocal()
        try:
            archived_proj = verify_db.get(BusinessProject, project_id)
            assert archived_proj is not None and archived_proj.is_active is False

            billing_for_project = verify_db.scalar(
                select(func.count(BillingRecord.id)).where(
                    BillingRecord.organization_id == ctx.org_a_id,
                    BillingRecord.business_project_id == project_id,
                )
            )
            assert billing_for_project == 1
        finally:
            verify_db.close()
