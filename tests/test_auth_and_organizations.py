from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
from typing import Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from sqlalchemy import select

from app.core.security import create_access_token, decode_access_token
from app.db.session import SessionLocal
from app.main import app
from app.models import Organization, OrganizationMembership, User

client = TestClient(app)


@contextmanager
def cleanup_registry() -> Iterator[tuple[list[UUID], list[UUID]]]:
    """Track created organization and user IDs and remove them from PostgreSQL on exit."""
    org_ids: list[UUID] = []
    user_ids: list[UUID] = []
    try:
        yield org_ids, user_ids
    finally:
        db = SessionLocal()
        try:
            for org_id in org_ids:
                org = db.get(Organization, org_id)
                if org is not None:
                    db.delete(org)
            for user_id in user_ids:
                user = db.get(User, user_id)
                if user is not None:
                    db.delete(user)
            db.commit()
        finally:
            db.close()


def _register_and_login(
    *,
    email: str,
    full_name: str,
    password: str,
    user_ids: list[UUID],
) -> tuple[UUID, str]:
    reg = client.post(
        "/auth/register",
        json={"email": email, "full_name": full_name, "password": password},
    )
    assert reg.status_code == 201
    user_data = reg.json()
    user_id = UUID(user_data["id"])
    user_ids.append(user_id)

    login = client.post(
        "/auth/login",
        json={"email": email, "password": password},
    )
    assert login.status_code == 200
    return user_id, login.json()["access_token"]


def test_user_registration_and_duplicate_email_rejection() -> None:
    """Register user with Argon2 hash, hide password_hash, and reject duplicate emails."""
    with cleanup_registry() as (_, user_ids):
        suffix = uuid4().hex[:10]
        raw_email = f"  Alice.{suffix}@Example.com "
        resp = client.post(
            "/auth/register",
            json={
                "email": raw_email,
                "full_name": "Alice Ops",
                "password": "StrongPassword!123",
            },
        )
        assert resp.status_code == 201
        body = resp.json()
        user_id = UUID(body["id"])
        user_ids.append(user_id)

        assert body["email"] == f"alice.{suffix}@example.com"
        assert body["full_name"] == "Alice Ops"
        assert body["is_active"] is True
        assert "password" not in body
        assert "password_hash" not in body

        db = SessionLocal()
        try:
            db_user = db.get(User, user_id)
            assert db_user is not None
            assert db_user.password_hash != "StrongPassword!123"
            assert db_user.password_hash.startswith("$argon2")
        finally:
            db.close()

        dup = client.post(
            "/auth/register",
            json={
                "email": f"ALICE.{suffix}@example.com",
                "full_name": "Alice Duplicate",
                "password": "AnotherPassword!123",
            },
        )
        assert dup.status_code == 409


def test_login_incorrect_password_and_jwt_verification() -> None:
    """Verify JSON + OAuth2 login, bad password rejection, and invalid/expired JWT rejection."""
    with cleanup_registry() as (_, user_ids):
        suffix = uuid4().hex[:10]
        email = f"bob.{suffix}@example.com"
        password = "CorrectHorse!99"
        user_id, token = _register_and_login(
            email=email,
            full_name="Bob Engineer",
            password=password,
            user_ids=user_ids,
        )

        # Token decodes to user UUID and /auth/me succeeds
        assert decode_access_token(token) == user_id
        me_resp = client.get(
            "/auth/me",
            headers={"Authorization": f"Bearer {token}"},
        )
        assert me_resp.status_code == 200
        assert me_resp.json()["email"] == email
        assert "password_hash" not in me_resp.json()

        # OAuth2 form endpoint for Swagger UI works identically
        oauth_resp = client.post(
            "/auth/token",
            data={"username": email, "password": password},
        )
        assert oauth_resp.status_code == 200
        assert oauth_resp.json()["token_type"] == "bearer"

        # Incorrect password rejected with 401
        bad_pw = client.post(
            "/auth/login",
            json={"email": email, "password": "WrongPassword!99"},
        )
        assert bad_pw.status_code == 401

        # Missing or invalid JWT rejected with 401
        assert client.get("/auth/me").status_code == 401
        assert (
            client.get(
                "/auth/me",
                headers={"Authorization": "Bearer not.a.valid.jwt"},
            ).status_code
            == 401
        )

        # Expired JWT rejected with 401
        expired_token, _ = create_access_token(
            user_id, expires_delta=timedelta(seconds=-5)
        )
        assert (
            client.get(
                "/auth/me",
                headers={"Authorization": f"Bearer {expired_token}"},
            ).status_code
            == 401
        )


def test_organization_creation_listing_cross_org_isolation_and_final_owner_guard() -> None:
    """Verify org creation with owner role, cross-org rejection, and final owner protection."""
    with cleanup_registry() as (org_ids, user_ids):
        suffix = uuid4().hex[:10]
        owner_id, owner_token = _register_and_login(
            email=f"owner.{suffix}@example.com",
            full_name="Org Owner",
            password="OwnerPassword!123",
            user_ids=user_ids,
        )
        outsider_id, outsider_token = _register_and_login(
            email=f"outsider.{suffix}@example.com",
            full_name="Outsider User",
            password="OutsiderPassword!123",
            user_ids=user_ids,
        )

        create_resp = client.post(
            "/organizations",
            headers={"Authorization": f"Bearer {owner_token}"},
            json={"name": f"Acme Cloud {suffix}"},
        )
        assert create_resp.status_code == 201
        org_data = create_resp.json()
        org_id = UUID(org_data["id"])
        org_ids.append(org_id)
        assert org_data["role"] == "owner"

        # Owner lists only their organizations
        list_owner = client.get(
            "/organizations",
            headers={"Authorization": f"Bearer {owner_token}"},
        )
        assert list_owner.status_code == 200
        assert [UUID(o["id"]) for o in list_owner.json()] == [org_id]

        # Outsider does not see owner's organization and gets 403 on member listing
        list_outsider = client.get(
            "/organizations",
            headers={"Authorization": f"Bearer {outsider_token}"},
        )
        assert list_outsider.status_code == 200
        assert all(UUID(o["id"]) != org_id for o in list_outsider.json())

        cross_members = client.get(
            f"/organizations/{org_id}/members",
            headers={"Authorization": f"Bearer {outsider_token}"},
        )
        assert cross_members.status_code == 403

        # Owner can list organization members
        members_resp = client.get(
            f"/organizations/{org_id}/members",
            headers={"Authorization": f"Bearer {owner_token}"},
        )
        assert members_resp.status_code == 200
        members = members_resp.json()
        assert len(members) == 1
        assert UUID(members[0]["user_id"]) == owner_id
        assert members[0]["role"] == "owner"

        # Final active owner cannot be demoted or removed
        demote_last = client.patch(
            f"/organizations/{org_id}/members/{owner_id}",
            headers={"Authorization": f"Bearer {owner_token}"},
            json={"role": "admin"},
        )
        assert demote_last.status_code == 409

        delete_last = client.delete(
            f"/organizations/{org_id}/members/{owner_id}",
            headers={"Authorization": f"Bearer {owner_token}"},
        )
        assert delete_last.status_code == 409

        # Once a second active owner exists, demoting the first owner succeeds
        db = SessionLocal()
        try:
            db.add(
                OrganizationMembership(
                    organization_id=org_id,
                    user_id=outsider_id,
                    role="owner",
                )
            )
            db.commit()
        finally:
            db.close()

        demote_ok = client.patch(
            f"/organizations/{org_id}/members/{owner_id}",
            headers={"Authorization": f"Bearer {owner_token}"},
            json={"role": "admin"},
        )
        assert demote_ok.status_code == 200
        assert demote_ok.json()["role"] == "admin"

        # Verify DB reflects remaining single owner
        db = SessionLocal()
        try:
            remaining_owners = db.scalars(
                select(OrganizationMembership.user_id).where(
                    OrganizationMembership.organization_id == org_id,
                    OrganizationMembership.role == "owner",
                )
            ).all()
            assert remaining_owners == [outsider_id]
        finally:
            db.close()


def test_openapi_swagger_documents_auth_and_routers() -> None:
    """Confirm FastAPI OpenAPI schema exposes auth, orgs, ingestion, and Bearer security."""
    openapi = client.get("/openapi.json")
    assert openapi.status_code == 200
    spec = openapi.json()

    assert "/auth/register" in spec["paths"]
    assert "/auth/login" in spec["paths"]
    assert "/auth/token" in spec["paths"]
    assert "/organizations" in spec["paths"]
    assert (
        "/organizations/{organization_id}/cloud-accounts/{cloud_account_id}/ingestion/billing"
        in spec["paths"]
    )
    assert (
        "/organizations/{organization_id}/cloud-accounts/{cloud_account_id}/ingestion/utilization"
        in spec["paths"]
    )
    security_schemes = spec["components"]["securitySchemes"]
    assert "OAuth2PasswordBearer" in security_schemes
