from __future__ import annotations

import io
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterator
from uuid import UUID, uuid4

from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy import func, select

from app.core.config import settings
from app.core.security import create_access_token, hash_password
from app.db.session import SessionLocal
from app.ingestion.exceptions import IngestionPersistenceError
from app.main import app
from app.models import (
    BillingRecord,
    CloudAccount,
    IngestionBatch,
    Organization,
    OrganizationMembership,
    ResourceUtilizationMetric,
    User,
)
from app.services import ingestion_service

client = TestClient(app)
FIXTURES_DIR = Path(__file__).parent / "fixtures"


@dataclass
class ApiTenantContext:
    """Isolated PostgreSQL workspace with owner, admin, member, and outsider tokens."""

    org_id: UUID
    other_org_id: UUID
    aws_account_id: UUID
    gcp_account_id: UUID
    other_org_account_id: UUID
    owner_id: UUID
    admin_id: UUID
    member_id: UUID
    outsider_id: UUID
    owner_token: str
    admin_token: str
    member_token: str
    outsider_token: str
    cleanup_orgs: list[UUID] = field(default_factory=list)
    cleanup_users: list[UUID] = field(default_factory=list)


@contextmanager
def isolated_api_tenant() -> Iterator[ApiTenantContext]:
    """Create isolated PostgreSQL orgs, users, memberships, and cloud accounts with cleanup."""
    suffix = uuid4().hex[:10]
    pw_hash = hash_password("TestPassword!123")
    db = SessionLocal()

    org = Organization(name=f"API Org {suffix}", slug=f"api-org-{suffix}")
    other_org = Organization(name=f"Other Org {suffix}", slug=f"other-org-{suffix}")
    owner = User(email=f"owner-{suffix}@example.com", full_name="Owner", password_hash=pw_hash)
    admin = User(email=f"admin-{suffix}@example.com", full_name="Admin", password_hash=pw_hash)
    member = User(email=f"member-{suffix}@example.com", full_name="Member", password_hash=pw_hash)
    outsider = User(email=f"outsider-{suffix}@example.com", full_name="Outsider", password_hash=pw_hash)

    db.add_all([org, other_org, owner, admin, member, outsider])
    db.flush()

    db.add_all(
        [
            OrganizationMembership(organization_id=org.id, user_id=owner.id, role="owner"),
            OrganizationMembership(organization_id=org.id, user_id=admin.id, role="admin"),
            OrganizationMembership(organization_id=org.id, user_id=member.id, role="member"),
            OrganizationMembership(organization_id=other_org.id, user_id=outsider.id, role="owner"),
        ]
    )
    aws_account = CloudAccount(
        organization_id=org.id,
        provider="aws",
        provider_account_id=f"aws-{suffix}",
        name=f"AWS {suffix}",
    )
    gcp_account = CloudAccount(
        organization_id=org.id,
        provider="gcp",
        provider_account_id=f"gcp-{suffix}",
        name=f"GCP {suffix}",
    )
    other_account = CloudAccount(
        organization_id=other_org.id,
        provider="aws",
        provider_account_id=f"aws-other-{suffix}",
        name=f"Other AWS {suffix}",
    )
    db.add_all([aws_account, gcp_account, other_account])
    db.commit()

    owner_token, _ = create_access_token(owner.id)
    admin_token, _ = create_access_token(admin.id)
    member_token, _ = create_access_token(member.id)
    outsider_token, _ = create_access_token(outsider.id)

    ctx = ApiTenantContext(
        org_id=org.id,
        other_org_id=other_org.id,
        aws_account_id=aws_account.id,
        gcp_account_id=gcp_account.id,
        other_org_account_id=other_account.id,
        owner_id=owner.id,
        admin_id=admin.id,
        member_id=member.id,
        outsider_id=outsider.id,
        owner_token=owner_token,
        admin_token=admin_token,
        member_token=member_token,
        outsider_token=outsider_token,
        cleanup_orgs=[org.id, other_org.id],
        cleanup_users=[owner.id, admin.id, member.id, outsider.id],
    )
    db.close()

    try:
        yield ctx
    finally:
        cleanup_db = SessionLocal()
        try:
            for org_id in ctx.cleanup_orgs:
                o = cleanup_db.get(Organization, org_id)
                if o is not None:
                    cleanup_db.delete(o)
            for user_id in ctx.cleanup_users:
                u = cleanup_db.get(User, user_id)
                if u is not None:
                    cleanup_db.delete(u)
            cleanup_db.commit()
        finally:
            cleanup_db.close()


def test_role_and_tenant_authorization_for_csv_uploads() -> None:
    """Reject unauthenticated, cross-org, cross-account, and member uploads."""
    with isolated_api_tenant() as ctx:
        billing_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.aws_account_id}/ingestion/billing"
        )
        util_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.gcp_account_id}/ingestion/utilization"
        )
        csv_bytes = (FIXTURES_DIR / "aws_billing.csv").read_bytes()

        # Unauthenticated rejected (401)
        assert (
            client.post(
                billing_url,
                files={"file": ("aws_billing.csv", csv_bytes, "text/csv")},
            ).status_code
            == 401
        )

        # Member role cannot upload billing or utilization (403)
        member_billing = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.member_token}"},
            files={"file": ("aws_billing.csv", csv_bytes, "text/csv")},
        )
        assert member_billing.status_code == 403

        member_util = client.post(
            util_url,
            headers={"Authorization": f"Bearer {ctx.member_token}"},
            files={
                "file": (
                    "gcp_utilization.csv",
                    (FIXTURES_DIR / "gcp_utilization.csv").read_bytes(),
                    "text/csv",
                )
            },
        )
        assert member_util.status_code == 403

        # Cross-organization access rejected (403)
        outsider_resp = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.outsider_token}"},
            files={"file": ("aws_billing.csv", csv_bytes, "text/csv")},
        )
        assert outsider_resp.status_code == 403

        # Owner of Org A cannot pass Org B's cloud_account_id under Org A (404)
        wrong_account_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.other_org_account_id}/ingestion/billing"
        )
        wrong_account_resp = client.post(
            wrong_account_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={"file": ("aws_billing.csv", csv_bytes, "text/csv")},
        )
        assert wrong_account_resp.status_code == 404


def test_owner_and_admin_can_upload_billing_and_utilization_end_to_end() -> None:
    """Upload billing (Owner) and utilization (Admin) CSVs end-to-end into PostgreSQL."""
    with isolated_api_tenant() as ctx:
        billing_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.aws_account_id}/ingestion/billing"
        )
        util_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.gcp_account_id}/ingestion/utilization"
        )

        # Owner uploads AWS billing CSV
        billing_resp = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={
                "file": (
                    "aws_billing.csv",
                    (FIXTURES_DIR / "aws_billing.csv").read_bytes(),
                    "text/csv",
                )
            },
        )
        assert billing_resp.status_code == 201
        b_json = billing_resp.json()
        assert b_json["status"] == "completed"
        assert b_json["total_rows"] == 2
        assert b_json["inserted_rows"] == 2
        assert b_json["duplicate_rows"] == 0
        assert b_json["error_rows"] == 0

        # Admin uploads GCP utilization CSV
        util_resp = client.post(
            util_url,
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            files={
                "file": (
                    "gcp_utilization.csv",
                    (FIXTURES_DIR / "gcp_utilization.csv").read_bytes(),
                    "text/csv",
                )
            },
        )
        assert util_resp.status_code == 201
        u_json = util_resp.json()
        assert u_json["status"] == "completed"
        assert u_json["total_rows"] == 2
        assert u_json["inserted_rows"] == 2
        assert u_json["duplicate_rows"] == 0

        db = SessionLocal()
        try:
            assert (
                db.scalar(
                    select(func.count(BillingRecord.id)).where(
                        BillingRecord.source_batch_id == UUID(b_json["batch_id"])
                    )
                )
                == 2
            )
            assert (
                db.scalar(
                    select(func.count(ResourceUtilizationMetric.id)).where(
                        ResourceUtilizationMetric.source_batch_id == UUID(u_json["batch_id"])
                    )
                )
                == 2
            )
            b_batch = db.get(IngestionBatch, UUID(b_json["batch_id"]))
            u_batch = db.get(IngestionBatch, UUID(u_json["batch_id"]))
            assert b_batch is not None and b_batch.uploaded_by_user_id == ctx.owner_id
            assert u_batch is not None and u_batch.uploaded_by_user_id == ctx.admin_id
        finally:
            db.close()


def test_billing_and_utilization_routes_invoke_ingestion_service(
    monkeypatch: MonkeyPatch,
) -> None:
    """Confirm upload APIs delegate with verified org, account, and uploader context."""
    with isolated_api_tenant() as ctx:
        captured_billing: dict[str, Any] = {}
        captured_util: dict[str, Any] = {}

        def spy_billing(db: Any, **kwargs: Any) -> ingestion_service.IngestionServiceResult:
            captured_billing.update(kwargs)
            content = kwargs["file_stream"].read()
            return ingestion_service.IngestionServiceResult(
                batch_id=uuid4(),
                organization_id=kwargs["organization_id"],
                cloud_account_id=kwargs["cloud_account_id"],
                data_type="billing",
                provider="aws",
                status="completed",
                source_file_name=kwargs["source_file_name"],
                file_sha256="a" * 64,
                file_size_bytes=len(content),
                total_rows=1,
                inserted_rows=1,
                duplicate_rows=0,
                error_rows=0,
            )

        def spy_util(db: Any, **kwargs: Any) -> ingestion_service.IngestionServiceResult:
            captured_util.update(kwargs)
            content = kwargs["file_stream"].read()
            return ingestion_service.IngestionServiceResult(
                batch_id=uuid4(),
                organization_id=kwargs["organization_id"],
                cloud_account_id=kwargs["cloud_account_id"],
                data_type="utilization",
                provider="gcp",
                status="completed",
                source_file_name=kwargs["source_file_name"],
                file_sha256="b" * 64,
                file_size_bytes=len(content),
                total_rows=1,
                inserted_rows=1,
                duplicate_rows=0,
                error_rows=0,
            )

        monkeypatch.setattr(ingestion_service, "ingest_billing_csv", spy_billing)
        monkeypatch.setattr(ingestion_service, "ingest_utilization_csv", spy_util)

        b_resp = client.post(
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.aws_account_id}/ingestion/billing?declared_provider=aws",
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={"file": ("bill.csv", b"col\nval\n", "text/csv")},
        )
        assert b_resp.status_code == 201
        assert captured_billing["organization_id"] == ctx.org_id
        assert captured_billing["cloud_account_id"] == ctx.aws_account_id
        assert captured_billing["uploaded_by_user_id"] == ctx.owner_id
        assert captured_billing["source_file_name"] == "bill.csv"
        assert captured_billing["declared_provider"] == "aws"

        u_resp = client.post(
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.gcp_account_id}/ingestion/utilization?declared_provider=gcp",
            headers={"Authorization": f"Bearer {ctx.admin_token}"},
            files={"file": ("util.csv", b"col\nval\n", "text/csv")},
        )
        assert u_resp.status_code == 201
        assert captured_util["organization_id"] == ctx.org_id
        assert captured_util["cloud_account_id"] == ctx.gcp_account_id
        assert captured_util["uploaded_by_user_id"] == ctx.admin_id
        assert captured_util["source_file_name"] == "util.csv"
        assert captured_util["declared_provider"] == "gcp"


def test_upload_validation_error_status_size_limit_and_safe_internal_errors(
    monkeypatch: MonkeyPatch,
) -> None:
    """Enforce 413 file size limits, 422 row validation responses, and safe 500 errors."""
    with isolated_api_tenant() as ctx:
        billing_url = (
            f"/organizations/{ctx.org_id}/cloud-accounts/{ctx.aws_account_id}/ingestion/billing"
        )

        # Row-level invalid CSV returns 422 with structured summary
        invalid_csv = (
            b"lineItem/ProductCode,bill/BillingPeriodStartDate,bill/BillingPeriodEndDate,"
            b"lineItem/UnblendedCost,lineItem/CurrencyCode\n"
            b"AmazonEC2,2026-11-01,2026-12-01,10.00,ZZZ\n"
        )
        val_resp = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={"file": ("invalid.csv", invalid_csv, "text/csv")},
        )
        assert val_resp.status_code == 422
        val_body = val_resp.json()
        assert val_body["status"] == "failed"
        assert val_body["error_rows"] == 1
        assert val_body["errors"][0]["field"] == "currency"

        # Upload size limit enforced -> 413
        monkeypatch.setattr(settings, "INGESTION_MAX_FILE_SIZE_BYTES", 32)
        oversized_resp = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={"file": ("oversized.csv", invalid_csv, "text/csv")},
        )
        assert oversized_resp.status_code == 413

        # Internal persistence error returns safe 500 without SQL/secrets
        monkeypatch.setattr(settings, "INGESTION_MAX_FILE_SIZE_BYTES", 50 * 1024 * 1024)

        def fail_persistence(*args: Any, **kwargs: Any) -> Any:
            raise IngestionPersistenceError(
                "Database persistence failed.",
                batch_id=uuid4(),
            )

        monkeypatch.setattr(ingestion_service, "ingest_billing_csv", fail_persistence)
        err_resp = client.post(
            billing_url,
            headers={"Authorization": f"Bearer {ctx.owner_token}"},
            files={"file": ("err.csv", b"a,b\n1,2\n", "text/csv")},
        )
        assert err_resp.status_code == 500
        assert "postgresql" not in err_resp.text.lower()
        assert "password" not in err_resp.text.lower()
