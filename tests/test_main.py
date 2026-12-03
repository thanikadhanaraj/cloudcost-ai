from fastapi.testclient import TestClient
from pytest import MonkeyPatch
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.db.session import engine
from app.main import app

client = TestClient(app)


class DummyConnection:
    """Minimal context-manager stand-in for a SQLAlchemy Connection."""

    def __init__(self) -> None:
        self.executed_queries: list[str] = []

    def __enter__(self) -> "DummyConnection":
        return self

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        return None

    def execute(self, statement: object) -> None:
        self.executed_queries.append(str(statement))


def test_read_root() -> None:
    """Verify the root endpoint returns the project name and welcome message."""
    response = client.get("/")

    assert response.status_code == 200
    data = response.json()
    assert data["project"] == "CloudCost AI"
    assert (
        data["message"]
        == "Welcome to CloudCost AI – Intelligent Multi-Project Cloud Resource and Cost Optimization Platform."
    )


def test_health_check() -> None:
    """Verify the health endpoint returns an ok status."""
    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_database_health_check_success(monkeypatch: MonkeyPatch) -> None:
    """Verify /health/db returns HTTP 200 when SELECT 1 succeeds."""
    dummy_connection = DummyConnection()
    monkeypatch.setattr(engine, "connect", lambda: dummy_connection)

    response = client.get("/health/db")

    assert response.status_code == 200
    assert response.json() == {
        "status": "connected",
        "database": settings.DB_NAME,
    }
    assert dummy_connection.executed_queries == ["SELECT 1"]


def test_database_health_check_failure(monkeypatch: MonkeyPatch) -> None:
    """Verify /health/db returns a safe HTTP 503 when the database fails."""

    def raise_db_error() -> None:
        raise SQLAlchemyError(
            "postgresql+psycopg://cloudcost_app:super_secret_pw@localhost:5432/cloudcost_ai"
        )

    monkeypatch.setattr(engine, "connect", raise_db_error)

    response = client.get("/health/db")

    assert response.status_code == 503
    assert response.json() == {"detail": "Database connection failed."}
    assert "super_secret_pw" not in response.text
    assert "postgresql+psycopg" not in response.text
    assert "cloudcost_app" not in response.text
