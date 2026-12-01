from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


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
