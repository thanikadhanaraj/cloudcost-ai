
from fastapi import FastAPI, HTTPException, status
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.db.session import engine

app = FastAPI(
    title="CloudCost AI",
    description="Intelligent Multi-Project Cloud Resource and Cost Optimization Platform",
)


@app.get("/")
def read_root() -> dict[str, str]:
    """Return a welcome message and the project name."""
    return {
        "project": "CloudCost AI",
        "message": "Welcome to CloudCost AI – Intelligent Multi-Project Cloud Resource and Cost Optimization Platform.",
    }


@app.get("/health")
def health_check() -> dict[str, str]:
    """Return a simple service health status."""
    return {"status": "ok"}


@app.get("/health/db")
def database_health_check() -> dict[str, str]:
    """Verify database connectivity using a lightweight query."""
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database connection failed.",
        ) from exc

    return {
        "status": "connected",
        "database": settings.DB_NAME,
    }
