from fastapi import FastAPI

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
