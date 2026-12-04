import secrets
from decimal import Decimal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_NAME: str = "cloudcost_ai"
    DB_USER: str = "cloudcost_app"
    DB_PASSWORD: str
    JWT_SECRET_KEY: str = Field(default_factory=lambda: secrets.token_urlsafe(32))
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 60
    INGESTION_MAX_FILE_SIZE_BYTES: int = 50 * 1024 * 1024
    INGESTION_SPOOL_MEMORY_LIMIT_BYTES: int = 5 * 1024 * 1024
    INGESTION_CHUNK_SIZE: int = 1000
    ANOMALY_MIN_HISTORY_DAYS: int = 7
    ANOMALY_LOOKBACK_DAYS: int = 30
    ANOMALY_MAD_THRESHOLD: Decimal = Decimal("3.5")
    ANOMALY_ZERO_MAD_PCT_THRESHOLD: Decimal = Decimal("50.00")
    ANOMALY_MIN_ABSOLUTE_DIFFERENCE: Decimal = Decimal("25.000000")
    UTILIZATION_OBSERVATION_WINDOW_DAYS: int = 7
    UTILIZATION_STALE_AFTER_HOURS: int = 48
    UTILIZATION_MIN_OBSERVATION_COUNT: int = 6
    UTILIZATION_MIN_COVERAGE_RATIO: Decimal = Decimal("0.40")
    UTILIZATION_IDLE_CPU_AVG_PERCENT: Decimal = Decimal("2.00")
    UTILIZATION_IDLE_CPU_MAX_PERCENT: Decimal = Decimal("5.00")
    UTILIZATION_UNDERUTILIZED_CPU_AVG_PERCENT: Decimal = Decimal("25.00")
    UTILIZATION_UNDERUTILIZED_CPU_P95_PERCENT: Decimal = Decimal("40.00")
    UTILIZATION_OVERPROVISIONED_AVG_PERCENT: Decimal = Decimal("20.00")
    UTILIZATION_OVERPROVISIONED_P95_PERCENT: Decimal = Decimal("35.00")
    UTILIZATION_IDLE_NETWORK_AVG_BYTES: Decimal = Decimal("10240.000000")
    UTILIZATION_IDLE_NETWORK_MAX_BYTES: Decimal = Decimal("102400.000000")
    UTILIZATION_SCHEDULE_MIN_QUIET_HOURS: int = 6
    UTILIZATION_SCHEDULE_QUIET_AVG_PERCENT: Decimal = Decimal("5.00")
    UTILIZATION_SCHEDULE_QUIET_MAX_PERCENT: Decimal = Decimal("10.00")
    UTILIZATION_SCHEDULE_ACTIVE_P95_PERCENT: Decimal = Decimal("25.00")
    OPTIMIZATION_SAFETY_MARGIN_PERCENT: Decimal = Decimal("25.00")
    OPTIMIZATION_HIGH_UTILIZATION_P95_PERCENT: Decimal = Decimal("80.00")
    OPTIMIZATION_IDLE_AVOIDABLE_RATIO: Decimal = Decimal("0.85")
    OPTIMIZATION_DOWNSIZE_AVOIDABLE_RATIO: Decimal = Decimal("0.35")
    OPTIMIZATION_SCHEDULE_MAX_RATIO: Decimal = Decimal("0.40")
    OPTIMIZATION_SCHEDULE_COMPUTE_SHARE: Decimal = Decimal("0.70")

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )


settings = Settings()
