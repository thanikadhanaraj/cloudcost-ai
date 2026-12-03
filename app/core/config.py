from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment variables and .env."""

    DB_HOST: str = "localhost"
    DB_PORT: int = 5432
    DB_NAME: str = "cloudcost_ai"
    DB_USER: str = "cloudcost_app"
    DB_PASSWORD: str

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )


settings = Settings()
