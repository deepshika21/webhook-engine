"""Application configuration loaded from environment variables."""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for the webhook API and delivery worker."""

    database_url: str = "postgresql+psycopg://postgres:postgres@localhost:5432/webhooks"
    redis_url: str = "redis://localhost:6379/0"
    max_delivery_attempts: int = 5
    base_retry_delay_seconds: int = 5
    max_retry_delay_seconds: int = 300
    delivery_timeout_seconds: float = 5.0
    redis_queue_key: str = "webhook:queue"
    redis_retry_zset_key: str = "webhook:retries"

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8", extra="ignore")


@lru_cache
def get_settings() -> Settings:
    """Return cached application settings."""
    return Settings()
