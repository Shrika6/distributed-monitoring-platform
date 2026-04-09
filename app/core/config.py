from functools import lru_cache
from typing import Optional

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="MONITOR_",
        env_file=".env",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "distributed-monitoring-platform"
    app_env: str = "local"
    log_level: str = "INFO"

    redis_url: str = "redis://redis:6379/0"
    redis_ttl_seconds: int = Field(default=20, ge=10, le=30)

    kafka_bootstrap_servers: str = "kafka:9092"
    kafka_request_timeout_seconds: int = Field(default=10, ge=3, le=30)

    k8s_namespace: Optional[str] = None
    k8s_request_timeout_seconds: int = Field(default=10, ge=3, le=60)

    worker_k8s_interval_seconds: int = Field(default=15, ge=5, le=300)
    worker_kafka_interval_seconds: int = Field(default=20, ge=5, le=300)

    enable_metrics_endpoint: bool = True

    @field_validator("k8s_namespace")
    @classmethod
    def normalize_namespace(cls, value: Optional[str]) -> Optional[str]:
        if value is None:
            return None
        value = value.strip()
        return value or None


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
