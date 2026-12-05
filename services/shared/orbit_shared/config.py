"""Configuration for ORBIT microservices.

Pydantic Settings validates the environment at import time of the app factory,
so a missing secret fails the container health check immediately instead of
failing the first request that needs it.
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class BaseServiceSettings(BaseSettings):
    """Environment contract shared by every ORBIT microservice."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    service_name: str = Field(..., min_length=1)
    instance_id: str = Field(default="local-1", min_length=1)
    environment: Literal["development", "test", "production"] = "development"
    log_level: str = "INFO"
    host: str = "0.0.0.0"
    port: int = 8090

    database_url: str = Field(..., min_length=1)
    database_pool_size: int = 10
    database_max_overflow: int = 5
    database_statement_timeout_ms: int = 10_000
    database_echo: bool = False

    rabbitmq_url: str = "amqp://orbit:orbit_local_password@localhost:5672/"
    rabbitmq_prefetch: int = 10
    rabbitmq_connect_retries: int = 5
    rabbitmq_retry_attempts: int = 3

    jwt_secret: str = Field(..., min_length=16)
    jwt_issuer: str = "orbit"
    jwt_audience: str = "orbit-api"
    jwt_algorithm: str = "HS256"

    service_auth_secret: str = Field(..., min_length=16)
    service_auth_max_skew_seconds: int = 60

    registry_url: str = "http://localhost:8081"
    registry_enabled: bool = True
    registry_heartbeat_seconds: int = 10
    registry_ttl_seconds: int = 45
    service_public_url: str = "http://localhost:8090"
    service_version: str = "1.0.0"

    otel_enabled: bool = False
    otel_endpoint: str = "http://localhost:4318"
    otel_service_namespace: str = "orbit"

    outbox_enabled: bool = True
    outbox_poll_interval_seconds: float = 1.0
    outbox_batch_size: int = 50

    shutdown_grace_seconds: int = 15

    @field_validator("log_level")
    @classmethod
    def _normalize_log_level(cls, value: str) -> str:
        return value.upper()

    @property
    def is_production(self) -> bool:
        return self.environment == "production"


@lru_cache(maxsize=1)
def get_settings() -> BaseServiceSettings:  # pragma: no cover - overridden per service
    """Placeholder; each service exposes its own typed settings instance."""
    raise NotImplementedError("Each service defines its own settings class")
