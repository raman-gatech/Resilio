"""Validated environment configuration for Resilio services."""

from functools import lru_cache
from uuid import UUID

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings shared by the initial control-plane service."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_prefix="RESILIO_",
        extra="ignore",
    )

    service_name: str = "resilio-api"
    environment: str = "development"
    log_level: str = "INFO"
    metrics_port: int = Field(default=9_100, ge=1, le=65_535)
    otel_exporter_otlp_endpoint: str | None = None
    trace_sample_ratio: float = Field(default=1.0, ge=0, le=1)
    database_url: str = "postgresql+asyncpg://resilio:resilio@localhost:5432/resilio"
    database_pool_size: int = Field(default=20, ge=1, le=500)
    database_max_overflow: int = Field(default=20, ge=0, le=500)
    database_pool_recycle_seconds: int = Field(default=1_800, ge=30, le=86_400)
    database_pool_timeout_seconds: float = Field(default=30.0, ge=1.0, le=300.0)
    redis_url: str = "redis://localhost:6379/0"
    scheduler_batch_size: int = Field(default=100, ge=1, le=10_000)
    scheduler_poll_interval_seconds: float = Field(default=0.25, ge=0.01, le=60)
    dispatcher_batch_size: int = Field(default=100, ge=1, le=10_000)
    dispatcher_poll_interval_seconds: float = Field(default=0.25, ge=0.01, le=60)
    redis_task_stream: str = "resilio:tasks"
    redis_worker_group: str = "resilio-workers"
    worker_id: UUID | None = None
    worker_capacity: int = Field(default=4, ge=1, le=10_000)
    worker_poll_block_ms: int = Field(default=1_000, ge=10, le=60_000)
    task_lease_duration_seconds: float = Field(default=30, ge=1, le=86_400)
    task_lease_heartbeat_seconds: float = Field(default=10, ge=0.1, le=28_800)
    worker_heartbeat_seconds: float = Field(default=2, ge=0.1, le=3_600)
    worker_pending_idle_ms: int = Field(default=30_000, ge=100, le=86_400_000)
    worker_dead_after_seconds: float = Field(default=10, ge=1, le=86_400)
    reaper_batch_size: int = Field(default=100, ge=1, le=10_000)
    reaper_poll_interval_seconds: float = Field(default=0.5, ge=0.01, le=60)
    retry_scheduler_batch_size: int = Field(default=100, ge=1, le=10_000)
    retry_scheduler_poll_interval_seconds: float = Field(default=0.25, ge=0.01, le=60)
    global_active_task_limit: int = Field(default=100_000, ge=1, le=100_000_000)
    default_tenant_max_running_tasks: int = Field(default=100, ge=1, le=1_000_000)
    default_tenant_max_queued_tasks: int = Field(default=1_000, ge=1, le=10_000_000)
    priority_aging_seconds: float = Field(default=60, ge=0.1, le=86_400)
    event_stream_poll_interval_seconds: float = Field(default=0.25, ge=0.05, le=30)
    auth_enabled: bool = False
    public_api_keys: list[str] = Field(default_factory=list)
    internal_worker_token: str | None = None
    cors_origins: list[str] = Field(
        default_factory=lambda: ["http://localhost:3000", "http://localhost:5173"]
    )


@lru_cache
def get_settings() -> Settings:
    """Return one immutable-by-convention settings instance per process."""

    return Settings()
