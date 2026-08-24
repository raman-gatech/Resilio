from resilio.config import Settings


def test_settings_use_resilio_defaults() -> None:
    settings = Settings()

    assert settings.service_name == "resilio-api"
    assert settings.database_url.startswith("postgresql+asyncpg://")
    assert settings.redis_url.startswith("redis://")
    assert settings.redis_task_stream == "resilio:tasks"
    assert settings.redis_worker_group == "resilio-workers"
    assert settings.dispatcher_batch_size == 100
    assert settings.dispatcher_poll_interval_seconds == 0.25
    assert settings.worker_capacity == 4
    assert settings.task_lease_duration_seconds == 30
    assert settings.task_lease_heartbeat_seconds == 10
    assert settings.worker_heartbeat_seconds == 2
    assert settings.worker_dead_after_seconds == 10
    assert settings.retry_scheduler_batch_size == 100
    assert settings.retry_scheduler_poll_interval_seconds == 0.25
    assert settings.global_active_task_limit == 100_000
    assert settings.default_tenant_max_running_tasks == 100
    assert settings.default_tenant_max_queued_tasks == 1_000
    assert settings.priority_aging_seconds == 60


def test_settings_read_resilio_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("RESILIO_LOG_LEVEL", "DEBUG")  # type: ignore[attr-defined]

    settings = Settings()

    assert settings.log_level == "DEBUG"
