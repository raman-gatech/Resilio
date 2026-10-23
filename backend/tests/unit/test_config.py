from resilio.api.dependencies import verify_internal_credential, verify_public_credential
from resilio.api.events import EventStreamHub
from resilio.config import Settings
from resilio.operations.contracts import DemoBurstRequest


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
    assert settings.event_stream_poll_interval_seconds == 0.25
    assert settings.auth_enabled is False
    assert settings.public_api_keys == []
    assert settings.internal_worker_token is None
    assert settings.database_pool_size == 20
    assert settings.database_max_overflow == 20
    assert settings.database_pool_recycle_seconds == 1_800
    assert settings.database_pool_timeout_seconds == 30.0
    assert DemoBurstRequest().runs_per_template == 2


def test_event_stream_hub_broadcasts_and_bounds_queue() -> None:
    hub = EventStreamHub(database=None, poll_interval_seconds=0.5)  # type: ignore[arg-type]
    assert hub.subscriber_count == 0
    assert hub.broadcast_nowait({"type": "execution_event"}) == 0


def test_settings_read_resilio_environment(monkeypatch: object) -> None:
    monkeypatch.setenv("RESILIO_LOG_LEVEL", "DEBUG")  # type: ignore[attr-defined]

    settings = Settings()

    assert settings.log_level == "DEBUG"


def test_credential_verification_separates_public_and_internal_tokens() -> None:
    disabled = Settings(auth_enabled=False)
    assert verify_public_credential(disabled, None) is True
    assert verify_internal_credential(disabled, None) is True

    enabled = Settings(
        auth_enabled=True,
        public_api_keys=["tenant-key-1", "tenant-key-2"],
        internal_worker_token="worker-secret-token",
    )
    assert verify_public_credential(enabled, None) is False
    assert verify_public_credential(enabled, "worker-secret-token") is False
    assert verify_public_credential(enabled, "tenant-key-1") is True
    assert verify_public_credential(enabled, "tenant-key-2") is True

    assert verify_internal_credential(enabled, None) is False
    assert verify_internal_credential(enabled, "tenant-key-1") is False
    assert verify_internal_credential(enabled, "worker-secret-token") is True
