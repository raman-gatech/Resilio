"""Transactional worker registration and capacity snapshots."""

from collections.abc import Callable
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy import select

from resilio.db.models import TaskRun, TaskStatus, Worker, WorkerStatus
from resilio.db.session import Database
from resilio.worker.contracts import (
    WorkerDetailResponse,
    WorkerRegistrationRequest,
    WorkerResponse,
    WorkerTaskResponse,
)


class WorkerCapacityConfigurationError(ValueError):
    """A reconnect attempts to shrink below currently active work."""


class WorkerRegistry:
    """Register stable worker IDs and expose operational snapshots."""

    def __init__(
        self,
        database: Database,
        *,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._database = database
        self._now = now or (lambda: datetime.now(UTC))

    async def register(self, request: WorkerRegistrationRequest) -> WorkerResponse:
        """Create a worker or reconnect its existing stable identity."""

        async with self._database.session() as session:
            async with session.begin():
                worker = await session.get(Worker, request.worker_id, with_for_update=True)
                now = self._now()
                if worker is None:
                    worker = Worker(
                        id=request.worker_id,
                        hostname=request.hostname,
                        status=WorkerStatus.ONLINE,
                        registered_at=now,
                        last_heartbeat_at=now,
                        capacity=request.capacity,
                        active_tasks=0,
                        completed_tasks=0,
                        failed_tasks=0,
                        metadata_=request.metadata,
                    )
                    session.add(worker)
                else:
                    if request.capacity < worker.active_tasks:
                        raise WorkerCapacityConfigurationError(
                            "Worker capacity cannot be lower than its active task count"
                        )
                    worker.hostname = request.hostname
                    worker.status = WorkerStatus.ONLINE
                    worker.last_heartbeat_at = now
                    worker.capacity = request.capacity
                    worker.metadata_ = request.metadata
                await session.flush()
                await session.refresh(worker)
            return self._response(worker)

    async def list_workers(self) -> list[WorkerResponse]:
        """Return workers in stable hostname/ID order."""

        async with self._database.session() as session:
            workers = (
                await session.scalars(select(Worker).order_by(Worker.hostname, Worker.id))
            ).all()
        return [self._response(worker) for worker in workers]

    async def get(self, worker_id: UUID) -> WorkerResponse | None:
        """Return one worker snapshot when registered."""

        async with self._database.session() as session:
            worker = await session.get(Worker, worker_id)
        return None if worker is None else self._response(worker)

    async def get_detail(self, worker_id: UUID) -> WorkerDetailResponse | None:
        """Return a worker and the tasks currently occupying its capacity."""

        async with self._database.session() as session:
            worker = await session.get(Worker, worker_id)
            if worker is None:
                return None
            task_runs = (
                await session.scalars(
                    select(TaskRun)
                    .where(
                        TaskRun.assigned_worker_id == worker_id,
                        TaskRun.status.in_([TaskStatus.RUNNING, TaskStatus.CANCEL_REQUESTED]),
                    )
                    .order_by(TaskRun.started_at, TaskRun.id)
                )
            ).all()
        return WorkerDetailResponse(
            **self._response(worker).model_dump(),
            current_tasks=[
                WorkerTaskResponse(
                    task_run_id=task.id,
                    workflow_run_id=task.workflow_run_id,
                    task_key=task.task_key,
                    status=task.status,
                    attempt_count=task.attempt_count,
                    lease_expires_at=task.lease_expires_at,
                )
                for task in task_runs
            ],
        )

    async def heartbeat(self, worker_id: UUID) -> WorkerResponse:
        """Refresh liveness for an online worker identity."""

        async with self._database.session() as session:
            async with session.begin():
                worker = await session.get(Worker, worker_id, with_for_update=True)
                if worker is None:
                    raise LookupError(f"Worker '{worker_id}' was not found")
                if worker.status != WorkerStatus.ONLINE:
                    raise RuntimeError(f"Worker '{worker_id}' is not online")
                now = self._now()
                worker.last_heartbeat_at = now
                await session.flush()
                await session.refresh(worker)
            return self._response(worker)

    @staticmethod
    def _response(worker: Worker) -> WorkerResponse:
        return WorkerResponse(
            id=worker.id,
            hostname=worker.hostname,
            status=worker.status,
            registered_at=worker.registered_at,
            last_heartbeat_at=worker.last_heartbeat_at,
            capacity=worker.capacity,
            active_tasks=worker.active_tasks,
            completed_tasks=worker.completed_tasks,
            failed_tasks=worker.failed_tasks,
            metadata=worker.metadata_,
        )
