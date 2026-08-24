"""Redis Streams task-delivery adapter."""

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import ResponseError
from redis.typing import EncodableT


@dataclass(frozen=True)
class TaskMessage:
    """One Redis delivery message; authority still requires a DB claim."""

    message_id: str
    task_run_id: UUID
    delivery_id: UUID | None = None
    trace_context: dict[str, str] | None = None


class RedisTaskQueue:
    """Publish and consume task IDs through one Redis consumer group."""

    def __init__(
        self,
        redis: Redis,
        *,
        stream: str = "resilio:tasks",
        group: str = "resilio-workers",
    ) -> None:
        self._redis = redis
        self.stream = stream
        self.group = group

    async def ensure_group(self) -> None:
        """Create the shared consumer group exactly once."""

        try:
            await self._redis.xgroup_create(
                name=self.stream,
                groupname=self.group,
                id="0",
                mkstream=True,
            )
        except ResponseError as error:
            if "BUSYGROUP" not in str(error):
                raise

    async def publish(
        self,
        task_run_id: UUID,
        *,
        delivery_id: UUID | None = None,
        trace_context: dict[str, str] | None = None,
    ) -> str:
        """Append a task notification and return its Redis message ID."""

        fields: dict[EncodableT, EncodableT] = {"task_run_id": str(task_run_id)}
        if delivery_id is not None:
            fields["delivery_id"] = str(delivery_id)
        for key in ("traceparent", "tracestate"):
            if trace_context and trace_context.get(key):
                fields[key] = trace_context[key]
        message_id = await self._redis.xadd(
            self.stream,
            fields,
        )
        return str(message_id)

    async def read(
        self,
        *,
        consumer: str,
        count: int,
        block_ms: int,
    ) -> list[TaskMessage]:
        """Read never-delivered messages for one group consumer."""

        response = await self._redis.xreadgroup(
            groupname=self.group,
            consumername=consumer,
            streams={self.stream: ">"},
            count=count,
            block=block_ms,
        )
        messages: list[TaskMessage] = []
        for _, entries in response:
            messages.extend(self._messages(entries))
        return messages

    async def claim_stale(
        self,
        *,
        consumer: str,
        count: int,
        min_idle_ms: int,
    ) -> list[TaskMessage]:
        """Transfer abandoned pending deliveries to a live consumer."""

        response = await self._redis.xautoclaim(
            name=self.stream,
            groupname=self.group,
            consumername=consumer,
            min_idle_time=min_idle_ms,
            start_id="0-0",
            count=count,
        )
        return self._messages(response[1])

    async def acknowledge(self, *message_ids: str) -> int:
        """Acknowledge messages only after authoritative handling commits."""

        if not message_ids:
            return 0
        acknowledged = await self._redis.xack(self.stream, self.group, *message_ids)
        return int(acknowledged)

    async def pending_count(self) -> int:
        """Return the number of delivered but unacknowledged messages."""

        summary = await self._redis.xpending(self.stream, self.group)
        return int(summary["pending"])

    @staticmethod
    def _messages(entries: Any) -> list[TaskMessage]:
        return [
            TaskMessage(
                message_id=str(message_id),
                task_run_id=UUID(str(fields["task_run_id"])),
                delivery_id=(UUID(str(fields["delivery_id"])) if "delivery_id" in fields else None),
                trace_context={
                    key: str(fields[key]) for key in ("traceparent", "tracestate") if key in fields
                },
            )
            for message_id, fields in entries
        ]
