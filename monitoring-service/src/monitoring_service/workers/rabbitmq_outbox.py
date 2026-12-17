import asyncio
import logging
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta

from aio_pika.abc import AbstractExchange
from aio_pika.exceptions import AMQPError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as DatabaseTimeoutError

from monitoring_service.config import get_settings
from monitoring_service.db.errors import is_retryable_database_error
from monitoring_service.db.models.collection_batches import CollectionBatchTriggerType
from monitoring_service.db.models.collection_jobs import CollectionJobStatus
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.outbox_payload import (
    OutboxSerializationError,
    serialize_outbox_event,
)
from monitoring_service.rabbitmq.publisher import publish_message

logger = logging.getLogger(__name__)


class RabbitMqOutoxPublisher:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        exchanges_by_event_type: Mapping[str, AbstractExchange],
        batch_size: int,
    ):
        self._uow_factory = uow_factory
        self._exchanges_by_event_type = exchanges_by_event_type
        self._batch_size = batch_size

        if batch_size <= 0:
            raise ValueError("batch_size must be positive")

    async def publish_batch(self) -> int:
        async with self._uow_factory() as work:
            events = await work.outbox.get_unpublished_batch(self._batch_size)
            collection_jobs = await work.collection_job.list_by_ids_with_batches({
                event.aggregate_id for event in events
                if event.event_type == "collection.requested"
                and event.aggregate_type == "collection_job"
            })
            published_count = 0
            for event in events:
                try:
                    body = serialize_outbox_event(event)
                except OutboxSerializationError as error:
                    event.failed_at = datetime.now(UTC)
                    event.failure_code = error.code
                    logger.error(
                        "outbox.event_failed",
                        extra={
                            "event_id": event.event_id,
                            "event_type": event.event_type,
                            "failure_code": error.code,
                        },
                    )
                    continue

                if event.event_type == "collection.requested" and event.aggregate_type == "collection_job":
                    job = collection_jobs.get(event.aggregate_id)
                    if job is not None and job.batch.trigger_type == CollectionBatchTriggerType.SCHEDULED:
                        now = datetime.now(UTC)
                        deadline = job.batch.created_at + timedelta(
                            seconds=get_settings().collection_batch_timeout_seconds
                        )
                        if job.status not in (
                            CollectionJobStatus.PENDING, CollectionJobStatus.PROCESSING
                        ) or now >= deadline:
                            event.failed_at = now
                            event.failure_code = "collection_expired"
                            continue

                exchange = self._exchanges_by_event_type.get(event.event_type)
                if exchange is None:
                    raise ValueError(
                        f"No RabbitMQ exchange configured for event type: {event.event_type}"
                    )
                try:
                    await publish_message(
                        exchange=exchange,
                        routing_key=event.event_type,
                        body=body,
                        message_id=str(event.event_id),
                        correlation_id=str(event.aggregate_id),
                    )
                except (OSError, AMQPError):
                    await work.commit()
                    raise

                await work.outbox.mark_published(event, datetime.now(UTC))
                published_count += 1
            await work.commit()

        return published_count


class RabbitMqOutboxWorker:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        batch_size: int,
        outbox_poll_interval_seconds: float,
        exchanges_by_event_type: Mapping[str, AbstractExchange],
    ):
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")
        if outbox_poll_interval_seconds <= 0:
            raise ValueError("outbox_poll_interval_seconds must be positive")

        self._uow_factory = uow_factory
        self._batch_size = batch_size
        self._outbox_poll_interval_seconds = outbox_poll_interval_seconds
        self._exchanges_by_event_type = dict(exchanges_by_event_type)

    async def run(self) -> None:
        publisher = RabbitMqOutoxPublisher(
            uow_factory=self._uow_factory,
            exchanges_by_event_type=self._exchanges_by_event_type,
            batch_size=self._batch_size,
        )
        while True:
            try:
                published_count = await publisher.publish_batch()

            except (OSError, AMQPError):
                await asyncio.sleep(self._outbox_poll_interval_seconds)
                continue
            except (DBAPIError, DatabaseTimeoutError) as error:
                if not is_retryable_database_error(error):
                    raise
                logger.warning("outbox.database_retry", exc_info=True)
                await asyncio.sleep(self._outbox_poll_interval_seconds)
                continue

            if published_count == 0:
                await asyncio.sleep(self._outbox_poll_interval_seconds)
