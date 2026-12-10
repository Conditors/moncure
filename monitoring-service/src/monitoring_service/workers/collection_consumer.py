import logging

from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from pydantic import TypeAdapter, ValidationError

from monitoring_service.contracts.collection import CollectionCompletedV1
from monitoring_service.db.errors import is_retryable_database_error
from monitoring_service.exceptions.domain_exceptions import CollectionBatchNotFoundError, CollectionJobNotFoundError, ImportJobNotFoundError
from monitoring_service.rabbitmq.retry import retry_or_send_to_dlq
from monitoring_service.rabbitmq.topology.collections import (
    COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
)
from monitoring_service.services.competitor_price_update import CompetitorPriceUpdateService
from monitoring_service.services.import_job import ImportJobService

logger = logging.getLogger(__name__)
result_adapter = TypeAdapter[CollectionCompletedV1](CollectionCompletedV1)


async def handle_collection_completed(
    message: AbstractIncomingMessage,
    *,
    import_service: ImportJobService,
    update_service: CompetitorPriceUpdateService,
    retry_exchange: AbstractExchange,
    max_retry_attempts: int,
) -> None:
    try:
        event = result_adapter.validate_json(message.body)
    except ValidationError as error:
        logger.warning(
            "collection_result.invalid_message",
            extra={
                "message_id": message.message_id,
                "validation_errors": error.error_count(),
            },
        )
        await message.reject(requeue=False)
        return

    try:
        if event.job_kind == "IMPORT_JOB":
            await import_service.apply_collection_result(event)
        else:
            await update_service.apply_collection_result(event)

    except (ImportJobNotFoundError, CollectionJobNotFoundError):
        logger.warning(
            "collection_result.job_not_found", extra={"job_id": event.job_id}
        )
        await message.reject(requeue=False)

    except CollectionBatchNotFoundError as error:
        logger.error(
            "collection_result.batch_not_found",
            extra={
                "job_id": event.job_id,
                "batch_id": error.batch_id,
            },
        )
        await message.reject(requeue=False)

    except Exception as error:
        if not is_retryable_database_error(error):
            logger.exception(
                "collection_result.processing_failed", extra={"job_id": event.job_id}
            )
            await message.reject(requeue=False)
            return
        await retry_or_send_to_dlq(
            message,
            retry_exchange,
            COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
            event_id=str(event.message_id),
            correlation_id=message.correlation_id or str(event.job_id),
            max_retry_attempts=max_retry_attempts,
        )
    else:
        await message.ack()
