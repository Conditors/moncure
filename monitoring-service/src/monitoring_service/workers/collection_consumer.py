import logging

from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from pydantic import TypeAdapter, ValidationError
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as DatabaseTimeoutError

from monitoring_service.contracts.collection import CollectionCompletedV1
from monitoring_service.exceptions.domain_exceptions import ImportJobNotFoundError
from monitoring_service.rabbitmq.retry import retry_or_send_to_dlq
from monitoring_service.rabbitmq.topology.collections import (
    COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
)
from monitoring_service.services.product_import import ProductImportService

logger = logging.getLogger(__name__)
result_adapter = TypeAdapter[CollectionCompletedV1](CollectionCompletedV1)


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, (OSError, DatabaseTimeoutError)):
        return True
    if not isinstance(error, DBAPIError):
        return False
    sqlstate = getattr(error.orig, "sqlstate", "") or ""
    return (
        error.connection_invalidated
        or sqlstate.startswith("08")
        or sqlstate
        in {
            "40001",  # serialization failure
            "40P01",  # deadlock
            "55P03",  # lock unavailable
            "57P01",  # administrative shutdown
            "57P02",  # crash shutdown
            "57P03",  # database cannot accept connections yet
        }
    )


async def handle_collection_completed(
    message: AbstractIncomingMessage,
    *,
    service: ProductImportService,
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

    if event.job_kind != "IMPORT_JOB":
        logger.warning(
            "collection_result.unsupported_job_kind", extra={"job_id": event.job_id}
        )
        await message.reject(requeue=False)
        return

    try:
        await service.apply_collection_result(event)
    except ImportJobNotFoundError:
        logger.warning(
            "collection_result.job_not_found", extra={"job_id": event.job_id}
        )
        await message.reject(requeue=False)
    except Exception as error:
        if not _is_retryable(error):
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
