import asyncio
import logging

from aio_pika.abc import AbstractExchange, AbstractIncomingMessage
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError

from monitoring_service.rabbitmq.publisher import publish_message

logger = logging.getLogger(__name__)
MAX_RETRY_PUBLISH_DELAY_SECONDS = 30


async def retry_or_send_to_dlq(
    message: AbstractIncomingMessage,
    retry_exchange: AbstractExchange,
    retry_routing_key: str,
    *,
    event_id: str,
    correlation_id: str,
    max_retry_attempts: int,
) -> None:
    retry_count = (message.headers or {}).get("x-retry-count", 0)
    if (
        not isinstance(retry_count, int)
        or isinstance(retry_count, bool)
        or retry_count < 0
    ):
        await message.reject(requeue=False)
        logger.error(
            "message.rejected_invalid_retry",
            extra={"event_id": event_id, "message_id": message.message_id},
        )
        return

    if retry_count >= max_retry_attempts:
        await message.reject(requeue=False)
        logger.error(
            "message.rejected_retry_exhausted",
            extra={"event_id": event_id, "retry_count": retry_count},
        )
        return

    next_retry_count = retry_count + 1
    try:
        delivery_channel = message.channel
    except ChannelInvalidStateError:
        return

    delay = 1
    while not delivery_channel.is_closed:
        try:
            await publish_message(
                exchange=retry_exchange,
                routing_key=retry_routing_key,
                body=message.body,
                message_id=event_id,
                correlation_id=correlation_id,
                headers={"x-retry-count": next_retry_count},
            )
        except (AMQPError, OSError, ChannelInvalidStateError) as error:
            if delivery_channel.is_closed:
                return
            logger.warning(
                "message.retry_publish_failed",
                extra={
                    "event_id": event_id,
                    "retry_delay_seconds": delay,
                    "error_type": type(error).__name__,
                },
            )
            await asyncio.sleep(delay)
            delay = min(delay * 2, MAX_RETRY_PUBLISH_DELAY_SECONDS)
            continue

        try:
            await message.ack()
        except ChannelInvalidStateError:
            return
        logger.warning(
            "message.retry_scheduled",
            extra={"event_id": event_id, "retry_count": next_retry_count},
        )
        return
