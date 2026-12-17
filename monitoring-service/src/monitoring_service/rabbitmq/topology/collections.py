"""Топология сбора. Подключение Collector описано в docs/integrations/setup/collector.md."""

from aio_pika.abc import (
    AbstractChannel, 
    AbstractExchange, 
    AbstractQueue, 
    ExchangeType
)

COLLECTION_EXCHANGE = "collections.commands"

COLLECTION_REQUESTED_QUEUE = "collector.collection.requested"
COLLECTION_REQUESTED_ROUTING_KEY = "collection.requested"

async def declare_collections_exchange(channel: AbstractChannel) -> AbstractExchange:
    return await channel.declare_exchange(COLLECTION_EXCHANGE, ExchangeType.DIRECT, durable=True, timeout=5)

async def declare_collection_requested_queue(channel: AbstractChannel) -> AbstractQueue:
    return await channel.declare_queue(COLLECTION_REQUESTED_QUEUE, durable=True)

async def bind_collection_requested(exchange: AbstractExchange, queue: AbstractQueue) -> None:
    await queue.bind(exchange, routing_key=COLLECTION_REQUESTED_ROUTING_KEY)


COLLECTION_COMPLETED_QUEUE = "monitoring.collection.completed"
COLLECTION_COMPLETED_ROUTING_KEY = "collection.completed"

COLLECTION_DLX = "collection.commands.dlx"
COLLECTION_COMPLETED_DLQ = "monitoring.collection.completed.dlq"
COLLECTION_COMPLETED_DLQ_ROUTING_KEY = "collection.completed.dead"

COLLECTION_RETRY_EXCHANGE = "collection.commands.retry"
COLLECTION_COMPLETED_RETRY_QUEUE = "monitoring.collection.completed.retry"
COLLECTION_COMPLETED_RETRY_ROUTING_KEY = "collection.completed.retry"
COLLECTION_COMPLETED_REDELIVERY_ROUTING_KEY = "collection.completed.redelivery"

async def declare_completed_queue(channel: AbstractChannel) -> AbstractQueue:
    return await channel.declare_queue(
        COLLECTION_COMPLETED_QUEUE, 
        durable=True,
        arguments={
            "x-dead-letter-exchange": COLLECTION_DLX,
            "x-dead-letter-routing-key": COLLECTION_COMPLETED_DLQ_ROUTING_KEY,
        },
    )

async def bind_completed_queue(exchange: AbstractExchange, queue: AbstractQueue) -> None:
    await queue.bind(exchange, routing_key=COLLECTION_COMPLETED_ROUTING_KEY)
    await queue.bind(exchange, routing_key=COLLECTION_COMPLETED_REDELIVERY_ROUTING_KEY)


async def declare_collections_dlx(channel: AbstractChannel) -> AbstractExchange:
    return await channel.declare_exchange(COLLECTION_DLX, ExchangeType.DIRECT, durable=True, timeout=5)

async def declare_collection_completed_dlq(channel: AbstractChannel) -> AbstractQueue:
    return await channel.declare_queue(COLLECTION_COMPLETED_DLQ, durable=True)

async def bind_collection_completed_dlq(exchange: AbstractExchange, queue: AbstractQueue) -> None:
    await queue.bind(exchange, routing_key=COLLECTION_COMPLETED_DLQ_ROUTING_KEY)



async def declare_collections_retry_exchange(channel: AbstractChannel) -> AbstractExchange:
    return await channel.declare_exchange(COLLECTION_RETRY_EXCHANGE, ExchangeType.DIRECT, durable=True, timeout=5)

async def declare_collection_completed_retry_queue(channel: AbstractChannel) -> AbstractQueue:
    return await channel.declare_queue(
        COLLECTION_COMPLETED_RETRY_QUEUE, 
        durable=True,
        arguments={
            "x-message-ttl": 5000,
            "x-dead-letter-exchange": COLLECTION_EXCHANGE,
            "x-dead-letter-routing-key": COLLECTION_COMPLETED_REDELIVERY_ROUTING_KEY,
        }
    )

async def bind_collection_completed_retry_queue(exchange: AbstractExchange, queue: AbstractQueue) -> None:
    await queue.bind(exchange, routing_key=COLLECTION_COMPLETED_RETRY_ROUTING_KEY)



