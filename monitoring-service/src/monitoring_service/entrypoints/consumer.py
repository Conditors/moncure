import asyncio

from monitoring_service.rabbitmq.connection import (
    connect_rabbitmq, 
    declare_channel,
)
from monitoring_service.rabbitmq.topology.collections import (
    declare_collections_exchange,
    declare_completed_queue,
    bind_completed_queue,
    declare_collections_dlx,
    declare_collection_completed_dlq,
    bind_collection_completed_dlq,
    declare_collections_retry_exchange,
    declare_collection_completed_retry_queue,
    bind_collection_completed_retry_queue,
)

from monitoring_service.db.session import async_engine, async_session_factory


async def main() -> None:
    connection = await connect_rabbitmq()

    try:
        channel = await declare_channel(connection)
        await channel.set_qos(prefetch_count=1)

        collection_exchange = await declare_collections_exchange(channel)
        completed_queue = await declare_completed_queue(channel)
        await bind_completed_queue(collection_exchange, completed_queue)

        collection_dlx = await declare_collections_dlx(channel)
        completed_dlq = await declare_collection_completed_dlq(channel)
        await bind_collection_completed_dlq(collection_dlx, completed_dlq)

        collection_retry_exchange = await declare_collections_retry_exchange(channel)
        completed_retry = await declare_collection_completed_retry_queue(channel)
        await bind_collection_completed_retry_queue(collection_retry_exchange, completed_retry)
        
        #TODO реализовать consumer_callback
        consumer_callback = ()

        await completed_queue.consume(consumer_callback, no_ack=False)
        await asyncio.Future()

    finally:
        await connection.close()
        await async_engine.dispose()



if __name__ == "__main__":
    asyncio.run(main())