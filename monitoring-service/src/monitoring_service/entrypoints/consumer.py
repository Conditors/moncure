import asyncio
import logging
from datetime import UTC, datetime, timedelta
from functools import partial

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as DatabaseTimeoutError

from monitoring_service.config import get_settings
from monitoring_service.db.errors import is_retryable_database_error
from monitoring_service.db.session import async_engine, async_session_factory
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.connection import connect_rabbitmq, declare_channel
from monitoring_service.rabbitmq.topology.collections import (
    bind_collection_completed_dlq,
    bind_collection_completed_retry_queue,
    bind_completed_queue,
    declare_collection_completed_dlq,
    declare_collection_completed_retry_queue,
    declare_collections_dlx,
    declare_collections_exchange,
    declare_collections_retry_exchange,
    declare_completed_queue,
)
from monitoring_service.services.product_import import ProductImportService
from monitoring_service.workers.collection_consumer import handle_collection_completed

logger = logging.getLogger(__name__)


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
        service = ProductImportService(lambda: UnitOfWork(async_session_factory))
        consumer_callback = partial(
            handle_collection_completed,
            service=service,
            retry_exchange=collection_retry_exchange,
            max_retry_attempts=get_settings().max_retry_attempts,
        )

        await completed_queue.consume(consumer_callback, no_ack=False)
        import_timeout = timedelta(seconds=get_settings().import_collection_timeout_seconds)
        while True:
            try:
                await service.expire_stale_imports(
                    older_than=datetime.now(UTC) - import_timeout, limit=100
                )
            except (DBAPIError, DatabaseTimeoutError, OSError) as error:
                if not is_retryable_database_error(error):
                    raise
                logger.warning("import.expiration_retry", exc_info=True)
            await asyncio.sleep(10)

    finally:
        await connection.close()
        await async_engine.dispose()


if __name__ == "__main__":
    asyncio.run(main())
