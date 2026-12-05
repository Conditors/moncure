import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from aio_pika.exceptions import AMQPError
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from monitoring_service.config import get_settings
from monitoring_service.contracts.collection import CollectionRequestedV1
from monitoring_service.db.models import (
    CollectionBatch,
    CollectionBatchStatus,
    CollectionJob,
    CompetitorOffer,
    Product,
    RabbitMqOutbox,
)
from monitoring_service.db.models.competitor_offer import CompetitorAvailabilityStatus
from monitoring_service.db.repositories.rabbitmq_outbox import RabbitMQOutboxRepository
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.topology.collections import (
    COLLECTION_REQUESTED_ROUTING_KEY,
    bind_collection_requested,
    declare_collection_requested_queue,
    declare_collections_exchange,
)
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
)
from monitoring_service.workers.rabbitmq_outbox import RabbitMqOutoxPublisher

pytestmark = pytest.mark.asyncio


async def seed_product(
    engine: AsyncEngine, *, active: int, inactive: int = 0
) -> tuple[UUID, UUID, dict[UUID, str]]:
    organization_id, product_id = uuid4(), uuid4()
    active_urls: dict[UUID, str] = {}
    async with AsyncSession(engine) as session, session.begin():
        session.add(
            Product(
                id=product_id,
                organization_id=organization_id,
                name="Target",
                price=Decimal("12.00"),
                currency="RUB",
            )
        )
        await session.flush()
        for index in range(active + inactive):
            offer_id = uuid4()
            url = f"https://example.com/{offer_id}"
            is_active = index < active
            session.add(
                CompetitorOffer(
                    id=offer_id,
                    organization_id=organization_id,
                    product_id=product_id,
                    name="Offer",
                    url=url,
                    normalized_url=url,
                    current_price=Decimal("10.00"),
                    currency="RUB",
                    availability_status=CompetitorAvailabilityStatus.AVAILABLE,
                    last_checked_at=datetime.now(UTC),
                    is_active=is_active,
                )
            )
            if is_active:
                active_urls[offer_id] = url
    return organization_id, product_id, active_urls


async def test_concurrent_starts_create_one_batch_and_three_commands(
    engine: AsyncEngine,
) -> None:
    organization_id, product_id, urls = await seed_product(engine, active=3, inactive=1)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    request_ids = (uuid4(), uuid4())

    results = await asyncio.gather(
        *(
            service.start_manual_update(organization_id, product_id, request_id)
            for request_id in request_ids
        )
    )

    assert {result.outcome for result in results} == {"created", "already_running"}
    assert results[0].batch_id == results[1].batch_id
    assert all(result.status == CollectionBatchStatus.PENDING for result in results)
    created_index = next(
        index for index, result in enumerate(results) if result.outcome == "created"
    )
    async with sessions() as reader:
        batch = (
            await reader.scalars(
                select(CollectionBatch).where(CollectionBatch.product_id == product_id)
            )
        ).one()
        assert batch.id == results[0].batch_id
        assert batch.request_id == request_ids[created_index]
        assert batch.total_jobs == 3
        jobs = (
            await reader.scalars(
                select(CollectionJob).where(CollectionJob.batch_id == batch.id)
            )
        ).all()
        events = (
            await reader.scalars(
                select(RabbitMqOutbox).where(
                    RabbitMqOutbox.aggregate_id.in_([job.id for job in jobs]),
                )
            )
        ).all()
        assert len(jobs) == len(events) == 3
        assert {job.competitor_offer_id for job in jobs} == urls.keys()
        by_job = {event.aggregate_id: event for event in events}
        for job in jobs:
            event = by_job[job.id]
            assert event.aggregate_type == "collection_job"
            assert event.event_type == COLLECTION_REQUESTED_ROUTING_KEY
            assert event.published_at is None
            assert event.payload == {
                "job_id": str(job.id),
                "job_kind": "COLLECTION_JOB",
                "url": urls[job.competitor_offer_id],
            }


async def test_no_active_offers_skips_batch_creation(engine: AsyncEngine) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=0, inactive=1)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))

    result = await service.start_manual_update(organization_id, product_id, uuid4())

    assert result.outcome == "no_active_offers"
    assert result.batch_id is None
    async with sessions() as reader:
        assert (
            await reader.scalar(
                select(CollectionBatch.id).where(
                    CollectionBatch.product_id == product_id
                )
            )
            is None
        )


async def test_outbox_insert_error_rolls_back_batch_and_jobs(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=2)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    original_add = RabbitMQOutboxRepository.add
    attempted_job_ids: list[UUID] = []

    def add_with_invalid_second_event(
        repository: RabbitMQOutboxRepository, event: RabbitMqOutbox
    ) -> None:
        attempted_job_ids.append(event.aggregate_id)
        if len(attempted_job_ids) == 2:
            event.schema_version = 0
        original_add(repository, event)

    monkeypatch.setattr(RabbitMQOutboxRepository, "add", add_with_invalid_second_event)

    with pytest.raises(IntegrityError, match="ck_rabbitmq_outbox_schema_version"):
        await service.start_manual_update(organization_id, product_id, uuid4())

    assert len(attempted_job_ids) == 2
    async with sessions() as reader:
        assert (
            await reader.scalar(
                select(CollectionBatch.id).where(
                    CollectionBatch.product_id == product_id
                )
            )
            is None
        )
        assert (
            await reader.scalar(
                select(CollectionJob.id).where(CollectionJob.product_id == product_id)
            )
            is None
        )
        assert (
            await reader.scalar(
                select(RabbitMqOutbox.event_id).where(
                    RabbitMqOutbox.aggregate_id.in_(attempted_job_ids),
                )
            )
            is None
        )


@pytest_asyncio.fixture
async def broker_engine() -> AsyncIterator[AsyncEngine]:
    database = os.getenv("MONITORING_TEST_RABBITMQ_POSTGRES_DB")
    if not database:
        pytest.skip(
            "Set MONITORING_TEST_RABBITMQ_POSTGRES_DB to a separate migrated disposable database"
        )
    if not database.startswith("monitoring_test_") or database == os.getenv(
        "MONITORING_TEST_POSTGRES_DB"
    ):
        pytest.fail(
            "The broker test needs a separate database prefixed with monitoring_test_"
        )
    settings = get_settings()
    if not settings.rabbitmq_vhost.startswith("monitoring_test_"):
        pytest.fail(
            "Set MONITORING_RABBITMQ_VHOST to an empty vhost prefixed with monitoring_test_"
        )
    engine = create_async_engine(settings.postgres_url.set(database=database))
    try:
        yield engine
    finally:
        await engine.dispose()


async def test_collector_commands_are_delivered_after_routing_is_restored(
    broker_engine: AsyncEngine,
) -> None:
    from monitoring_service.rabbitmq.connection import connect_rabbitmq, declare_channel

    organization_id, product_id, urls = await seed_product(broker_engine, active=3)
    sessions = async_sessionmaker(broker_engine)

    def create_uow() -> UnitOfWork:
        return UnitOfWork(sessions)

    result = await CompetitorPriceUpdateService(create_uow).start_manual_update(
        organization_id, product_id, uuid4()
    )
    async with sessions() as reader:
        jobs = (
            await reader.scalars(
                select(CollectionJob).where(CollectionJob.batch_id == result.batch_id)
            )
        ).all()
        expected_urls = {job.id: urls[job.competitor_offer_id] for job in jobs}
        pending_events = (
            await reader.scalars(
                select(RabbitMqOutbox).where(
                    RabbitMqOutbox.published_at.is_(None),
                )
            )
        ).all()
        assert len(expected_urls) == len(pending_events) == 3
        event_ids = {event.aggregate_id: event.event_id for event in pending_events}

    connection = await connect_rabbitmq()
    try:
        channel = await declare_channel(connection)
        exchange = await declare_collections_exchange(channel)
        publisher = RabbitMqOutoxPublisher(
            create_uow, {COLLECTION_REQUESTED_ROUTING_KEY: exchange}, batch_size=10
        )

        with pytest.raises(AMQPError):
            await publisher.publish_batch()
        async with sessions() as reader:
            assert set(
                (
                    await reader.scalars(
                        select(RabbitMqOutbox.event_id).where(
                            RabbitMqOutbox.published_at.is_(None),
                        )
                    )
                ).all()
            ) == set(event_ids.values())

        queue = await declare_collection_requested_queue(channel)
        await bind_collection_requested(exchange, queue)
        assert await publisher.publish_batch() == 3
        assert await publisher.publish_batch() == 0

        received_urls = {}
        for _ in jobs:
            message = await queue.get(timeout=5)
            assert message is not None
            payload = CollectionRequestedV1.model_validate_json(message.body)
            assert payload.job_kind == "COLLECTION_JOB"
            assert payload.message_id == event_ids[payload.job_id]
            assert message.message_id == str(payload.message_id)
            assert message.correlation_id == str(payload.job_id)
            received_urls[payload.job_id] = payload.url
            await message.ack()
        assert received_urls == expected_urls
        assert await queue.get(timeout=5, fail=False) is None
    finally:
        await connection.close()

    async with sessions() as reader:
        published_ids = (
            await reader.scalars(
                select(RabbitMqOutbox.event_id).where(
                    RabbitMqOutbox.published_at.is_not(None),
                    RabbitMqOutbox.event_id.in_(event_ids.values()),
                )
            )
        ).all()
        assert set(published_ids) == set(event_ids.values())
