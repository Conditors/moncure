import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import AsyncMock, Mock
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
    CollectionBatchTriggerType,
    CollectionJob,
    CollectionJobStatus,
    CompetitorOffer,
    PriceObservation,
    Product,
    RabbitMqInbox,
    RabbitMqOutbox,
    SchedulerBreakerCondition,
)
from monitoring_service.db.models.competitor_offer import CompetitorAvailabilityStatus
from monitoring_service.db.repositories.rabbitmq_outbox import RabbitMQOutboxRepository
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import CollectionJobNotFoundError
from monitoring_service.rabbitmq.topology.collections import (
    COLLECTION_REQUESTED_ROUTING_KEY,
    bind_collection_requested,
    declare_collection_requested_queue,
    declare_collections_exchange,
)
from monitoring_service.refresh_schedule import calculate_next_refresh_at
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
)
from monitoring_service.services.outbox_recovery import (
    OutboxRecoveryError,
    requeue_failed_event,
)
from monitoring_service.workers.rabbitmq_outbox import RabbitMqOutoxPublisher
from tests.test_product_import_postgres import failure, success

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


async def start_due_product(
    engine: AsyncEngine, service: CompetitorPriceUpdateService, now: datetime, *, jobs: int
) -> UUID:
    organization_id, product_id, _ = await seed_product(engine, active=jobs)
    async with AsyncSession(engine) as session, session.begin():
        product = await session.get(Product, product_id)
        assert product is not None
        product.next_refresh_at = now - timedelta(hours=1)
    result = await service.start_scheduled_update(
        organization_id, product_id, uuid4(), now, jobs
    )
    assert result.outcome == "created" and result.batch_id is not None
    return result.batch_id


@pytest.mark.parametrize("timeout_probe", [False, True])
async def test_breaker_opens_and_only_the_probe_decides_recovery(
    engine: AsyncEngine, timeout_probe: bool
) -> None:
    sessions = async_sessionmaker(engine)

    def create_uow() -> UnitOfWork:
        return UnitOfWork(sessions)

    timeout = timedelta(seconds=get_settings().collection_batch_timeout_seconds)
    cooldown = timedelta(seconds=get_settings().breaker_condition_change_interval_seconds)
    service = CompetitorPriceUpdateService(create_uow, batch_timeout=timeout)
    now = datetime.now(UTC)
    closed = SchedulerBreakerCondition.CLOSED

    try:
        other_id = await start_due_product(engine, service, now, jobs=1)
        expired_id = await start_due_product(engine, service, now, jobs=3)
        async with sessions.begin() as writer:
            batch = await writer.get(CollectionBatch, expired_id)
            assert batch is not None
            batch.created_at = now - timeout
        assert await service.expire_batch(expired_id)

        async with create_uow() as work:
            breaker = await work.breaker.get_for_update()
            assert breaker.condition == SchedulerBreakerCondition.OPEN
            eligible_at = breaker.updated_at + cooldown
        assert not await service.allow_probe_if_due(now=eligible_at - timedelta(seconds=1))
        grants = await asyncio.gather(*(service.allow_probe_if_due(now=eligible_at) for _ in range(2)))
        assert sorted(grants) == [False, True]

        probe_id = await start_due_product(engine, service, now, jobs=1)
        async with sessions.begin() as writer:
            other_job = await writer.scalar(select(CollectionJob.id).where(CollectionJob.batch_id == other_id))
            probe_job = await writer.scalar(select(CollectionJob.id).where(CollectionJob.batch_id == probe_id))
            probe = await writer.get(CollectionBatch, probe_id)
            assert probe is not None
            if timeout_probe:
                probe.created_at = now - timeout
        assert other_job is not None and probe_job is not None
        assert await service.apply_collection_result(success(other_job).model_copy(update={"job_kind": "COLLECTION_JOB"}))
        async with create_uow() as work:
            breaker = await work.breaker.get_for_update()
            assert breaker.condition == SchedulerBreakerCondition.PROBE_RUNNING
            assert breaker.probe_batch_id == probe_id

        if timeout_probe:
            assert await service.expire_batch(probe_id)
        else:
            event = failure(probe_job).model_copy(update={"job_kind": "COLLECTION_JOB"})
            assert await service.apply_collection_result(event)
        async with create_uow() as work:
            breaker = await work.breaker.get_for_update()
            expected = SchedulerBreakerCondition.OPEN if timeout_probe else closed
            assert breaker.condition == expected
            assert breaker.probe_batch_id is None
    finally:
        async with create_uow() as work:
            breaker = await work.breaker.get_for_update()
            breaker.condition = closed
            breaker.probe_batch_id = None
            await work.commit()


async def test_outbox_skips_expired_scheduled_commands_and_keeps_publishing(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(engine)

    def create_uow() -> UnitOfWork:
        return UnitOfWork(sessions)

    service = CompetitorPriceUpdateService(create_uow)
    now = datetime.now(UTC)
    expired_id = await start_due_product(engine, service, now, jobs=1)
    active_id = await start_due_product(engine, service, now, jobs=1)
    async with sessions.begin() as writer:
        batch = await writer.get(CollectionBatch, expired_id)
        assert batch is not None
        batch.created_at = now - timedelta(seconds=get_settings().collection_batch_timeout_seconds)
        events = (await writer.execute(
            select(CollectionJob.batch_id, RabbitMqOutbox)
            .join(CollectionJob, CollectionJob.id == RabbitMqOutbox.aggregate_id)
            .where(CollectionJob.batch_id.in_([expired_id, active_id]))
        )).all()
        event_ids = {batch_id: event.event_id for batch_id, event in events}
        for batch_id, event in events:
            event.occurred_at = datetime(1999, 1, 1 if batch_id == expired_id else 2, tzinfo=UTC)

    publish = AsyncMock()
    monkeypatch.setattr("monitoring_service.workers.rabbitmq_outbox.publish_message", publish)
    publisher = RabbitMqOutoxPublisher(create_uow, {"collection.requested": Mock()}, batch_size=2)
    assert await publisher.publish_batch() == 1
    assert publish.await_args is not None
    assert publish.await_args.kwargs["message_id"] == str(event_ids[active_id])
    async with sessions() as reader:
        expired = await reader.get(RabbitMqOutbox, event_ids[expired_id])
        assert expired is not None and expired.published_at is None
        assert expired.failed_at is not None and expired.failure_code == "collection_expired"
    with pytest.raises(OutboxRecoveryError, match="collection_expired"):
        await requeue_failed_event(create_uow, event_ids[expired_id])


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


@pytest.mark.parametrize(("minutes_from_slot", "days_until_slot"), [(-60, 0), (-10, 1), (10, 1)])
async def test_scheduled_start_preserves_daily_slot_after_downtime(
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    minutes_from_slot: int,
    days_until_slot: int,
) -> None:
    monkeypatch.setattr(get_settings(), "scheduled_refresh_min_interval_seconds", 3600)
    organization_id, product_id, _ = await seed_product(engine, active=4)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    slot = calculate_next_refresh_at(
        organization_id, product_id, datetime(2026, 12, 12, tzinfo=UTC)
    )
    now = slot + timedelta(minutes=minutes_from_slot)
    overdue_slot = slot - timedelta(days=3)
    async with sessions.begin() as writer:
        product = await writer.get(Product, product_id)
        assert product is not None
        product.next_refresh_at = overdue_slot

    deferred = await service.start_scheduled_update(
        organization_id, product_id, uuid4(), now=now, available_jobs=3
    )
    assert deferred.outcome == "insufficient_budget"
    assert deferred.required_jobs == 4
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None and product.next_refresh_at == overdue_slot
        assert await reader.scalar(
            select(CollectionBatch.id).where(CollectionBatch.product_id == product_id)
        ) is None

    started = await service.start_scheduled_update(
        organization_id, product_id, uuid4(), now=now, available_jobs=4
    )
    assert started.outcome == "created"
    assert started.required_jobs == 4 and started.batch_id is not None
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None
        assert product.next_refresh_at == slot + timedelta(days=days_until_slot)
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None and batch.trigger_type == CollectionBatchTriggerType.SCHEDULED
        job_ids = (
            await reader.scalars(
                select(CollectionJob.id).where(CollectionJob.batch_id == started.batch_id)
            )
        ).all()
        events = (
            await reader.scalars(
                select(RabbitMqOutbox).where(RabbitMqOutbox.aggregate_id.in_(job_ids))
            )
        ).all()
        assert len(job_ids) == len(events) == 4


@pytest.mark.parametrize(
    ("minutes_before_slot", "status", "advance"),
    [
        (-5, CollectionBatchStatus.COMPLETED, True),
        (10, CollectionBatchStatus.COMPLETED, True),
        (60, CollectionBatchStatus.COMPLETED, False),
        (120, CollectionBatchStatus.COMPLETED, False),
        (-5, CollectionBatchStatus.PARTIAL, False),
        (-5, CollectionBatchStatus.FAILED, False),
    ],
)
async def test_manual_completion_advances_only_due_or_near_schedule(
    engine: AsyncEngine,
    monkeypatch: pytest.MonkeyPatch,
    minutes_before_slot: int,
    status: CollectionBatchStatus,
    advance: bool,
) -> None:
    monkeypatch.setattr(get_settings(), "scheduled_refresh_min_interval_seconds", 3600)
    organization_id, product_id, _ = await seed_product(engine, active=2)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    slot = calculate_next_refresh_at(organization_id, product_id, datetime.now(UTC))
    completion = slot - timedelta(minutes=minutes_before_slot)

    class FixedClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return completion.astimezone(tz)

    monkeypatch.setattr("monitoring_service.services.competitor_price_update.datetime", FixedClock)
    async with sessions.begin() as writer:
        product = await writer.get(Product, product_id)
        assert product is not None
        product.next_refresh_at = slot

    started = await service.start_manual_update(organization_id, product_id, uuid4())
    assert started.batch_id is not None
    async with sessions() as reader:
        job_ids = (await reader.scalars(
            select(CollectionJob.id).where(CollectionJob.batch_id == started.batch_id)
        )).all()
    for index, job_id in enumerate(job_ids):
        if status == CollectionBatchStatus.FAILED or (status == CollectionBatchStatus.PARTIAL and index == 0):
            result = failure(job_id)
        else:
            result = success(job_id)
        assert await service.apply_collection_result(result.model_copy(update={"job_kind": "COLLECTION_JOB"}))

    async with sessions() as reader:
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None and batch.status == status
        assert batch.completed_at == completion
        product = await reader.get(Product, product_id)
        assert product is not None
        assert product.next_refresh_at == (slot + timedelta(days=1) if advance else slot)


async def test_unfinished_scheduled_job_count_releases_slots_per_result(engine: AsyncEngine) -> None:
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))

    async def count_unfinished() -> int:
        async with UnitOfWork(sessions) as work:
            return await work.collection_batches.count_unfinished_scheduled_jobs()

    baseline = await count_unfinished()
    scheduled_id = await start_due_product(engine, service, datetime.now(UTC), jobs=3)
    organization_id, product_id, _ = await seed_product(engine, active=2)
    manual = await service.start_manual_update(organization_id, product_id, uuid4())
    assert manual.batch_id is not None
    assert await count_unfinished() == baseline + 3

    async with sessions() as reader:
        job_ids = (await reader.scalars(
            select(CollectionJob.id).where(CollectionJob.batch_id == scheduled_id)
        )).all()
    for index, job_id in enumerate(job_ids):
        result = failure(job_id) if index == 1 else success(job_id)
        assert await service.apply_collection_result(result.model_copy(update={"job_kind": "COLLECTION_JOB"}))
        assert await count_unfinished() == baseline + 2 - index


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


async def test_result_updates_progress_and_stages_availability_until_finalization(
    engine: AsyncEngine,
) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=3)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    started = await service.start_manual_update(organization_id, product_id, uuid4())
    assert started.batch_id is not None
    async with sessions() as reader:
        job_ids = (
            await reader.scalars(
                select(CollectionJob.id).where(
                    CollectionJob.batch_id == started.batch_id
                )
            )
        ).all()

    out_of_stock = success(
        job_ids[0], currency=None, availability="OUT_OF_STOCK"
    ).model_copy(update={"job_kind": "COLLECTION_JOB"})
    duplicate = out_of_stock.model_copy(update={"message_id": uuid4()})
    outcomes = await asyncio.gather(
        service.apply_collection_result(out_of_stock),
        service.apply_collection_result(duplicate),
    )
    assert sorted(outcomes) == [False, True]

    failed = failure(job_ids[1]).model_copy(update={"job_kind": "COLLECTION_JOB"})
    assert await service.apply_collection_result(failed)

    async with sessions() as reader:
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None
        assert (batch.completed_jobs, batch.succeeded_jobs, batch.failed_jobs) == (
            2,
            1,
            1,
        )
        checked = await reader.get(CollectionJob, job_ids[0])
        assert checked is not None and checked.status == CollectionJobStatus.COMPLETED
        assert checked.result_data == out_of_stock.data.model_dump(mode="json")
        assert checked.completed_at == out_of_stock.completed_at
        offer = await reader.get(CompetitorOffer, checked.competitor_offer_id)
        assert offer is not None
        assert offer.availability_status == CompetitorAvailabilityStatus.AVAILABLE
        rejected = await reader.get(CollectionJob, job_ids[1])
        assert rejected is not None and rejected.status == CollectionJobStatus.FAILED
        assert rejected.error_code == failed.error.code
        assert rejected.completed_at == failed.completed_at


async def test_finalization_applies_successful_results_and_records_observations(
    engine: AsyncEngine,
) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=4)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    started = await service.start_manual_update(organization_id, product_id, uuid4())
    assert started.batch_id is not None
    async with sessions() as reader:
        job_ids = (
            await reader.scalars(
                select(CollectionJob.id).where(
                    CollectionJob.batch_id == started.batch_id
                )
            )
        ).all()

    lower_price = success(job_ids[0])
    lower_price = lower_price.model_copy(
        update={
            "job_kind": "COLLECTION_JOB",
            "data": lower_price.data.model_copy(update={"price": Decimal("9.00")}),
        }
    )
    out_of_stock = success(
        job_ids[1], currency=None, availability="OUT_OF_STOCK"
    ).model_copy(update={"job_kind": "COLLECTION_JOB"})
    unchanged = success(job_ids[2]).model_copy(update={"job_kind": "COLLECTION_JOB"})
    failed = failure(job_ids[3]).model_copy(update={"job_kind": "COLLECTION_JOB"})

    for result in (lower_price, out_of_stock, failed, unchanged):
        assert await service.apply_collection_result(result)

    async with sessions() as reader:
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None and batch.changed_jobs == 2
        observations = (
            await reader.scalars(
                select(PriceObservation).where(
                    PriceObservation.collection_job_id.in_(job_ids),
                )
            )
        ).all()
        by_job = {
            observation.collection_job_id: observation for observation in observations
        }
        assert set(by_job) == {
            lower_price.job_id,
            out_of_stock.job_id,
            unchanged.job_id,
        }

        for result, expected_price, availability, expected_version, changed in (
            (
                lower_price,
                Decimal("9.00"),
                CompetitorAvailabilityStatus.AVAILABLE,
                2,
                True,
            ),
            (
                out_of_stock,
                Decimal("10.00"),
                CompetitorAvailabilityStatus.OUT_OF_STOCK,
                1,
                True,
            ),
            (
                unchanged,
                Decimal("10.00"),
                CompetitorAvailabilityStatus.AVAILABLE,
                1,
                False,
            ),
        ):
            job = await reader.get(CollectionJob, result.job_id)
            assert job is not None and job.data_changed is changed
            offer = await reader.get(CompetitorOffer, job.competitor_offer_id)
            assert offer is not None
            assert offer.current_price == expected_price
            assert offer.current_price_version == expected_version
            assert offer.availability_status == availability
            assert offer.last_checked_at == result.completed_at

            observation = by_job[result.job_id]
            assert observation.competitor_offer_id == offer.id
            assert observation.price == result.data.price
            assert observation.currency == result.data.currency
            assert observation.price_version == expected_version
            assert observation.availability_status == availability
            assert observation.observed_at == result.completed_at


async def test_unknown_collection_job_rolls_back_inbox(engine: AsyncEngine) -> None:
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    event = success(uuid4()).model_copy(update={"job_kind": "COLLECTION_JOB"})

    with pytest.raises(CollectionJobNotFoundError) as raised:
        await service.apply_collection_result(event)

    assert raised.value.job_id == event.job_id
    async with sessions() as reader:
        assert await reader.get(RabbitMqInbox, event.message_id) is None


async def test_expire_batch_closes_unfinished_jobs_at_deadline(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=2)
    sessions = async_sessionmaker(engine)
    timeout = timedelta(minutes=10)
    service = CompetitorPriceUpdateService(
        lambda: UnitOfWork(sessions), batch_timeout=timeout
    )
    started = await service.start_manual_update(organization_id, product_id, uuid4())
    assert started.batch_id is not None

    created_at = datetime(2026, 12, 7, 12, tzinfo=UTC)
    deadline = created_at + timeout
    async with sessions.begin() as writer:
        batch = await writer.get(CollectionBatch, started.batch_id)
        assert batch is not None
        batch.created_at = created_at
        job_ids = (
            await writer.scalars(
                select(CollectionJob.id).where(CollectionJob.batch_id == batch.id)
            )
        ).all()

    result = success(job_ids[0]).model_copy(update={"job_kind": "COLLECTION_JOB"})
    assert await service.apply_collection_result(result)
    clock = Mock()
    clock.now.side_effect = [deadline - timedelta(seconds=1), deadline]
    monkeypatch.setattr(
        "monitoring_service.services.competitor_price_update.datetime", clock
    )
    finalize = AsyncMock()
    monkeypatch.setattr(service, "_finalize_batch", finalize)

    assert not await service.expire_batch(started.batch_id)
    finalize.assert_not_awaited()
    async with sessions() as reader:
        waiting = await reader.get(CollectionJob, job_ids[1])
        assert waiting is not None and waiting.status == CollectionJobStatus.PENDING

    assert await service.expire_batch(started.batch_id)
    finalize.assert_awaited_once()
    async with sessions() as reader:
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None
        assert (batch.completed_jobs, batch.succeeded_jobs, batch.failed_jobs) == (
            2,
            1,
            1,
        )
        checked = await reader.get(CollectionJob, job_ids[0])
        assert checked is not None and checked.status == CollectionJobStatus.COMPLETED
        expired = await reader.get(CollectionJob, job_ids[1])
        assert expired is not None and expired.status == CollectionJobStatus.FAILED
        assert expired.error_code == "collection_timeout"
        assert expired.completed_at == deadline


async def test_expiration_sweep_closes_batch_without_collector_result(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    organization_id, product_id, _ = await seed_product(engine, active=1)
    sessions = async_sessionmaker(engine)
    timeout = timedelta(minutes=10)
    service = CompetitorPriceUpdateService(
        lambda: UnitOfWork(sessions), batch_timeout=timeout
    )
    started = await service.start_manual_update(organization_id, product_id, uuid4())
    assert started.batch_id is not None

    created_at = datetime(2000, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        batch = await writer.get(CollectionBatch, started.batch_id)
        assert batch is not None
        batch.created_at = created_at

    clock = Mock()
    clock.now.return_value = created_at + timeout - timedelta(seconds=1)
    monkeypatch.setattr(
        "monitoring_service.services.competitor_price_update.datetime", clock
    )
    assert await service.expire_stale_batches(limit=1) == 0

    clock.now.return_value = created_at + timeout
    assert await service.expire_stale_batches(limit=1) == 1
    assert await service.expire_stale_batches(limit=1) == 0

    async with sessions() as reader:
        batch = await reader.get(CollectionBatch, started.batch_id)
        assert batch is not None and batch.status == CollectionBatchStatus.FAILED
        assert (batch.completed_jobs, batch.failed_jobs) == (1, 1)
        job = (
            await reader.scalars(
                select(CollectionJob).where(CollectionJob.batch_id == started.batch_id)
            )
        ).one()
        assert job.status == CollectionJobStatus.FAILED
        assert job.error_code == "collection_timeout"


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


async def test_retry_publish_waits_for_rabbitmq_binding(
    broker_engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    from monitoring_service.rabbitmq import retry
    from monitoring_service.rabbitmq.connection import connect_rabbitmq, declare_channel
    from monitoring_service.rabbitmq.publisher import publish_message
    from monitoring_service.rabbitmq.topology.collections import (
        COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
        declare_collections_retry_exchange,
    )

    connection = await connect_rabbitmq()
    async with connection:
        channel = await declare_channel(connection)
        incoming = await channel.declare_queue(exclusive=True)
        retry_queue = await channel.declare_queue(exclusive=True)
        retry_exchange = await declare_collections_retry_exchange(channel)
        event_id = str(uuid4())
        body = b"collector result"
        await publish_message(
            exchange=channel.default_exchange,
            routing_key=incoming.name,
            body=body,
            message_id=event_id,
            correlation_id=event_id,
            headers={"x-retry-count": 2},
        )
        original = await incoming.get(timeout=5)
        assert original is not None

        async def restore_binding(_: int) -> None:
            assert not original.processed
            await retry_queue.bind(
                retry_exchange, routing_key=COLLECTION_COMPLETED_RETRY_ROUTING_KEY
            )

        sleep = AsyncMock(side_effect=restore_binding)
        monkeypatch.setattr(retry, "asyncio", Mock(sleep=sleep))
        async with asyncio.timeout(10):
            await retry.retry_or_send_to_dlq(
                original,
                retry_exchange,
                COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
                event_id=event_id,
                correlation_id=event_id,
                max_retry_attempts=3,
            )

        sleep.assert_awaited_once_with(1)
        assert original.processed
        redelivery = await retry_queue.get(timeout=5)
        assert redelivery is not None
        assert redelivery.body == body and redelivery.message_id == event_id
        assert redelivery.headers["x-retry-count"] == 3
        await redelivery.ack()
        assert await incoming.get(timeout=5, fail=False) is None
        assert await retry_queue.get(timeout=5, fail=False) is None
