import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker

from monitoring_service.config import Settings, get_settings
from monitoring_service.db.models import (
    CollectionBatch,
    CollectionBatchTriggerType,
    CollectionJob,
    Product,
    ScheduleBreaker,
    SchedulerBreakerCondition,
)
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.entrypoints import scheduler as scheduler_entrypoint
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
    StartScheduleUpdateResult,
)
from monitoring_service.services.scheduled_refresh import ScheduledRefreshService
from tests.test_competitor_price_update_postgres import seed_product

pytestmark = pytest.mark.asyncio


def make_scheduler(monkeypatch, *, sizes, unfinished=0, pass_limit=60, total_limit=100):
    settings = get_settings()
    monkeypatch.setattr(settings, "max_scheduler_limit", pass_limit)
    monkeypatch.setattr(settings, "max_unfinished_collection_job_limit", total_limit)
    monkeypatch.setattr(settings, "scheduler_product_fetch_limit", 100)
    products = [(uuid4(), uuid4()) for _ in sizes]
    costs = {
        product_id: size for (_, product_id), size in zip(products, sizes, strict=True)
    }
    work = SimpleNamespace(
        collection_batches=SimpleNamespace(
            count_unfinished_scheduled_jobs=AsyncMock(return_value=unfinished)
        ),
        products=SimpleNamespace(
            list_products_for_refresh=AsyncMock(return_value=products)
        ),
    )

    @asynccontextmanager
    async def uow():
        yield work

    async def start_scheduled_update(**kwargs):
        size = costs[kwargs["product_id"]]
        if size > kwargs["available_jobs"]:
            return StartScheduleUpdateResult(
                outcome="insufficient_budget", required_jobs=size
            )
        return StartScheduleUpdateResult(
            outcome="created", batch_id=uuid4(), required_jobs=size
        )

    service = SimpleNamespace(
        allow_probe_if_due=AsyncMock(return_value=False),
        start_scheduled_update=AsyncMock(side_effect=start_scheduled_update),
    )
    return ScheduledRefreshService(uow, service), service, work, products


async def test_pass_reduces_both_budgets_after_each_created_batch(monkeypatch):
    scheduler, service, work, products = make_scheduler(
        monkeypatch, sizes=[10, 8, 7], unfinished=75
    )
    await scheduler.run_once()

    calls = service.start_scheduled_update.await_args_list
    assert [call.kwargs["product_id"] for call in calls] == [
        product_id for _, product_id in products
    ]
    assert [call.kwargs["available_jobs"] for call in calls] == [25, 15, 7]
    assert len({call.kwargs["request_id"] for call in calls}) == 3
    assert all(call.kwargs["now"] == calls[0].kwargs["now"] for call in calls)
    work.collection_batches.count_unfinished_scheduled_jobs.assert_awaited_once()
    service.allow_probe_if_due.assert_awaited_once()


async def test_full_unfinished_limit_skips_product_selection(monkeypatch):
    scheduler, service, work, _ = make_scheduler(monkeypatch, sizes=[1], unfinished=100)
    await scheduler.run_once()
    work.products.list_products_for_refresh.assert_not_awaited()
    service.start_scheduled_update.assert_not_awaited()


async def test_pass_looks_at_five_products_after_first_deferred_batch(monkeypatch):
    scheduler, service, _, products = make_scheduler(
        monkeypatch, sizes=[8, 5, 6, 5, 5, 5, 5, 1], pass_limit=10, total_limit=100
    )
    await scheduler.run_once()
    calls = service.start_scheduled_update.await_args_list
    assert [call.kwargs["product_id"] for call in calls] == [
        product_id for _, product_id in products[:7]
    ]
    assert [call.kwargs["available_jobs"] for call in calls] == [10, 2, 2, 2, 2, 2, 2]


async def test_unfinished_capacity_stops_pass_to_allow_large_batch_to_fit(monkeypatch):
    scheduler, service, _, products = make_scheduler(
        monkeypatch, sizes=[20, 1], unfinished=85
    )
    await scheduler.run_once()
    calls = service.start_scheduled_update.await_args_list
    assert len(calls) == 1
    assert calls[0].kwargs["product_id"] == products[0][1]
    assert calls[0].kwargs["available_jobs"] == 15


async def test_batch_larger_than_full_limit_does_not_block_following_products(
    monkeypatch,
):
    scheduler, service, _, products = make_scheduler(monkeypatch, sizes=[61, 2])
    await scheduler.run_once()
    assert [
        call.kwargs["product_id"]
        for call in service.start_scheduled_update.await_args_list
    ] == [product_id for _, product_id in products]


async def test_batch_larger_than_full_unfinished_limit_is_skipped(monkeypatch):
    scheduler, service, _, products = make_scheduler(
        monkeypatch, sizes=[11, 2], pass_limit=20, total_limit=10
    )
    await scheduler.run_once()
    assert [
        call.kwargs["product_id"]
        for call in service.start_scheduled_update.await_args_list
    ] == [product_id for _, product_id in products]


async def test_small_batch_fits_after_deferred_batch_and_large_batch_retries(
    monkeypatch,
):
    scheduler, service, work, products = make_scheduler(
        monkeypatch, sizes=[8, 5, 1, 5, 5, 5, 5, 1], pass_limit=10, total_limit=100
    )
    await scheduler.run_once()
    calls = service.start_scheduled_update.await_args_list
    assert [call.kwargs["product_id"] for call in calls] == [
        product_id for _, product_id in products[:7]
    ]
    assert [call.kwargs["available_jobs"] for call in calls] == [10, 2, 2, 1, 1, 1, 1]

    # The repository returns the oldest deferred product first on the next pass.
    work.products.list_products_for_refresh.return_value = [products[1]]
    work.collection_batches.count_unfinished_scheduled_jobs.return_value = 9
    service.start_scheduled_update.reset_mock()
    await scheduler.run_once()
    assert service.start_scheduled_update.await_count == 1
    assert (
        service.start_scheduled_update.await_args.kwargs["product_id"] == products[1][1]
    )
    assert service.start_scheduled_update.await_args.kwargs["available_jobs"] == 10


async def test_exact_budget_exhaustion_stops_before_next_product(monkeypatch):
    scheduler, service, _, products = make_scheduler(
        monkeypatch, sizes=[4, 6, 1], pass_limit=10
    )
    await scheduler.run_once()
    assert [
        call.kwargs["product_id"]
        for call in service.start_scheduled_update.await_args_list
    ] == [product_id for _, product_id in products[:2]]


@pytest.mark.parametrize(
    "outcome", ["not_due", "already_running", "no_active_offers", "breaker_blocked"]
)
async def test_non_created_outcomes_preserve_budget_and_breaker_stops_pass(
    monkeypatch, outcome
):
    scheduler, service, _, _ = make_scheduler(monkeypatch, sizes=[1, 2])
    service.start_scheduled_update.side_effect = [
        StartScheduleUpdateResult(outcome=outcome),
        StartScheduleUpdateResult(outcome="created", batch_id=uuid4(), required_jobs=2),
    ]
    await scheduler.run_once()
    calls = service.start_scheduled_update.await_args_list
    assert len(calls) == (1 if outcome == "breaker_blocked" else 2)
    assert all(call.kwargs["available_jobs"] == 60 for call in calls)


async def test_selection_excludes_active_batches_and_future_products(engine):
    due_org, due_id, _ = await seed_product(engine, active=1)
    busy_org, busy_id, _ = await seed_product(engine, active=1)
    future_org, future_id, _ = await seed_product(engine, active=1)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    now = datetime.now(UTC)
    async with sessions.begin() as writer:
        for product_id, due_at in (
            (due_id, now - timedelta(minutes=3)),
            (busy_id, now - timedelta(minutes=2)),
            (future_id, now + timedelta(hours=1)),
        ):
            product = await writer.get(Product, product_id)
            assert product is not None
            product.next_refresh_at = due_at

    started = await service.start_manual_update(busy_org, busy_id, uuid4())
    assert started.outcome == "created"
    async with UnitOfWork(sessions) as work:
        selected = await work.products.list_products_for_refresh(
            now=now, limit=10000, max_batch_jobs=50
        )
    assert (due_org, due_id) in selected
    assert (busy_org, busy_id) not in selected
    assert (future_org, future_id) not in selected


async def test_selection_orders_oldest_first_then_id_and_applies_limit(engine):
    products = [await seed_product(engine, active=1) for _ in range(4)]
    sessions = async_sessionmaker(engine)
    now = datetime.now(UTC)
    oldest = datetime(1900, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        for (_, product_id, _), due_at in zip(
            products, [oldest, oldest, oldest + timedelta(days=1), None], strict=True
        ):
            product = await writer.get(Product, product_id)
            assert product is not None
            product.next_refresh_at = due_at

    expected = sorted((org, product_id) for org, product_id, _ in products[:2])
    expected.sort(key=lambda pair: pair[1])
    async with UnitOfWork(sessions) as work:
        selected = await work.products.list_products_for_refresh(
            now=now, limit=2, max_batch_jobs=50
        )
    assert selected == expected


async def test_scheduler_registers_service_method_and_shuts_down(monkeypatch):
    monkeypatch.setattr(get_settings(), "scheduler_interval_seconds", 17)
    scheduler = SimpleNamespace(add_job=Mock(), start=Mock(), shutdown=Mock())
    monkeypatch.setattr(scheduler_entrypoint, "AsyncIOScheduler", lambda: scheduler)

    async def finished():
        return None

    monkeypatch.setattr(
        scheduler_entrypoint, "asyncio", SimpleNamespace(Future=finished)
    )
    await scheduler_entrypoint.main()
    scheduler.start.assert_called_once()
    scheduler.shutdown.assert_called_once()
    callback, trigger = scheduler.add_job.call_args.args
    assert callback.__self__.__class__ is ScheduledRefreshService
    assert callback.__name__ == "run_once"
    assert trigger == "interval"
    assert scheduler.add_job.call_args.kwargs == {"seconds": 17, "max_instances": 1}


async def test_real_pass_creates_batches_within_budget(engine, monkeypatch):
    sessions = async_sessionmaker(engine)
    products = [await seed_product(engine, active=size) for size in (2, 1, 1)]
    async with UnitOfWork(sessions) as work:
        breaker = await work.breaker.get_for_update()
        assert breaker.condition == SchedulerBreakerCondition.CLOSED
        unfinished = await work.collection_batches.count_unfinished_scheduled_jobs()

    settings = get_settings()
    monkeypatch.setattr(settings, "max_scheduler_limit", 3)
    monkeypatch.setattr(settings, "max_unfinished_collection_job_limit", unfinished + 3)
    monkeypatch.setattr(settings, "scheduler_product_fetch_limit", 3)
    oldest = datetime(1800, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        for index, (_, product_id, _) in enumerate(products):
            product = await writer.get(Product, product_id)
            assert product is not None
            product.next_refresh_at = oldest + timedelta(days=index)

    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    scheduler = ScheduledRefreshService(lambda: UnitOfWork(sessions), service)
    await scheduler.run_once()

    product_ids = [product_id for _, product_id, _ in products]
    async with sessions() as reader:
        batches = (
            await reader.scalars(
                select(CollectionBatch).where(
                    CollectionBatch.product_id.in_(product_ids)
                )
            )
        ).all()
        assert {batch.product_id: batch.total_jobs for batch in batches} == {
            product_ids[0]: 2,
            product_ids[1]: 1,
        }
        assert all(
            batch.trigger_type == CollectionBatchTriggerType.SCHEDULED
            for batch in batches
        )
        jobs = (
            await reader.scalars(
                select(CollectionJob).where(
                    CollectionJob.batch_id.in_([batch.id for batch in batches])
                )
            )
        ).all()
        assert len(jobs) == 3
        deferred = await reader.get(Product, product_ids[2])
        assert deferred is not None and deferred.next_refresh_at == oldest + timedelta(
            days=2
        )


async def test_oversized_products_do_not_starve_later_products(engine, monkeypatch):
    sessions = async_sessionmaker(engine)
    products = [await seed_product(engine, active=size) for size in (3, 3, 1)]
    settings = get_settings()
    monkeypatch.setattr(settings, "max_scheduler_limit", 2)
    monkeypatch.setattr(settings, "scheduler_product_fetch_limit", 2)
    async with UnitOfWork(sessions) as work:
        assert (
            await work.breaker.get_for_update()
        ).condition == SchedulerBreakerCondition.CLOSED
        unfinished = await work.collection_batches.count_unfinished_scheduled_jobs()
    monkeypatch.setattr(settings, "max_unfinished_collection_job_limit", unfinished + 2)

    oldest = datetime(1700, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        for index, (_, product_id, _) in enumerate(products):
            product = await writer.get(Product, product_id)
            assert product is not None
            product.next_refresh_at = oldest + timedelta(days=index)

    update_service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    scheduler = ScheduledRefreshService(lambda: UnitOfWork(sessions), update_service)
    await scheduler.run_once()
    async with sessions() as reader:
        batch_id = await reader.scalar(
            select(CollectionBatch.id).where(
                CollectionBatch.product_id == products[2][1]
            )
        )
    assert batch_id is not None


async def test_scheduled_start_rereads_schedule_after_concurrent_write(engine):
    organization_id, product_id, _ = await seed_product(engine, active=1)
    sessions = async_sessionmaker(engine)
    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    now = datetime.now(UTC)
    async with sessions.begin() as writer:
        product = await writer.get(Product, product_id)
        product.next_refresh_at = now - timedelta(minutes=5)

    async with sessions.begin() as writer:
        product = await writer.get(Product, product_id, with_for_update=True)
        product.next_refresh_at = now + timedelta(days=1)
        await writer.flush()
        task = asyncio.create_task(service.start_scheduled_update(
            organization_id, product_id, uuid4(), now, 1
        ))
        try:
            done, _ = await asyncio.wait({task}, timeout=0.2)
            assert not done
        finally:
            await writer.commit()

    result = await asyncio.wait_for(task, timeout=5)
    assert result.outcome == "not_due"
    async with sessions() as reader:
        assert await reader.scalar(select(CollectionBatch.id).where(
            CollectionBatch.product_id == product_id
        )) is None


@pytest.mark.parametrize("condition,probe_batch_id", [
    (SchedulerBreakerCondition.PROBE_RUNNING, None),
    (SchedulerBreakerCondition.CLOSED, uuid4()),
    (SchedulerBreakerCondition.PROBE_RUNNING, uuid4()),
])
async def test_breaker_database_rejects_invalid_probe_state(engine, condition, probe_batch_id):
    sessions = async_sessionmaker(engine)
    with pytest.raises(IntegrityError):
        async with sessions.begin() as writer:
            breaker = await writer.get(ScheduleBreaker, 1)
            breaker.condition = condition
            breaker.probe_batch_id = probe_batch_id
            await writer.flush()


async def test_breaker_database_rejects_second_row(engine):
    sessions = async_sessionmaker(engine)
    with pytest.raises(IntegrityError):
        async with sessions.begin() as writer:
            writer.add(ScheduleBreaker(id=2, condition=SchedulerBreakerCondition.CLOSED))
            await writer.flush()


async def test_real_second_pass_prioritizes_deferred_batch(engine, monkeypatch):
    sessions = async_sessionmaker(engine)
    products = [await seed_product(engine, active=size) for size in (4, 3, 1)]
    async with UnitOfWork(sessions) as work:
        baseline = await work.collection_batches.count_unfinished_scheduled_jobs()
    settings = get_settings()
    monkeypatch.setattr(settings, "max_scheduler_limit", 5)
    monkeypatch.setattr(settings, "max_unfinished_collection_job_limit", baseline + 8)
    monkeypatch.setattr(settings, "scheduler_product_fetch_limit", 3)
    oldest = datetime(1600, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        for index, (_, product_id, _) in enumerate(products):
            product = await writer.get(Product, product_id)
            product.next_refresh_at = oldest + timedelta(days=index)

    service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    scheduler = ScheduledRefreshService(lambda: UnitOfWork(sessions), service)
    product_ids = [product_id for _, product_id, _ in products]
    await scheduler.run_once()
    async with sessions() as reader:
        batches = (await reader.scalars(select(CollectionBatch).where(
            CollectionBatch.product_id.in_(product_ids)
        ))).all()
        assert {batch.product_id: batch.total_jobs for batch in batches} == {
            product_ids[0]: 4, product_ids[2]: 1,
        }
        deferred = await reader.get(Product, product_ids[1])
        assert deferred.next_refresh_at == oldest + timedelta(days=1)

    await scheduler.run_once()
    async with sessions() as reader:
        batches = (await reader.scalars(select(CollectionBatch).where(
            CollectionBatch.product_id.in_(product_ids)
        ))).all()
        assert {batch.product_id: batch.total_jobs for batch in batches} == {
            product_ids[0]: 4, product_ids[1]: 3, product_ids[2]: 1,
        }


async def test_scheduler_automatically_starts_only_one_probe(engine, monkeypatch):
    sessions = async_sessionmaker(engine)
    products = [await seed_product(engine, active=1) for _ in range(2)]
    async with UnitOfWork(sessions) as work:
        baseline = await work.collection_batches.count_unfinished_scheduled_jobs()
        assert await work.breaker.to_open_from_closed()
        await work.commit()
    settings = get_settings()
    monkeypatch.setattr(settings, "max_scheduler_limit", 5)
    monkeypatch.setattr(settings, "max_unfinished_collection_job_limit", baseline + 5)
    monkeypatch.setattr(settings, "scheduler_product_fetch_limit", 2)
    oldest = datetime(1500, 1, 1, tzinfo=UTC)
    product_ids = [product_id for _, product_id, _ in products]
    try:
        async with sessions.begin() as writer:
            for index, product_id in enumerate(product_ids):
                product = await writer.get(Product, product_id)
                product.next_refresh_at = oldest + timedelta(days=index)
        service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
        scheduler = ScheduledRefreshService(lambda: UnitOfWork(sessions), service)
        await scheduler.run_once()
        async with sessions.begin() as writer:
            assert await writer.scalar(select(CollectionBatch.id).where(
                CollectionBatch.product_id.in_(product_ids)
            )) is None
            breaker = await writer.get(ScheduleBreaker, 1)
            assert breaker.condition == SchedulerBreakerCondition.OPEN
            breaker.updated_at = datetime.now(UTC) - timedelta(
                seconds=settings.breaker_condition_change_interval_seconds + 1
            )
        await scheduler.run_once()
        await scheduler.run_once()
        async with sessions() as reader:
            batches = (await reader.scalars(select(CollectionBatch).where(
                CollectionBatch.product_id.in_(product_ids)
            ))).all()
            assert len(batches) == 1 and batches[0].product_id == product_ids[0]
            breaker = await reader.get(ScheduleBreaker, 1)
            assert breaker.condition == SchedulerBreakerCondition.PROBE_RUNNING
            assert breaker.probe_batch_id == batches[0].id
    finally:
        async with sessions.begin() as writer:
            breaker = await writer.get(ScheduleBreaker, 1)
            breaker.condition = SchedulerBreakerCondition.CLOSED
            breaker.probe_batch_id = None


@pytest.mark.parametrize("limit", ["max_scheduler_limit", "max_unfinished_collection_job_limit"])
async def test_settings_reject_budget_below_maximum_batch_size(limit):
    from pydantic import ValidationError

    values = get_settings().model_dump()
    values.update(max_competitor_limit=50, max_scheduler_limit=60,
                  max_unfinished_collection_job_limit=100)
    values[limit] = 49
    with pytest.raises(ValidationError, match="Scheduler budgets must fit"):
        Settings.model_validate(values)
