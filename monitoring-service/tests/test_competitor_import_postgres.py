import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from monitoring_service.config import get_settings
from monitoring_service.db.models import (
    ImportJob,
    ImportJobStatus,
    ImportJobType,
    PriceObservation,
    Product,
    RabbitMqOutbox,
)
from monitoring_service.db.models.competitor_offer import (
    CompetitorAvailabilityStatus,
    CompetitorOffer,
)
from monitoring_service.db.repositories.competitor_offer import (
    CompetitorOfferRepository,
)
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import (
    CompetitorUrlAlreadyExists,
    ImportJobNotFoundError,
    MaxCompetitorOffersError,
    ProductNotFoundError,
)
from monitoring_service.refresh_schedule import calculate_next_refresh_at
from monitoring_service.services.competitor_import import (
    CompetitorImportService,
    ConfirmCompetitorCommand,
)
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
)
from monitoring_service.services.import_job import ImportJobService
from monitoring_service.services.product_import import (
    ConfirmOwnProductCommand,
    ProductImportService,
)
from tests.test_product_import_postgres import success

pytestmark = pytest.mark.asyncio
URL = "https://example.com/item"
COMMAND = ConfirmCompetitorCommand(name="Confirmed offer", current_price=Decimal("120.00"))


@pytest_asyncio.fixture
async def targets(engine: AsyncEngine) -> tuple[UUID, UUID, UUID]:
    organization_id, product_a, product_b = uuid4(), uuid4(), uuid4()
    async with AsyncSession(engine) as session, session.begin():
        for product_id in (product_a, product_b):
            session.add(
                Product(
                    id=product_id,
                    organization_id=organization_id,
                    name="Target",
                    price=Decimal(10),
                    currency="RUB",
                )
            )
    return organization_id, product_a, product_b


@pytest.mark.parametrize("foreign", [False, True])
async def test_missing_or_foreign_target_creates_no_import(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID], foreign: bool
) -> None:
    owner, product_id, _ = targets
    organization_id, target_id = (uuid4(), product_id) if foreign else (owner, uuid4())
    sessions = async_sessionmaker(engine)
    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    url = f"{URL}/{uuid4()}"

    with pytest.raises(ProductNotFoundError) as raised:
        await service.start_competitor_import(organization_id, target_id, url)
    assert raised.value.product_id == target_id
    async with sessions() as reader:
        assert (
            await reader.scalar(select(ImportJob.id).where(ImportJob.url == url))
            is None
        )
        assert (
            await reader.scalar(
                select(RabbitMqOutbox.event_id).where(
                    RabbitMqOutbox.payload["url"].astext == url
                )
            )
            is None
        )


async def test_existing_offer_error_returns_offer_id(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_id, _ = targets
    offer_id = uuid4()
    sessions = async_sessionmaker(engine)
    async with sessions.begin() as session:
        session.add(
            CompetitorOffer(
                id=offer_id,
                organization_id=organization_id,
                product_id=product_id,
                name="Existing offer",
                url=URL,
                normalized_url=URL,
                current_price=Decimal(10),
                currency="RUB",
                availability_status=CompetitorAvailabilityStatus.AVAILABLE,
                last_checked_at=datetime.now(UTC),
            )
        )

    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    with pytest.raises(CompetitorUrlAlreadyExists) as raised:
        await service.start_competitor_import(organization_id, product_id, URL)
    assert raised.value.competitor_offer_id == offer_id


async def test_concurrent_start_deduplicates_only_for_same_target(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_a, product_b = targets
    sessions = async_sessionmaker(engine)
    service = CompetitorImportService(lambda: UnitOfWork(sessions))

    first, duplicate, other = await asyncio.gather(
        service.start_competitor_import(organization_id, product_a, URL),
        service.start_competitor_import(organization_id, product_a, URL),
        service.start_competitor_import(organization_id, product_b, URL),
    )
    assert first == duplicate
    assert first.job_id != other.job_id

    async with sessions() as reader:
        jobs = (
            await reader.scalars(
                select(ImportJob).where(ImportJob.organization_id == organization_id)
            )
        ).all()
        assert {(job.target_product_id, job.job_type) for job in jobs} == {
            (product_a, ImportJobType.COMPETITOR_OFFER_IMPORT),
            (product_b, ImportJobType.COMPETITOR_OFFER_IMPORT),
        }
        assert len(jobs) == 2
        events = (
            await reader.scalars(
                select(RabbitMqOutbox).where(
                    RabbitMqOutbox.aggregate_id.in_([first.job_id, other.job_id])
                )
            )
        ).all()
        assert len(events) == 2
        assert {event.aggregate_id for event in events} == {first.job_id, other.job_id}
        assert all(event.payload["url"] == URL for event in events)


async def ready_import(
    sessions: async_sessionmaker[AsyncSession],
    organization_id: UUID,
    product_id: UUID,
    url: str,
) -> tuple[UUID, datetime]:
    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    result = await service.start_competitor_import(organization_id, product_id, url)
    event = success(result.job_id)
    collector_results = ImportJobService(lambda: UnitOfWork(sessions))
    assert await collector_results.apply_collection_result(event)
    return result.job_id, event.completed_at


async def test_confirm_initializes_missing_schedule_and_preserves_existing_slot(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    first_job, _ = await ready_import(sessions, organization_id, product_id, URL)
    before = datetime.now(UTC)
    await service.confirm(organization_id, first_job, COMMAND)
    after = datetime.now(UTC)
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None
        slot = product.next_refresh_at
        assert slot is not None
        assert slot in {
            calculate_next_refresh_at(organization_id, product_id, before),
            calculate_next_refresh_at(organization_id, product_id, after),
        }

    second_job, _ = await ready_import(sessions, organization_id, product_id, f"{URL}/second")
    await service.confirm(organization_id, second_job, COMMAND)
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None and product.next_refresh_at == slot


async def test_first_competitor_confirmation_preserves_schedule_during_refresh(
    engine, targets, monkeypatch
):
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    import_service = CompetitorImportService(lambda: UnitOfWork(sessions))
    update_service = CompetitorPriceUpdateService(lambda: UnitOfWork(sessions))
    job_id, _ = await ready_import(sessions, organization_id, product_id, URL)
    now = datetime.now(UTC)
    async with sessions.begin() as writer:
        product = await writer.get(Product, product_id)
        product.next_refresh_at = now - timedelta(minutes=5)

    empty_offers_read = asyncio.Event()
    continue_refresh = asyncio.Event()
    original = CompetitorOfferRepository.list_active_by_product

    async def pause_refresh(repository, *args, **kwargs):
        offers = await original(repository, *args, **kwargs)
        if asyncio.current_task() is refresh_task:
            assert not offers
            empty_offers_read.set()
            await continue_refresh.wait()
        return offers

    monkeypatch.setattr(CompetitorOfferRepository, "list_active_by_product", pause_refresh)
    refresh_task = asyncio.create_task(update_service.start_scheduled_update(
        organization_id, product_id, uuid4(), now, 1
    ))
    try:
        await asyncio.wait_for(empty_offers_read.wait(), timeout=5)
        confirm_task = asyncio.create_task(import_service.confirm(organization_id, job_id, COMMAND))
        await asyncio.wait({confirm_task}, timeout=0.2)
    finally:
        continue_refresh.set()

    assert (await asyncio.wait_for(refresh_task, 5)).outcome == "no_active_offers"
    offer_id = await asyncio.wait_for(confirm_task, 5)
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product.next_refresh_at is not None and product.next_refresh_at > now
        assert await reader.get(CompetitorOffer, offer_id) is not None


async def test_concurrent_confirm_respects_competitor_limit(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(get_settings(), "max_competitor_limit", 2)
    organization_id, product_id, other_product_id = targets
    sessions = async_sessionmaker(engine)
    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    existing_job, _ = await ready_import(sessions, organization_id, product_id, URL)
    existing_offer = await service.confirm(organization_id, existing_job, COMMAND)
    first_job, _ = await ready_import(sessions, organization_id, product_id, f"{URL}/first")
    second_job, _ = await ready_import(sessions, organization_id, product_id, f"{URL}/second")

    outcomes = await asyncio.wait_for(
        asyncio.gather(
            service.confirm(organization_id, first_job, COMMAND),
            service.confirm(organization_id, second_job, COMMAND),
            return_exceptions=True,
        ),
        timeout=10,
    )
    assert sum(isinstance(outcome, UUID) for outcome in outcomes) == 1
    assert sum(isinstance(outcome, MaxCompetitorOffersError) for outcome in outcomes) == 1
    winner, loser = (first_job, second_job) if isinstance(outcomes[0], UUID) else (second_job, first_job)
    assert await service.confirm(organization_id, winner, COMMAND) in outcomes
    assert await service.confirm(organization_id, existing_job, COMMAND) == existing_offer
    loser_url = f"{URL}/second" if loser == second_job else f"{URL}/first"
    retried = await service.start_competitor_import(organization_id, product_id, loser_url)
    assert retried.job_id == loser
    assert retried.status == ImportJobStatus.READY_FOR_REVIEW
    with pytest.raises(MaxCompetitorOffersError):
        await service.start_competitor_import(organization_id, product_id, f"{URL}/extra")
    other_job, _ = await ready_import(sessions, organization_id, other_product_id, URL)
    assert await service.confirm(organization_id, other_job, COMMAND)

    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None and product.competitor_prices_version == 2
        offers = (await reader.scalars(
            select(CompetitorOffer).where(CompetitorOffer.product_id == product_id)
        )).all()
        assert len(offers) == 2
        rejected = await reader.get(ImportJob, loser)
        assert rejected is not None and rejected.status == ImportJobStatus.READY_FOR_REVIEW
        assert rejected.created_competitor_offer_id is None
        observations = (await reader.scalars(select(PriceObservation).where(
            PriceObservation.competitor_offer_id.in_([offer.id for offer in offers])
        ))).all()
        assert len(observations) == 2
        events = (await reader.scalars(select(RabbitMqOutbox).where(
            RabbitMqOutbox.aggregate_id == product_id,
            RabbitMqOutbox.event_type == "product.competitor_prices_updated",
        ))).all()
        assert len(events) == 2


async def test_product_lock_is_scoped_to_organization(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    owner, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    async with UnitOfWork(sessions) as work:
        assert await work.products.get_by_id_for_update(product_id, uuid4()) is None
        assert await work.products.get_by_id_for_update(product_id, owner) is not None


async def test_completed_import_details_return_the_created_entity(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    competitor_imports = CompetitorImportService(lambda: UnitOfWork(sessions))
    products = ProductImportService(lambda: UnitOfWork(sessions))
    import_jobs = ImportJobService(lambda: UnitOfWork(sessions))
    competitor_job_id, _ = await ready_import(sessions, organization_id, product_id, URL)
    offer_id = await competitor_imports.confirm(organization_id, competitor_job_id, COMMAND)
    own_url = f"{URL}/own"
    own_job = await products.start_own_product(organization_id, own_url)
    assert await import_jobs.apply_collection_result(success(own_job.job_id))
    own_id = await products.confirm(
        organization_id, own_job.job_id,
        ConfirmOwnProductCommand(name="Own product", price=Decimal("10.00")),
    )

    competitor_details = await import_jobs.get(competitor_job_id, organization_id)
    own_details = await import_jobs.get(own_job.job_id, organization_id)
    assert competitor_details.status is ImportJobStatus.COMPLETED
    assert competitor_details.created_competitor_offer_id == offer_id
    assert competitor_details.created_product_id is None
    assert own_details.status is ImportJobStatus.COMPLETED
    assert own_details.created_product_id == own_id
    assert own_details.created_competitor_offer_id is None
    for job_id in (competitor_job_id, own_job.job_id):
        with pytest.raises(ImportJobNotFoundError):
            await import_jobs.get(job_id, uuid4())


async def test_timeout_releases_import_urls_and_preserves_ready_drafts(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    products = ProductImportService(lambda: UnitOfWork(sessions))
    import_jobs = ImportJobService(lambda: UnitOfWork(sessions))
    competitor_imports = CompetitorImportService(lambda: UnitOfWork(sessions))
    own = await products.start_own_product(organization_id, URL)
    competitor = await competitor_imports.start_competitor_import(organization_id, product_id, URL)
    ready = await products.start_own_product(organization_id, f"{URL}/ready")
    fresh = await products.start_own_product(organization_id, f"{URL}/fresh")
    assert await import_jobs.apply_collection_result(success(ready.job_id))
    cutoff = datetime.now(UTC) - timedelta(minutes=15)
    async with sessions.begin() as writer:
        for job_id in (own.job_id, competitor.job_id, ready.job_id):
            job = await writer.get(ImportJob, job_id)
            assert job is not None
            job.created_at = cutoff - timedelta(minutes=5)
            if job_id == competitor.job_id:
                job.status = ImportJobStatus.PROCESSING

    async with UnitOfWork(sessions) as locked:
        assert await locked.import_jobs.get_by_id_for_update(own.job_id) is not None
        assert await import_jobs.expire_stale_imports(older_than=cutoff, limit=10) == 1
        assert (await import_jobs.get(own.job_id, organization_id)).status is ImportJobStatus.PENDING

    assert await import_jobs.expire_stale_imports(older_than=cutoff, limit=10) == 1
    assert await import_jobs.expire_stale_imports(older_than=cutoff, limit=10) == 0
    for job_id in (own.job_id, competitor.job_id):
        assert not await import_jobs.apply_collection_result(success(job_id))
        details = await import_jobs.get(job_id, organization_id)
        assert details.status is ImportJobStatus.FAILED
        assert details.error_code == "collection_timeout"
    assert (await import_jobs.get(ready.job_id, organization_id)).status is ImportJobStatus.READY_FOR_REVIEW
    assert (await import_jobs.get(fresh.job_id, organization_id)).status is ImportJobStatus.PENDING
    assert (await products.start_own_product(organization_id, URL)).job_id != own.job_id
    replacement = await competitor_imports.start_competitor_import(organization_id, product_id, URL)
    assert replacement.job_id != competitor.job_id


@pytest.mark.parametrize("distinct_jobs", [False, True])
async def test_concurrent_confirm_persists_history_and_product_versions(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID], distinct_jobs: bool
) -> None:
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    async with sessions.begin() as session:
        product = await session.get(Product, product_id)
        assert product is not None
        product.competitor_prices_version = 7

    first_job, first_observed = await ready_import(sessions, organization_id, product_id, URL)
    second_job, second_observed = first_job, first_observed
    if distinct_jobs:
        second_job, second_observed = await ready_import(
            sessions, organization_id, product_id, f"{URL}/other"
        )

    service = CompetitorImportService(lambda: UnitOfWork(sessions))
    first_offer, second_offer = await asyncio.wait_for(
        asyncio.gather(
            service.confirm(organization_id, first_job, COMMAND),
            service.confirm(organization_id, second_job, COMMAND),
        ),
        timeout=10,
    )
    assert (first_offer != second_offer) == distinct_jobs
    offers = {first_offer: first_observed, second_offer: second_observed}
    async with sessions() as reader:
        product = await reader.get(Product, product_id)
        assert product is not None
        assert product.competitor_prices_version == 7 + len(offers)
        saved_offers = (
            await reader.scalars(
                select(CompetitorOffer).where(CompetitorOffer.product_id == product_id)
            )
        ).all()
        assert {offer.id for offer in saved_offers} == set(offers)
        for offer in saved_offers:
            assert offer.current_price == COMMAND.current_price
            assert offer.last_checked_at == offers[offer.id]
        for job_id, offer_id in [(first_job, first_offer), (second_job, second_offer)]:
            job = await reader.get(ImportJob, job_id)
            assert job is not None and job.status is ImportJobStatus.COMPLETED
            assert job.created_competitor_offer_id == offer_id
        observations = (
            await reader.scalars(
                select(PriceObservation).where(PriceObservation.organization_id == organization_id)
            )
        ).all()
        assert len(observations) == len(offers)
        assert {row.competitor_offer_id for row in observations} == set(offers)
        for row in observations:
            assert row.price == COMMAND.current_price
            assert row.price_version == 1
            assert row.collection_job_id is None
        events = (
            await reader.scalars(
                select(RabbitMqOutbox).where(
                    RabbitMqOutbox.aggregate_id == product_id,
                    RabbitMqOutbox.event_type == "product.competitor_prices_updated",
                )
            )
        ).all()
        assert sorted(event.payload["prices_version"] for event in events) == list(
            range(8, product.competitor_prices_version + 1)
        )


async def test_competitor_confirm_failure_rolls_back_all_writes(
    engine: AsyncEngine, targets: tuple[UUID, UUID, UUID]
) -> None:
    organization_id, product_id, _ = targets
    sessions = async_sessionmaker(engine)
    job_id, _ = await ready_import(sessions, organization_id, product_id, URL)

    class FailingCommit(UnitOfWork):
        async def commit(self) -> None:
            await self.flush()
            raise RuntimeError("injected failure after flush")

    service = CompetitorImportService(lambda: FailingCommit(sessions))
    with pytest.raises(RuntimeError, match="injected failure after flush"):
        await service.confirm(organization_id, job_id, COMMAND)

    async with sessions() as reader:
        job = await reader.get(ImportJob, job_id)
        assert job is not None and job.status is ImportJobStatus.READY_FOR_REVIEW
        assert job.created_competitor_offer_id is None
        product = await reader.get(Product, product_id)
        assert product is not None and product.competitor_prices_version == 0
        assert await reader.scalar(
            select(CompetitorOffer.id).where(CompetitorOffer.product_id == product_id)
        ) is None
        assert await reader.scalar(
            select(PriceObservation.id).where(PriceObservation.organization_id == organization_id)
        ) is None
        assert await reader.scalar(
            select(RabbitMqOutbox.event_id).where(
                RabbitMqOutbox.aggregate_id == product_id,
                RabbitMqOutbox.event_type == "product.competitor_prices_updated",
            )
        ) is None
