import asyncio
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from typing import Self
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from monitoring_service.db.models import (
    CompetitorOffer,
    ImportJob,
    ImportJobStatus,
    PriceObservation,
    Product,
    RabbitMqOutbox,
)
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import (
    ImportJobImpossibleUpdateError,
    ImportJobNotFoundError,
)
from monitoring_service.services.competitor_import import (
    CompetitorImportService,
    ConfirmCompetitorCommand,
)
from monitoring_service.services.import_dto import ImportJobResult
from monitoring_service.services.import_job import ImportJobService
from monitoring_service.services.product_import import ProductImportService
from tests.postgres_helpers import backend_pid, wait_for_blocker
from tests.test_product_import_postgres import COMMAND as PRODUCT_COMMAND
from tests.test_product_import_postgres import URL, failure, success

pytestmark = pytest.mark.asyncio


@dataclass
class ImportCase:
    sessions: async_sessionmaker[AsyncSession]
    organization_id: UUID
    target_id: UUID | None

    def work(self) -> UnitOfWork:
        return UnitOfWork(self.sessions)

    async def start(self) -> ImportJobResult:
        if self.target_id is None:
            return await ProductImportService(self.work).start_own_product(
                self.organization_id, URL
            )
        return await CompetitorImportService(self.work).start_competitor_import(
            self.organization_id, self.target_id, URL
        )

    async def confirm(self, job_id: UUID, factory: Callable[[], UnitOfWork]) -> UUID:
        if self.target_id is None:
            return await ProductImportService(factory).confirm(
                self.organization_id, job_id, PRODUCT_COMMAND
            )
        return await CompetitorImportService(factory).confirm(
            self.organization_id,
            job_id,
            ConfirmCompetitorCommand(
                name="Confirmed offer", current_price=Decimal("120.00")
            ),
        )

    async def assert_catalog(self, created_id: UUID | None) -> None:
        async with self.sessions() as reader:
            products = (
                await reader.scalars(
                    select(Product).where(
                        Product.organization_id == self.organization_id
                    )
                )
            ).all()
            if self.target_id is None:
                assert [p.id for p in products] == (
                    [] if created_id is None else [created_id]
                )
                return

            assert [p.id for p in products] == [self.target_id]
            product = products[0]
            assert product.competitor_prices_version == int(created_id is not None)
            assert (product.next_refresh_at is not None) == (created_id is not None)
            expected_ids = [] if created_id is None else [created_id]
            offers = await reader.scalars(
                select(CompetitorOffer.id).where(
                    CompetitorOffer.product_id == self.target_id
                )
            )
            observations = await reader.scalars(
                select(PriceObservation.competitor_offer_id).where(
                    PriceObservation.organization_id == self.organization_id
                )
            )
            assert offers.all() == observations.all() == expected_ids
            events = await reader.scalars(
                select(RabbitMqOutbox.event_type).where(
                    RabbitMqOutbox.aggregate_id == self.target_id
                )
            )
            assert events.all() == (
                [] if created_id is None else ["product.competitor_prices_updated"]
            )


@pytest_asyncio.fixture(params=["own", "competitor"])
async def case(engine: AsyncEngine, request: pytest.FixtureRequest) -> ImportCase:
    sessions = async_sessionmaker(engine)
    organization_id = uuid4()
    target_id = None
    if request.param == "competitor":
        target_id = uuid4()
        async with sessions.begin() as writer:
            writer.add(
                Product(
                    id=target_id,
                    organization_id=organization_id,
                    name="Target",
                    price=Decimal("100.00"),
                    currency="RUB",
                )
            )
    return ImportCase(sessions, organization_id, target_id)


async def test_reject_preserves_history_and_only_explicit_restart_requests_collection(
    case: ImportCase,
) -> None:
    jobs = ImportJobService(case.work)
    owner = case.organization_id
    job_id = (await case.start()).job_id
    event = success(job_id)
    assert await jobs.apply_collection_result(event)
    draft = await jobs.get(job_id, owner)
    assert draft.status == ImportJobStatus.READY_FOR_REVIEW and draft.draft_data

    with pytest.raises(ImportJobNotFoundError):
        await jobs.reject(uuid4(), job_id)
    with pytest.raises(ImportJobNotFoundError):
        await jobs.reject(owner, uuid4())
    assert await jobs.get(job_id, owner) == draft

    rejected = ImportJobResult(job_id, ImportJobStatus.REJECTED)
    assert await jobs.reject(owner, job_id) == rejected
    assert await jobs.reject(owner, job_id) == rejected
    with pytest.raises(ImportJobImpossibleUpdateError):
        await case.confirm(job_id, case.work)
    assert not await jobs.apply_collection_result(failure(job_id))
    details = await jobs.get(job_id, owner)
    assert details.job_id == job_id and details.status == ImportJobStatus.REJECTED
    assert details.draft_data == draft.draft_data
    assert (
        details.created_product_id is None
        and details.created_competitor_offer_id is None
    )
    await case.assert_catalog(None)

    async with case.sessions() as reader:
        original = await reader.get(ImportJob, job_id)
        assert original is not None and original.url == URL
        assert original.result_observed_at == event.completed_at
        assert original.error_code is None
        assert (
            await reader.scalars(
                select(ImportJob.id).where(ImportJob.organization_id == owner)
            )
        ).all() == [job_id]
        assert (
            await reader.scalars(
                select(RabbitMqOutbox.event_type).where(
                    RabbitMqOutbox.aggregate_id == job_id
                )
            )
        ).all() == ["collection.requested"]

    restarted = await case.start()
    assert restarted.job_id != job_id and restarted.status == ImportJobStatus.PENDING
    assert await case.start() == restarted
    assert await jobs.get(job_id, owner) == details
    async with case.sessions() as reader:
        job_ids = (
            await reader.scalars(
                select(ImportJob.id).where(ImportJob.organization_id == owner)
            )
        ).all()
        assert len(job_ids) == 2 and set(job_ids) == {job_id, restarted.job_id}
        commands = (
            await reader.scalars(
                select(RabbitMqOutbox).where(RabbitMqOutbox.aggregate_id.in_(job_ids))
            )
        ).all()
        assert len(commands) == 2
        assert {cmd.aggregate_id for cmd in commands} == set(job_ids)
        for cmd in commands:
            assert cmd.event_type == "collection.requested"
            assert cmd.payload["job_id"] == str(cmd.aggregate_id)
            assert cmd.payload["url"] == URL


@pytest.mark.parametrize(
    "status",
    [
        ImportJobStatus.PENDING,
        ImportJobStatus.PROCESSING,
        ImportJobStatus.FAILED,
        ImportJobStatus.COMPLETED,
    ],
)
async def test_reject_requires_ready_draft(
    engine: AsyncEngine, status: ImportJobStatus
) -> None:
    case = ImportCase(async_sessionmaker(engine), uuid4(), None)
    jobs = ImportJobService(case.work)
    job_id = (await case.start()).job_id
    if status == ImportJobStatus.PROCESSING:
        async with case.sessions.begin() as writer:
            job = await writer.get(ImportJob, job_id)
            assert job is not None
            job.status = status
    elif status == ImportJobStatus.FAILED:
        assert await jobs.apply_collection_result(failure(job_id))
    elif status == ImportJobStatus.COMPLETED:
        assert await jobs.apply_collection_result(success(job_id))
        await case.confirm(job_id, case.work)

    before = await jobs.get(job_id, case.organization_id)
    assert before.status == status
    with pytest.raises(ImportJobImpossibleUpdateError):
        await jobs.reject(case.organization_id, job_id)
    assert await jobs.get(job_id, case.organization_id) == before


@pytest.mark.parametrize(
    "first,second",
    [
        ("reject", "confirm"),
        ("confirm", "reject"),
        ("reject", "reject"),
    ],
)
async def test_concurrent_draft_decisions(
    case: ImportCase, first: str, second: str
) -> None:
    owner = case.organization_id
    job_id = (await case.start()).job_id
    jobs = ImportJobService(case.work)
    assert await jobs.apply_collection_result(success(job_id))
    ready: asyncio.Future[int] = asyncio.Future()
    started: asyncio.Future[int] = asyncio.Future()
    release = asyncio.Event()

    class PausedDecision(UnitOfWork):
        async def commit(self) -> None:
            # Pause before flushing the decision so the test exercises the row lock.
            ready.set_result(await backend_pid(self._session))
            await release.wait()
            await super().commit()

    class WaitingDecision(UnitOfWork):
        async def __aenter__(self) -> Self:
            await super().__aenter__()
            started.set_result(await backend_pid(self._session))
            return self

    async def decide(action: str, work: type[UnitOfWork]) -> UUID | ImportJobResult:
        if action == "confirm":
            return await case.confirm(job_id, lambda: work(case.sessions))
        return await ImportJobService(lambda: work(case.sessions)).reject(owner, job_id)

    async def competing_decision() -> UUID | ImportJobResult | None:
        if first == second:
            return await decide(second, WaitingDecision)
        with pytest.raises(ImportJobImpossibleUpdateError):
            await decide(second, WaitingDecision)
        return None

    async with asyncio.timeout(10), asyncio.TaskGroup() as tasks:
        winner = tasks.create_task(decide(first, PausedDecision))
        blocker_pid = await ready
        waiter = tasks.create_task(competing_decision())
        waiter_pid = await started
        async with case.sessions() as observer:
            await wait_for_blocker(observer, blocker_pid, waiter_pid)
        release.set()

    details = await jobs.get(job_id, owner)
    if first == "reject":
        assert winner.result() == ImportJobResult(job_id, ImportJobStatus.REJECTED)
        assert details.status == ImportJobStatus.REJECTED
        if second == "reject":
            assert waiter.result() == winner.result()
        await case.assert_catalog(None)
    else:
        created_id = winner.result()
        assert isinstance(created_id, UUID)
        assert details.status == ImportJobStatus.COMPLETED
        assert (
            details.created_product_id or details.created_competitor_offer_id
        ) == created_id
        await case.assert_catalog(created_id)
