from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal
from uuid import UUID

from monitoring_service.config import get_settings
from monitoring_service.contracts.collection import (
    CollectionCompletedPayloadV1,
    CollectionCompletedV1,
    CollectionRequestedPayloadV1,
)
from monitoring_service.contracts.competitor_prices import (
    CompetitorPricesUpdatedPayloadV1,
)
from monitoring_service.db.models.collection_batches import (
    CollectionBatch,
    CollectionBatchStatus,
    CollectionBatchTriggerType,
)
from monitoring_service.db.models.collection_jobs import (
    CollectionJob,
    CollectionJobStatus,
)
from monitoring_service.db.models.competitor_offer import (
    CompetitorAvailabilityStatus,
    CompetitorOffer,
)
from monitoring_service.db.models.price_observations import PriceObservation
from monitoring_service.db.models.rabbitmq_outbox import RabbitMqOutbox
from monitoring_service.db.models.schedule_breaker import SchedulerBreakerCondition
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import (
    CollectionBatchNotFoundError,
    CollectionJobNotFoundError,
    ProductNotFoundError,
)
from monitoring_service.exceptions.system import ProbeClaimError
from monitoring_service.refresh_schedule import calculate_next_refresh_at

settings = get_settings()

@dataclass(frozen=True)
class StartManualUpdateResult:
    outcome: Literal["created", "already_running", "no_active_offers"]
    batch_id: UUID | None = None
    status: CollectionBatchStatus | None = None

@dataclass(frozen=True)
class StartScheduleUpdateResult:
    outcome: Literal[
        "created", "not_due", "already_running", 
        "no_active_offers", "insufficient_budget",
        "breaker_blocked"
    ]
    batch_id: UUID | None = None
    required_jobs: int = 0


class CompetitorPriceUpdateService:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        *,
        batch_timeout: timedelta | None = None,
    ) -> None:
        self._uow_factory = uow_factory
        if batch_timeout is None:
            batch_timeout = timedelta(
                seconds=settings.collection_batch_timeout_seconds
            )
        self._batch_timeout = batch_timeout

    async def start_manual_update(
        self,
        organization_id: UUID,
        product_id: UUID,
        request_id: UUID,
    ) -> StartManualUpdateResult:
        async with self._uow_factory() as work:
            product = await work.products.get_by_id(organization_id, product_id)
            if product is None:
                raise ProductNotFoundError(product_id)

            await work.advisory_lock.acquire_collection_batch(
                organization_id=organization_id,
                product_id=product_id,
            )

            batch = await work.collection_batches.get_active_by_product(
                organization_id=organization_id,
                product_id=product_id,
            )

            if batch is not None:
                return StartManualUpdateResult(
                    outcome="already_running", batch_id=batch.id, status=batch.status
                )

            offers = await work.competitors.list_active_by_product(
                organization_id=organization_id,
                product_id=product_id,
            )

            if not offers:
                return StartManualUpdateResult(outcome="no_active_offers")

            batch = await self._create_batch(
                work=work,
                request_id=request_id,
                organization_id=organization_id,
                product_id=product_id,
                offers=offers,
                trigger_type=CollectionBatchTriggerType.MANUAL,
            )

            result = StartManualUpdateResult(
                outcome="created", batch_id=batch.id, status=batch.status
            )
            await work.commit()
            return result

    async def start_scheduled_update(
        self, 
        organization_id: UUID, 
        product_id: UUID,
        request_id: UUID,
        now: datetime,
        available_jobs: int,
    ) -> StartScheduleUpdateResult:
        async with self._uow_factory() as work:

            await work.advisory_lock.acquire_collection_batch(
                organization_id=organization_id, product_id=product_id
            )
            
            product = await work.products.get_by_id_for_update(
                organization_id=organization_id, product_id=product_id,
            )

            if product is None:
                raise ProductNotFoundError(product_id)

            if product.next_refresh_at is None or product.next_refresh_at > now:
                return StartScheduleUpdateResult(outcome="not_due")

            batch = await work.collection_batches.get_active_by_product(
                organization_id=organization_id, product_id=product_id,
            )

            if batch is not None:
                return StartScheduleUpdateResult(outcome="already_running", batch_id=batch.id)

            offers = await work.competitors.list_active_by_product(
                organization_id=organization_id,
                product_id=product_id,
            )
           
            if not offers:
                product.next_refresh_at = None
                await work.commit()
                return StartScheduleUpdateResult(outcome="no_active_offers")

            if len(offers) > available_jobs:
                return StartScheduleUpdateResult(outcome="insufficient_budget", required_jobs=len(offers))

            breaker = await work.breaker.get_for_update()

            if breaker.condition in (
                SchedulerBreakerCondition.OPEN,
                SchedulerBreakerCondition.PROBE_RUNNING
            ):
                return StartScheduleUpdateResult(outcome="breaker_blocked", batch_id=None, required_jobs=0)

            batch = await self._create_batch(
                work=work,
                request_id=request_id,
                organization_id=organization_id,
                product_id=product_id,
                offers=offers,
                trigger_type=CollectionBatchTriggerType.SCHEDULED,
            )

            if breaker.condition == SchedulerBreakerCondition.PROBE_ALLOWED:
                to_running = await work.breaker.to_probe_running_from_probe_allowed(batch.id)
                if not to_running:
                    raise ProbeClaimError(batch.id)

            earliest_refresh_at = now.astimezone(UTC) + timedelta(
                seconds=settings.scheduled_refresh_min_interval_seconds
            )
            product.next_refresh_at = calculate_next_refresh_at(
                organization_id, product_id, earliest_refresh_at - datetime.resolution
            )
            
            result = StartScheduleUpdateResult(
                outcome="created", batch_id=batch.id, required_jobs=batch.total_jobs
            )
            await work.commit()
            return result

    async def _create_batch(
        self, 
        work: UnitOfWork,
        request_id: UUID,
        organization_id: UUID,
        product_id: UUID,
        offers: list[CompetitorOffer],
        trigger_type: CollectionBatchTriggerType,
    ) -> CollectionBatch:
        candidate = CollectionBatch(
            request_id=request_id,
            organization_id=organization_id,
            product_id=product_id,
            trigger_type=trigger_type,
            total_jobs=len(offers),
        )
        
        work.collection_batches.add(candidate)
        await work.flush()
        
        jobs = [
            CollectionJob(
                organization_id=organization_id,
                product_id=product_id,
                batch_id=candidate.id,
                competitor_offer_id=offer.id,
            )
            for offer in offers
        ]
        
        work.collection_job.add_many(jobs)
        await work.flush()
        
        for job, offer in zip(jobs, offers, strict=True):
            payload = CollectionRequestedPayloadV1(
                job_id=job.id,
                job_kind="COLLECTION_JOB",
                url=offer.normalized_url,
            )
        
            work.outbox.add(
                RabbitMqOutbox(
                    aggregate_type="collection_job",
                    aggregate_id=job.id,
                    event_type="collection.requested",
                    schema_version=1,
                    payload=payload.model_dump(mode="json"),
                )
            )

        return candidate

    async def apply_collection_result(self, event: CollectionCompletedV1) -> bool:
        if event.job_kind != "COLLECTION_JOB":
            raise ValueError("Expected COLLECTION_JOB result")

        async with self._uow_factory() as work:
            is_new = await work.inbox.try_add(
                event.message_id,
                event_type="collection.completed",
            )

            if not is_new:
                return False

            batch_id = await work.collection_job.get_batch_id_by_job_id(event.job_id)
            if batch_id is None:
                raise CollectionJobNotFoundError(event.job_id)

            batch = await work.collection_batches.get_by_id_for_update(batch_id)

            if batch is None:
                raise CollectionBatchNotFoundError(batch_id)

            job = await work.collection_job.get_by_id(event.job_id)
            if job is None:
                raise CollectionJobNotFoundError(event.job_id)

            if job.status not in (
                CollectionJobStatus.PENDING,
                CollectionJobStatus.PROCESSING,
            ):
                await work.commit()
                return False

            if event.status == "FAILED":
                job.error_code = event.error.code
                job.error_message = event.error.message
                job.status = CollectionJobStatus.FAILED
                batch.failed_jobs += 1

            elif event.data.currency is not None and event.data.currency != "RUB":
                job.error_code = "unsupported_currency"
                job.status = CollectionJobStatus.FAILED
                batch.failed_jobs += 1

            else:
                job.status = CollectionJobStatus.COMPLETED
                job.result_data = event.data.model_dump(mode="json")
                batch.succeeded_jobs += 1

            job.completed_at = event.completed_at
            batch.completed_jobs += 1
            if batch.completed_jobs == batch.total_jobs:
                await self._finalize_batch(work, batch)

            await work.commit()
            return True

    async def expire_batch(self, batch_id: UUID) -> bool:
        async with self._uow_factory() as work:
            batch = await work.collection_batches.get_by_id_for_update(batch_id)

            if batch is None or batch.status not in (
                CollectionBatchStatus.PENDING,
                CollectionBatchStatus.PROCESSING,
            ):
                return False

            now = datetime.now(UTC)
            deadline = batch.created_at + self._batch_timeout
            if now < deadline:
                return False

            jobs = await work.collection_job.list_unfinished_by_batch(
                batch.organization_id, batch.id
            )

            if batch.trigger_type == CollectionBatchTriggerType.SCHEDULED:
                timed_out_jobs = len(jobs)
                if timed_out_jobs >= 3 and timed_out_jobs * 2 > batch.total_jobs:
                    await work.breaker.to_open_from_closed()

            for job in jobs:
                job.status = CollectionJobStatus.FAILED
                job.error_code = "collection_timeout"
                job.completed_at = now

            batch.failed_jobs += len(jobs)
            batch.completed_jobs += len(jobs)

            await self._finalize_batch(work, batch, had_timeouts=bool(jobs))

            await work.commit()
            return True

    async def _finalize_batch(
        self,
        work: UnitOfWork,
        batch: CollectionBatch,
        had_timeouts: bool = False,
    ) -> None:
        jobs = await work.collection_job.list_completed_by_batch_with_offers(
            organization_id=batch.organization_id, batch_id=batch.id
        )

        changed_jobs = 0
        for job in jobs:
            observed_at = job.completed_at
            if observed_at is None:
                raise RuntimeError(
                    f"Completed collection job {job.id} has no completion time"
                )

            offer = job.competitor_offer
            result = CollectionCompletedPayloadV1.model_validate(job.result_data)
            new_availability = CompetitorAvailabilityStatus(
                result.availability_status.lower()
            )
            new_price = offer.current_price if result.price is None else result.price
            new_currency = (
                offer.currency if result.currency is None else result.currency
            )
            price_changed = (
                new_price != offer.current_price or new_currency != offer.currency
            )
            availability_changed = new_availability != offer.availability_status

            if price_changed:
                offer.current_price = new_price
                offer.currency = new_currency
                offer.current_price_version += 1
            offer.availability_status = new_availability
            offer.last_checked_at = observed_at

            job.data_changed = availability_changed or price_changed
            if job.data_changed:
                changed_jobs += 1

            work.price_observation.add(
                PriceObservation(
                    organization_id=job.organization_id,
                    competitor_offer_id=offer.id,
                    collection_job_id=job.id,
                    price=result.price,
                    currency=result.currency,
                    availability_status=new_availability,
                    price_version=offer.current_price_version,
                    observed_at=observed_at,
                )
            )

        batch.changed_jobs = changed_jobs

        if batch.failed_jobs > 0 and batch.succeeded_jobs > 0:
            batch.status = CollectionBatchStatus.PARTIAL

        if batch.failed_jobs == 0 and (batch.succeeded_jobs == batch.total_jobs and batch.completed_jobs == batch.total_jobs):
            batch.status = CollectionBatchStatus.COMPLETED

        if batch.succeeded_jobs == 0 or batch.completed_jobs == 0:
            batch.status = CollectionBatchStatus.FAILED

        batch.completed_at = datetime.now(UTC)

        if (
            batch.trigger_type == CollectionBatchTriggerType.MANUAL
            and batch.status == CollectionBatchStatus.COMPLETED
        ):
            cutoff = batch.completed_at + timedelta(
                seconds=settings.scheduled_refresh_min_interval_seconds
            )

            next_refresh_at = calculate_next_refresh_at(
                batch.organization_id,
                batch.product_id,
                cutoff - datetime.resolution,
            )

            await work.products.advance_next_refresh_at_if_before(
                organization_id=batch.organization_id,
                product_id=batch.product_id,
                cutoff=cutoff,
                next_refresh_at=next_refresh_at,
            )

        if batch.trigger_type == CollectionBatchTriggerType.SCHEDULED:
            if had_timeouts:
                await work.breaker.to_open_from_probe_running(batch.id)
            else:
                await work.breaker.to_closed_from_probe_running(batch.id)

        if batch.changed_jobs > 0:
            new_competitor_version = await work.products.change_competitor_price_version(
                organization_id=batch.organization_id,
                product_id=batch.product_id
            )

            payload = CompetitorPricesUpdatedPayloadV1(
                organization_id=batch.organization_id,
                product_id=batch.product_id,
                prices_version=new_competitor_version,
            )
            work.outbox.add(
                RabbitMqOutbox(
                    aggregate_type="product",
                    aggregate_id=batch.product_id,
                    event_type="product.competitor_prices_updated",
                    schema_version=1,
                    payload=payload.model_dump(mode="json"),
                )
            )

    async def expire_stale_batches(self, limit: int) -> int:
        expire_count = 0
        older_than = datetime.now(UTC) - self._batch_timeout

        async with self._uow_factory() as work:
            batch_ids = await work.collection_batches.list_expired_ids(older_than, limit)

        for batch_id in batch_ids:
            is_expire = await self.expire_batch(batch_id)
            if is_expire:
                expire_count += 1

        return expire_count

    async def allow_probe_if_due(self, *, now: datetime) -> bool:
        cooldown = timedelta(
            seconds=get_settings().breaker_condition_change_interval_seconds
        )
        async with self._uow_factory() as work:
            breaker = await work.breaker.get_for_update()
            if (
                breaker.condition != SchedulerBreakerCondition.OPEN
                or now < breaker.updated_at + cooldown
            ):
                return False

            if not await work.breaker.to_probe_allowed_from_open():
                return False
            await work.commit()
            return True
