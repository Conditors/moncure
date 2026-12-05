from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from monitoring_service.contracts.collection import CollectionRequestedPayloadV1
from monitoring_service.db.models.collection_batches import (
    CollectionBatch,
    CollectionBatchStatus,
    CollectionBatchTriggerType,
)
from monitoring_service.db.models.collection_jobs import CollectionJob
from monitoring_service.db.models.rabbitmq_outbox import RabbitMqOutbox
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.exceptions.domain_exceptions import ProductNotFoundError


@dataclass(frozen=True)
class StartManualUpdateResult:
    outcome: Literal["created", "already_running", "no_active_offers"]
    batch_id: UUID | None = None
    status: CollectionBatchStatus | None = None


class CompetitorPriceUpdateService:
    def __init__(self, uow_factory: Callable[[], UnitOfWork]) -> None:
        self._uow_factory = uow_factory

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

            candidate = CollectionBatch(
                request_id=request_id,
                organization_id=organization_id,
                product_id=product_id,
                trigger_type=CollectionBatchTriggerType.MANUAL,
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

            result = StartManualUpdateResult(
                outcome="created", batch_id=candidate.id, status=candidate.status
            )
            await work.commit()
            return result

    async def _finalize_batch(self,):
        ...

    async def apply_collection_result(self):
        ...

    async def expire_batch(self,):
        ...

    
