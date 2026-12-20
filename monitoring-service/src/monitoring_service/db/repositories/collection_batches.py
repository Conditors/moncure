
from datetime import datetime
from uuid import UUID

from sqlalchemy import select, func
from sqlalchemy.ext.asyncio import AsyncSession

from monitoring_service.db.models.collection_batches import (
    CollectionBatch, 
    CollectionBatchStatus, 
    CollectionBatchTriggerType,
)

class CollectionBatchRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    def add(self, batch: CollectionBatch) -> None:
        self._session.add(batch)

    async def get_by_id_for_update(self, batch_id: UUID) -> CollectionBatch | None:
        statement = (
            select(CollectionBatch)
            .where(CollectionBatch.id == batch_id)
            .with_for_update()
        )
        batch = await self._session.execute(statement)
        return batch.scalar_one_or_none()


    async def get_active_by_product(self, organization_id: UUID, product_id: UUID) -> CollectionBatch | None:
        statement = (
            select(CollectionBatch)
            .where(
                (CollectionBatch.organization_id == organization_id),
                (CollectionBatch.product_id == product_id),
                (CollectionBatch.status.in_((
                    CollectionBatchStatus.PENDING,
                    CollectionBatchStatus.PROCESSING,
                    ))
                ),
            )
        )
        batch = await self._session.execute(statement)
        return batch.scalar_one_or_none()

    async def list_expired_ids(self, older_than: datetime, limit: int) -> list[UUID]:
        statement = (
            select(CollectionBatch.id)
            .where(
                (CollectionBatch.created_at <= older_than),
                (CollectionBatch.status.in_(
                    (CollectionBatchStatus.PENDING, CollectionBatchStatus.PROCESSING)
                    )
                ),
            )
            .order_by(CollectionBatch.created_at, CollectionBatch.id)
            .limit(limit)
        )
        ids = await self._session.execute(statement)
        return list(ids.scalars().all())

    async def count_unfinished_scheduled_jobs(self) -> int:
        statement = (
            select(func.coalesce(
                func.sum(CollectionBatch.total_jobs - CollectionBatch.completed_jobs), 0
                )
            )
            .where(
                (CollectionBatch.trigger_type == CollectionBatchTriggerType.SCHEDULED),
                (CollectionBatch.status.in_(
                    (CollectionBatchStatus.PENDING, CollectionBatchStatus.PROCESSING)
                    )
                ),
            )
        )
        jobs = await self._session.execute(statement)
        return jobs.scalar_one()