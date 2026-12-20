from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import joinedload, selectinload
from sqlalchemy.ext.asyncio import AsyncSession

from monitoring_service.db.models.collection_jobs import CollectionJob, CollectionJobStatus
from monitoring_service.db.models.competitor_offer import CompetitorOffer

class CollectionJobRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    def add_many(self, jobs: list[CollectionJob]) -> None:
        self._session.add_all(jobs)

    async def get_by_id(self, job_id: UUID) -> CollectionJob | None:
        statement = (
            select(CollectionJob)
            .where(CollectionJob.id == job_id)
        )
        job = await self._session.execute(statement)
        return job.scalar_one_or_none()

    async def list_by_ids_with_batches(self, job_ids: set[UUID]) -> dict[UUID, CollectionJob]:
        if not job_ids:
            return {}
        statement = (
            select(CollectionJob)
            .options(joinedload(CollectionJob.batch))
            .where(CollectionJob.id.in_(job_ids))
        )
        jobs = await self._session.scalars(statement)
        return {job.id: job for job in jobs}

    async def get_batch_id_by_job_id(self, job_id: UUID) -> UUID | None:
        statement = (
            select(CollectionJob.batch_id)
            .where(CollectionJob.id == job_id)
        )
        batch_id = await self._session.execute(statement)
        return batch_id.scalar_one_or_none()

    async def list_unfinished_by_batch(
        self, 
        organization_id: UUID, 
        batch_id: UUID
    ) -> list[CollectionJob]:

        statement = (
            select(CollectionJob)
            .where(
                (CollectionJob.organization_id == organization_id),
                (CollectionJob.batch_id == batch_id),
                (CollectionJob.status.in_(
                    (CollectionJobStatus.PENDING, CollectionJobStatus.PROCESSING)
                    )
                ),
            )
        )

        jobs = await self._session.execute(statement)
        return list(jobs.scalars().all())

    async def list_completed_by_batch_with_offers(self, organization_id: UUID, batch_id: UUID) -> list[CollectionJob]:
        statement = (
            select(CollectionJob)
            .options(selectinload(CollectionJob.competitor_offer))
            .where(
                (CollectionJob.organization_id == organization_id),
                (CollectionJob.batch_id == batch_id),
                (CollectionJob.status == CollectionJobStatus.COMPLETED),
            )
        )
        result = await self._session.execute(statement)
        return list(result.scalars().all())
