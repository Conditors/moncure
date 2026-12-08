from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import selectinload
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
