from sqlalchemy.ext.asyncio import AsyncSession

from monitoring_service.db.models.collection_jobs import CollectionJob

class CollectionJobRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    def add_many(self, jobs: list[CollectionJob]) -> None:
        self._session.add_all(jobs)