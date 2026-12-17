from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from monitoring_service.db.models.schedule_breaker import (
    ScheduleBreaker,
    SchedulerBreakerCondition,
)


class SchedulerBreakerRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    async def get_for_update(self) -> ScheduleBreaker:
        statement = (
            select(ScheduleBreaker)
            .where(ScheduleBreaker.id == 1)
            .with_for_update()
        )
        breaker = await self._session.execute(statement)
        return breaker.scalar_one()

    async def to_open_from_closed(self) -> bool:
        statement = (
            update(ScheduleBreaker)
            .where(
                ScheduleBreaker.id == 1,
                ScheduleBreaker.condition == SchedulerBreakerCondition.CLOSED,
            )
            .values(condition=SchedulerBreakerCondition.OPEN)
            .returning(ScheduleBreaker.id)
        )
        result = await self._session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def to_probe_allowed_from_open(self) -> bool:
        statement = (
            update(ScheduleBreaker)
            .where(
                ScheduleBreaker.id == 1,
                ScheduleBreaker.condition == SchedulerBreakerCondition.OPEN,
            )
            .values(condition=SchedulerBreakerCondition.PROBE_ALLOWED)
            .returning(ScheduleBreaker.id)
        )
        result = await self._session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def to_probe_running_from_probe_allowed(self, batch_id: UUID) -> bool:
        statement = (
            update(ScheduleBreaker)
            .where(
                ScheduleBreaker.id == 1,
                ScheduleBreaker.condition == SchedulerBreakerCondition.PROBE_ALLOWED,
            )
            .values(
                condition=SchedulerBreakerCondition.PROBE_RUNNING,
                probe_batch_id=batch_id,
            )
            .returning(ScheduleBreaker.id)
        )
        result = await self._session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def to_open_from_probe_running(self, batch_id: UUID) -> bool:
        statement = (
            update(ScheduleBreaker)
            .where(
                ScheduleBreaker.id == 1,
                ScheduleBreaker.condition == SchedulerBreakerCondition.PROBE_RUNNING,
                ScheduleBreaker.probe_batch_id == batch_id,
            )
            .values(
                condition=SchedulerBreakerCondition.OPEN,
                probe_batch_id=None,
            )
            .returning(ScheduleBreaker.id)
        )
        result = await self._session.execute(statement)
        return result.scalar_one_or_none() is not None

    async def to_closed_from_probe_running(self, batch_id: UUID) -> bool:
        statement = (
            update(ScheduleBreaker)
            .where(
                ScheduleBreaker.id == 1,
                ScheduleBreaker.condition == SchedulerBreakerCondition.PROBE_RUNNING,
                ScheduleBreaker.probe_batch_id == batch_id,
            )
            .values(
                condition=SchedulerBreakerCondition.CLOSED,
                probe_batch_id=None,
            )
            .returning(ScheduleBreaker.id)
        )
        result = await self._session.execute(statement)
        return result.scalar_one_or_none() is not None
