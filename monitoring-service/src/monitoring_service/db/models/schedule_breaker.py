from enum import StrEnum
from uuid import UUID

from sqlalchemy import (
    ForeignKey,
    Integer, 
    CheckConstraint, 
    Enum as SAEnum, 
    Uuid
)
from sqlalchemy.orm import Mapped, mapped_column

from monitoring_service.db.models.base import Base
from monitoring_service.db.models.mixins import UpdatedAtMixin

class SchedulerBreakerCondition(StrEnum):
    OPEN = "open"
    CLOSED = "closed"
    PROBE_ALLOWED = "probe_allowed"
    PROBE_RUNNING = "probe_running"

class ScheduleBreaker(Base, UpdatedAtMixin):
    __tablename__ = "schedule_breaker"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=False)
    condition: Mapped[SchedulerBreakerCondition] = mapped_column(
        SAEnum(
            SchedulerBreakerCondition,
            name="schedule_breaker_status",
            values_callable=lambda enum_cls: [item.value for item in enum_cls],
        ),
        server_default=SchedulerBreakerCondition.CLOSED,
        nullable=False,
    )
    probe_batch_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("collection_batches.id"), nullable=True
    )

    __table_args__ = (
        CheckConstraint("id = 1", name="ck_schedule_breaker_id"),
        CheckConstraint(
            "(condition = 'probe_running') = (probe_batch_id IS NOT NULL)",
            name="ck_schedule_breaker_probe_batch",
        ),
    )