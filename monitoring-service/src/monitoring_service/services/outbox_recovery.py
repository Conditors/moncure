from collections.abc import Callable
from uuid import UUID

from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.outbox_payload import serialize_outbox_event


class OutboxRecoveryError(ValueError):
    pass


async def requeue_failed_event(
    uow_factory: Callable[[], UnitOfWork],
    event_id: UUID,
    *,
    replacement_payload: dict[str, object] | None = None,
) -> None:
    async with uow_factory() as work:
        event = await work.outbox.get_by_id_for_update(event_id)
        if event is None:
            raise OutboxRecoveryError("event not found")
        if event.published_at is not None or event.failed_at is None:
            raise OutboxRecoveryError("event must be failed and unpublished")
        if event.failure_code == "collection_expired":
            raise OutboxRecoveryError("collection_expired events cannot be requeued")

        if replacement_payload is not None:
            event.payload = replacement_payload
        serialize_outbox_event(event)

        event.failed_at = None
        event.failure_code = None
        await work.commit()
