from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker

from monitoring_service.contracts.collection import CollectionRequestedV1
from monitoring_service.db.models import RabbitMqOutbox
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.rabbitmq.outbox_payload import OutboxSerializationError
from monitoring_service.services.outbox_recovery import (
    OutboxRecoveryError,
    requeue_failed_event,
)
from monitoring_service.workers.rabbitmq_outbox import RabbitMqOutoxPublisher

pytestmark = pytest.mark.asyncio


async def test_bad_outbox_events_are_skipped_and_repaired_event_keeps_id(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    bad_id, unknown_id, valid_id, job_id = (uuid4() for _ in range(4))
    payload: dict[str, object] = {
        "job_id": str(job_id),
        "job_kind": "COLLECTION_JOB",
        "url": "https://example.com/product",
    }
    oldest = datetime(2000, 1, 1, tzinfo=UTC)
    async with sessions.begin() as writer:
        for offset, (event_id, event_type, data) in enumerate(
            [
                (bad_id, "collection.requested", {}),
                (unknown_id, "unknown.event", payload),
                (valid_id, "collection.requested", payload),
            ]
        ):
            writer.add(
                RabbitMqOutbox(
                    event_id=event_id,
                    aggregate_type="collection_job",
                    aggregate_id=job_id,
                    event_type=event_type,
                    payload=data,
                    occurred_at=oldest + timedelta(seconds=offset),
                )
            )

    def create_uow() -> UnitOfWork:
        return UnitOfWork(sessions)

    publish = AsyncMock()
    monkeypatch.setattr(
        "monitoring_service.workers.rabbitmq_outbox.publish_message", publish
    )
    exchanges = {"collection.requested": Mock()}
    publisher = RabbitMqOutoxPublisher(create_uow, exchanges, batch_size=3)
    assert await publisher.publish_batch() == 1
    assert publish.await_args is not None
    assert publish.await_args.kwargs["message_id"] == str(valid_id)

    async with create_uow() as work:
        bad = await work.outbox.get_by_id_for_update(bad_id)
        unknown = await work.outbox.get_by_id_for_update(unknown_id)
        assert bad is not None and bad.failed_at is not None
        assert bad.failure_code == "invalid_payload" and bad.published_at is None
        assert unknown is not None and unknown.failed_at is not None
        assert unknown.failure_code == "unsupported_event_type"
        candidates = await work.outbox.get_unpublished_batch(limit=3)
        assert not {bad_id, unknown_id, valid_id}.intersection(
            event.event_id for event in candidates
        )

    with pytest.raises(OutboxSerializationError, match="invalid_payload"):
        await requeue_failed_event(
            create_uow, bad_id, replacement_payload={"url": "invalid"}
        )
    async with sessions() as reader:
        bad = await reader.get(RabbitMqOutbox, bad_id)
        assert bad is not None and bad.failed_at is not None and bad.payload == {}

    await requeue_failed_event(create_uow, bad_id, replacement_payload=payload)
    async with sessions() as reader:
        bad = await reader.get(RabbitMqOutbox, bad_id)
        assert bad is not None and bad.failed_at is None and bad.failure_code is None
        assert bad.published_at is None

    publisher = RabbitMqOutoxPublisher(create_uow, exchanges, batch_size=1)
    publish.side_effect = OSError("broker offline")
    with pytest.raises(OSError, match="broker offline"):
        await publisher.publish_batch()
    async with sessions() as reader:
        bad = await reader.get(RabbitMqOutbox, bad_id)
        assert bad is not None and bad.failed_at is None and bad.published_at is None

    publish.side_effect = None
    assert await publisher.publish_batch() == 1
    assert publish.await_args is not None
    envelope = CollectionRequestedV1.model_validate_json(
        publish.await_args.kwargs["body"]
    )
    assert envelope.message_id == bad_id and envelope.job_id == job_id
    async with sessions() as reader:
        repaired = await reader.get(RabbitMqOutbox, bad_id)
        assert repaired is not None and repaired.published_at is not None
    with pytest.raises(OutboxRecoveryError, match="failed and unpublished"):
        await requeue_failed_event(create_uow, bad_id)


@pytest.mark.parametrize("published", [False, True])
async def test_outbox_rejects_inconsistent_failure_state(
    engine: AsyncEngine, published: bool
) -> None:
    sessions = async_sessionmaker(engine)
    now = datetime.now(UTC)
    with pytest.raises(IntegrityError, match="ck_rabbitmq_outbox_failure_state"):
        async with sessions.begin() as writer:
            writer.add(
                RabbitMqOutbox(
                    aggregate_type="collection_job",
                    aggregate_id=uuid4(),
                    event_type="collection.requested",
                    payload={},
                    published_at=now if published else None,
                    failed_at=now,
                    failure_code="invalid_payload" if published else None,
                )
            )
