import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.exc import TimeoutError

from monitoring_service.workers.rabbitmq_outbox import (
    RabbitMqOutboxWorker,
    RabbitMqOutoxPublisher,
)


@pytest.mark.asyncio
async def test_worker_retries_after_database_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    publish_batch = AsyncMock(side_effect=[TimeoutError("pool timeout"), 1, asyncio.CancelledError()])
    monkeypatch.setattr(RabbitMqOutoxPublisher, "publish_batch", publish_batch)
    worker = RabbitMqOutboxWorker(
        uow_factory=Mock(),
        batch_size=1,
        outbox_poll_interval_seconds=0.001,
        exchanges_by_event_type={},
    )

    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(worker.run(), timeout=2)

    assert publish_batch.await_count == 3
