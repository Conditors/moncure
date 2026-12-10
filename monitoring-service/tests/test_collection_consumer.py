import asyncio
from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock, call
from uuid import uuid4

import pytest
from aio_pika.exceptions import ChannelInvalidStateError
from sqlalchemy.exc import DBAPIError

from monitoring_service.contracts.collection import (
    CollectionFailedErrorV1,
    CollectionFailedV1,
    JobKind,
)
from monitoring_service.exceptions.domain_exceptions import (
    CollectionBatchNotFoundError,
    CollectionJobNotFoundError,
    ImportJobNotFoundError,
)
from monitoring_service.rabbitmq import retry
from monitoring_service.rabbitmq.topology.collections import (
    COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
)
from monitoring_service.workers.collection_consumer import handle_collection_completed

pytestmark = pytest.mark.asyncio


@pytest.fixture
def event() -> CollectionFailedV1:
    return CollectionFailedV1(
        message_id=uuid4(),
        contract_version=1,
        job_id=uuid4(),
        job_kind="IMPORT_JOB",
        completed_at=datetime.now(UTC),
        status="FAILED",
        data=None,
        error=CollectionFailedErrorV1(
            code="PRICE_NOT_FOUND", message="Price not found"
        ),
    )


@pytest.fixture
def delivery(event: CollectionFailedV1) -> Mock:
    return Mock(
        body=event.model_dump_json().encode(),
        headers={},
        message_id=str(event.message_id),
        correlation_id=None,
        channel=Mock(is_closed=False),
        ack=AsyncMock(),
        reject=AsyncMock(),
    )


@pytest.fixture
def import_service() -> Mock:
    return Mock(apply_collection_result=AsyncMock())


@pytest.fixture
def update_service() -> Mock:
    return Mock(apply_collection_result=AsyncMock())


@pytest.mark.parametrize("job_kind", ["IMPORT_JOB", "COLLECTION_JOB"])
@pytest.mark.parametrize("applied", [True, False])
async def test_ack_after_service_returns(
    delivery: Mock,
    event: CollectionFailedV1,
    import_service: Mock,
    update_service: Mock,
    job_kind: JobKind,
    applied: bool,
) -> None:
    event = event.model_copy(update={"job_kind": job_kind})
    delivery.body = event.model_dump_json().encode()

    async def apply(event: CollectionFailedV1) -> bool:
        delivery.ack.assert_not_awaited()
        return applied

    if job_kind == "IMPORT_JOB":
        selected_service, other_service = import_service, update_service
    else:
        selected_service, other_service = update_service, import_service
    selected_service.apply_collection_result.side_effect = apply

    await handle_collection_completed(
        delivery,
        import_service=import_service,
        update_service=update_service,
        retry_exchange=Mock(),
        max_retry_attempts=3,
    )
    selected_service.apply_collection_result.assert_awaited_once_with(event)
    other_service.apply_collection_result.assert_not_awaited()
    delivery.ack.assert_awaited_once()
    delivery.reject.assert_not_awaited()


@pytest.mark.parametrize(
    "scenario", ["invalid_json", "unsupported_job", "unknown_job", "integrity"]
)
async def test_permanent_failure_goes_to_dlq(
    delivery: Mock,
    event: CollectionFailedV1,
    import_service: Mock,
    update_service: Mock,
    scenario: str,
) -> None:
    if scenario == "invalid_json":
        delivery.body = b"{"
    elif scenario == "unsupported_job":
        delivery.body = (
            event.model_copy(update={"job_kind": "UNKNOWN_JOB"})
            .model_dump_json()
            .encode()
        )
    elif scenario == "unknown_job":
        import_service.apply_collection_result.side_effect = ImportJobNotFoundError(
            event.job_id
        )
    else:
        import_service.apply_collection_result.side_effect = DBAPIError(
            None, None, Mock(sqlstate="23505")
        )
    await handle_collection_completed(
        delivery,
        import_service=import_service,
        update_service=update_service,
        retry_exchange=Mock(),
        max_retry_attempts=3,
    )
    if scenario in {"invalid_json", "unsupported_job"}:
        import_service.apply_collection_result.assert_not_awaited()
    update_service.apply_collection_result.assert_not_awaited()
    delivery.reject.assert_awaited_once_with(requeue=False)
    delivery.ack.assert_not_awaited()


@pytest.mark.parametrize("error_type", [CollectionJobNotFoundError, CollectionBatchNotFoundError])
async def test_missing_collection_target_goes_to_dlq(
    delivery: Mock,
    event: CollectionFailedV1,
    import_service: Mock,
    update_service: Mock,
    error_type: type[CollectionJobNotFoundError] | type[CollectionBatchNotFoundError],
    caplog: pytest.LogCaptureFixture,
) -> None:
    event = event.model_copy(update={"job_kind": "COLLECTION_JOB"})
    delivery.body = event.model_dump_json().encode()
    missing_id = event.job_id if error_type is CollectionJobNotFoundError else uuid4()
    update_service.apply_collection_result.side_effect = error_type(missing_id)

    await handle_collection_completed(
        delivery,
        import_service=import_service,
        update_service=update_service,
        retry_exchange=Mock(),
        max_retry_attempts=3,
    )

    update_service.apply_collection_result.assert_awaited_once_with(event)
    import_service.apply_collection_result.assert_not_awaited()
    delivery.reject.assert_awaited_once_with(requeue=False)
    delivery.ack.assert_not_awaited()
    if error_type is CollectionBatchNotFoundError:
        record, = caplog.records
        assert record.message == "collection_result.batch_not_found"
        assert record.__dict__["batch_id"] == missing_id
        assert record.__dict__["job_id"] == event.job_id


@pytest.mark.parametrize("retry_count", [2, 3, -1, True])
async def test_retry_uses_confirm_and_enforces_limit(
    delivery: Mock,
    event: CollectionFailedV1,
    import_service: Mock,
    update_service: Mock,
    monkeypatch: pytest.MonkeyPatch,
    retry_count: int,
) -> None:
    delivery.headers = {"x-retry-count": retry_count}
    import_service.apply_collection_result.side_effect = DBAPIError(
        None, None, Mock(sqlstate="40P01")
    )
    exchange = Mock()

    async def confirm(**kwargs: object) -> None:
        delivery.ack.assert_not_awaited()

    publish = AsyncMock(side_effect=confirm)
    monkeypatch.setattr(retry, "publish_message", publish)
    await handle_collection_completed(
        delivery,
        import_service=import_service,
        update_service=update_service,
        retry_exchange=exchange,
        max_retry_attempts=3,
    )
    if retry_count == 2:
        publish.assert_awaited_once_with(
            exchange=exchange,
            routing_key=COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
            body=delivery.body,
            message_id=str(event.message_id),
            correlation_id=str(event.job_id),
            headers={"x-retry-count": 3},
        )
        delivery.ack.assert_awaited_once()
        delivery.reject.assert_not_awaited()
    else:
        publish.assert_not_awaited()
        delivery.reject.assert_awaited_once_with(requeue=False)
        delivery.ack.assert_not_awaited()


async def test_retry_publish_waits_for_route_and_keeps_attempt_number(
    delivery: Mock,
    event: CollectionFailedV1,
    import_service: Mock,
    update_service: Mock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    delivery.headers = {"x-retry-count": 2}
    import_service.apply_collection_result.side_effect = OSError("database offline")
    publish = AsyncMock(side_effect=[TimeoutError] * 7 + [None])
    monkeypatch.setattr(retry, "publish_message", publish)

    async def wait(_: int) -> None:
        delivery.ack.assert_not_awaited()
        delivery.reject.assert_not_awaited()

    sleep = AsyncMock(side_effect=wait)
    monkeypatch.setattr(retry, "asyncio", Mock(sleep=sleep))
    exchange = Mock()
    await handle_collection_completed(
        delivery,
        import_service=import_service,
        update_service=update_service,
        retry_exchange=exchange,
        max_retry_attempts=3,
    )
    assert sleep.await_args_list == [call(delay) for delay in (1, 2, 4, 8, 16, 30, 30)]
    assert publish.await_args_list == [
        call(
            exchange=exchange,
            routing_key=COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
            body=delivery.body,
            message_id=str(event.message_id),
            correlation_id=str(event.job_id),
            headers={"x-retry-count": 3},
        )
    ] * 8
    assert delivery.headers == {"x-retry-count": 2}
    assert "message.retry_publish_failed" in caplog.messages
    import_service.apply_collection_result.assert_awaited_once()
    delivery.ack.assert_awaited_once()
    delivery.reject.assert_not_awaited()


@pytest.mark.parametrize("stop", ["channel_closed", "cancelled"])
async def test_retry_publish_stops_without_ack_or_reject(
    delivery: Mock,
    event: CollectionFailedV1,
    monkeypatch: pytest.MonkeyPatch,
    stop: str,
) -> None:
    publish = AsyncMock(side_effect=TimeoutError)
    monkeypatch.setattr(retry, "publish_message", publish)

    async def wait(_: int) -> None:
        if stop == "cancelled":
            raise asyncio.CancelledError
        delivery.channel.is_closed = True

    monkeypatch.setattr(retry, "asyncio", Mock(sleep=wait))
    expectation = pytest.raises(asyncio.CancelledError) if stop == "cancelled" else nullcontext()
    with expectation:
        await retry.retry_or_send_to_dlq(
            delivery,
            Mock(),
            COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
            event_id=str(event.message_id),
            correlation_id=str(event.job_id),
            max_retry_attempts=3,
        )

    publish.assert_awaited_once()
    delivery.ack.assert_not_awaited()
    delivery.reject.assert_not_awaited()


async def test_retry_ack_on_closed_delivery_channel_leaves_broker_to_redeliver(
    delivery: Mock, event: CollectionFailedV1, monkeypatch: pytest.MonkeyPatch
) -> None:
    publish = AsyncMock()
    monkeypatch.setattr(retry, "publish_message", publish)
    delivery.ack.side_effect = ChannelInvalidStateError

    await retry.retry_or_send_to_dlq(
        delivery,
        Mock(),
        COLLECTION_COMPLETED_RETRY_ROUTING_KEY,
        event_id=str(event.message_id),
        correlation_id=str(event.job_id),
        max_retry_attempts=3,
    )

    publish.assert_awaited_once()
    delivery.ack.assert_awaited_once()
    delivery.reject.assert_not_awaited()
