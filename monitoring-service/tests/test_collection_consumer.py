from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from sqlalchemy.exc import DBAPIError

from monitoring_service.contracts.collection import (
    CollectionFailedErrorV1,
    CollectionFailedV1,
)
from monitoring_service.exceptions.domain_exceptions import ImportJobNotFoundError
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
        ack=AsyncMock(),
        reject=AsyncMock(),
    )


@pytest.mark.parametrize("applied", [True, False])
async def test_ack_after_service_returns(delivery: Mock, applied: bool) -> None:
    async def apply(event: CollectionFailedV1) -> bool:
        delivery.ack.assert_not_awaited()
        return applied

    service = Mock(apply_collection_result=AsyncMock(side_effect=apply))
    await handle_collection_completed(
        delivery, service=service, retry_exchange=Mock(), max_retry_attempts=3
    )
    delivery.ack.assert_awaited_once()
    delivery.reject.assert_not_awaited()


@pytest.mark.parametrize(
    "scenario", ["invalid_json", "unsupported_job", "unknown_job", "integrity"]
)
async def test_permanent_failure_goes_to_dlq(
    delivery: Mock, event: CollectionFailedV1, scenario: str
) -> None:
    service = Mock(apply_collection_result=AsyncMock())
    if scenario == "invalid_json":
        delivery.body = b"{"
    elif scenario == "unsupported_job":
        delivery.body = (
            event.model_copy(update={"job_kind": "COLLECTION_JOB"})
            .model_dump_json()
            .encode()
        )
    elif scenario == "unknown_job":
        service.apply_collection_result.side_effect = ImportJobNotFoundError(
            event.job_id
        )
    else:
        service.apply_collection_result.side_effect = DBAPIError(
            None, None, Mock(sqlstate="23505")
        )
    await handle_collection_completed(
        delivery, service=service, retry_exchange=Mock(), max_retry_attempts=3
    )
    if scenario in {"invalid_json", "unsupported_job"}:
        service.apply_collection_result.assert_not_awaited()
    delivery.reject.assert_awaited_once_with(requeue=False)
    delivery.ack.assert_not_awaited()


@pytest.mark.parametrize("retry_count", [2, 3, -1, True])
async def test_retry_uses_confirm_and_enforces_limit(
    delivery: Mock,
    event: CollectionFailedV1,
    monkeypatch: pytest.MonkeyPatch,
    retry_count: int,
) -> None:
    delivery.headers = {"x-retry-count": retry_count}
    service = Mock(
        apply_collection_result=AsyncMock(
            side_effect=DBAPIError(None, None, Mock(sqlstate="40P01"))
        )
    )
    exchange = Mock()

    async def confirm(**kwargs: object) -> None:
        delivery.ack.assert_not_awaited()

    publish = AsyncMock(side_effect=confirm)
    monkeypatch.setattr(retry, "publish_message", publish)
    await handle_collection_completed(
        delivery, service=service, retry_exchange=exchange, max_retry_attempts=3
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


async def test_retry_publish_failure_requeues_original(
    delivery: Mock, monkeypatch: pytest.MonkeyPatch
) -> None:
    service = Mock(
        apply_collection_result=AsyncMock(side_effect=OSError("database offline"))
    )
    monkeypatch.setattr(retry, "publish_message", AsyncMock(side_effect=TimeoutError))
    sleep = AsyncMock()
    monkeypatch.setattr(retry.asyncio, "sleep", sleep)
    await handle_collection_completed(
        delivery, service=service, retry_exchange=Mock(), max_retry_attempts=3
    )
    sleep.assert_awaited_once()
    delivery.reject.assert_awaited_once_with(requeue=True)
    delivery.ack.assert_not_awaited()
