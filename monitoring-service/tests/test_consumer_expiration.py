from datetime import timedelta
from unittest.mock import AsyncMock, Mock

import pytest
from sqlalchemy.exc import DBAPIError

from monitoring_service.entrypoints.consumer import _expire_stale_collections

pytestmark = pytest.mark.asyncio


@pytest.mark.parametrize("failing_check", ["import", "collection_batch"])
async def test_expiration_checks_recover_independently(
    failing_check: str, caplog: pytest.LogCaptureFixture
) -> None:
    expire_imports = AsyncMock()
    expire_batches = AsyncMock()
    checks = {"import": expire_imports, "collection_batch": expire_batches}
    checks[failing_check].side_effect = [OSError("database offline"), 0]
    import_service = Mock(expire_stale_imports=expire_imports)
    update_service = Mock(expire_stale_batches=expire_batches)

    await _expire_stale_collections(
        import_service, update_service, import_timeout=timedelta(minutes=5)
    )
    expire_imports.assert_awaited_once()
    expire_batches.assert_awaited_once_with(limit=100)
    assert caplog.messages == [f"{failing_check}.expiration_retry"]

    await _expire_stale_collections(
        import_service, update_service, import_timeout=timedelta(minutes=5)
    )
    assert expire_imports.await_count == 2
    assert expire_batches.await_count == 2
    assert caplog.messages == [f"{failing_check}.expiration_retry"]


async def test_permanent_batch_expiration_error_propagates() -> None:
    error = DBAPIError(None, None, Mock(sqlstate="23505"))
    import_service = Mock(expire_stale_imports=AsyncMock())
    update_service = Mock(expire_stale_batches=AsyncMock(side_effect=error))

    with pytest.raises(DBAPIError) as raised:
        await _expire_stale_collections(
            import_service, update_service, import_timeout=timedelta(minutes=5)
        )

    assert raised.value is error
