import logging
from collections.abc import Callable
from datetime import UTC, datetime
from uuid import uuid4

from monitoring_service.config import get_settings
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
)

settings = get_settings()
logger = logging.getLogger(__name__)


class ScheduledRefreshService:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
        service: CompetitorPriceUpdateService,
    ):
        self._uow_factory = uow_factory
        self._service = service

    async def run_once(self) -> None:
        now = datetime.now(UTC)

        await self._service.allow_probe_if_due(now=now)

        scheduler_limit = settings.max_scheduler_limit
        unfinished_limit = settings.max_unfinished_collection_job_limit

        async with self._uow_factory() as work:
            unfinished_jobs = await work.collection_batches.count_unfinished_scheduled_jobs()

            if unfinished_jobs >= unfinished_limit:
                return

            available_unfinished_jobs = unfinished_limit - unfinished_jobs

            refresh_products = await work.products.list_products_for_refresh(
                now=now,
                limit=settings.scheduler_product_fetch_limit,
                max_batch_jobs=min(scheduler_limit, unfinished_limit),
            )

        deferred_index = None
        max_lookahead = 5

        for index, (organization_id, product_id) in enumerate(refresh_products):
            if scheduler_limit <= 0 or available_unfinished_jobs <= 0:
                break

            if deferred_index is not None and index > deferred_index + max_lookahead:
                break

            available_jobs = min(scheduler_limit, available_unfinished_jobs)

            result = await self._service.start_scheduled_update(
                organization_id=organization_id,
                product_id=product_id,
                request_id=uuid4(),
                now=now,
                available_jobs=available_jobs,
            )

            if result.outcome == "created":
                scheduler_limit -= result.required_jobs
                available_unfinished_jobs -= result.required_jobs
                continue

            if result.outcome == "breaker_blocked":
                break

            if result.outcome == "insufficient_budget":
                if (
                    result.required_jobs > settings.max_scheduler_limit
                    or result.required_jobs > unfinished_limit
                ):
                    logger.warning(
                        "Product %s requires %s jobs and exceeds scheduler capacity",
                        product_id,
                        result.required_jobs,
                    )
                    continue

                if result.required_jobs > available_unfinished_jobs:
                    break

                if result.required_jobs > scheduler_limit:
                    if deferred_index is None:
                        deferred_index = index

                    continue




       

