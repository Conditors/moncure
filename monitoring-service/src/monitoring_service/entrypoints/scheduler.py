import asyncio
import logging

from apscheduler.schedulers.asyncio import AsyncIOScheduler  # type: ignore[import-untyped]

from monitoring_service.config import get_settings
from monitoring_service.db.session import create_uow
from monitoring_service.services.competitor_price_update import (
    CompetitorPriceUpdateService,
)
from monitoring_service.services.scheduled_refresh import ScheduledRefreshService

logger = logging.getLogger(__name__)

async def main() -> None:

    update_service = CompetitorPriceUpdateService(create_uow)

    scheduled_service = ScheduledRefreshService(
        uow_factory=create_uow,
        service=update_service,
    )

    scheduler = AsyncIOScheduler()
    scheduler.add_job(
        scheduled_service.run_once,
        "interval",
        seconds=get_settings().scheduler_interval_seconds,
        max_instances=1,
    )
    scheduler.start()

    logger.info("scheduler started")

    try:
        await asyncio.Future()

    finally:
        scheduler.shutdown()
        logger.info("scheduler killed")


if __name__ == "__main__":
    asyncio.run(main())
