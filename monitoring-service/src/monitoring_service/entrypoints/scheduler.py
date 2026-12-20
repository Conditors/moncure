import asyncio
import logging

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from monitoring_service.entrypoints.publisher import create_uow
from monitoring_service.services.competitor_price_update import CompetitorPriceUpdateService
from monitoring_service.services.scheduled_refresh import ScheduledRefreshService

logger = logging.getLogger(__name__)

async def main():

    update_service = CompetitorPriceUpdateService(create_uow)

    scheduled_service = ScheduledRefreshService(
        uow_factory=create_uow,
        service=update_service,
    )

    scheduler = AsyncIOScheduler()
    scheduler.add_job(scheduled_service.run_once, "interval", seconds=10, max_instances=1)
    scheduler.start()

    logger.info("scheduler started")

    try:
        await asyncio.Future()

    finally: 
        scheduler.shutdown()
        logger.info("scheduler killed")


if __name__ == "__main__":
    asyncio.run(main())
