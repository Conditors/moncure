import asyncio
from datetime import UTC, datetime

from apscheduler.schedulers.asyncio import AsyncIOScheduler

from monitoring_service.db.repositories.product import ProductRepository
from monitoring_service.db.uow import UnitOfWork
from monitoring_service.db.session import async_session_factory

async def job():
    async with UnitOfWork(session_factory=async_session_factory) as work:
        products = await work.products.list_products_for_refresh(datetime.now(UTC), 5)
        print(products)



async def main():



    scheduler = AsyncIOScheduler()
    scheduler.add_job(job, "interval", seconds=10, max_instances=1)
    scheduler.start()
    print("scheduler starting")

    try:
        await asyncio.Future()

    finally: 
        scheduler.shutdown()
        print("scheduler killed")


if __name__ == "__main__":
    asyncio.run(main())