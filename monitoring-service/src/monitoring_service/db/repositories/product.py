
from datetime import datetime
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from monitoring_service.db.models.collection_batches import (
    CollectionBatch,
    CollectionBatchStatus,
)
from monitoring_service.db.models.competitor_offer import CompetitorOffer
from monitoring_service.db.models.products import Product


class ProductRepository:
    def __init__(self, session: AsyncSession):
        self._session = session

    def add(self, product: Product) -> None:
        self._session.add(product)

    async def get_by_id(
        self, 
        organization_id: UUID,
        product_id: UUID,
    ) -> Product | None:
        statement = (
            select(Product)
            .where(
                (Product.organization_id == organization_id),
                (Product.id == product_id)
            )
        )
        product = await self._session.execute(statement)
        return product.scalar_one_or_none()

    async def get_by_id_for_update(self, product_id: UUID, organization_id: UUID) -> Product | None:
        statement = (
            select(Product)
            .where(
                Product.id == product_id,
                Product.organization_id == organization_id,
            )
            .with_for_update()
        )

        product = await self._session.execute(statement)
        return product.scalar_one_or_none()



    async def get_by_normalized_url(
        self,
        organization_id: UUID,
        normalized_url: str,
    ) -> Product | None:
        statement = (
            select(Product)
            .where(
                (Product.organization_id == organization_id),
                (Product.normalized_url == normalized_url)
            )
        )
        product = await self._session.execute(statement)
        return product.scalar_one_or_none()

    async def change_competitor_price_version(self, organization_id: UUID, product_id: UUID) -> int:
        statement = (
            update(Product)
            .where(
                Product.id == product_id,
                Product.organization_id == organization_id,
            )
            .values(competitor_prices_version = Product.competitor_prices_version + 1)
            .returning(Product.competitor_prices_version)
        )
        result = await self._session.execute(statement)
        new_version = result.scalar_one()
        return new_version

    async def set_next_refresh_at_if_unset(
        self,
        organization_id: UUID,
        product_id: UUID,
        next_refresh_at: datetime,
    ) -> None:
        statement = (
            update(Product)
            .where(
                (Product.organization_id == organization_id),
                (Product.id == product_id),
                (Product.next_refresh_at.is_(None))
            )
            .values(next_refresh_at=next_refresh_at)
        )

        await self._session.execute(statement)

    async def list_products_for_refresh(
        self, now: datetime, limit: int, *, max_batch_jobs: int
    ) -> list[tuple[UUID, UUID]]:
        active_batches = (
            select(CollectionBatch.id)
            .where(
                CollectionBatch.product_id == Product.id,
                CollectionBatch.organization_id == Product.organization_id,
                CollectionBatch.status.in_((
                    CollectionBatchStatus.PENDING,
                    CollectionBatchStatus.PROCESSING,
                )),
            )
        )
        active_offer_count = (
            select(func.count(CompetitorOffer.id))
            .where(
                CompetitorOffer.organization_id == Product.organization_id,
                CompetitorOffer.product_id == Product.id,
                CompetitorOffer.is_active.is_(True),
            )
            .correlate(Product)
            .scalar_subquery()
        )
        statement = (
            select(Product.organization_id, Product.id)
            .where(
                Product.next_refresh_at <= now,
                ~active_batches.exists(),
                active_offer_count <= max_batch_jobs,
            )
            .order_by(Product.next_refresh_at, Product.id)
            .limit(limit)
        )
        products = await self._session.execute(statement)
        return [
            (organization_id, product_id)
            for organization_id, product_id in products.all()
        ]


    async def advance_next_refresh_at_if_before(
        self,
        organization_id: UUID,
        product_id: UUID,
        cutoff: datetime,
        next_refresh_at: datetime,
    ) -> None:
        statement = (
            update(Product)
            .where(
                Product.organization_id == organization_id,
                Product.id == product_id, 
                Product.next_refresh_at < cutoff,
            )
            .values(next_refresh_at=next_refresh_at)
        )

        await self._session.execute(statement)
