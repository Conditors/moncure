from fastapi import APIRouter, status

router = APIRouter(tags=["Collection Batches"])

@router.post(
    "/products/{product_id}/refresh",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Запустить ручную пачку для всех активных конкурентов товара."
)
async def refresh_product_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.get(
    "/collection-batches/{batch_id}",
    status_code=status.HTTP_200_OK,
    summary="Получить статус и прогресс пачки."
)
async def get_batch_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.get(
    "/competitors/{competitor_id}/price-history",
    status_code=status.HTTP_200_OK,
    summary="Получить историю цены и доступности одного предложения с указанием источника наблюдения."
)
async def get_competitor_price_history():
    return status.HTTP_501_NOT_IMPLEMENTED
