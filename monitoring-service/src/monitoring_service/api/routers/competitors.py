from fastapi import APIRouter, status

router = APIRouter(tags=["Competitors"])

@router.get(
    "/products/{product_id}/competitors",
    status_code=status.HTTP_200_OK,
    summary="Список предложений своего товара."
)
async def get_competitors():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.patch(
    "/competitors/{competitor_id}",
    status_code=status.HTTP_200_OK,
    summary="Редактирование предложения, включая ручную корректировку цены. Изменение цены при активной пачке отклоняется."
)
async def update_competitor_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.delete(
    "/competitors/{competitor_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Отключение предложения с сохранением истории.",
)
async def archive_competitor_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.post(
    "/competitors/{competitor_id}/restore",
    status_code=status.HTTP_201_CREATED,
    summary="Восстановление отключённого предложения с сохранением истории."
)
async def restore_competitor_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED
