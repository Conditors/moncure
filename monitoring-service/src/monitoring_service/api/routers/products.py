from fastapi import APIRouter, status

router = APIRouter(prefix="/products", tags=["Products"])

@router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    summary="Ручное создание без URL."
)
async def create_product():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.get(
    "",
    status_code=status.HTTP_200_OK,
    summary="Список товаров организации. Фильтр `is_active=false` показывает архив."
)
async def get_products():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.get(
    "/{product_id}",
    status_code=status.HTTP_200_OK,
    summary="Карточка своего товара."
)
async def get_product_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED
    
@router.patch(
    "/{product_id}",
    status_code=status.HTTP_200_OK,
    summary="Редактирование данных, включая цену."
)
async def update_product_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.delete(
    "/{product_id}",
    status_code=status.HTTP_204_NO_CONTENT,
    summary="Архивирование, при активной пачке возвращается конфликт."
)
async def archive_product_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.post(
    "/{product_id}/restore",
    status_code=status.HTTP_200_OK,
    summary="Восстановление архивированного товара."
)
async def restore_product_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED
