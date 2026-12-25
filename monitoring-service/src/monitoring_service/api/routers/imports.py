from fastapi import APIRouter, status

router = APIRouter(tags=["Imports"])

@router.post(
    "/products/imports",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Запуск импорта своего товара по URL.",
)
async def create_product_import():
    return status.HTTP_501_NOT_IMPLEMENTED


@router.post(
    "/products/{product_id}/competitors/imports",
    status_code=status.HTTP_202_ACCEPTED,
    summary="Запуск импорта предложения конкурента."
)
async def create_competitor_import():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.get(
    "/imports/{import_id}",
    status_code=status.HTTP_200_OK,
    summary="Статус импорта, черновик при готовности, ошибка или ID созданной записи."
)
async def get_import_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED


@router.post(
    "/imports/{import_id}/confirm",
    status_code=status.HTTP_201_CREATED,
    summary="Подтверждение черновика своего товара или предложения конкурента."
)
async def confirm_import_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED

@router.post(
    "/imports/{import_id}/reject",
    status_code=status.HTTP_200_OK,
    summary="Отклонение готового черновика с сохранением задания в истории импортов."
)
async def reject_import_by_id():
    return status.HTTP_501_NOT_IMPLEMENTED


@router.get(
    "/imports",
    status_code=status.HTTP_200_OK,
    summary="Список импортов с фильтром по статусу для возвращения к черновикам после закрытия интерфейса."
)
async def get_imports():
    return status.HTTP_501_NOT_IMPLEMENTED
