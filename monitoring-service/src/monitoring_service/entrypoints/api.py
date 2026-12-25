from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, APIRouter

from monitoring_service.db.session import async_engine
from monitoring_service.api.routers.imports import router as import_router
from monitoring_service.api.routers.products import router as product_router
from monitoring_service.api.routers.competitors import router as competitor_router
from monitoring_service.api.routers.collection_batches import router as collection_batches_router

api_router = APIRouter(prefix="/monitoring")

@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    yield
    await async_engine.dispose()

app = FastAPI(
    lifespan=lifespan,
    title="Monitoring Service",
    version="0.1.0"
)

api_router.include_router(import_router)
api_router.include_router(product_router)
api_router.include_router(competitor_router)
api_router.include_router(collection_batches_router)

app.include_router(api_router)