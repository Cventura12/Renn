from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI

from renn.config import settings
from renn.database import create_db_and_tables
from renn.middleware.logging import RequestLoggingMiddleware
from renn.routers import api_router
from renn.routers.cron import cron_router
from renn.routers.webhooks import webhooks_router


@asynccontextmanager
async def lifespan(app: FastAPI):
    if settings.ENVIRONMENT.lower() == "development":
        await create_db_and_tables()
    yield


def create_app() -> FastAPI:
    app = FastAPI(title="Renn", lifespan=lifespan)
    app.add_middleware(RequestLoggingMiddleware)
    app.include_router(api_router)
    app.include_router(webhooks_router)
    app.include_router(cron_router)
    return app


app = create_app()
