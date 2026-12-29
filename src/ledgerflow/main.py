"""Application factory and server entry point."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI

from ledgerflow.api.health import router as health_router
from ledgerflow.config import Settings, load_settings
from ledgerflow.db.engine import make_engine


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    engine = make_engine(settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        engine.dispose()

    app = FastAPI(title="LedgerFlow", version="2.0.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.engine = engine
    app.include_router(health_router)
    return app


def run() -> None:
    settings = load_settings()
    uvicorn.run(
        "ledgerflow.main:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        workers=settings.workers,
        access_log=False,
        timeout_graceful_shutdown=15,
    )


if __name__ == "__main__":
    run()
