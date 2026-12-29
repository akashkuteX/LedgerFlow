"""Application factory and server entry point."""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from anyio import to_thread
from fastapi import FastAPI

from ledgerflow.api import routes
from ledgerflow.api.auth import KeyRing
from ledgerflow.api.errors import install_error_handlers
from ledgerflow.api.health import router as health_router
from ledgerflow.api.middleware import RequestMiddleware
from ledgerflow.config import Settings, load_settings
from ledgerflow.db.engine import make_engine
from ledgerflow.observability.logs import configure_logging
from ledgerflow.observability.metrics import prepare_multiprocess_dir
from ledgerflow.services.posting import PostingService


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    configure_logging()
    engine = make_engine(settings)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        # One thread per connection. More would only compete for the pool and the GIL;
        # waiting requests queue on the event loop instead. See docs/performance.md.
        to_thread.current_default_thread_limiter().total_tokens = settings.pool_size
        yield
        engine.dispose()

    app = FastAPI(title="LedgerFlow", version="2.0.0", lifespan=lifespan)
    app.state.settings = settings
    app.state.engine = engine
    app.state.keys = KeyRing(settings.api_keys)
    app.state.posting = PostingService(engine, settings.max_attempts)
    app.include_router(health_router)
    app.include_router(routes.router)
    app.include_router(routes.admin)
    install_error_handlers(app)
    app.add_middleware(RequestMiddleware)
    return app


def run() -> None:
    settings = load_settings()
    prepare_multiprocess_dir()
    uvicorn.run(
        "ledgerflow.main:create_app",
        factory=True,
        host=settings.host,
        port=settings.port,
        workers=settings.workers,
        access_log=False,
        proxy_headers=False,
        server_header=False,
        timeout_graceful_shutdown=15,
    )


if __name__ == "__main__":
    run()
