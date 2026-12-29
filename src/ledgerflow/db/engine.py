"""Engine construction: bounded pool and server-side timeouts on every session."""

from __future__ import annotations

from sqlalchemy import Engine, create_engine

from ledgerflow.config import Settings


def make_engine(settings: Settings) -> Engine:
    options = (
        f"-c lock_timeout={settings.lock_timeout_ms}"
        f" -c statement_timeout={settings.statement_timeout_ms}"
        f" -c idle_in_transaction_session_timeout={settings.idle_in_transaction_timeout_ms}"
        " -c timezone=UTC"
    )
    return create_engine(
        settings.database_url,
        pool_size=settings.pool_size,
        max_overflow=0,
        pool_timeout=settings.pool_timeout_s,
        isolation_level="READ COMMITTED",
        connect_args={
            "options": options,
            "application_name": settings.application_name,
            "connect_timeout": 5,
        },
    )
