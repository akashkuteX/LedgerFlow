"""Long-running reconciliation worker. Safe to run more than one: only one is active."""

from __future__ import annotations

import os
import signal
import threading

from prometheus_client import start_http_server
from sqlalchemy.exc import SQLAlchemyError

from ledgerflow.config import load_settings
from ledgerflow.db.engine import make_engine
from ledgerflow.faults import worker_hook
from ledgerflow.observability.logs import configure_logging, log
from ledgerflow.services.reconciliation import Reconciler


def main() -> None:
    configure_logging()
    settings = load_settings()
    engine = make_engine(settings)
    reconciler = Reconciler(
        engine,
        interval_s=settings.reconciliation_interval_s,
        grace_seconds=settings.settlement_grace_s,
        hook=worker_hook(settings),
    )
    if port := os.environ.get("LEDGERFLOW_WORKER_METRICS_PORT"):
        start_http_server(int(port))
    stop = threading.Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stop.set())
    log("worker_started")
    delay = 1.0
    while not stop.wait(delay):
        try:
            reconciler.step()
            delay = 1.0
        except (SQLAlchemyError, RuntimeError) as exc:
            delay = min(delay * 2, 30.0)
            log("worker_step_failed", 40, error=type(exc).__name__, retry_in_s=delay)
    engine.dispose()
    log("worker_stopped")


if __name__ == "__main__":
    main()
