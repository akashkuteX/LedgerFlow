"""Prometheus metrics. Process-local hints for operators: a crash can lose increments, so
the database, not these counters, is the authority on what was committed."""

from __future__ import annotations

import os
from contextlib import suppress
from pathlib import Path

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Histogram,
    generate_latest,
    multiprocess,
)

# With several worker processes the client library opens shared files as soon as a metric is
# defined, so the directory has to exist before the definitions below.
if _directory := os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
    Path(_directory).mkdir(parents=True, exist_ok=True)

_BUCKETS = (0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.15, 0.2, 0.3, 0.5, 1, 2, 5, 10)

POSTINGS = Counter(
    "ledgerflow_postings_total",
    "Posting requests by outcome: committed, replayed, rejected or conflict.",
    ["operation", "outcome"],
)
HTTP_SECONDS = Histogram(
    "ledgerflow_http_request_seconds",
    "Request duration by route template.",
    ["method", "route", "status"],
    buckets=_BUCKETS,
)
POOL_WAIT = Histogram(
    "ledgerflow_db_pool_wait_seconds", "Time to get a database connection.", buckets=_BUCKETS
)
DB_RETRIES = Counter(
    "ledgerflow_db_retries_total", "Transactions rerun after a transient failure.", ["reason"]
)
DB_FAILURES = Counter(
    "ledgerflow_db_failures_total", "Requests turned away as temporarily unavailable.", ["reason"]
)
SETTLEMENT_EVENTS = Counter("ledgerflow_settlement_events_total", "Bank feed rows ingested.")
RECONCILIATION_RUNS = Counter(
    "ledgerflow_reconciliation_runs_total", "Run attempts by result.", ["result"]
)
RECONCILIATION_SECONDS = Histogram(
    "ledgerflow_reconciliation_run_seconds",
    "Duration of completed runs.",
    buckets=(0.05, 0.1, 0.5, 1, 5, 15, 60, 120),
)
RECONCILIATION_ISSUES = Counter(
    "ledgerflow_reconciliation_issues_opened_total", "Issues opened by type.", ["issue_type"]
)


def prepare_multiprocess_dir() -> None:
    """Drop counters left by a previous run of the server, if a shared directory is used."""
    if _directory:
        for old in Path(_directory).glob("*.db"):
            with suppress(PermissionError):  # Windows keeps files that are still open
                old.unlink()


def render() -> bytes:
    if os.environ.get("PROMETHEUS_MULTIPROC_DIR"):
        registry = CollectorRegistry()
        multiprocess.MultiProcessCollector(registry)  # type: ignore[no-untyped-call]
        return generate_latest(registry)
    return generate_latest()
