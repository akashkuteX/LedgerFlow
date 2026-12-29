"""Atomic posting: authorization, retries and error mapping around ``post_ledger``.

The database function claims the idempotency key, locks accounts in ascending ID order, decides
and writes, all in one READ COMMITTED transaction. See docs/correctness.md for the lock order.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable

from sqlalchemy import Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import Command, Posting, PostingResult, Principal
from ledgerflow.observability import metrics
from ledgerflow.repositories import ledger

# The database rolled the transaction back; running it again is safe.
RETRY_SQLSTATES = {"40P01": "deadlock", "40001": "serialization"}
# Too slow or too busy right now. The client decides whether to try again with its key.
BUSY_SQLSTATES = {"55P03", "57014", "53300"}
# The server or connection went away. The commit may or may not have happened, but running
# the whole transaction again under the same key resolves that either way.
LOST_SQLSTATES = {None, "57P01", "57P02", "57P03", "25P03", "08000", "08003", "08006"}

POSTING_FIELDS = tuple(Posting.__dataclass_fields__)

Hook = Callable[[str], None]


def no_hook(_: str) -> None:
    pass


class PostingService:
    def __init__(self, engine: Engine, max_attempts: int = 5) -> None:
        self._engine = engine
        self._autocommit = engine.execution_options(isolation_level="AUTOCOMMIT")
        self._max_attempts = max_attempts

    def execute(
        self, principal: Principal, key: str, command: Command, hook: Hook = no_hook
    ) -> PostingResult:
        """Post ``command`` once for this principal and key, or return the earlier outcome.

        Raises LedgerError for rejections. Returns only after COMMIT succeeds. Transient
        database failures rerun the whole transaction, a bounded number of times.
        ``hook`` is called at named points so fault tests can interrupt them.
        """
        if command.operation != "transfer" and not principal.is_admin:
            raise LedgerError("forbidden")
        for attempt in range(1, self._max_attempts + 1):
            try:
                return self._attempt(principal, key, command, hook)
            except PoolTimeout as exc:
                metrics.DB_FAILURES.labels("pool_timeout").inc()
                raise LedgerError("temporarily_unavailable") from exc
            except DBAPIError as exc:
                state = getattr(exc.orig, "sqlstate", None)
                if state in BUSY_SQLSTATES:
                    metrics.DB_FAILURES.labels("busy").inc()
                    raise LedgerError("temporarily_unavailable") from exc
                if state not in RETRY_SQLSTATES and state not in LOST_SQLSTATES:
                    raise
                metrics.DB_RETRIES.labels(RETRY_SQLSTATES.get(state or "", "connection")).inc()
                if attempt == self._max_attempts:
                    raise LedgerError("temporarily_unavailable") from exc
            time.sleep(random.uniform(0, 0.01 * 2**attempt))
        raise AssertionError("unreachable")

    def _attempt(
        self, principal: Principal, key: str, command: Command, hook: Hook
    ) -> PostingResult:
        started = time.perf_counter()
        # Normally the call is its own transaction and commits as it returns. Fault tests need
        # to stop between the writes and COMMIT, so a hook gets an explicit transaction.
        engine = self._autocommit if hook is no_hook else self._engine
        with engine.connect() as conn:
            metrics.POOL_WAIT.observe(time.perf_counter() - started)
            row = ledger.post(conn, principal.scope, key, command)
            if hook is not no_hook:
                hook("before_commit")
                conn.commit()
        if row.error_code:
            raise LedgerError(row.error_code, replayed=row.replayed and row.outcome == "rejected")
        values = row._mapping
        posting = Posting(**{f: values[f] for f in POSTING_FIELDS})
        return PostingResult(posting, replayed=row.replayed)
