"""Atomic posting. One call is one short READ COMMITTED transaction.

Lock order, everywhere: idempotency key, then accounts by ascending ID. A transaction waiting
for a key holds nothing else, and account locks are always taken in the same order, so the
waits here cannot form a cycle. See docs/correctness.md.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from uuid import UUID

from sqlalchemy import Connection, Engine
from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as PoolTimeout

from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import (
    MAX_CUSTOMER_BALANCE_MINOR,
    Account,
    Command,
    Posting,
    PostingResult,
    Principal,
)
from ledgerflow.observability import metrics
from ledgerflow.repositories import ledger

# The database rolled the transaction back; running it again is safe.
RETRY_SQLSTATES = {"40P01": "deadlock", "40001": "serialization"}
# Too slow or too busy right now. The client decides whether to try again with its key.
BUSY_SQLSTATES = {"55P03", "57014", "53300"}
# The server or connection went away. The commit may or may not have happened, but running
# the whole transaction again under the same key resolves that either way.
LOST_SQLSTATES = {None, "57P01", "57P02", "57P03", "25P03", "08000", "08003", "08006"}

Hook = Callable[[str], None]


def no_hook(_: str) -> None:
    pass


class Rejected(Exception):
    """A business rule said no. The code is stored under the idempotency key."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class PostingService:
    def __init__(self, engine: Engine, max_attempts: int = 5) -> None:
        self._engine = engine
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
        fingerprint = command.fingerprint(principal.scope)
        rejection: str | None = None
        started = time.perf_counter()
        with self._engine.begin() as conn:
            metrics.POOL_WAIT.observe(time.perf_counter() - started)
            accounts = None
            if command.source and command.destination:
                accounts = ledger.reserve_and_lock(
                    conn,
                    principal.scope,
                    key,
                    command.operation,
                    fingerprint,
                    (command.source, command.destination),
                )
                reserved = accounts is not None
            else:  # a reversal learns its accounts from the original transfer
                reserved = ledger.reserve_key(
                    conn, principal.scope, key, command.operation, fingerprint
                )
            if not reserved:
                return self._replay(conn, principal.scope, key, fingerprint)
            hook("after_reserve")
            try:
                posting = self._post(conn, principal, key, command, accounts)
            except Rejected as exc:  # raised only before anything was written to the journal
                rejection = exc.code
                ledger.reject(conn, principal.scope, key, rejection)
            hook("before_commit")
        if rejection:
            raise LedgerError(rejection)
        return PostingResult(posting, replayed=False)

    @staticmethod
    def _replay(conn: Connection, scope: str, key: str, fingerprint: str) -> PostingResult:
        request = ledger.find_request(conn, scope, key)
        if request.fingerprint != fingerprint:
            raise LedgerError("idempotency_key_conflict")
        if request.outcome == "rejected":
            raise LedgerError(request.error_code, replayed=True)
        return PostingResult(ledger.get_posting(conn, request.journal_transaction_id), True)

    def _post(
        self,
        conn: Connection,
        principal: Principal,
        key: str,
        command: Command,
        accounts: dict[UUID, Account] | None,
    ) -> Posting:
        reverses_id = None
        if command.reverses is not None:
            original = ledger.find_transfer(conn, command.reverses)
            if original is None:
                raise Rejected("transfer_not_found")
            source, destination = original.destination_account_id, original.source_account_id
            amount, reverses_id = original.amount_minor, original.journal_transaction_id
        else:
            assert command.source and command.destination  # noqa: S101 - checked by Command
            source, destination = command.source, command.destination
            amount = command.amount_minor

        # Everything below is decided on rows nobody else can change until we commit.
        if accounts is None:
            accounts = ledger.lock_accounts(conn, (source, destination))
        src, dst = accounts.get(source), accounts.get(destination)
        if src is None or dst is None or not self._may_post(principal, command, src, dst):
            raise Rejected("account_not_found")
        if reverses_id is not None and ledger.is_reversed(conn, reverses_id):
            raise Rejected("already_reversed")
        if "closed" in (src.status, dst.status):
            raise Rejected("account_closed")
        if src.type == "customer" and src.balance_minor < amount:
            raise Rejected("insufficient_funds")
        if dst.balance_minor + amount > MAX_CUSTOMER_BALANCE_MINOR:
            raise Rejected("balance_limit_exceeded")

        return ledger.write_posting(
            conn, principal.scope, key, command.operation, source, destination, amount, reverses_id
        )

    @staticmethod
    def _may_post(principal: Principal, command: Command, src: Account, dst: Account) -> bool:
        if dst.type != "customer":
            return False
        if command.operation == "funding":
            return src.type == "system"
        # Only the owner may spend from an account; admins do not get a shortcut.
        owns = command.operation == "reversal" or src.owner_scope == principal.scope
        return src.type == "customer" and owns
