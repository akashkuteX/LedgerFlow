"""Atomic posting. One call is one short READ COMMITTED transaction.

Lock order, everywhere: idempotency key, then accounts by ascending ID. A transaction waiting
for a key holds nothing else, and account locks are always taken in the same order, so the
waits here cannot form a cycle. See docs/correctness.md.
"""

from __future__ import annotations

from uuid import UUID

from sqlalchemy import Connection, Engine

from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import (
    MAX_CUSTOMER_BALANCE_MINOR,
    Account,
    Command,
    PostingResult,
    Principal,
)
from ledgerflow.repositories import ledger


class Rejected(Exception):
    """A business rule said no. The code is stored under the idempotency key."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class PostingService:
    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def execute(self, principal: Principal, key: str, command: Command) -> PostingResult:
        """Post ``command`` once for this principal and key, or return the earlier outcome.

        Raises LedgerError for rejections. Returns only after COMMIT succeeds.
        """
        if command.operation != "transfer" and not principal.is_admin:
            raise LedgerError("forbidden")
        fingerprint = command.fingerprint(principal.scope)
        rejection: str | None = None
        with self._engine.begin() as conn:
            if not ledger.reserve_key(conn, principal.scope, key, command.operation, fingerprint):
                return self._replay(conn, principal.scope, key, fingerprint)
            try:
                journal_id = self._post(conn, principal, command)
                ledger.decide_posted(conn, principal.scope, key, journal_id)
                posting = ledger.get_posting(conn, journal_id)
            except Rejected as exc:  # raised only before anything was written to the journal
                rejection = exc.code
                ledger.decide_rejected(conn, principal.scope, key, rejection)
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

    def _post(self, conn: Connection, principal: Principal, command: Command) -> UUID:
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

        journal_id = ledger.insert_journal(conn, command.operation, reverses_id)
        ledger.insert_entry(conn, journal_id, source, -amount)
        ledger.insert_entry(conn, journal_id, destination, amount)
        if command.operation == "transfer":
            ledger.insert_transfer(conn, journal_id, source, destination, amount)
        return journal_id

    @staticmethod
    def _may_post(principal: Principal, command: Command, src: Account, dst: Account) -> bool:
        if dst.type != "customer":
            return False
        if command.operation == "funding":
            return src.type == "system"
        # Only the owner may spend from an account; admins do not get a shortcut.
        owns = command.operation == "reversal" or src.owner_scope == principal.scope
        return src.type == "customer" and owns
