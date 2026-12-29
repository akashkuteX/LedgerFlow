"""SQL for the ledger. Every function runs inside a transaction owned by the caller."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Connection, Row, text

from ledgerflow.domain.models import CURRENCY, Account, Posting

_ACCOUNT = "id, owner_scope, type, currency, status, balance_minor, created_at"

_RESERVE = text("""
    INSERT INTO idempotency_requests (scope, key, operation, fingerprint)
    VALUES (:scope, :key, :operation, :fingerprint)
    ON CONFLICT (scope, key) DO NOTHING RETURNING 1""")
# The key is claimed first: EXISTS over the insert is a one-time filter, evaluated before any
# account row is read. A caller that has to wait for the key therefore holds no account lock.
_RESERVE_AND_LOCK = text(f"""
    WITH claimed AS (
        INSERT INTO idempotency_requests (scope, key, operation, fingerprint)
        VALUES (:scope, :key, :operation, :fingerprint)
        ON CONFLICT (scope, key) DO NOTHING RETURNING 1)
    SELECT {_ACCOUNT} FROM accounts WHERE id = ANY(:ids) AND EXISTS (SELECT 1 FROM claimed)
    ORDER BY id FOR UPDATE""")
_FIND_REQUEST = text("""
    SELECT operation, fingerprint, outcome, journal_transaction_id, error_code
    FROM idempotency_requests WHERE scope = :scope AND key = :key""")
_REJECT = text("""
    UPDATE idempotency_requests SET outcome = 'rejected', error_code = :error_code
    WHERE scope = :scope AND key = :key""")
_LOCK_ACCOUNTS = text(f"""
    SELECT {_ACCOUNT} FROM accounts WHERE id = ANY(:ids) ORDER BY id FOR UPDATE""")
# One statement, so one round trip. The entry trigger moves both balances; the deferred
# triggers check the whole posting at COMMIT.
_WRITE_POSTING = text("""
    WITH journal AS (
        INSERT INTO journal_transactions (id, type, reverses_id)
        VALUES (:journal_id, :type, :reverses_id) RETURNING posted_at
    ), entries AS (
        INSERT INTO journal_entries (journal_transaction_id, account_id, amount_minor, currency)
        VALUES (:journal_id, :source, -CAST(:amount AS bigint), :currency),
               (:journal_id, :destination, :amount, :currency)
    ), transfer AS (
        INSERT INTO transfers (id, journal_transaction_id, source_account_id,
                               destination_account_id, amount_minor, currency, posted_at)
        SELECT :id, :journal_id, :source, :destination, :amount, :currency, posted_at
        FROM journal WHERE CAST(:type AS text) = 'transfer'
    ), decided AS (
        UPDATE idempotency_requests SET outcome = 'posted', journal_transaction_id = :journal_id
        WHERE scope = :scope AND key = :key
    )
    SELECT posted_at FROM journal""")
_POSTING = """
    SELECT coalesce(t.id, j.id) AS id, j.id AS journal_transaction_id, j.type,
           d.account_id AS source_account_id, c.account_id AS destination_account_id,
           c.amount_minor, c.currency, j.posted_at
    FROM journal_transactions j
    JOIN journal_entries d ON d.journal_transaction_id = j.id AND d.amount_minor < 0
    JOIN journal_entries c ON c.journal_transaction_id = j.id AND c.amount_minor > 0
    LEFT JOIN transfers t ON t.journal_transaction_id = j.id"""
_POSTING_BY_JOURNAL = text(f"{_POSTING} WHERE j.id = :id")
_POSTING_BY_TRANSFER = text(f"{_POSTING} WHERE t.id = :id")


def reserve_key(conn: Connection, scope: str, key: str, operation: str, fingerprint: str) -> bool:
    """Claim the key. Blocks while another transaction holds it; False if it is already used."""
    params = {"scope": scope, "key": key, "operation": operation, "fingerprint": fingerprint}
    return conn.execute(_RESERVE, params).first() is not None


def reserve_and_lock(
    conn: Connection,
    scope: str,
    key: str,
    operation: str,
    fingerprint: str,
    ids: Iterable[UUID],
) -> dict[UUID, Account] | None:
    """``reserve_key`` and ``lock_accounts`` in one round trip. None if the key is taken."""
    params = {"scope": scope, "key": key, "operation": operation, "fingerprint": fingerprint}
    rows = conn.execute(_RESERVE_AND_LOCK, params | {"ids": sorted(set(ids))}).all()
    if not rows and find_request(conn, scope, key).outcome != "pending":
        return None  # only this transaction can see its own undecided key
    return {row.id: Account(**row._mapping) for row in rows}


def find_request(conn: Connection, scope: str, key: str) -> Row[Any]:
    return conn.execute(_FIND_REQUEST, {"scope": scope, "key": key}).one()


def reject(conn: Connection, scope: str, key: str, error_code: str) -> None:
    conn.execute(_REJECT, {"scope": scope, "key": key, "error_code": error_code})


def lock_accounts(conn: Connection, ids: Iterable[UUID]) -> dict[UUID, Account]:
    """Lock accounts in ascending ID order. Every balance change must come through here."""
    rows = conn.execute(_LOCK_ACCOUNTS, {"ids": sorted(set(ids))})
    return {row.id: Account(**row._mapping) for row in rows}


def write_posting(
    conn: Connection,
    scope: str,
    key: str,
    kind: str,
    source: UUID,
    destination: UUID,
    amount: int,
    reverses_id: UUID | None,
) -> Posting:
    """Write the journal transaction, both entries, the transfer row and the key's outcome."""
    journal_id = uuid4()
    posting_id = uuid4() if kind == "transfer" else journal_id
    params = {
        "id": posting_id,
        "journal_id": journal_id,
        "type": kind,
        "reverses_id": reverses_id,
        "source": source,
        "destination": destination,
        "amount": amount,
        "currency": CURRENCY,
        "scope": scope,
        "key": key,
    }
    posted_at = conn.execute(_WRITE_POSTING, params).scalar_one()
    return Posting(posting_id, journal_id, kind, source, destination, amount, CURRENCY, posted_at)


def get_posting(conn: Connection, journal_id: UUID) -> Posting:
    return Posting(**conn.execute(_POSTING_BY_JOURNAL, {"id": journal_id}).one()._mapping)


def find_transfer(conn: Connection, transfer_id: UUID) -> Posting | None:
    row = conn.execute(_POSTING_BY_TRANSFER, {"id": transfer_id}).first()
    return Posting(**row._mapping) if row else None


def is_reversed(conn: Connection, journal_id: UUID) -> bool:
    sql = text("SELECT 1 FROM journal_transactions WHERE reverses_id = :id")
    return conn.execute(sql, {"id": journal_id}).first() is not None


def insert_account(conn: Connection, owner_scope: str) -> Account:
    sql = text(f"""
        INSERT INTO accounts (id, owner_scope, type, currency)
        VALUES (:id, :owner_scope, 'customer', :currency) RETURNING {_ACCOUNT}""")
    params = {"id": uuid4(), "owner_scope": owner_scope, "currency": CURRENCY}
    return Account(**conn.execute(sql, params).one()._mapping)


def find_account(conn: Connection, account_id: UUID) -> Account | None:
    row = conn.execute(
        text(f"SELECT {_ACCOUNT} FROM accounts WHERE id = :id"), {"id": account_id}
    ).first()
    return Account(**row._mapping) if row else None


def list_entries(
    conn: Connection, account_id: UUID, before_id: int | None, limit: int
) -> Sequence[Row[Any]]:
    """Newest first. Entry IDs for one account are assigned while its row is locked, so ID
    order is commit order and a page boundary never shifts when new entries arrive."""
    sql = text("""
        SELECT id, journal_transaction_id, amount_minor, currency, created_at
        FROM journal_entries
        WHERE account_id = :account_id AND id < :before_id
        ORDER BY id DESC LIMIT :limit""")
    params = {"account_id": account_id, "before_id": before_id or 2**63 - 1, "limit": limit}
    return conn.execute(sql, params).all()
