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
_FIND_REQUEST = text("""
    SELECT operation, fingerprint, outcome, journal_transaction_id, error_code
    FROM idempotency_requests WHERE scope = :scope AND key = :key""")
_DECIDE = text("""
    UPDATE idempotency_requests
    SET outcome = :outcome, journal_transaction_id = :journal_id, error_code = :error_code
    WHERE scope = :scope AND key = :key""")
_LOCK_ACCOUNTS = text(f"""
    SELECT {_ACCOUNT} FROM accounts WHERE id = ANY(:ids) ORDER BY id FOR UPDATE""")
_INSERT_JOURNAL = text("""
    INSERT INTO journal_transactions (id, type, reverses_id) VALUES (:id, :type, :reverses_id)""")
_INSERT_ENTRY = text("""
    INSERT INTO journal_entries (journal_transaction_id, account_id, amount_minor, currency)
    VALUES (:journal_id, :account_id, :amount, :currency)""")
_INSERT_TRANSFER = text("""
    INSERT INTO transfers (id, journal_transaction_id, source_account_id, destination_account_id,
                           amount_minor, currency)
    VALUES (:id, :journal_id, :source, :destination, :amount, :currency)""")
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


def find_request(conn: Connection, scope: str, key: str) -> Row[Any]:
    return conn.execute(_FIND_REQUEST, {"scope": scope, "key": key}).one()


def decide_posted(conn: Connection, scope: str, key: str, journal_id: UUID) -> None:
    conn.execute(
        _DECIDE,
        {
            "scope": scope,
            "key": key,
            "outcome": "posted",
            "journal_id": journal_id,
            "error_code": None,
        },
    )


def decide_rejected(conn: Connection, scope: str, key: str, error_code: str) -> None:
    conn.execute(
        _DECIDE,
        {
            "scope": scope,
            "key": key,
            "outcome": "rejected",
            "journal_id": None,
            "error_code": error_code,
        },
    )


def lock_accounts(conn: Connection, ids: Iterable[UUID]) -> dict[UUID, Account]:
    """Lock accounts in ascending ID order. Every balance change must come through here."""
    rows = conn.execute(_LOCK_ACCOUNTS, {"ids": sorted(set(ids))})
    return {row.id: Account(**row._mapping) for row in rows}


def insert_journal(conn: Connection, kind: str, reverses_id: UUID | None) -> UUID:
    journal_id = uuid4()
    conn.execute(_INSERT_JOURNAL, {"id": journal_id, "type": kind, "reverses_id": reverses_id})
    return journal_id


def insert_entry(conn: Connection, journal_id: UUID, account_id: UUID, amount: int) -> None:
    """Insert one signed entry. A database trigger applies it to the account balance."""
    conn.execute(
        _INSERT_ENTRY,
        {
            "journal_id": journal_id,
            "account_id": account_id,
            "amount": amount,
            "currency": CURRENCY,
        },
    )


def insert_transfer(
    conn: Connection, journal_id: UUID, source: UUID, destination: UUID, amount: int
) -> None:
    conn.execute(
        _INSERT_TRANSFER,
        {
            "id": uuid4(),
            "journal_id": journal_id,
            "source": source,
            "destination": destination,
            "amount": amount,
            "currency": CURRENCY,
        },
    )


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
