"""SQL for the ledger. Every function runs inside a transaction owned by the caller."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import Connection, Row, text

from ledgerflow.domain.models import CURRENCY, Account, Command, Posting

_ACCOUNT = "id, owner_scope, type, currency, status, balance_minor, created_at"

_POST = text("""
    SELECT * FROM post_ledger(:scope, :key, :operation, :fingerprint, :source, :destination,
                              :amount, :currency, :reverses, :journal_id, :transfer_id)""")
_POSTING = """
    SELECT coalesce(t.id, j.id) AS id, j.id AS journal_transaction_id, j.type,
           d.account_id AS source_account_id, c.account_id AS destination_account_id,
           c.amount_minor, c.currency, j.posted_at
    FROM journal_transactions j
    JOIN journal_entries d ON d.journal_transaction_id = j.id AND d.amount_minor < 0
    JOIN journal_entries c ON c.journal_transaction_id = j.id AND c.amount_minor > 0
    LEFT JOIN transfers t ON t.journal_transaction_id = j.id"""
_POSTING_BY_TRANSFER = text(f"{_POSTING} WHERE t.id = :id")


def post(conn: Connection, scope: str, key: str, command: Command) -> Row[Any]:
    """Run the whole posting contract in one statement. See migration 0004."""
    return conn.execute(
        _POST,
        {
            "scope": scope,
            "key": key,
            "operation": command.operation,
            "fingerprint": command.fingerprint(scope),
            "source": command.source,
            "destination": command.destination,
            "amount": command.amount_minor,
            "currency": command.currency,
            "reverses": command.reverses,
            "journal_id": uuid4(),
            "transfer_id": uuid4(),
        },
    ).one()


def find_transfer(conn: Connection, transfer_id: UUID) -> Posting | None:
    row = conn.execute(_POSTING_BY_TRANSFER, {"id": transfer_id}).first()
    return Posting(**row._mapping) if row else None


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
