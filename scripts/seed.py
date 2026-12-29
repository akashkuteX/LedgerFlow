"""Seed an empty benchmark database with accounts, funding and transfer history.

    LEDGERFLOW_ENV=benchmark python -m scripts.seed --url OWNER_URL

A set-based import, but with every trigger and constraint active, so each row passes the same
database checks as a live posting. IDs come from md5 of a counter: the load generators work out
the same IDs without reading the database.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import time
from uuid import UUID

from sqlalchemy import Connection, create_engine, pool, text

SCOPE = "bench"
HOT_ACCOUNTS = 10
CUSTOMER_FUNDS = 1_000_000  # $10,000.00
HOT_FUNDS = 1_000_000_000  # $10,000,000.00

ACCOUNTS = """
    INSERT INTO accounts (id, owner_scope, type, currency)
    SELECT md5('account-' || n)::uuid, :scope, 'customer', 'USD'
    FROM generate_series(CAST(:first AS int), :last) n"""
FUNDING = """
    WITH batch AS MATERIALIZED (
        SELECT n, md5('account-' || n)::uuid AS account, md5('funding-' || n)::uuid AS journal,
               CASE WHEN n < :hot THEN :hot_funds ELSE :funds END AS amount
        FROM generate_series(CAST(:first AS int), :last) n
    ), journals AS (
        INSERT INTO journal_transactions (id, type, posted_at)
        SELECT journal, 'funding', now() - interval '31 days' FROM batch
    ), keys AS (
        INSERT INTO idempotency_requests
            (scope, key, operation, fingerprint, outcome, journal_transaction_id)
        SELECT 'seed', 'funding-' || n, 'funding', repeat('0', 64), 'posted', journal FROM batch
    )
    INSERT INTO journal_entries (journal_transaction_id, account_id, amount_minor, currency)
    SELECT journal, side.account, side.amount, 'USD' FROM batch, LATERAL (VALUES
        ('00000000-0000-0000-0000-000000000001'::uuid, -batch.amount),
        (batch.account, batch.amount)) AS side (account, amount)"""
# hashint4 gives a fixed pseudo-random spread; the destination offset is never zero.
HISTORY = """
    WITH batch AS MATERIALIZED (
        SELECT n, src, (src + 1 + abs(hashint4(n * 7 + 1)::bigint) % (:accounts - 1)) % :accounts
                   AS dst,
               1 + abs(hashint4(n * 7 + 2)::bigint) % 100 AS amount,
               md5('history-' || n)::uuid AS journal, md5('transfer-' || n)::uuid AS transfer,
               now() - interval '30 days' * (1 - n::float / :total) - interval '2 hours' AS at
        FROM (SELECT n, abs(hashint4(n * 7)::bigint) % :accounts AS src
              FROM generate_series(CAST(:first AS int), :last) n) picked
    ), journals AS (
        INSERT INTO journal_transactions (id, type, posted_at)
        SELECT journal, 'transfer', at FROM batch
    ), keys AS (
        INSERT INTO idempotency_requests
            (scope, key, operation, fingerprint, outcome, journal_transaction_id)
        SELECT :scope, 'history-' || n, 'transfer', repeat('0', 64), 'posted', journal FROM batch
    ), moved AS (
        INSERT INTO transfers (id, journal_transaction_id, source_account_id,
                               destination_account_id, amount_minor, currency, posted_at)
        SELECT transfer, journal, md5('account-' || src)::uuid, md5('account-' || dst)::uuid,
               amount, 'USD', at FROM batch
    )
    INSERT INTO journal_entries
        (journal_transaction_id, account_id, amount_minor, currency, created_at)
    SELECT journal, md5('account-' || side.n)::uuid, side.amount, 'USD', at
    FROM batch, LATERAL (VALUES (src, -batch.amount), (dst, batch.amount)) AS side (n, amount)"""


def account_id(n: int) -> UUID:
    return UUID(hashlib.md5(f"account-{n}".encode(), usedforsecurity=False).hexdigest())


def seed(conn: Connection, accounts: int, history: int, batch: int = 2_000) -> None:
    if conn.execute(text("SELECT count(*) FROM accounts")).scalar_one() != 1:
        raise SystemExit("refusing to seed: this database already has accounts")
    conn.commit()
    shared = {"scope": SCOPE, "accounts": accounts, "total": history}
    shared |= {"hot": HOT_ACCOUNTS, "hot_funds": HOT_FUNDS, "funds": CUSTOMER_FUNDS}
    for sql, total in ((ACCOUNTS, accounts), (FUNDING, accounts), (HISTORY, history)):
        for first in range(0, total, batch):
            params = shared | {"first": first, "last": min(first + batch, total) - 1}
            used = {k: v for k, v in params.items() if f":{k}" in sql}
            conn.execute(text(sql), used)
            conn.commit()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True)
    parser.add_argument("--accounts", type=int, default=10_000)
    parser.add_argument("--history", type=int, default=100_000)
    args = parser.parse_args()
    if os.environ.get("LEDGERFLOW_ENV") not in ("test", "benchmark"):
        raise SystemExit("refusing to seed: set LEDGERFLOW_ENV=benchmark on a disposable database")
    started = time.monotonic()
    engine = create_engine(args.url, poolclass=pool.NullPool)
    with engine.connect() as conn:
        seed(conn, args.accounts, args.history)
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as conn:
        conn.execute(text("VACUUM (ANALYZE)"))
    took = round(time.monotonic() - started, 1)
    print(json.dumps({"accounts": args.accounts, "history": args.history, "seconds": took}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
