"""Independent, read-only SQL audit. Trusts nothing the API reported.

    python -m ledgerflow.audit [--url URL]

Prints JSON and exits 1 if any check finds a violation.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from typing import Any

from sqlalchemy import Connection, create_engine, pool, text

CHECKS: dict[str, str] = {
    "postings_without_two_balanced_entries": """
        SELECT j.id FROM journal_transactions j
        LEFT JOIN journal_entries e ON e.journal_transaction_id = j.id
        GROUP BY j.id
        HAVING count(e.id) <> 2 OR sum(e.amount_minor) <> 0
            OR count(DISTINCT e.account_id) <> 2 OR count(DISTINCT e.currency) <> 1""",
    "transfers_not_matching_entries": """
        SELECT t.id FROM transfers t
        LEFT JOIN journal_transactions j ON j.id = t.journal_transaction_id
        LEFT JOIN journal_entries d ON d.journal_transaction_id = t.journal_transaction_id
            AND d.account_id = t.source_account_id
        LEFT JOIN journal_entries c ON c.journal_transaction_id = t.journal_transaction_id
            AND c.account_id = t.destination_account_id
        WHERE j.type IS DISTINCT FROM 'transfer'
            OR d.amount_minor IS DISTINCT FROM -t.amount_minor
            OR c.amount_minor IS DISTINCT FROM t.amount_minor
            OR d.currency IS DISTINCT FROM t.currency OR c.currency IS DISTINCT FROM t.currency""",
    "transfer_postings_without_transfer": """
        SELECT j.id FROM journal_transactions j
        LEFT JOIN transfers t ON t.journal_transaction_id = j.id
        WHERE (j.type = 'transfer') <> (t.id IS NOT NULL)""",
    "funding_or_reversal_malformed": """
        SELECT j.id FROM journal_transactions j
        LEFT JOIN journal_entries d ON d.journal_transaction_id = j.id AND d.amount_minor < 0
        LEFT JOIN journal_entries c ON c.journal_transaction_id = j.id AND c.amount_minor > 0
        LEFT JOIN accounts da ON da.id = d.account_id
        LEFT JOIN accounts ca ON ca.id = c.account_id
        LEFT JOIN transfers o ON o.journal_transaction_id = j.reverses_id
        WHERE (j.type = 'funding' AND (da.type, ca.type) IS DISTINCT FROM ('system', 'customer'))
           OR (j.type = 'reversal'
               AND (o.source_account_id, o.destination_account_id, o.amount_minor)
                   IS DISTINCT FROM (c.account_id, d.account_id, c.amount_minor))""",
    "balance_differs_from_journal": """
        SELECT a.id FROM accounts a
        LEFT JOIN (SELECT account_id, sum(amount_minor) AS total
                   FROM journal_entries GROUP BY account_id) e ON e.account_id = a.id
        WHERE a.balance_minor <> coalesce(e.total, 0)""",
    "negative_customer_balances": """
        SELECT id FROM accounts WHERE type = 'customer' AND balance_minor < 0""",
    "currency_not_conserved": """
        SELECT currency AS id FROM accounts GROUP BY currency HAVING sum(balance_minor) <> 0""",
    "orphan_entries": """
        SELECT e.id FROM journal_entries e
        LEFT JOIN journal_transactions j ON j.id = e.journal_transaction_id
        LEFT JOIN accounts a ON a.id = e.account_id
        WHERE j.id IS NULL OR a.id IS NULL OR a.currency <> e.currency""",
    "invalid_amount_or_currency": """
        SELECT id::text FROM transfers WHERE amount_minor <= 0 OR currency <> 'USD'
        UNION ALL
        SELECT id::text FROM journal_entries WHERE amount_minor = 0 OR currency <> 'USD'""",
    "duplicate_idempotency_keys": """
        SELECT scope || '/' || md5(key) AS id FROM idempotency_requests
        GROUP BY scope, key HAVING count(*) > 1""",
    "postings_without_exactly_one_key": """
        SELECT j.id FROM journal_transactions j
        LEFT JOIN idempotency_requests r ON r.journal_transaction_id = j.id
        GROUP BY j.id, j.type HAVING count(r.key) <> 1 OR min(r.operation) <> j.type""",
    "undecided_or_dangling_keys": """
        SELECT r.scope || '/' || md5(r.key) AS id FROM idempotency_requests r
        LEFT JOIN journal_transactions j ON j.id = r.journal_transaction_id
        WHERE r.outcome = 'pending' OR (r.outcome = 'posted') <> (j.id IS NOT NULL)""",
    "transfers_from_unauthorized_scope": """
        SELECT t.id FROM transfers t
        JOIN accounts a ON a.id = t.source_account_id
        JOIN idempotency_requests r ON r.journal_transaction_id = t.journal_transaction_id
        WHERE r.scope <> a.owner_scope""",
}

TOTALS = """
    SELECT (SELECT count(*) FROM accounts) AS accounts,
           (SELECT count(*) FROM journal_transactions) AS journal_transactions,
           (SELECT count(*) FROM journal_entries) AS journal_entries,
           (SELECT count(*) FROM transfers) AS transfers,
           (SELECT count(*) FROM idempotency_requests) AS idempotency_requests,
           (SELECT count(*) FROM idempotency_requests WHERE outcome = 'rejected') AS rejected,
           (SELECT coalesce(sum(balance_minor), 0)::bigint FROM accounts) AS net_balance_minor"""


def audit(conn: Connection) -> dict[str, Any]:
    """Run every check in one snapshot. ``conn`` must not already be in a transaction."""
    started = time.monotonic()
    with conn.execution_options(isolation_level="REPEATABLE READ").begin():
        conn.execute(text("SET TRANSACTION READ ONLY"))
        conn.execute(text("SET LOCAL statement_timeout = 0"))
        taken_at = conn.execute(text("SELECT now()")).scalar_one()
        violations = {}
        for name, sql in CHECKS.items():
            query = f"SELECT count(*), (array_agg(id::text))[1:5] FROM ({sql}) v"
            count, sample = conn.execute(text(query)).one()
            violations[name] = {"count": count, "sample": sample or []}
        totals = dict(conn.execute(text(TOTALS)).one()._mapping)
    return {
        "ok": all(v["count"] == 0 for v in violations.values()),
        "snapshot_at": taken_at.isoformat(),
        "duration_s": round(time.monotonic() - started, 3),
        "totals": totals,
        "checks": violations,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.environ.get("LEDGERFLOW_DATABASE_URL"))
    args = parser.parse_args()
    engine = create_engine(args.url, poolclass=pool.NullPool)
    with engine.connect() as conn:
        report = audit(conn)
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
