"""Negative controls: corrupt a throwaway database as superuser and require detection."""

import json
import subprocess
import sys

import pytest
from conftest import Bank, TestDatabase, run_audit
from sqlalchemy import create_engine, pool, text

from ledgerflow.audit import CHECKS

INSERT_ENTRY = (
    "INSERT INTO journal_entries (journal_transaction_id, account_id, amount_minor, currency)"
)
DROP_KEY_PK = "ALTER TABLE idempotency_requests DROP CONSTRAINT idempotency_requests_pkey;"
CORRUPTIONS = {
    "postings_without_two_balanced_entries": "DELETE FROM journal_entries WHERE id ="
    " (SELECT max(id) FROM journal_entries)",
    "transfers_not_matching_entries": "UPDATE transfers SET amount_minor = amount_minor + 1",
    "transfer_postings_without_transfer": "DELETE FROM transfers",
    "funding_or_reversal_malformed": "UPDATE journal_transactions SET type = 'funding'"
    " WHERE type = 'transfer'",
    "balance_differs_from_journal": "UPDATE accounts SET balance_minor = balance_minor + 1"
    " WHERE owner_scope = 'bob'",
    "negative_customer_balances": "ALTER TABLE accounts DROP CONSTRAINT balance_bounds;"
    " UPDATE accounts SET balance_minor = -1 WHERE owner_scope = 'bob'",
    "currency_not_conserved": "UPDATE accounts SET balance_minor = balance_minor - 1"
    " WHERE owner_scope = 'alice'",
    "orphan_entries": f"{INSERT_ENTRY} VALUES (gen_random_uuid(), gen_random_uuid(), 1, 'USD')",
    "invalid_amount_or_currency": "ALTER TABLE transfers DROP CONSTRAINT"
    " transfers_amount_minor_check; UPDATE transfers SET amount_minor = -5",
    "duplicate_idempotency_keys": DROP_KEY_PK + "INSERT INTO idempotency_requests"
    " (scope, key, operation, fingerprint, outcome, error_code)"
    " SELECT scope, key, operation, fingerprint, 'rejected', 'x' FROM idempotency_requests",
    "postings_without_exactly_one_key": "DELETE FROM idempotency_requests",
    "undecided_or_dangling_keys": "UPDATE idempotency_requests SET outcome = 'pending',"
    " journal_transaction_id = NULL",
    "transfers_from_unauthorized_scope": "UPDATE accounts SET owner_scope = 'mallory'"
    " WHERE owner_scope = 'alice'",
}


def test_every_check_has_a_negative_control() -> None:
    assert set(CORRUPTIONS) == set(CHECKS)


@pytest.mark.corrupts
def test_audit_detects_each_corruption(bank: Bank, db: TestDatabase) -> None:
    bank.transfer(bank.account(funds=100), bank.account("bob"), 5)
    assert run_audit(db)["ok"]
    engine = create_engine(db.superuser_url, poolclass=pool.NullPool)
    for check, sql in CORRUPTIONS.items():
        with engine.connect() as conn:
            conn.execute(text("SET session_replication_role = replica"))  # disables triggers
            conn.commit()
            outer = conn.begin()
            conn.execute(text(sql))
            count = conn.execute(text(f"SELECT count(*) FROM ({CHECKS[check]}) v")).scalar_one()
            outer.rollback()
        assert count > 0, f"{check} missed its corruption"


@pytest.mark.corrupts
def test_audit_command_exit_codes(bank: Bank, db: TestDatabase) -> None:
    bank.account(funds=100)
    command = [sys.executable, "-m", "ledgerflow.audit", "--url", db.owner_url]
    clean = subprocess.run(command, capture_output=True, text=True, check=False)
    assert clean.returncode == 0 and json.loads(clean.stdout)["ok"] is True
    engine = create_engine(db.superuser_url, poolclass=pool.NullPool)
    with engine.begin() as conn:
        conn.execute(text("SET LOCAL session_replication_role = replica"))
        conn.execute(text(CORRUPTIONS["currency_not_conserved"]))
    broken = subprocess.run(command, capture_output=True, text=True, check=False)
    assert broken.returncode == 1 and json.loads(broken.stdout)["ok"] is False
