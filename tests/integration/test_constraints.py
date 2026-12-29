"""Try to corrupt the ledger with direct SQL. Every attempt must fail in the database.

The app role is refused by its privileges, the owner by constraints and triggers.
"""

from uuid import uuid4

import pytest
from conftest import Bank
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError

SYSTEM = "'00000000-0000-0000-0000-000000000001'"


def journal(kind: str = "transfer", jid: str = ":j") -> str:
    return f"INSERT INTO journal_transactions (id, type) VALUES ({jid}, '{kind}')"


def entry(account: str, amount: int, jid: str = ":j", currency: str = "USD") -> str:
    return (
        "INSERT INTO journal_entries (journal_transaction_id, account_id, amount_minor, currency)"
        f" VALUES ({jid}, {account}, {amount}, '{currency}')"
    )


def transfer(amount: int = 5, src: str = ":a", dst: str = ":b") -> str:
    return (
        "INSERT INTO transfers (id, journal_transaction_id, source_account_id,"
        f" destination_account_id, amount_minor, currency)"
        f" VALUES (gen_random_uuid(), :j, {src}, {dst}, {amount}, 'USD')"
    )


def key(operation: str = "transfer") -> str:
    return (
        "INSERT INTO idempotency_requests"
        " (scope, key, operation, fingerprint, outcome, journal_transaction_id)"
        f" VALUES ('alice', :j, '{operation}', repeat('0', 64), 'posted', :j)"
    )


GOOD = [journal(), entry(":a", -5), entry(":b", 5), transfer(), key()]

INVALID = {
    "no entries": [journal(), transfer(), key()],
    "one entry": [journal(), entry(":a", -5), transfer(), key()],
    "unbalanced": [journal(), entry(":a", -5), entry(":b", 4), transfer(), key()],
    "third entry": [*GOOD, entry(":c", 1)],
    "balanced four entries": [*GOOD, entry(":c", -1), entry(SYSTEM, 1)],
    "missing transfer row": [journal(), entry(":a", -5), entry(":b", 5), key()],
    "transfer amount differs": [journal(), entry(":a", -5), entry(":b", 5), transfer(6), key()],
    "transfer direction differs": [
        journal(), entry(":a", -5), entry(":b", 5), transfer(5, ":b", ":a"), key(),
    ],
    "transfer from system": [
        journal(), entry(SYSTEM, -5), entry(":b", 5), transfer(5, SYSTEM), key(),
    ],
    "no idempotency key": GOOD[:-1],
    "wrong key operation": [*GOOD[:-1], key("funding")],
    "funding from customer": [
        journal("funding"), entry(":a", -5), entry(":b", 5), key("funding"),
    ],
    "reversal without original": [journal("reversal")],
    "orphan entry": [entry(":a", -5)],
    "zero entry": [journal(), entry(":a", 0)],
    "foreign currency": [journal(), entry(":a", -5, currency="EUR")],
    "overspend": [journal(), entry(":a", -101), entry(":b", 101), transfer(101), key()],
    "same account": [transfer(5, ":a", ":a")],
    "undecided key": [
        "INSERT INTO idempotency_requests (scope, key, operation, fingerprint)"
        " VALUES ('alice', 'x', 'transfer', repeat('0', 64))"
    ],
}  # fmt: skip


@pytest.fixture
def ids(bank: Bank) -> dict[str, object]:
    return {
        "j": uuid4(),
        "a": bank.account(funds=100),
        "b": bank.account("bob"),
        "c": bank.account("carol"),
    }


def run(engine: Engine, statements: list[str], ids: dict[str, object]) -> None:
    with engine.begin() as conn:
        for sql in statements:
            conn.execute(text(sql), {k: v for k, v in ids.items() if f":{k}" in sql})


def test_a_valid_hand_written_posting_is_accepted(
    bank: Bank, owner_engine: Engine, ids: dict[str, object]
) -> None:
    run(owner_engine, GOOD, ids)  # so the failures below are about what each one changes
    assert bank.balance(ids["a"]) == 95  # type: ignore[arg-type]


def test_invalid_postings_cannot_commit(
    bank: Bank, owner_engine: Engine, ids: dict[str, object]
) -> None:
    before = bank.count("journal_entries")
    for role, engine in (("app", bank.engine), ("owner", owner_engine)):
        for name, statements in INVALID.items():
            with pytest.raises(DBAPIError):
                run(engine, statements, ids)
                pytest.fail(f"{role} committed an invalid posting: {name}")
    assert bank.count("journal_entries") == before and bank.count("transfers") == 0


HISTORY_ATTACKS = [
    "UPDATE journal_entries SET amount_minor = amount_minor * 2",
    "DELETE FROM journal_entries",
    "TRUNCATE journal_entries",
    "UPDATE journal_transactions SET posted_at = now()",
    "DELETE FROM journal_transactions",
    "UPDATE transfers SET amount_minor = 1",
    "DELETE FROM transfers",
    "DELETE FROM idempotency_requests",
    "UPDATE idempotency_requests SET fingerprint = repeat('1', 64)",
    "UPDATE idempotency_requests SET outcome = 'rejected', journal_transaction_id = NULL,"
    " error_code = 'x'",
    "UPDATE accounts SET balance_minor = balance_minor + 1",
    "UPDATE accounts SET owner_scope = 'mallory'",
    "DELETE FROM accounts",
    "INSERT INTO accounts (id, owner_scope, type, currency, balance_minor)"
    " VALUES (gen_random_uuid(), 'mallory', 'customer', 'USD', 5)",
]


def test_history_and_balances_cannot_be_rewritten(
    bank: Bank, owner_engine: Engine, ids: dict[str, object]
) -> None:
    posting = bank.transfer(ids["a"], ids["b"], 5).posting  # type: ignore[arg-type]
    late = entry(f"'{ids['c']}'", 1, jid=f"'{posting.journal_transaction_id}'")
    for role, engine in (("app", bank.engine), ("owner", owner_engine)):
        for sql in [*HISTORY_ATTACKS, late]:
            with pytest.raises(DBAPIError):
                run(engine, [sql], {})
                pytest.fail(f"{role} was allowed to run: {sql}")
    assert bank.balance(ids["a"]) == 95  # type: ignore[arg-type]


CHECK_NOW = "SET CONSTRAINTS ALL IMMEDIATE"


def test_checking_early_does_not_open_a_gap(
    bank: Bank, owner_engine: Engine, ids: dict[str, object]
) -> None:
    """Pass the posting check first, then try to add to the same open transaction."""
    funding = [journal("funding"), entry(SYSTEM, -5), entry(":b", 5), key("funding")]
    attacks = {
        "third entry": [*GOOD, CHECK_NOW, entry(":c", 1)],
        "balanced extra pair": [
            *[*GOOD, CHECK_NOW, "SET CONSTRAINTS ALL DEFERRED"],
            *[entry(":c", -1), entry(SYSTEM, 1)],
        ],
        "second transfer row": [*GOOD, CHECK_NOW, transfer()],
        "transfer row on funding": [*funding, CHECK_NOW, transfer()],
        "journal row alone": [journal(), CHECK_NOW],
    }
    for engine in (bank.engine, owner_engine):
        for name, statements in attacks.items():
            with pytest.raises(DBAPIError):
                run(engine, statements, ids)
                pytest.fail(f"committed: {name}")
    assert bank.count("transfers") == 0


def test_no_transfer_row_can_join_an_old_funding(
    bank: Bank, owner_engine: Engine, ids: dict[str, object]
) -> None:
    old = bank.fund(ids["b"], 5).posting.journal_transaction_id  # type: ignore[arg-type]
    with pytest.raises(DBAPIError):
        run(owner_engine, [transfer()], ids | {"j": old})


def test_app_role_owns_nothing(bank: Bank) -> None:
    assert (
        bank.scalar("SELECT count(*) FROM pg_class WHERE pg_get_userbyid(relowner) = 'ledger_app'")
        == 0
    )
    assert (
        bank.scalar(
            "SELECT rolsuper OR rolbypassrls OR rolcreaterole FROM pg_roles"
            " WHERE rolname = current_user"
        )
        is False
    )


def test_app_role_can_write_money_only_through_the_function(
    bank: Bank, ids: dict[str, object]
) -> None:
    for sql in (GOOD[0], GOOD[1], GOOD[3], GOOD[4], "UPDATE accounts SET status = 'closed'"):
        with pytest.raises(DBAPIError, match="permission denied"):
            run(bank.engine, [sql], ids)
