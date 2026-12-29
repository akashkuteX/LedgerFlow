import pytest
from conftest import ADMIN, ALICE, BOB, Bank
from sqlalchemy import Engine, text

from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import SYSTEM_ACCOUNT_ID, Command


def rejected(code: str, call) -> LedgerError:  # type: ignore[no-untyped-def]
    with pytest.raises(LedgerError) as caught:
        call()
    assert caught.value.code == code
    return caught.value


def test_transfer_posts_two_entries_and_exact_balances(bank: Bank) -> None:
    a, b = bank.account(funds=100_000), bank.account("bob")
    result = bank.transfer(a, b, 1_250)
    assert not result.replayed
    assert (bank.balance(a), bank.balance(b)) == (98_750, 1_250)
    assert bank.balance(SYSTEM_ACCOUNT_ID) == -100_000
    with bank.engine.connect() as conn:
        entries = conn.execute(
            text(
                "SELECT account_id, amount_minor FROM journal_entries"
                " WHERE journal_transaction_id = :id ORDER BY id"
            ),
            {"id": result.posting.journal_transaction_id},
        ).all()
    assert [tuple(e) for e in entries] == [(a, -1_250), (b, 1_250)]


def test_replay_returns_the_same_posting_and_conflicts_are_refused(bank: Bank) -> None:
    a, b = bank.account(funds=1_000), bank.account("bob")
    first = bank.transfer(a, b, 100, key="k")
    again = bank.transfer(a, b, 100, key="k")
    assert again.replayed and again.posting == first.posting
    rejected("idempotency_key_conflict", lambda: bank.transfer(a, b, 101, key="k"))
    assert bank.count("transfers") == 1 and bank.balance(a) == 900


def test_insufficient_funds_writes_nothing_and_is_a_stable_outcome(bank: Bank) -> None:
    a, b = bank.account(funds=50), bank.account("bob")
    assert not rejected("insufficient_funds", lambda: bank.transfer(a, b, 51, key="k")).replayed
    bank.fund(a, 1_000)
    assert rejected("insufficient_funds", lambda: bank.transfer(a, b, 51, key="k")).replayed
    assert bank.count("transfers") == 0 and bank.balance(b) == 0
    bank.transfer(a, b, 51, key="a-new-key")


def test_whole_balance_can_be_spent(bank: Bank) -> None:
    a, b = bank.account(funds=50), bank.account("bob")
    bank.transfer(a, b, 50)
    assert bank.balance(a) == 0


def test_only_the_owner_can_spend(bank: Bank) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    rejected("account_not_found", lambda: bank.transfer(a, b, 1, who=BOB))
    rejected("account_not_found", lambda: bank.transfer(a, b, 1, who=ADMIN))
    rejected("account_not_found", lambda: bank.transfer(SYSTEM_ACCOUNT_ID, a, 1, who=ALICE))
    rejected("account_not_found", lambda: bank.transfer(a, SYSTEM_ACCOUNT_ID, 1))
    funding = Command("funding", SYSTEM_ACCOUNT_ID, a, 1)
    rejected("forbidden", lambda: bank.service.execute(ALICE, "k", funding))
    sneaky = Command("funding", a, b, 1)
    rejected("account_not_found", lambda: bank.service.execute(ADMIN, "k2", sneaky))
    assert bank.count("transfers") == 0


def test_same_key_is_independent_across_principals(bank: Bank) -> None:
    a, b = bank.account(funds=100), bank.account("bob", funds=100)
    one = bank.transfer(a, b, 1, key="shared", who=ALICE)
    two = bank.transfer(b, a, 2, key="shared", who=BOB)
    assert not two.replayed and one.posting.id != two.posting.id


def test_closed_account(bank: Bank, owner_engine: Engine) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    with owner_engine.begin() as conn:
        conn.execute(text("UPDATE accounts SET status = 'closed' WHERE id = :id"), {"id": b})
    rejected("account_closed", lambda: bank.transfer(a, b, 1))


def test_balance_limit(bank: Bank) -> None:
    a, rich = bank.account(funds=100), bank.account("bob")
    with bank.engine.begin() as conn:  # fill it up: 1,000 fundings of the largest amount
        conn.execute(
            text("""
                SELECT count(f.id) FROM generate_series(1, 1000) n, post_ledger(
                    'ops', 'fill-' || n, 'funding', repeat('0', 64), :system, :rich,
                    1000000000000, 'USD', NULL, gen_random_uuid(), gen_random_uuid()) f"""),
            {"system": SYSTEM_ACCOUNT_ID, "rich": rich},
        )
    rejected("balance_limit_exceeded", lambda: bank.transfer(a, rich, 1))


def test_reversal_is_a_new_posting_and_happens_once(bank: Bank) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    original = bank.transfer(a, b, 60).posting
    reverse = Command("reversal", reverses=original.id)
    done = bank.service.execute(ADMIN, "r1", reverse)
    assert bank.service.execute(ADMIN, "r1", reverse).replayed
    assert done.posting.type == "reversal" and bank.balance(a) == 100
    rejected("already_reversed", lambda: bank.service.execute(ADMIN, "r2", reverse))
    rejected("forbidden", lambda: bank.service.execute(ALICE, "r3", reverse))
    missing = Command("reversal", reverses=a)
    rejected("transfer_not_found", lambda: bank.service.execute(ADMIN, "r4", missing))


def test_reversal_needs_the_money_to_still_be_there(bank: Bank) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    original = bank.transfer(a, b, 60).posting
    bank.transfer(b, a, 30, who=BOB)
    reverse = Command("reversal", reverses=original.id)
    rejected("insufficient_funds", lambda: bank.service.execute(ADMIN, "r", reverse))
