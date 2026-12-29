"""Real concurrent sessions, lined up with barriers. Exact outcomes, not just 'no crash'."""

import threading
import time
from collections import Counter
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from functools import partial
from uuid import uuid4

import pytest
from conftest import ALICE, BOB, Bank, TestDatabase
from sqlalchemy import create_engine, pool, text

from ledgerflow.config import Settings
from ledgerflow.db.engine import make_engine
from ledgerflow.domain.errors import LedgerError
from ledgerflow.domain.models import Command, PostingResult
from ledgerflow.services.posting import PostingService

Outcome = PostingResult | str


def together(calls: Sequence[Callable[[], PostingResult]]) -> list[Outcome]:
    """Release every call at the same moment, each on its own thread and connection."""
    barrier = threading.Barrier(len(calls))

    def go(call: Callable[[], PostingResult]) -> Outcome:
        barrier.wait(timeout=10)
        try:
            return call()
        except LedgerError as exc:
            return exc.code

    with ThreadPoolExecutor(len(calls)) as executor:
        return [f.result(timeout=30) for f in [executor.submit(go, c) for c in calls]]


def names(outcomes: list[Outcome]) -> Counter[str]:
    return Counter(o if isinstance(o, str) else "posted" for o in outcomes)


def deadlocks(bank: Bank) -> int:
    with bank.engine.begin() as conn:
        conn.execute(text("SELECT pg_stat_force_next_flush()"))
    time.sleep(0.05)
    sql = "SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()"
    return int(str(bank.scalar(sql)))


def wait_until_blocked(bank: Bank, sessions: int = 1) -> None:
    """Wait until PostgreSQL itself reports that this many sessions are waiting on a lock."""
    sql = (
        "SELECT count(*) FROM pg_stat_activity"
        " WHERE datname = current_database() AND wait_event_type = 'Lock'"
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if int(str(bank.scalar(sql))) >= sessions:
            return
        time.sleep(0.01)
    pytest.fail("no session blocked in time")


def test_v1_deadlock_case_is_fixed(bank: Bank) -> None:
    """$400 and $300 from $500, at once. v1 deadlocked in 97 of 100 rounds."""
    b = bank.account("bob")
    expected = 0
    for _ in range(100):
        a = bank.account(funds=50_000)
        outcomes = together(
            [partial(bank.transfer, a, b, 40_000), partial(bank.transfer, a, b, 30_000)]
        )
        assert names(outcomes) == {"posted": 1, "insufficient_funds": 1}
        winner = next(o for o in outcomes if not isinstance(o, str)).posting.amount_minor
        expected += winner
        assert bank.balance(a) == 50_000 - winner
    assert bank.balance(b) == expected and bank.count("transfers") == 100
    assert deadlocks(bank) == 0


def test_opposite_directions_do_not_deadlock(bank: Bank) -> None:
    a, b = bank.account(funds=100_000), bank.account("bob", funds=100_000)
    for _ in range(25):
        calls = [lambda: bank.transfer(a, b, 7), lambda: bank.transfer(b, a, 5, who=BOB)] * 4
        assert names(together(calls)) == {"posted": 8}
    assert (bank.balance(a), bank.balance(b)) == (100_000 - 200, 100_000 + 200)
    assert deadlocks(bank) == 0


def test_same_key_in_parallel_posts_once(bank: Bank) -> None:
    a, b = bank.account(funds=1_000), bank.account("bob")
    for n in range(10):
        outcomes = together([lambda n=n: bank.transfer(a, b, 10, key=f"k{n}")] * 16)  # type: ignore[misc]
        results = [o for o in outcomes if not isinstance(o, str)]
        assert len(results) == 16
        assert len({r.posting for r in results}) == 1
        assert sum(not r.replayed for r in results) == 1
    assert bank.balance(a) == 900 and bank.count("transfers") == 10


def test_same_key_with_different_payloads_has_one_winner(bank: Bank) -> None:
    a, b = bank.account(funds=10_000), bank.account("bob")
    for n in range(10):
        before = bank.balance(a)
        calls = [lambda v=v, n=n: bank.transfer(a, b, v, key=f"k{n}") for v in range(1, 9)]  # type: ignore[misc]
        outcomes = together(calls)
        assert names(outcomes) == {"posted": 1, "idempotency_key_conflict": 7}
        winner = next(o for o in outcomes if not isinstance(o, str))
        assert bank.balance(a) == before - winner.posting.amount_minor


def test_parallel_overspend_stops_at_zero(bank: Bank) -> None:
    a, b = bank.account(funds=1_000), bank.account("bob")
    outcomes = together([lambda: bank.transfer(a, b, 100)] * 18)
    assert names(outcomes) == {"posted": 10, "insufficient_funds": 8}
    assert (bank.balance(a), bank.balance(b)) == (0, 1_000)


def test_parallel_reversals_happen_once(bank: Bank) -> None:
    from conftest import ADMIN

    a, b = bank.account(funds=100), bank.account("bob")
    reverse = Command("reversal", reverses=bank.transfer(a, b, 50).posting.id)
    calls = [lambda: bank.service.execute(ADMIN, str(uuid4()), reverse)] * 8
    assert names(together(calls)) == {"posted": 1, "already_reversed": 7}
    assert bank.balance(a) == 100


def test_waiter_takes_over_when_the_key_owner_aborts(bank: Bank) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    reached, release = threading.Event(), threading.Event()

    def fail_late(point: str) -> None:
        if point == "before_commit":
            reached.set()
            release.wait(5)
            raise RuntimeError("owner dies")

    command = Command("transfer", a, b, 10)
    with ThreadPoolExecutor(2) as executor:
        owner = executor.submit(bank.service.execute, ALICE, "k", command, fail_late)
        assert reached.wait(5)
        waiter = executor.submit(bank.service.execute, ALICE, "k", command)
        wait_until_blocked(bank)
        release.set()
        with pytest.raises(RuntimeError):
            owner.result(10)
        assert not waiter.result(10).replayed
    assert bank.balance(a) == 90 and bank.count("transfers") == 1


def test_waiting_for_a_key_does_not_lock_accounts(bank: Bank, db: TestDatabase) -> None:
    """The lock order rests on this: whoever waits for a key must hold nothing else."""
    a, b = bank.account(funds=100), bank.account("bob")
    outsider = create_engine(db.superuser_url, poolclass=pool.NullPool)
    with ThreadPoolExecutor(1) as executor, outsider.connect() as conn, conn.begin():
        conn.execute(
            text(
                "INSERT INTO idempotency_requests (scope, key, operation, fingerprint)"
                " VALUES ('alice', 'contested', 'transfer', repeat('0', 64))"
            )
        )
        waiter = executor.submit(bank.transfer, a, b, 10, "contested")
        wait_until_blocked(bank)
        bank.transfer(a, b, 20)  # same accounts, another key: must not block
        assert not waiter.done()
        conn.rollback()
        assert not waiter.result(10).replayed
    assert bank.balance(a) == 70


@pytest.mark.parametrize("point", ["after_reserve", "before_commit"])
def test_failure_before_commit_leaves_no_trace(bank: Bank, point: str) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    keys = bank.count("idempotency_requests")
    entries = bank.count("journal_entries")

    def fail(at: str) -> None:
        if at == point:
            raise RuntimeError(at)

    with pytest.raises(RuntimeError):
        bank.service.execute(ALICE, "k", Command("transfer", a, b, 10), fail)
    assert (bank.balance(a), bank.balance(b)) == (100, 0)
    assert bank.count("journal_entries") == entries
    assert bank.count("idempotency_requests") == keys
    assert not bank.transfer(a, b, 10, key="k").replayed


def test_a_real_deadlock_is_retried(bank: Bank, db: TestDatabase) -> None:
    """An outside session locks accounts in the wrong order. PostgreSQL kills our side; the
    service reruns the transaction and posts once."""
    a, b = sorted([bank.account(funds=100), bank.account(funds=100)])
    lock = text("SELECT 1 FROM accounts WHERE id = :id FOR UPDATE")
    outsider = create_engine(db.superuser_url, poolclass=pool.NullPool)
    with ThreadPoolExecutor(1) as executor, outsider.connect() as conn, conn.begin():
        conn.execute(text("SET LOCAL deadlock_timeout = '20s'"))  # so we are never the victim
        conn.execute(lock, {"id": b})
        ours = executor.submit(bank.transfer, a, b, 10)
        wait_until_blocked(bank)
        conn.execute(lock, {"id": a})
        conn.rollback()
        assert not ours.result(15).replayed
    assert deadlocks(bank) == 1
    assert bank.balance(a) == 90 and bank.count("transfers") == 1


def test_lock_timeout_is_retryable_with_the_same_key(bank: Bank, db: TestDatabase) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    impatient = make_engine(Settings(database_url=db.app_url, lock_timeout_ms=200))
    service, command = PostingService(impatient), Command("transfer", a, b, 10)
    with bank.engine.connect() as conn, conn.begin():
        conn.execute(text("SELECT 1 FROM accounts WHERE id = :id FOR UPDATE"), {"id": a})
        with pytest.raises(LedgerError, match="temporarily_unavailable"):
            service.execute(ALICE, "k", command)
    assert not service.execute(ALICE, "k", command).replayed
    impatient.dispose()
    assert bank.balance(a) == 90


@pytest.mark.parametrize("point", ["after_reserve", "before_commit"])
def test_losing_the_connection_mid_transaction_posts_once(
    bank: Bank, db: TestDatabase, point: str
) -> None:
    a, b = bank.account(funds=100), bank.account("bob")
    outsider = create_engine(db.superuser_url, poolclass=pool.NullPool)
    killed = []

    def kill_backend(at: str) -> None:
        if at == point and not killed:
            with outsider.begin() as conn:
                killed.extend(
                    conn.execute(
                        text(
                            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE"
                            " datname = current_database() AND state = 'idle in transaction'"
                        )
                    ).scalars()
                )

    result = bank.service.execute(ALICE, "k", Command("transfer", a, b, 10), kill_backend)
    assert killed == [True] and not result.replayed
    assert bank.balance(a) == 90 and bank.count("transfers") == 1
