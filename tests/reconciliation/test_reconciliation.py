import os
import subprocess
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from uuid import uuid4

import psutil
import pytest
from conftest import Bank, TestDatabase
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, pool, text

from ledgerflow.config import ApiKey, Settings
from ledgerflow.main import create_app
from ledgerflow.services import reconciliation
from ledgerflow.services.reconciliation import LOCK_ID, Reconciler
from scripts.mock_bank import BankEvent, correction, publish, settle

GRACE = timedelta(hours=1)
Manifest = list[tuple[str, int]]  # transfer reference and the amount the client asked for


def post(bank: Bank, count: int) -> Manifest:
    a, b = bank.account(funds=10_000_000), bank.account("bob")

    def one(n: int) -> tuple[str, int]:
        return str(bank.transfer(a, b, 100 + n).posting.id), 100 + n

    with ThreadPoolExecutor(8) as executor:
        return list(executor.map(one, range(count)))


def due_cutoff(bank: Bank) -> datetime:
    """A cutoff at which everything posted so far is due, and nothing posted later is."""
    now = bank.scalar("SELECT clock_timestamp()")
    assert isinstance(now, datetime)
    return now + GRACE


def run(bank: Bank, cutoff: datetime, page_size: int = 100) -> dict:  # type: ignore[type-arg]
    with bank.engine.begin() as conn:
        run_id = reconciliation.request_run(conn, "manual", int(GRACE.total_seconds()), cutoff)
    assert Reconciler(bank.engine, page_size=page_size).step(schedule=False) == [run_id]
    with bank.engine.connect() as conn:
        row = reconciliation.get_run(conn, run_id)
    assert row is not None and row.status == "completed"
    return dict(row.summary)


def issues(bank: Bank, status: str = "open") -> set[tuple[str, str]]:
    with bank.engine.connect() as conn:
        rows = reconciliation.list_issues(conn, status, 0, 10_000)
    assert len({(r.issue_type, r.reference) for r in rows}) == len(rows)
    return {(r.issue_type, r.reference) for r in rows}


def test_acceptance_fixture(bank: Bank, owner_engine: Engine) -> None:
    """1,000 due transfers with 40 seeded problems, plus 20 not yet due. Exact oracle."""
    due = post(bank, 1_000)
    cutoff = due_cutoff(bank)
    not_due = post(bank, 20)

    missing, wrong, dup = due[:20], due[20:30], due[30:35]
    events = [settle(ref, amount) for ref, amount in due[20:]]
    wrong_events = [settle(ref, amount + 7) for ref, amount in wrong]
    events[:10] = wrong_events
    extras = [settle(str(uuid4()), 500) for _ in range(5)]
    # Three repeat an event ID with a different amount; two use a second event ID.
    clashes = [settle(ref, amount + 1) for ref, amount in dup[:3]]
    clashes += [BankEvent(f"second-{ref}", ref, amount + 1) for ref, amount in dup[3:]]
    harmless_repeats = events[100:150]
    published = publish(owner_engine, [*events, *extras, *clashes, *harmless_repeats])
    assert published == 980 + 5 + 5 + 50

    oracle = {("missing_settlement", ref) for ref, _ in missing}
    oracle |= {("amount_mismatch", ref) for ref, _ in wrong}
    oracle |= {("unknown_reference", e.external_transfer_reference) for e in extras}
    oracle |= {("conflicting_duplicate", ref) for ref, _ in dup}
    assert len(oracle) == 40

    before = bank.count("journal_entries")
    first = run(bank, cutoff)
    assert issues(bank) == oracle  # nothing missed, nothing extra
    assert first == {
        "eligible_transfers": 1_000,
        "not_yet_due_transfers": 20,
        "matched_transfers": 965,
        "found": Counter(kind for kind, _ in oracle),
        "opened": Counter(kind for kind, _ in oracle),
        "resolved": 0,
    }

    # Same feed and cutoff again: same findings, nothing opened twice.
    again = run(bank, cutoff)
    assert again == first | {"opened": {}}
    publish(owner_engine, [*events, *clashes])  # the bank resends everything
    assert run(bank, cutoff) == again and issues(bank) == oracle

    # The bank corrects itself, and the late settlements arrive.
    amounts = dict(due)
    fixes = [settle(ref, amount) for ref, amount in [*missing, *not_due]]
    fixes += [
        correction(e, amount_minor=amounts[e.external_transfer_reference]) for e in wrong_events
    ]
    fixes += [correction(e, status="voided") for e in extras]
    fixes += [correction(settle(ref, amount)) for ref, amount in dup[:3]]
    fixes += [correction(e, status="voided") for e in clashes[3:]]
    publish(owner_engine, fixes)
    final = run(bank, due_cutoff(bank))
    assert final["resolved"] == 40 and final["found"] == {} and final["matched_transfers"] == 1_020
    assert issues(bank) == set() and issues(bank, "resolved") == oracle
    assert bank.count("journal_entries") == before  # reconciliation never edits the journal


def test_status_and_currency_problems(bank: Bank, owner_engine: Engine) -> None:
    (ok, n0), (pending, n1), (failed, n2), (euros, n3), (settled_later, n4) = post(bank, 5)
    publish(
        owner_engine,
        [
            settle(ok, n0),
            BankEvent("p", pending, n1, status="pending"),
            BankEvent("f", failed, n2, status="failed"),
            BankEvent("e", euros, n3, currency="EUR"),
            BankEvent("s1", settled_later, n4, status="pending"),
            BankEvent("s2", settled_later, n4),
        ],
    )
    run(bank, due_cutoff(bank))
    assert issues(bank) == {
        ("settlement_overdue", pending),
        ("settlement_failed", failed),
        ("currency_mismatch", euros),
    }


def test_issue_reopens_as_new_history_and_old_cutoffs_do_not_resolve(
    bank: Bank, owner_engine: Engine
) -> None:
    long_ago = due_cutoff(bank)
    ((ref, amount),) = post(bank, 1)
    cutoff = due_cutoff(bank)
    run(bank, cutoff)
    assert issues(bank) == {("missing_settlement", ref)}
    assert run(bank, long_ago)["resolved"] == 0  # that run never looked at this transfer
    event = settle(ref, amount)
    publish(owner_engine, [event])
    assert run(bank, cutoff)["resolved"] == 1
    publish(owner_engine, [correction(event, status="voided")])
    assert run(bank, cutoff)["opened"] == {"missing_settlement": 1}
    assert issues(bank) == issues(bank, "resolved") == {("missing_settlement", ref)}


def test_only_one_worker_is_active(bank: Bank) -> None:
    with bank.engine.connect() as conn:
        conn.execute(text("SELECT pg_advisory_lock(:id)"), {"id": LOCK_ID})
        assert Reconciler(bank.engine).step() is None
        conn.execute(text("SELECT pg_advisory_unlock(:id)"), {"id": LOCK_ID})
    assert len(Reconciler(bank.engine).step() or []) == 1  # the scheduled run
    assert Reconciler(bank.engine).step() == []  # not due again yet


def test_run_fails_after_bounded_attempts(bank: Bank) -> None:
    def broken(point: str) -> None:
        if point == "before_run_commit":
            raise RuntimeError(point)

    assert Reconciler(bank.engine, hook=broken).step() == []
    with bank.engine.connect() as conn:
        row = conn.execute(text("SELECT status, attempts, error FROM reconciliation_runs")).one()
    assert tuple(row) == ("failed", 3, "RuntimeError")


@pytest.mark.parametrize(
    "point", ["after_fetch", "during_ingest", "after_page", "after_claim", "before_run_commit"]
)
def test_killed_worker_resumes_exactly(
    bank: Bank, db: TestDatabase, owner_engine: Engine, tmp_path: Path, point: str
) -> None:
    """Kill a real worker process at each point; a fresh one must finish with exact results."""
    manifest = post(bank, 30)
    publish(owner_engine, [settle(ref, amount) for ref, amount in manifest[5:]])
    expected = {("missing_settlement", ref) for ref, _ in manifest[:5]}
    env = os.environ | {
        "LEDGERFLOW_DATABASE_URL": db.app_url,
        "LEDGERFLOW_ENV": "test",
        "LEDGERFLOW_SETTLEMENT_GRACE_S": "0",
        "LEDGERFLOW_FAILPOINT_TOKEN": "fault",
        "LEDGERFLOW_FAILPOINT_DIR": str(tmp_path),
    }
    command = [sys.executable, "-m", "ledgerflow.workers.reconciler"]
    doomed = subprocess.Popen(
        command, env=env | {"LEDGERFLOW_WORKER_FAILPOINT": f"t:{point}"}, stdout=subprocess.DEVNULL
    )
    try:
        wait_for(lambda: (tmp_path / "t.reached").exists())
    finally:
        kill_for_real(tmp_path / "t.reached", doomed)
    assert bank.scalar("SELECT count(*) FROM reconciliation_runs WHERE status = 'completed'") == 0

    survivor = subprocess.Popen(command, env=env, stdout=subprocess.DEVNULL)
    try:
        done = "SELECT count(*) FROM reconciliation_runs WHERE status = 'completed'"
        wait_for(lambda: bank.scalar(done) == 1)
    finally:
        survivor.kill()
        survivor.wait(10)
    assert issues(bank) == expected
    assert bank.count("settlement_events") == 25
    assert bank.count("settlement_event_conflicts") == 0
    assert bank.count("reconciliation_runs") == 1


def kill_for_real(marker: Path, launcher: subprocess.Popen[bytes]) -> None:
    """Kill the PID the worker wrote down. On Windows a venv's python.exe is only a launcher."""
    if marker.exists():
        worker = psutil.Process(int(marker.read_text().split("pid=")[1].split()[0]))
        worker.kill()
        worker.wait(10)
    launcher.kill()
    launcher.wait(10)


def wait_for(condition, timeout: float = 20) -> None:  # type: ignore[no-untyped-def]
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def test_reconciliation_api(bank: Bank, db: TestDatabase) -> None:
    ((ref, _),) = post(bank, 1)
    keys = (ApiKey("a" * 16, "admin", "ops"), ApiKey("c" * 16, "client", "alice"))
    admin, client = ({"Authorization": f"Bearer {k.key}"} for k in keys)
    base = "/v1/admin/reconciliation"
    with TestClient(create_app(Settings(database_url=db.app_url, api_keys=keys))) as http:
        assert http.post(f"{base}/runs", json={}, headers=client).status_code == 403
        assert http.get(f"{base}/issues", headers=client).status_code == 403
        started = http.post(f"{base}/runs", json={"grace_seconds": 0}, headers=admin)
        assert (started.status_code, started.json()["status"]) == (202, "queued")
        url = f"{base}/runs/{started.json()['id']}"
        Reconciler(bank.engine).step(schedule=False)
        done = http.get(url, headers=admin).json()
        assert done["status"] == "completed" and done["summary"]["eligible_transfers"] == 1
        page = http.get(f"{base}/issues?status=open&limit=1", headers=admin).json()
        assert [i["reference"] for i in page["issues"]] == [ref] and page["next_cursor"] is None
        assert http.get(f"{base}/runs/{uuid4()}", headers=admin).status_code == 404


def test_feed_is_read_only_for_the_app(bank: Bank, db: TestDatabase) -> None:
    engine = create_engine(db.app_url, poolclass=pool.NullPool)
    with pytest.raises(Exception, match="permission denied"):
        publish(engine, [settle("x", 1)])
