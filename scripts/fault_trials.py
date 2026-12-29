"""Controlled crash trials against real API processes and a real PostgreSQL server.

    python -m scripts.fault_trials [--trials 100] [--lanes 6] [--skip-db-crash]

Each trial makes the API stop at a known point (it writes a marker file first, so we know the
fault was reached), injures it from outside, then retries with the same key. Every expectation
is checked through a separate database session. Works only in a database it creates itself.

Trial kinds:
  pre_commit    kill the API process after some writes, before COMMIT
  post_commit   kill the API process after COMMIT, before the response is sent
  backend_kill  terminate the PostgreSQL session mid-transaction; the API must recover itself
Then: kill -9 the whole database under load (crash recovery), and a client-timeout retry storm.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

import httpx
import psutil
from sqlalchemy import Engine, create_engine, pool, text

from ledgerflow.audit import audit
from ledgerflow.domain.models import SYSTEM_ACCOUNT_ID, Command, Principal
from ledgerflow.repositories import ledger
from ledgerflow.services.posting import PostingService
from scripts.disposable import ROOT, Disposable, disposable_database
from scripts.provenance import source_state

# Before anything is written to the journal, and after everything is, still uncommitted.
PRE_POINTS = ["after_reserve", "before_commit"]
KEY = "fault-client-key-0000"
FUNDS = 10_000_000
ADMIN_URL = "postgresql+psycopg://postgres:postgres@127.0.0.1:55432/postgres"


# No keep-alive: a pooled connection to a killed server would blur what a retry means.
HTTP = httpx.Client(limits=httpx.Limits(max_connections=200, max_keepalive_connections=0))


def wait_for(condition: Any, what: str, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            raise TimeoutError(what)
        time.sleep(0.01)


def read_marker(path: Path) -> str:
    """Wait for a marker. Windows can refuse to open a file for a moment after a rename."""
    content = ""

    def readable() -> bool:
        nonlocal content
        with suppress(FileNotFoundError, PermissionError):
            content = path.read_text().strip()
        return bool(content)

    wait_for(readable, f"marker {path.name}")
    return content


class Server:
    """One real API process on its own port."""

    def __init__(self, database: Disposable, faults: Path) -> None:
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self.name = f"fault-lane-{self.port}"
        self._env = os.environ | {
            "LEDGERFLOW_ENV": "test",
            "LEDGERFLOW_DATABASE_URL": database.url("ledger_app"),
            "LEDGERFLOW_APPLICATION_NAME": self.name,
            "LEDGERFLOW_API_KEYS": f"{KEY}:client:alice",
            "LEDGERFLOW_FAILPOINT_TOKEN": "fault",
            "LEDGERFLOW_FAILPOINT_DIR": str(faults),
            "LEDGERFLOW_HOST": "127.0.0.1",
            "LEDGERFLOW_PORT": str(self.port),
            "LEDGERFLOW_WORKERS": "1",
        }
        self.start()

    def start(self) -> None:
        self._process = subprocess.Popen(
            [sys.executable, "-m", "ledgerflow.main"],
            env=self._env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        wait_for(self.ready, "API readiness")

    def ready(self) -> bool:
        with suppress(httpx.HTTPError):
            return HTTP.get(f"{self.url}/health/ready", timeout=2).status_code == 200
        return False

    def reap(self) -> None:
        self._process.kill()
        self._process.wait(10)

    def stop(self) -> None:
        with suppress(psutil.NoSuchProcess):
            for child in psutil.Process(self._process.pid).children(recursive=True):
                child.kill()
        self.reap()


def send(
    url: str, body: dict[str, Any], key: str, fault: str | None = None, timeout: float = 30
) -> httpx.Response:
    headers = {"Authorization": f"Bearer {KEY}", "Idempotency-Key": key}
    if fault:
        headers["X-Failpoint"] = f"fault:{fault}"
    return HTTP.post(f"{url}/v1/transfers", json=body, headers=headers, timeout=timeout)


def open_accounts(database: Disposable, funds: int) -> tuple[UUID, UUID]:
    """Two fresh accounts for the client, the first funded through the journal."""
    engine = create_engine(database.url("ledger_app"), poolclass=pool.NullPool)
    with engine.begin() as conn:
        source, destination = (ledger.insert_account(conn, "alice").id for _ in range(2))
    PostingService(engine).execute(
        Principal("admin", "ops"),
        f"fund-{source}",
        Command("funding", SYSTEM_ACCOUNT_ID, source, funds),
    )
    return source, destination


class Lane:
    """Runs trials one after another with its own API process and its own accounts."""

    def __init__(self, database: Disposable, faults: Path, observer: Engine) -> None:
        self.faults = faults
        self.observer = observer
        self.source, self.destination = open_accounts(database, FUNDS)
        self.expected_source = FUNDS
        self.server = Server(database, faults)

    def committed(self, key: str) -> list[Any]:
        """What a separate session can see for this key."""
        sql = text("""
            SELECT t.id FROM idempotency_requests r
            LEFT JOIN transfers t ON t.journal_transaction_id = r.journal_transaction_id
            WHERE r.key = :key""")
        with self.observer.connect() as conn:
            return list(conn.execute(sql, {"key": key}).scalars())

    def balances(self) -> tuple[int, int]:
        sql = text("SELECT balance_minor FROM accounts WHERE id = :id")
        with self.observer.connect() as conn:
            source, destination = (
                conn.execute(sql, {"id": i}).scalar_one() for i in (self.source, self.destination)
            )
        return source, destination

    def trial(self, kind: str, number: int) -> dict[str, Any]:
        point = {
            "pre_commit": PRE_POINTS[number % 2],
            "post_commit": "after_commit",
            "backend_kill": PRE_POINTS[number % 2],
        }[kind]
        name, amount = f"{kind.replace('_', '-')}-{number}", 1 + number % 100
        result: dict[str, Any] = {"trial": name, "kind": kind, "point": point, "injected": False}
        body = {
            "source_account_id": str(self.source),
            "destination_account_id": str(self.destination),
            "amount_minor": amount,
            "currency": "USD",
        }
        marker = self.faults / f"{name}.reached"
        try:
            with ThreadPoolExecutor(1) as executor:
                call = executor.submit(send, self.server.url, body, name, f"{name}:{point}:hang")
                result["marker"] = read_marker(marker)
                pid = int(result["marker"].split("pid=")[1].split()[0])
                visible = self.committed(name)
                assert len(visible) == (1 if kind == "post_commit" else 0), "wrong visibility"
                if kind == "backend_kill":
                    self.kill_backend()
                    result["injected"] = True
                    (self.faults / f"{name}.release").touch()
                    first = call.result(30)
                    assert first.status_code == 201, f"no self-recovery: {first.status_code}"
                    transfer = first.json()["id"]
                else:
                    victim = psutil.Process(pid)
                    victim.kill()
                    victim.wait(10)
                    result["injected"] = True
                    try:
                        call.result(30)
                        raise AssertionError("client got a response from a dead process")
                    except httpx.HTTPError as exc:
                        result["client_saw"] = type(exc).__name__
                    self.server.reap()
                    if kind == "pre_commit":
                        self.await_rollback()
                        assert self.committed(name) == [], "partial commit"
                        assert self.balances()[0] == self.expected_source, "balance moved"
                    self.server.start()
                    transfer = None
            retry = send(self.server.url, body, name)
            assert retry.status_code == 201, f"retry failed: {retry.status_code}"
            replayed = retry.headers.get("Idempotent-Replay") == "true"
            assert replayed == (kind != "pre_commit"), "wrong replay flag"
            assert transfer in (None, retry.json()["id"]), "different transfer"
            assert self.committed(name) == [UUID(retry.json()["id"])], "not exactly one"
            if kind == "post_commit":
                assert visible == [UUID(retry.json()["id"])], "ID changed after the crash"
            self.expected_source -= amount
            expected = (self.expected_source, FUNDS - self.expected_source)
            assert self.balances() == expected, "wrong balances"
            result["passed"] = True
        except Exception as exc:
            result |= {"passed": False, "error": f"{type(exc).__name__}: {exc}"}
            self.server.stop()
            self.server.start()
            self.expected_source = self.balances()[0]
        return result

    def kill_backend(self) -> None:
        sql = text("""
            SELECT pg_terminate_backend(pid) FROM pg_stat_activity
            WHERE datname = current_database() AND application_name = :name
              AND state = 'idle in transaction'""")
        with self.observer.connect() as conn:
            killed = conn.execute(sql, {"name": self.server.name}).scalars().all()
        assert killed == [True], f"expected one open transaction, saw {killed}"

    def await_rollback(self) -> None:
        """PostgreSQL notices the dead client and rolls back; its account locks go away."""
        sql = text("SELECT 1 FROM accounts WHERE id = :id FOR UPDATE")
        with self.observer.begin() as conn:
            conn.execute(text("SET LOCAL lock_timeout = '20s'"))
            conn.execute(sql, {"id": self.source})


def send_until_resolved(
    url: str, body: dict[str, Any], key: str, timeout: float
) -> tuple[str | None, Counter[str]]:
    """Behave like a careful client: keep retrying one key until there is a final answer."""
    seen: Counter[str] = Counter()
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            response = send(url, body, key, timeout=timeout)
        except httpx.HTTPError as exc:
            seen[type(exc).__name__] += 1
            timeout = min(timeout * 1.5, 10)
        else:
            seen[str(response.status_code)] += 1
            if response.status_code == 201:
                return response.json()["id"], seen
        time.sleep(random.uniform(0.02, 0.1))
    return None, seen


def verify_manifest(observer: Engine, answers: dict[str, set[str | None]]) -> dict[str, int]:
    """Compare what clients were told with what the database holds."""
    sql = text("""
        SELECT r.key, t.id::text FROM idempotency_requests r
        JOIN transfers t ON t.journal_transaction_id = r.journal_transaction_id
        WHERE r.key = ANY(:keys)""")
    with observer.connect() as conn:
        stored = {key: value for key, value in conn.execute(sql, {"keys": list(answers)})}
    told = {k: {i for i in ids if i} for k, ids in answers.items()}
    return {
        "intended": len(answers),
        "acknowledged": sum(bool(ids) for ids in told.values()),
        "unresolved": sum(not ids for ids in told.values()),
        "committed": len(stored),
        "acknowledged_but_missing": sum(bool(ids) and k not in stored for k, ids in told.items()),
        "different_ids_for_one_key": sum(len(ids) > 1 for ids in told.values()),
        "id_differs_from_database": sum(
            bool(ids) and ids != {stored.get(k)} for k, ids in told.items()
        ),
    }


def docker(*args: str) -> None:
    subprocess.run(["docker", *args], check=True, stdout=subprocess.DEVNULL)


def database_crash(
    database: Disposable, faults: Path, observer: Engine, container: str
) -> dict[str, Any]:
    """SIGKILL PostgreSQL while clients are writing, start it again, and check every answer."""
    source, destination = open_accounts(database, FUNDS)
    server = Server(database, faults)
    stop = threading.Event()
    answers: dict[str, set[str | None]] = {}
    seen: Counter[str] = Counter()
    guard = threading.Lock()

    def client(n: int) -> None:
        count = 0
        while not stop.is_set():
            key, count = f"crash-{n}-{count}", count + 1
            body = {
                "source_account_id": str(source),
                "destination_account_id": str(destination),
                "amount_minor": 1,
                "currency": "USD",
            }
            answer, outcomes = send_until_resolved(server.url, body, key, 10)
            with guard:
                answers[key] = {answer}
                seen.update(outcomes)

    try:
        with ThreadPoolExecutor(8) as executor:
            clients = [executor.submit(client, n) for n in range(8)]
            try:
                time.sleep(4)
                with guard:
                    before = len(answers)
                docker("kill", "-s", "KILL", container)
                killed = time.monotonic()
                try:
                    saw_unready = not server.ready()
                    time.sleep(1)
                finally:
                    docker("start", container)
                wait_for(server.ready, "readiness after the crash", 60)
                recovered = time.monotonic() - killed
                time.sleep(4)
            finally:
                stop.set()  # or the pool below would wait for clients that never end
            for c in clients:
                c.result(90)
    finally:
        stop.set()
        server.stop()
    checks = verify_manifest(observer, answers)
    bad = [v for k, v in checks.items() if k not in ("intended", "acknowledged", "committed")]
    return {
        "resolved_before_kill": before,
        "readiness_reported_the_outage": saw_unready,
        "seconds_from_kill_to_ready": round(recovered, 2),
        "client_attempts_by_result": dict(seen),
        **checks,
        "passed": not any(bad) and checks["committed"] == checks["intended"] and before > 0,
    }


def retry_storm(database: Disposable, faults: Path, observer: Engine) -> dict[str, Any]:
    """60 keys, 10 impatient clients each, with timeouts short enough to abandon requests."""
    source, destination = open_accounts(database, FUNDS)
    server = Server(database, faults)
    seen: Counter[str] = Counter()
    answers: dict[str, set[str | None]] = {}
    body = {
        "source_account_id": str(source),
        "destination_account_id": str(destination),
        "amount_minor": 1,
        "currency": "USD",
    }
    try:
        with ThreadPoolExecutor(40) as executor:
            calls = [
                (
                    f"storm-{n}",
                    executor.submit(
                        send_until_resolved,
                        server.url,
                        body,
                        f"storm-{n}",
                        random.uniform(0.01, 0.2),
                    ),
                )
                for n in range(60)
                for _ in range(10)
            ]
            for key, call in calls:
                answer, outcomes = call.result(90)
                answers.setdefault(key, set()).add(answer)
                seen.update(outcomes)
    finally:
        server.stop()
    checks = verify_manifest(observer, answers)
    abandoned = any(None in ids for ids in answers.values())
    return {
        "client_attempts_by_result": dict(seen),
        **checks,
        "passed": not abandoned
        and checks["committed"] == 60
        and checks["different_ids_for_one_key"] == checks["id_differs_from_database"] == 0,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=100, help="per process-kill kind")
    parser.add_argument("--backend-trials", type=int, default=40)
    parser.add_argument("--lanes", type=int, default=6)
    parser.add_argument("--skip-db-crash", action="store_true")
    parser.add_argument("--admin-url", default=ADMIN_URL)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    started = datetime.now(UTC)
    source = source_state()
    out = args.out or ROOT / "benchmarks/results" / f"{started:%Y%m%dT%H%M%SZ}-faults"
    out.mkdir(parents=True, exist_ok=True)

    work = [("pre_commit", n) for n in range(args.trials)]
    work += [("post_commit", n) for n in range(args.trials)]
    work += [("backend_kill", n) for n in range(args.backend_trials)]
    results: list[dict[str, Any]] = []
    with (
        disposable_database(args.admin_url, "faults") as database,
        tempfile.TemporaryDirectory() as directory,
    ):
        faults = Path(directory)
        observer = create_engine(database.url("postgres"), poolclass=pool.NullPool)

        def lane(share: list[tuple[str, int]]) -> list[dict[str, Any]]:
            runner = Lane(database, faults, observer)
            try:
                return [runner.trial(*item) for item in share]
            finally:
                runner.server.stop()

        with ThreadPoolExecutor(args.lanes) as executor:
            for batch in executor.map(lane, [work[i :: args.lanes] for i in range(args.lanes)]):
                results += batch
        storm = retry_storm(database, faults, observer)
        crash: dict[str, Any] = {"skipped": True}
        if not args.skip_db_crash:
            container = subprocess.run(
                ["docker", "compose", "ps", "-q", "db"],
                cwd=ROOT, check=True, capture_output=True, text=True,
            ).stdout.strip()  # fmt: skip
            crash = database_crash(database, faults, observer, container)
        with create_engine(database.url("ledger_owner"), poolclass=pool.NullPool).connect() as conn:
            report = audit(conn)

    kinds = {}
    for kind in ("pre_commit", "post_commit", "backend_kill"):
        rows = [r for r in results if r["kind"] == kind]
        kinds[kind] = {
            "trials": len(rows),
            "injected": sum(r["injected"] for r in rows),
            "passed": sum(r["passed"] for r in rows),
            "by_point": dict(Counter(r["point"] for r in rows if r["passed"])),
        }
    passed = (
        all(r["passed"] and r["injected"] for r in results)
        and storm["passed"]
        and (args.skip_db_crash or crash["passed"])
        and report["ok"]
    )
    summary = {
        "started_at": started.isoformat(),
        "seconds": round((datetime.now(UTC) - started).total_seconds(), 1),
        **source,
        "platform": sys.platform,
        "command": "python -m scripts.fault_trials " + " ".join(sys.argv[1:]),
        "process_and_session_kills": kinds,
        "retry_storm": storm,
        "database_crash": crash,
        "audit_ok": report["ok"],
        "passed": passed,
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", newline="\n")
    (out / "audit-after.json").write_text(json.dumps(report, indent=2) + "\n", newline="\n")
    with (out / "trials.jsonl").open("w", newline="\n") as stream:
        stream.writelines(json.dumps(r) + "\n" for r in results)
    print(json.dumps(summary, indent=2))
    for r in [r for r in results if not r["passed"]][:10]:
        print("FAILED", json.dumps(r))
    print(f"evidence: {out}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
