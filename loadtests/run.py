"""One-command benchmark: build, seed, load, audit, verify, summarise.

    python -m loadtests.run smoke
    python -m loadtests.run primary replay ramp hot mixed burst cold
    python -m loadtests.run soak

Uses its own Compose project (``ledgerflow-bench``) with its own volume and ports, so it can
reset its database freely without touching any other. Exits 1 if an audit, a key-by-key
verification or a stated target fails.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psutil
from sqlalchemy import create_engine, pool, text

from ledgerflow.audit import audit
from loadtests import analyze
from loadtests.clock_check import require_accurate_clock
from loadtests.common import API_KEY, write_json
from scripts.disposable import ROOT
from scripts.provenance import source_state

PROJECT, DB_PORT, API_PORT = "ledgerflow-bench", 55442, 18010
ADMIN_KEY = "bench-admin-key-00000"
ADMIN_URL = f"postgresql+psycopg://postgres:postgres@127.0.0.1:{DB_PORT}/ledgerflow"
OWNER_IN_NETWORK = "postgresql+psycopg://ledger_owner:ledger_owner@db:5432/ledgerflow"
RESULTS = ROOT / "benchmarks" / "results"
SEED_DB = "ledgerflow_seed"

TARGET_TPS, TARGET_P95_MS, TARGET_FAILURE_RATE = 500, 200, 0.001


class Bench:
    def __init__(self, workers: int, pool_size: int, accounts: int, history: int) -> None:
        self.workers, self.pool_size = workers, pool_size
        self.accounts, self.history = accounts, history
        self.env = os.environ | {
            "COMPOSE_PROJECT_NAME": PROJECT,
            "LEDGERFLOW_ENV": "benchmark",
            "LEDGERFLOW_DB_PORT": str(DB_PORT),
            "LEDGERFLOW_API_PORT": str(API_PORT),
            "LEDGERFLOW_API_REPLICAS": str(workers),
            "LEDGERFLOW_POOL_SIZE": str(pool_size),
            "LEDGERFLOW_API_KEYS": f"{API_KEY}:client:bench,{ADMIN_KEY}:admin:ops",
        }
        self.engine = create_engine(ADMIN_URL, poolclass=pool.NullPool)
        self.server = create_engine(
            ADMIN_URL.replace("/ledgerflow", "/postgres"),
            poolclass=pool.NullPool,
            isolation_level="AUTOCOMMIT",
        )

    def compose(self, *args: str, output: Path | None = None) -> None:
        command = ["docker", "compose", *args]
        done = subprocess.run(command, cwd=ROOT, env=self.env, capture_output=True, text=True)
        if output:
            output.write_text(done.stdout + done.stderr, encoding="utf-8", newline="\n")
        if done.returncode:
            raise RuntimeError(f"{' '.join(command)}\n{done.stdout[-3000:]}{done.stderr[-3000:]}")

    def generator(self, out: Path, module: list[str], env: dict[str, str] | None = None) -> None:
        extra = [flag for k, v in (env or {}).items() for flag in ("-e", f"{k}={v}")]
        raw = out / "raw"
        raw.mkdir(exist_ok=True)
        self.compose(
            *["run", "--rm", "--no-deps", "-T", "-v", f"{raw}:/out", *extra, "loadgen"],
            *["python", "-m", *module],
            output=out / "driver.log",
        )

    def scalar(self, sql: str) -> Any:
        with self.engine.connect() as conn:
            return conn.execute(text(sql)).scalar()

    def admin(self, sql: str) -> Any:
        with self.server.connect() as conn:
            result = conn.execute(text(sql))
            return result.scalar() if result.returns_rows else None

    def prepare(self) -> None:
        """Build images and create the seed database, or reuse one of the right size."""
        self.compose("build", "migrate", "loadgen")
        self.clock_rates = require_accurate_clock()
        self.compose("up", "-d", "--wait", "db")
        # Named after the schema's content, so any migration change is always reseeded.
        schema = hashlib.sha256()
        for path in [
            *sorted((ROOT / "migrations/versions").glob("0*.py")),
            ROOT / "scripts/seed.py",
        ]:
            schema.update(path.read_text(encoding="utf-8").encode())
        name = f"{SEED_DB}_{schema.hexdigest()[:8]}_{self.accounts}_{self.history}"
        self.seed_db = name
        if self.admin(f"SELECT count(*) FROM pg_database WHERE datname = '{name}'"):
            return
        self.compose("rm", "-sf", "proxy", "api")
        self.admin("DROP DATABASE IF EXISTS ledgerflow WITH (FORCE)")
        self.admin("CREATE DATABASE ledgerflow OWNER ledger_owner")
        self.compose("run", "--rm", "migrate")
        self.compose(
            *["run", "--rm", "--no-deps", "-T", "loadgen", "python", "-m", "scripts.seed"],
            *["--url", OWNER_IN_NETWORK, "--accounts", str(self.accounts)],
            *["--history", str(self.history)],
        )
        self.admin(f"ALTER DATABASE ledgerflow RENAME TO {name}")

    def reset(self) -> None:
        """Give every run the same starting data, and fresh API processes."""
        self.compose("rm", "-sf", "proxy", "api")
        self.admin("DROP DATABASE IF EXISTS ledgerflow WITH (FORCE)")
        self.admin(f"CREATE DATABASE ledgerflow TEMPLATE {self.seed_db} OWNER ledger_owner")
        self.admin("CHECKPOINT")
        self.compose("up", "-d", "--no-deps", "--wait", "api")
        self.compose("up", "-d", "--no-deps", "--wait", "proxy")

    def audit(self) -> dict[str, Any]:
        with self.engine.connect() as conn:
            return audit(conn)

    def metrics(self) -> str:
        """Each replica's own counters, one after another."""
        script = (
            "import urllib.request as u; print(u.urlopen(u.Request("
            f"'http://127.0.0.1:8000/metrics', headers={{'Authorization': 'Bearer {ADMIN_KEY}'}}"
            ")).read().decode())"
        )
        parts = []
        for index in range(1, self.workers + 1):
            command = ["docker", "compose", "exec", "-T", "--index", str(index), "api"]
            command += ["python", "-c", script]
            done = subprocess.run(command, cwd=ROOT, env=self.env, capture_output=True, text=True)
            parts.append(f"# replica {index}\n{done.stdout or done.stderr}")
        return "\n".join(parts)


def machine_speed(bench: Bench) -> dict[str, Any]:
    """Background CPU use on the host, then a fixed computation. See cpu_control.py."""
    idle = psutil.cpu_percent(interval=2)
    done = subprocess.run(
        ["docker", "run", "--rm", "ledgerflow-v2:bench", "python", "-m", "loadtests.cpu_control"],
        capture_output=True,
        text=True,
        check=True,
    )
    speed: dict[str, Any] = json.loads(done.stdout)
    return {"host_cpu_percent_before_load": idle} | speed


class Sampler(threading.Thread):
    """Records waits, locks, WAL and container CPU while load runs, plus a bounded audit of
    recent postings every 30 s. Its own cost is recorded with it."""

    STATS = ("{{.Name}}", "{{.CPUPerc}}", "{{.MemUsage}}")
    ACTIVITY = """
        SELECT count(*) FILTER (WHERE state = 'active'),
               count(*) FILTER (WHERE wait_event_type = 'Lock'),
               count(*) FILTER (WHERE wait_event_type = 'LWLock'),
               count(*) FILTER (WHERE wait_event_type = 'IO'),
               count(*) FILTER (WHERE state = 'idle in transaction'), count(*)
        FROM pg_stat_activity WHERE application_name = 'ledgerflow-api'"""
    DATABASE = """
        SELECT deadlocks, xact_commit, xact_rollback, pg_current_wal_lsn() - '0/0'::pg_lsn,
               (SELECT wal_sync FROM pg_stat_wal), (SELECT wal_sync_time FROM pg_stat_wal)
        FROM pg_stat_database WHERE datname = 'ledgerflow'"""
    WAITS = """
        SELECT coalesce(json_object_agg(event, n), '{}') FROM (
            SELECT wait_event_type || ':' || wait_event AS event, count(*) AS n
            FROM pg_stat_activity
            WHERE application_name = 'ledgerflow-api' AND state = 'active'
              AND wait_event IS NOT NULL GROUP BY 1) waits"""
    RECENT = """
        SELECT count(*), count(*) FILTER (WHERE n <> 2 OR total <> 0),
               (SELECT sum(balance_minor) FROM accounts)
        FROM (SELECT count(e.id) AS n, coalesce(sum(e.amount_minor), 1) AS total
              FROM journal_transactions j
              LEFT JOIN journal_entries e ON e.journal_transaction_id = j.id
              WHERE j.posted_at > now() - interval '30 seconds' GROUP BY j.id) recent"""

    def __init__(self, bench: Bench) -> None:
        super().__init__(daemon=True)
        self.bench = bench
        self.stopped = threading.Event()
        self.system: list[dict[str, Any]] = []
        self.audits: list[dict[str, Any]] = []
        self.errors: list[str] = []

    def run(self) -> None:
        last_audit = time.monotonic()
        while not self.stopped.wait(10):
            try:
                self.sample()
                if time.monotonic() - last_audit >= 30:
                    last_audit = time.monotonic()
                    self.recent_audit()
            except Exception as exc:  # sampling must never stop a benchmark
                self.errors.append(f"{type(exc).__name__}: {str(exc)[:200]}")

    def sample(self) -> None:
        with self.bench.engine.connect() as conn:
            active, lock, lwlock, io, idle, total = conn.execute(text(self.ACTIVITY)).one()
            waits = conn.execute(text(self.WAITS)).scalar()
            database = conn.execute(text(self.DATABASE)).one()
        deadlocks, commits, rollbacks, wal, syncs, sync_ms = database
        row: dict[str, Any] = {
            "at": time.time(),
            "sessions": total,
            "active": active,
            "waiting_lock": lock,
            "waiting_lwlock": lwlock,
            "waiting_io": io,
            "idle_in_transaction": idle,
            "deadlocks": deadlocks,
            "xact_commit": commits,
            "xact_rollback": rollbacks,
            "wal_bytes": int(wal),
            # Cumulative: divide the differences between two samples for the mean flush time.
            "wal_syncs": syncs,
            "wal_sync_ms": round(sync_ms, 1),
            "waits": waits,
        }
        stats = subprocess.run(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}",
            ],
            capture_output=True,
            text=True,
        )
        for line in stats.stdout.splitlines():
            name, cpu, memory = line.split("\t")
            if name.startswith(PROJECT):
                service = name.removeprefix(f"{PROJECT}-").split("-")[0]
                field = f"{service}_cpu_percent"
                row[field] = round(row.get(field, 0) + float(cpu.rstrip("%")), 2)
                row.setdefault(f"{service}_memory", []).append(memory.split(" / ")[0])
        self.system.append(row)

    def recent_audit(self) -> None:
        started = time.monotonic()
        with self.bench.engine.connect() as conn:
            postings, bad, net = conn.execute(text(self.RECENT)).one()
        self.audits.append(
            {
                "at": time.time(),
                "recent_postings": postings,
                "bad_postings": bad,
                "net_balance_minor": int(net),
                "duration_s": round(time.monotonic() - started, 3),
            }
        )

    def finish(self) -> None:
        self.stopped.set()
        self.join(30)


def environment(bench: Bench) -> dict[str, Any]:
    def output(*command: str) -> str:
        done = subprocess.run(command, capture_output=True, text=True, env=bench.env, cwd=ROOT)
        return done.stdout.strip()

    names = [
        *["server_version", "fsync", "synchronous_commit", "full_page_writes", "shared_buffers"],
        *["max_wal_size", "max_connections", "commit_delay", "wal_compression"],
        *["track_commit_timestamp", "track_wal_io_timing"],
    ]
    settings = {name: bench.admin(f"SHOW {name}") for name in names}
    cpus, memory = output("docker", "info", "--format", "{{.NCPU}} {{.MemTotal}}").split()
    others = output("docker", "ps", "--format", "{{.Names}}").splitlines()
    return {
        **source_state(),
        "host": {
            "os": platform.platform(),
            "cpu": platform.processor(),
            "cores": psutil.cpu_count(logical=False),
            "threads": psutil.cpu_count(),
            "ram_gib": round(psutil.virtual_memory().total / 2**30, 1),
        },
        "docker": {
            "engine": output("docker", "version", "--format", "{{.Server.Version}}"),
            "compose": output("docker", "compose", "version", "--short"),
            "vm_cpus": int(cpus),
            "vm_memory_gib": round(int(memory) / 2**30, 1),
            "container_limits": "none",
            "clock_seconds_per_host_second": bench.clock_rates,
        },
        "placement": "PostgreSQL, API and load generator share one laptop and one Docker VM",
        "other_running_containers": [n for n in others if not n.startswith(PROJECT)],
        "api": {
            "replicas": bench.workers,
            "pool_per_replica": bench.pool_size,
            "python": output(
                *["docker", "run", "--rm", "--entrypoint", "python"],
                *["ledgerflow-v2:runtime", "--version"],
            ),
        },
        "postgresql": settings,
        "seed": {"accounts": bench.accounts, "history_transfers": bench.history},
        "indexes": bench.scalar(
            "SELECT json_agg(indexname ORDER BY indexname) FROM pg_indexes"
            " WHERE schemaname = 'public'"
        ),
    }


Windows = dict[str, dict[str, Any]]


def scenario(
    bench: Bench,
    name: str,
    generate: Callable[[Path, str], Windows],
    judge: Callable[[dict[str, Any]], dict[str, bool]],
) -> dict[str, Any]:
    """Reset, audit, load, audit, verify, then write the evidence directory."""
    started = datetime.now(UTC)
    run = f"{started:%Y%m%dT%H%M%SZ}-{name}"
    out = RESULTS / run
    out.mkdir(parents=True)
    print(f"[{started:%H:%M:%S}] {run}", flush=True)
    bench.reset()
    manifest: dict[str, Any] = {"run": run, "scenario": name, "started_at": started.isoformat()}
    manifest |= {"command": f"python -m loadtests.run {' '.join(sys.argv[1:])}"}
    manifest |= {"environment": environment(bench)}
    before = bench.audit()
    speed = {"before": machine_speed(bench)}
    write_json(out / "audit-before.json", before)
    deadlocks = bench.scalar("SELECT deadlocks FROM pg_stat_database WHERE datname='ledgerflow'")

    sampler = Sampler(bench)
    sampler.start()
    try:
        windows = generate(out, run)
    finally:
        sampler.finish()
        write_json(out / "system.json", sampler.system)
        write_json(out / "audit-during.json", sampler.audits)
        (out / "metrics.prom").write_text(bench.metrics(), encoding="utf-8", newline="\n")
    speed["after"] = machine_speed(bench)
    after = bench.audit()
    write_json(out / "audit-after.json", after)

    samples = analyze.load_samples(out / "raw")
    stored = analyze.committed_transfers(bench.engine, run)
    added = after["totals"]["transfers"] - before["totals"]["transfers"]
    verification = analyze.verify(samples, stored, added)
    write_json(out / "verification.json", verification)
    committed_at = analyze.commit_times(samples, stored)
    write_json(out / "per-second.json", analyze.per_second(samples, committed_at))
    phases = {}
    histograms = {}
    for label, window in windows.items():
        bounds = window["start"], window["end"]
        phases[label] = window | analyze.window_summary(samples, committed_at, *bounds)
        histograms[label] = analyze.histogram(
            s.latency_ms
            for s in samples
            if s.kind == "new" and s.ok and bounds[0] <= s.scheduled < bounds[1]
        )
    write_json(out / "new-transfer-latency-histogram-1ms.json", histograms)
    manifest["raw_files_sha256"] = {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in sorted((out / "raw").glob("samples-*"))
    }
    manifest["raw_files_note"] = "Raw samples stay on the benchmark machine; too large for Git."
    write_json(out / "manifest.json", manifest)

    now_deadlocks = bench.scalar(
        "SELECT deadlocks FROM pg_stat_database WHERE datname='ledgerflow'"
    )
    summary: dict[str, Any] = {
        "run": run,
        "scenario": name,
        "commit": manifest["environment"]["commit"],
        "phases": phases,
        "deadlocks": now_deadlocks - deadlocks,
        "machine_speed": speed,
        "sampler_errors": sampler.errors[:5],
        "rows_before": before["totals"],
        "rows_after": after["totals"],
    }
    gates = {
        "audit_before_clean": before["ok"],
        "audit_after_clean": after["ok"],
        "audits_during_clean": all(
            a["bad_postings"] == 0 and a["net_balance_minor"] == 0 for a in sampler.audits
        ),
        "every_answer_matches_database": verification["ok"],
    }
    summary["verification"] = verification
    summary["gates"] = gates | judge(summary)
    summary["passed"] = all(summary["gates"].values())
    write_json(out / "summary.json", summary)
    for label, p in phases.items():
        latency = p["new_transfer_latency_ms"]
        print(
            f"    {label:<10} {p['unique_commits_per_s']:>7} commits/s"
            f"  p50 {latency.get('p50')}  p95 {latency.get('p95')}  p99 {latency.get('p99')} ms"
            f"  failures {p['failures'] or 0}"
        )
    failed = [gate for gate, ok in summary["gates"].items() if not ok]
    print(f"    {'PASS' if not failed else 'FAIL ' + ', '.join(failed)}", flush=True)
    return summary


def open_loop(bench: Bench, phases: Sequence[tuple[str, float, float]], *flags: str) -> Any:
    def generate(out: Path, run: str) -> Windows:
        args = ["loadtests.open_loop", "--out", "/out", "--run", run]
        args += ["--accounts", str(bench.accounts), *flags]
        for label, rate, seconds in phases:
            args += ["--phase", f"{label}:{rate}:{seconds}"]
        bench.generator(out, args)
        windows: Windows = json.loads((out / "raw" / "windows.json").read_text())
        return windows

    return generate


def locust(bench: Bench, users: int, warmup: int, measure: int, hot: bool) -> Any:
    def generate(out: Path, run: str) -> Windows:
        env = {"BENCH_RUN": run, "BENCH_OUT": "/out", "BENCH_ACCOUNTS": str(bench.accounts)}
        env |= {"BENCH_HOT": "1"} if hot else {}
        args = ["locust", "-f", "loadtests/locustfile.py", "--headless", "--processes", "2"]
        args += ["--host", "http://proxy:8000", "-u", str(users), "-r", str(users)]
        args += ["-t", f"{warmup + measure + 8}s", "--stop-timeout", "15"]
        args += ["--csv", "/out/locust", "--csv-full-history", "--only-summary"]
        args += ["--exit-code-on-error", "0"]
        bench.generator(out, args, env)
        for path in (out / "raw").glob("locust_*.csv"):
            path.replace(out / path.name)
        first = min(s.sent for s in analyze.load_samples(out / "raw"))
        begin = first + warmup
        return {"measure": {"start": begin, "end": begin + measure, "users": users}}

    return generate


def replay(bench: Bench) -> Any:
    def generate(out: Path, run: str) -> Windows:
        bench.generator(out, ["loadtests.replay", "--out", "/out", "--run", run])
        windows: Windows = json.loads((out / "raw" / "windows.json").read_text())
        return windows

    return generate


def meets_targets(summary: dict[str, Any]) -> dict[str, bool]:
    m = summary["phases"]["measure"]
    return {
        "at_least_500_unique_commits_per_s": m["unique_commits_per_s"] >= TARGET_TPS,
        "p95_under_200_ms": m["new_transfer_latency_ms"].get("p95", 1e9) < TARGET_P95_MS,
        "failure_rate_under_0.1_percent": m["failure_rate"] < TARGET_FAILURE_RATE,
    }


def sustains(rate: float) -> Callable[[dict[str, Any]], dict[str, bool]]:
    """The latency and failure targets at a stated rate, without the 500/s requirement."""

    def judge(summary: dict[str, Any]) -> dict[str, bool]:
        gates = meets_targets(summary)
        del gates["at_least_500_unique_commits_per_s"]
        commits = summary["phases"]["measure"]["unique_commits_per_s"]
        return gates | {"commits_keep_up_with_offered_rate": commits >= rate * 0.99}

    return judge


def replay_is_exact(summary: dict[str, Any]) -> dict[str, bool]:
    before, after = summary["rows_before"], summary["rows_after"]
    phases = summary["phases"]
    added = after["transfers"] - before["transfers"]
    entries = after["journal_entries"] - before["journal_entries"]
    return {
        "exactly_10000_replays_answered": phases["replay"]["requests"]
        == phases["replay"]["succeeded"]
        == 10_000,
        "one_transfer_per_unique_key": added == 1_200,
        "two_entries_per_transfer": entries == 2_400,
        "no_failures": not any(p["failures"] for p in phases.values()),
    }


def no_failures(summary: dict[str, Any]) -> dict[str, bool]:
    return {"no_failures": not any(p["failures"] for p in summary["phases"].values())}


def failures_within_limit(summary: dict[str, Any]) -> dict[str, bool]:
    phases = summary["phases"].values()
    failed = sum(sum(p["failures"].values()) for p in phases)
    offered = sum(p["offered_requests"] for p in phases)
    return {"failure_rate_under_0.1_percent": failed / offered < TARGET_FAILURE_RATE}


def endures(summary: dict[str, Any]) -> dict[str, bool]:
    """Every part of the soak must meet the latency target, not only the run as a whole."""
    p95 = [p["new_transfer_latency_ms"].get("p95", 1e9) for p in summary["phases"].values()]
    return failures_within_limit(summary) | {
        "p95_under_200_ms_in_every_part": max(p95) < TARGET_P95_MS
    }


def recovers(summary: dict[str, Any]) -> dict[str, bool]:
    series = json.loads((RESULTS / summary["run"] / "per-second.json").read_text())
    begin = min(p["start"] for p in summary["phases"].values())
    burst_end = summary["phases"]["burst"]["end"] - begin
    slow = [p["second"] for p in series if p["second"] >= burst_end and (p["p95_ms"] or 0) >= 200]
    summary["recovery_seconds"] = max(slow) + 1 - round(burst_end) if slow else 0
    return failures_within_limit(summary) | {
        "recovered_before_the_end": not slow or max(slow) < len(series) - 10
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    names = [
        "smoke",
        "primary",
        "sustained",
        "replay",
        "ramp",
        "hot",
        "mixed",
        "burst",
        "cold",
        "soak",
    ]
    parser.add_argument("scenarios", nargs="+", choices=names)
    parser.add_argument("--rate", type=float, default=505)
    parser.add_argument("--repeat", type=int, default=3, help="independent primary runs")
    parser.add_argument("--warmup", type=int, default=60)
    parser.add_argument("--measure", type=int, default=300)
    parser.add_argument("--level-warmup", type=int, default=15, help="per ramp or hot level")
    parser.add_argument("--level-measure", type=int, default=45, help="per ramp or hot level")
    parser.add_argument("--soak-rate", type=float, default=300)
    parser.add_argument("--soak-minutes", type=float, default=30)
    parser.add_argument("--replicas", type=int, default=4)
    parser.add_argument("--pool-size", type=int, default=4)
    parser.add_argument("--accounts", type=int, default=10_000)
    parser.add_argument("--history", type=int, default=100_000)
    args = parser.parse_args()
    bench = Bench(args.replicas, args.pool_size, args.accounts, args.history)
    bench.prepare()
    steady = [("warmup", args.rate, args.warmup), ("measure", args.rate, args.measure)]
    levels = {"warmup": args.level_warmup, "measure": args.level_measure}
    done = []
    for name in args.scenarios:
        if name == "smoke":
            phases = [("warmup", 50, 5), ("measure", 50, 10)]
            done.append(scenario(bench, name, open_loop(bench, phases), no_failures))
            load = locust(bench, 10, 5, 10, hot=False)
            done.append(scenario(bench, "smoke-locust", load, no_failures))
        elif name == "primary":
            for n in range(args.repeat):
                load = open_loop(bench, steady, "--seed", f"primary-{n}")
                done.append(scenario(bench, f"primary-{n + 1}", load, meets_targets))
        elif name == "sustained":
            for n in range(args.repeat):
                load = open_loop(bench, steady, "--seed", f"sustained-{n}")
                label = f"sustained-{args.rate:g}-{n + 1}"
                done.append(scenario(bench, label, load, sustains(args.rate)))
        elif name == "replay":
            done.append(scenario(bench, name, replay(bench), replay_is_exact))
        elif name in ("ramp", "hot"):
            users = (10, 25, 50, 100, 200, 400) if name == "ramp" else (10, 50, 100, 200)
            for count in users:
                load = locust(bench, count, **levels, hot=name == "hot")
                done.append(scenario(bench, f"{name}-{count}", load, failures_within_limit))
        elif name == "mixed":
            load = open_loop(bench, steady, "--mixed")
            done.append(scenario(bench, name, load, failures_within_limit))
        elif name == "burst":
            phases = [("steady", args.rate, 60), ("burst", args.rate * 2, 60)]
            phases += [("recovery", args.rate, 120)]
            done.append(scenario(bench, name, open_loop(bench, phases), recovers))
        elif name == "cold":
            bench.compose("restart", "db")
            bench.compose("up", "-d", "--wait", "db")
            phases = [("measure", args.rate, 30)]
            done.append(scenario(bench, name, open_loop(bench, phases), failures_within_limit))
        elif name == "soak":
            seconds = args.soak_minutes * 60 / 6
            phases = [(f"part-{n}", args.soak_rate, seconds) for n in range(1, 7)]
            done.append(scenario(bench, name, open_loop(bench, phases), endures))
    return 0 if all(s["passed"] for s in done) else 1


if __name__ == "__main__":
    sys.exit(main())
