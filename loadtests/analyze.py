"""Turn raw samples and the database's own records into one scenario summary.

Throughput counts rows PostgreSQL committed, never HTTP responses alone: a transfer counts in the
second its first answer arrived, and only if the database holds that key with that transfer ID.
The commit timestamp proves the row was committed but does not place it in time, because a virtual
machine's wall clock can step by more than a second. Percentiles are nearest-rank over every raw
sample; nothing is averaged.
"""

from __future__ import annotations

import csv
import gzip
import math
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from sqlalchemy import Engine, text


@dataclass
class Sample:
    phase: str
    kind: str
    key: str
    scheduled: float
    sent: float
    done: float
    status: int
    replayed: bool
    transfer_id: str
    error: str

    @property
    def ok(self) -> bool:
        return 200 <= self.status < 300

    @property
    def latency_ms(self) -> float:
        return (self.done - self.scheduled) * 1000


def load_samples(directory: Path) -> list[Sample]:
    samples = []
    for path in sorted(directory.glob("samples-*.csv.gz")):
        with gzip.open(path, "rt", newline="") as stream:
            for r in csv.DictReader(stream):
                samples.append(
                    Sample(
                        r["phase"],
                        r["kind"],
                        r["key"],
                        float(r["scheduled"]),
                        float(r["sent"] or 0),
                        float(r["done"] or 0),
                        # No status means the driver stopped waiting before an answer came.
                        int(r["status"] or 0),
                        r["replayed"] == "1",
                        r["transfer_id"],
                        r["error"],
                    )
                )
    return samples


def percentiles(values: Iterable[float]) -> dict[str, float | int]:
    ordered = sorted(values)
    if not ordered:
        return {"count": 0}

    def rank(p: float) -> float:
        return round(ordered[max(0, math.ceil(p * len(ordered)) - 1)], 2)

    return {
        "count": len(ordered),
        "p50": rank(0.50),
        "p95": rank(0.95),
        "p99": rank(0.99),
        "max": round(ordered[-1], 2),
    }


def histogram(values: Iterable[float]) -> dict[str, int]:
    """1 ms buckets, small enough to commit; percentiles can be recomputed and merged."""
    return {str(k): v for k, v in sorted(Counter(int(v) for v in values).items())}


@dataclass
class Committed:
    transfer_id: str
    at: float


def committed_transfers(engine: Engine, run: str) -> dict[str, Committed]:
    """Every posted transfer whose key belongs to this run, with its real commit time."""
    sql = text("""
        SELECT r.key, t.id::text, extract(epoch FROM pg_xact_commit_timestamp(t.xmin))::float8
        FROM idempotency_requests r
        JOIN transfers t ON t.journal_transaction_id = r.journal_transaction_id
        WHERE r.scope = 'bench' AND starts_with(r.key, :prefix)""")
    with engine.connect() as conn:
        rows = conn.execute(sql, {"prefix": f"{run}-"})
        return {key: Committed(transfer_id, at) for key, transfer_id, at in rows}


def verify(
    samples: list[Sample], stored: dict[str, Committed], transfers_added: int
) -> dict[str, Any]:
    """Match what clients were told, key by key, against what the database committed."""
    told: dict[str, set[str]] = defaultdict(set)
    for s in samples:
        if s.key and s.status != -1:
            told[s.key].update([s.transfer_id] if s.transfer_id else [])
    unacknowledged = [k for k, ids in told.items() if not ids]
    result = {
        "unique_keys_sent": len(told),
        "committed": len(stored),
        "transfers_added_to_table": transfers_added,
        "acknowledged": len(told) - len(unacknowledged),
        "unacknowledged_but_committed": sum(k in stored for k in unacknowledged),
        "unacknowledged_not_committed": sum(k not in stored for k in unacknowledged),
        "acknowledged_but_missing": sum(bool(i) and k not in stored for k, i in told.items()),
        "keys_with_two_ids": sum(len(ids) > 1 for ids in told.values()),
        "id_differs_from_database": sum(
            bool(ids) and k in stored and ids != {stored[k].transfer_id} for k, ids in told.items()
        ),
        "committed_but_never_sent": sum(k not in told for k in stored),
        "extra_transfers": transfers_added - len(stored),
    }
    must_be_zero = (
        "acknowledged_but_missing",
        "keys_with_two_ids",
        "id_differs_from_database",
        "committed_but_never_sent",
        "extra_transfers",
    )
    return result | {"ok": all(result[k] == 0 for k in must_be_zero)}


def commit_times(samples: list[Sample], stored: dict[str, Committed]) -> dict[str, float]:
    """When each stored transfer was first acknowledged, on the load generator's clock.

    The commit happened before this moment. A commit nobody was told about is left out here and
    reported by ``verify``, so this can undercount throughput but never overcount it.
    """
    first: dict[str, float] = {}
    for s in samples:
        if s.ok and s.key in stored and stored[s.key].transfer_id == s.transfer_id:
            first[s.key] = min(s.done, first.get(s.key, math.inf))
    return first


def window_summary(
    samples: list[Sample], committed_at: dict[str, float], start: float, end: float
) -> dict[str, Any]:
    """Everything scheduled in [start, end), and every commit acknowledged in it."""
    inside = [s for s in samples if start <= s.scheduled < end]
    new = [s for s in inside if s.kind == "new"]
    commits = sum(start <= at < end for at in committed_at.values())
    problems = Counter(
        s.error or f"http_{s.status}"
        for s in inside
        if not s.ok or (s.kind == "new" and s.replayed)
    )
    kinds = sorted({s.kind for s in inside})
    return {
        "seconds": round(end - start, 3),
        "offered_requests": len(inside),
        "sent": sum(s.status != -1 for s in inside),
        "succeeded": sum(s.ok for s in inside),
        "failures": dict(problems),
        "failure_rate": round(sum(problems.values()) / len(inside), 6) if inside else None,
        "finished_after_window": sum(s.done >= end for s in inside),
        "requests_per_s": round(sum(s.ok for s in inside) / (end - start), 1),
        "unique_commits": commits,
        "unique_commits_per_s": round(commits / (end - start), 2),
        "new_transfer_latency_ms": percentiles(s.latency_ms for s in new if s.ok),
        "all_attempts_latency_ms": percentiles(s.latency_ms for s in inside if s.done),
        "latency_ms_by_kind": {
            k: percentiles(s.latency_ms for s in inside if s.kind == k and s.ok) for k in kinds
        },
        "send_delay_ms": percentiles((s.sent - s.scheduled) * 1000 for s in inside if s.sent),
    }


def per_second(samples: list[Sample], committed_at: dict[str, float]) -> list[dict[str, Any]]:
    """Commits and latency for each second, used for charts and burst recovery."""
    if not samples:
        return []
    base = min(s.scheduled for s in samples)
    latencies: dict[int, list[float]] = defaultdict(list)
    for s in samples:
        if s.done:
            latencies[int(s.scheduled - base)].append(s.latency_ms)
    commits = Counter(int(at - base) for at in committed_at.values())
    return [
        {
            "second": n,
            "commits": commits[n],
            "p50_ms": percentiles(latencies[n]).get("p50"),
            "p95_ms": percentiles(latencies[n]).get("p95"),
        }
        for n in range(max(latencies) + 1)
    ]
