"""Shared by all load generators: workload choices and the raw sample file."""

from __future__ import annotations

import csv
import gzip
import json
import random
import sys
import time
from pathlib import Path
from typing import Any

from scripts.seed import HOT_ACCOUNTS, account_id

API_KEY = "bench-client-key-0000"
HEADERS = {"Authorization": f"Bearer {API_KEY}", "Content-Type": "application/json"}
FIELDS = [
    "phase",
    "kind",  # new, replay, balance, history, lookup
    "key",
    "scheduled",  # epoch seconds; equals sent for closed-loop load
    "sent",
    "done",
    "status",  # HTTP status, 0 for a client-side failure, -1 for never sent
    "replayed",
    "transfer_id",
    "error",
]


def _ticks() -> float:
    """Seconds from the hardware clock. Time sync may run CLOCK_MONOTONIC several percent fast
    inside a virtual machine (see clock_check.py), so it is not used where RAW exists."""
    if sys.platform == "linux":
        return time.clock_gettime(time.CLOCK_MONOTONIC_RAW)
    return time.perf_counter()


# One clock for the whole process: wall time at start, advanced only by the hardware clock.
_EPOCH = time.time() - _ticks()


def now() -> float:
    return _EPOCH + _ticks()


class Workload:
    """Deterministic account and amount choices for one generator process."""

    def __init__(self, seed: str, accounts: int, hot: bool = False) -> None:
        self.random = random.Random(seed)
        self.accounts = [str(account_id(n)) for n in range(accounts)]
        self.hot = hot

    def body(self) -> dict[str, Any]:
        pick = self.random
        source, destination = pick.sample(range(len(self.accounts)), 2)
        if self.hot and pick.random() < 0.8:
            star = pick.randrange(HOT_ACCOUNTS)
            other = pick.randrange(HOT_ACCOUNTS, len(self.accounts))
            source, destination = (star, other) if pick.random() < 0.5 else (other, star)
        return {
            "source_account_id": self.accounts[source],
            "destination_account_id": self.accounts[destination],
            "amount_minor": pick.randint(1, 100),
            "currency": "USD",
        }


def write_samples(path: Path, rows: list[dict[str, Any]]) -> None:
    with gzip.open(path, "wt", newline="", compresslevel=5) as stream:
        writer = csv.DictWriter(stream, FIELDS, restval="")
        writer.writeheader()
        writer.writerows(rows)


def write_json(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", newline="\n")
