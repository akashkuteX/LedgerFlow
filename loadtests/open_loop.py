"""Open-loop driver: requests leave on a fixed schedule whether or not earlier ones returned.

Latency is measured from the scheduled time, so a slow server cannot hide its own queue
(coordinated omission). Arrivals beyond the in-flight limit are recorded as never sent.

    python -m loadtests.open_loop --out DIR --run ID --phase warmup:505:60 --phase measure:505:300
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
from collections import deque
from pathlib import Path
from typing import Any

import aiohttp

from loadtests.common import HEADERS, Workload, now, write_json, write_samples

Phase = tuple[str, float, float]  # label, requests per second across all processes, seconds


class Driver:
    def __init__(self, args: argparse.Namespace, process: int) -> None:
        self.args = args
        self.process = process
        self.work = Workload(f"{args.seed}-{process}", args.accounts, args.hot)
        self.rows: list[dict[str, Any]] = []
        self.in_flight = 0
        self.done_transfers: deque[tuple[str, str, dict[str, Any]]] = deque(maxlen=2_000)

    async def run(self, start: float, phases: list[Phase]) -> None:
        timeout = aiohttp.ClientTimeout(total=self.args.timeout)
        connector = aiohttp.TCPConnector(limit=0, keepalive_timeout=60)
        async with aiohttp.ClientSession(
            self.args.url, timeout=timeout, connector=connector, headers=HEADERS
        ) as self.http:
            tasks: set[asyncio.Task[None]] = set()
            number, begins = 0, start
            for label, rate, seconds in phases:
                count = round(rate * seconds)
                for i in range(self.process, count, self.args.processes):
                    due = begins + i / rate
                    while (delay := due - now()) > 0:  # the event loop's clock may run fast
                        await asyncio.sleep(delay)
                    number += 1
                    task = asyncio.create_task(self.request(label, number, due))
                    tasks.add(task)
                    task.add_done_callback(tasks.discard)
                begins += seconds
            if tasks:  # bounded: every request has its own total timeout
                await asyncio.wait(tasks, timeout=self.args.timeout + 5)

    def choose(self, number: int) -> tuple[str, str, str, str, dict[str, Any] | None]:
        """kind, method, path, idempotency key, body"""
        roll = self.work.random.random() if self.args.mixed else 0.0
        if roll >= 0.70 and self.done_transfers:
            key, transfer, body = self.work.random.choice(self.done_transfers)
            if roll >= 0.95:
                return "replay", "POST", "/v1/transfers", key, body
            if roll >= 0.85:
                return "lookup", "GET", f"/v1/transfers/{transfer}", "", None
            account = self.work.random.choice(self.work.accounts)
            if roll >= 0.775:
                return "history", "GET", f"/v1/accounts/{account}/entries", "", None
            return "balance", "GET", f"/v1/accounts/{account}", "", None
        key = f"{self.args.run}-{self.process}-{number}"
        return "new", "POST", "/v1/transfers", key, self.work.body()

    async def request(self, phase: str, number: int, due: float) -> None:
        kind, method, path, key, body = self.choose(number)
        row: dict[str, Any] = {"phase": phase, "kind": kind, "key": key, "scheduled": due}
        self.rows.append(row)
        if self.in_flight >= self.args.max_in_flight:
            row |= {"status": -1, "error": "dropped"}
            return
        self.in_flight += 1
        row["sent"] = now()
        try:
            headers = {"Idempotency-Key": key} if key else {}
            async with self.http.request(method, path, json=body, headers=headers) as response:
                payload = await response.read()
            row |= {"done": now(), "status": response.status}
            if response.status == 201:
                row["replayed"] = int(response.headers.get("Idempotent-Replay") == "true")
                row["transfer_id"] = json.loads(payload)["id"]
                if kind == "new" and body:
                    self.done_transfers.append((key, row["transfer_id"], body))
        except (TimeoutError, aiohttp.ClientError) as exc:
            row |= {"done": now(), "status": 0, "error": type(exc).__name__}
        finally:
            self.in_flight -= 1


def worker(args: argparse.Namespace, process: int, start: float, phases: list[Phase]) -> None:
    driver = Driver(args, process)
    asyncio.run(driver.run(start, phases))
    write_samples(args.out / f"samples-{process}.csv.gz", driver.rows)


def parse_phase(value: str) -> Phase:
    label, rate, seconds = value.split(":")
    return label, float(rate), float(seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://proxy:8000")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--run", required=True, help="unique prefix for idempotency keys")
    parser.add_argument("--phase", type=parse_phase, action="append", required=True)
    parser.add_argument("--processes", type=int, default=2)
    parser.add_argument("--accounts", type=int, default=10_000)
    parser.add_argument("--max-in-flight", type=int, default=1_000, help="per process")
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--seed", default="ledgerflow")
    parser.add_argument("--hot", action="store_true")
    parser.add_argument("--mixed", action="store_true")
    args = parser.parse_args()
    start = now() + 3  # let every process import and connect first
    windows = {}
    begins = start
    for label, rate, seconds in args.phase:
        windows[label] = {"start": begins, "end": begins + seconds, "offered_per_s": rate}
        begins += seconds
    jobs = [
        multiprocessing.Process(target=worker, args=(args, n, start, args.phase))
        for n in range(args.processes)
    ]
    for job in jobs:
        job.start()
    for job in jobs:
        job.join()
    if any(job.exitcode for job in jobs):
        raise SystemExit("a driver process failed")
    write_json(args.out / "windows.json", windows)


if __name__ == "__main__":
    main()
