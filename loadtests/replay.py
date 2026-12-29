"""Exact-count idempotency test over HTTP.

1. Create 1,000 transfers.
2. Replay each 10 times, shuffled and concurrent: 10,000 requests that must change nothing.
3. Race 200 new keys, 10 identical requests each, released together.
"""

from __future__ import annotations

import argparse
import asyncio
import random
from pathlib import Path
from typing import Any

import aiohttp

from loadtests.common import HEADERS, Workload, now, write_json, write_samples

Item = tuple[str, dict[str, Any]]


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://proxy:8000")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--run", required=True)
    parser.add_argument("--unique", type=int, default=1_000)
    parser.add_argument("--races", type=int, default=200)
    parser.add_argument("--copies", type=int, default=10)
    parser.add_argument("--concurrency", type=int, default=64)
    args = parser.parse_args()
    work = Workload("replay", 10_000)
    rows: list[dict[str, Any]] = []
    limit = asyncio.Semaphore(args.concurrency)

    async def send(phase: str, kind: str, item: Item) -> None:
        key, body = item
        async with limit:
            row = {"phase": phase, "kind": kind, "key": key, "scheduled": now(), "sent": now()}
            rows.append(row)
            async with http.post(
                "/v1/transfers", json=body, headers={"Idempotency-Key": key}
            ) as response:
                payload = await response.json()
            row |= {"done": now(), "status": response.status}
            if response.status == 201:
                row["transfer_id"] = payload["id"]
                row["replayed"] = int(response.headers.get("Idempotent-Replay") == "true")

    connector = aiohttp.TCPConnector(limit=0)
    windows = {}
    async with aiohttp.ClientSession(args.url, headers=HEADERS, connector=connector) as http:
        unique = [(f"{args.run}-u{n}", work.body()) for n in range(args.unique)]
        races = [(f"{args.run}-r{n}", work.body()) for n in range(args.races)]
        replays = unique * args.copies
        random.Random(1).shuffle(replays)
        plan: list[tuple[str, str, list[Item]]] = [
            ("establish", "new", unique),
            ("replay", "replay", replays),
            ("race", "race", [item for item in races for _ in range(args.copies)]),
        ]
        for phase, kind, items in plan:
            started = now()
            await asyncio.gather(*(send(phase, kind, item) for item in items))
            windows[phase] = {"start": started, "end": now(), "requests": len(items)}
    write_samples(args.out / "samples-0.csv.gz", rows)
    write_json(args.out / "windows.json", windows)


if __name__ == "__main__":
    asyncio.run(main())
