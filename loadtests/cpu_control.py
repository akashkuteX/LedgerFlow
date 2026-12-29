"""How fast is this machine right now? A fixed amount of arithmetic, alone and on 10 processes.

The benchmark host is a laptop with other programs open. Comparing this number between runs
shows whether a throughput change came from the code or from the machine.
"""

from __future__ import annotations

import json
import multiprocessing
import time


def work(_: int) -> float:
    started = time.perf_counter()
    total = 0
    for i in range(4_000_000):
        total += i * i
    return time.perf_counter() - started


def main() -> None:
    alone = min(work(0) for _ in range(2))
    with multiprocessing.Pool(10) as pool:
        busy = sorted(pool.map(work, range(20), chunksize=1))[10]
    print(json.dumps({"one_process_s": round(alone, 3), "ten_processes_median_s": round(busy, 3)}))


if __name__ == "__main__":
    main()
