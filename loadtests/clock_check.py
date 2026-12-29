"""Is the load generator's clock right? Compare the container's clocks with the host's.

A virtual machine can run its monotonic clock several percent fast and step its wall clock back
to compensate, which silently bends every rate and latency. The benchmark therefore uses
CLOCK_MONOTONIC_RAW and refuses to start if that clock disagrees with the host.
"""

from __future__ import annotations

import subprocess
import time

INSIDE = """
import time
for _ in range(40):
    print(time.clock_gettime(time.CLOCK_MONOTONIC_RAW), time.monotonic(), time.time(), flush=True)
    time.sleep(0.25)
"""
MAX_ERROR = 0.005


def clock_rates(image: str = "ledgerflow-v2:bench") -> dict[str, float]:
    """Seconds counted by each container clock per host second, over 10 s. 1.0 is perfect."""
    command = ["docker", "run", "--rm", image, "python", "-c", INSIDE]
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as process:
        assert process.stdout
        readings = [(time.perf_counter(), *map(float, line.split())) for line in process.stdout]
    if process.returncode:
        raise SystemExit("the clock check container failed")
    first, last = readings[1], readings[-1]
    host = last[0] - first[0]
    names = ("monotonic_raw", "monotonic", "wall")
    return {n: round((last[i] - first[i]) / host, 5) for i, n in enumerate(names, 1)}


def require_accurate_clock() -> dict[str, float]:
    rates = clock_rates()
    if abs(rates["monotonic_raw"] - 1) > MAX_ERROR:
        raise SystemExit(f"container clock disagrees with the host: {rates}")
    return rates


if __name__ == "__main__":
    print(require_accurate_clock())
