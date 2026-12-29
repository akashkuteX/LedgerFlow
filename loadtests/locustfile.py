"""Closed-loop HTTP load: each user waits for its answer before sending again.

Run through ``loadtests.run``. Settings come from the environment because Locust owns the
command line. Every request is also written to the shared raw sample format.
"""

from __future__ import annotations

import os
import random
from pathlib import Path
from typing import Any
from uuid import uuid4

from locust import FastHttpUser, constant, events, task

from loadtests.common import HEADERS, Workload, now, write_samples

RUN = os.environ.get("BENCH_RUN", "locust")
OUT = Path(os.environ.get("BENCH_OUT", "."))
HOT = os.environ.get("BENCH_HOT") == "1"
ACCOUNTS = int(os.environ.get("BENCH_ACCOUNTS", "10000"))
rows: list[dict[str, Any]] = []


@events.quitting.add_listener  # type: ignore[untyped-decorator]
def save(**_: object) -> None:
    if rows:  # the master process sends nothing
        write_samples(OUT / f"samples-{os.getpid()}.csv.gz", rows)


class Client(FastHttpUser):
    wait_time = constant(0)

    def on_start(self) -> None:
        self.work = Workload(f"{RUN}-{random.random()}", ACCOUNTS, HOT)

    @task
    def transfer(self) -> None:
        key = f"{RUN}-{uuid4().hex}"
        sent = now()
        with self.client.post(
            "/v1/transfers",
            json=self.work.body(),
            headers=HEADERS | {"Idempotency-Key": key},
            name="POST /v1/transfers (new)",
            catch_response=True,
        ) as response:
            row = {"phase": "all", "kind": "new", "key": key, "scheduled": sent, "sent": sent}
            row |= {"done": now(), "status": response.status_code or 0}
            if response.status_code == 201:
                row["transfer_id"] = response.json()["id"]
                row["replayed"] = int("Idempotent-Replay" in response.headers)
                if row["replayed"]:
                    response.failure("a new key was answered as a replay")
            else:
                row["error"] = type(response.error).__name__ if response.error else "http"
                response.failure(f"status {response.status_code}")
            rows.append(row)
