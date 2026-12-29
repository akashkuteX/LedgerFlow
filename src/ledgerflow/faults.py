"""Test-only failpoints. Settings refuse a failpoint token unless LEDGERFLOW_ENV=test.

A request opts in with ``X-Failpoint: <token>:<trial>:<point>:<action>``. Reaching the point
first writes ``<trial>.reached`` to the failpoint directory, which proves the injection
happened, and then acts:

* ``hang``: wait for ``<trial>.release`` so the harness can kill a process or backend.
* ``error``: raise, as an unexpected bug would.
"""

from __future__ import annotations

import os
import time
from collections.abc import Mapping
from pathlib import Path

from ledgerflow.config import Settings
from ledgerflow.services.posting import Hook, no_hook

HANG_LIMIT_S = 12.0


class InjectedError(RuntimeError):
    pass


def hook_from_header(settings: Settings, header: str | None) -> Hook:
    if not header or not settings.failpoint_token or settings.env != "test":
        return no_hook
    token, trial, wanted, action = header.split(":")
    if token != settings.failpoint_token or not trial.replace("-", "").isalnum():
        return no_hook
    return make_hook(Path(settings.failpoint_dir), trial, wanted, action)


def worker_hook(settings: Settings, environ: Mapping[str, str] = os.environ) -> Hook:
    """The worker takes its fault from ``LEDGERFLOW_WORKER_FAILPOINT=<trial>:<point>``."""
    value = environ.get("LEDGERFLOW_WORKER_FAILPOINT")
    if not value or not settings.failpoint_token or settings.env != "test":
        return no_hook
    trial, wanted = value.split(":")
    return make_hook(Path(settings.failpoint_dir), trial, wanted, "hang")


def make_hook(directory: Path, trial: str, wanted: str, action: str) -> Hook:
    fired = False

    def hook(point: str) -> None:
        nonlocal fired
        if point != wanted or fired:
            return
        fired = True  # a retried transaction must not trip over the same fault again
        draft = directory / f"{trial}.draft"
        with open(draft, "w") as marker:
            marker.write(f"{point} {action} pid={os.getpid()} at={time.time()}\n")
            marker.flush()
            os.fsync(marker.fileno())
        os.replace(draft, directory / f"{trial}.reached")  # never visible half-written
        if action == "error":
            raise InjectedError(point)
        deadline = time.monotonic() + HANG_LIMIT_S
        while time.monotonic() < deadline and not (directory / f"{trial}.release").exists():
            time.sleep(0.005)

    return hook
