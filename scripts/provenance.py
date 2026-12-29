"""Which code produced a result."""

from __future__ import annotations

import subprocess

from scripts.disposable import ROOT


def _git(*args: str) -> str:
    done = subprocess.run(["git", *args], cwd=ROOT, check=True, capture_output=True, text=True)
    return done.stdout.strip()


def source_state() -> dict[str, object]:
    """Commit and working-tree state. Earlier results do not count as code changes."""
    changes = _git("status", "--porcelain", "--", ".", ":!benchmarks/results")
    return {"commit": _git("rev-parse", "HEAD"), "uncommitted_changes": bool(changes)}
