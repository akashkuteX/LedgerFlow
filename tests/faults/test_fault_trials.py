"""A small run of the crash harness, so CI notices if it or the recovery paths break.
The full run is ``python -m scripts.fault_trials``."""

import json
import sys
from pathlib import Path

import pytest
from conftest import ADMIN_URL

from scripts import fault_trials


def test_small_fault_run(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    url = ADMIN_URL.render_as_string(hide_password=False)
    arguments = ["--trials", "4", "--backend-trials", "4", "--lanes", "4", "--skip-db-crash"]
    arguments += ["--admin-url", url, "--out", str(tmp_path)]
    monkeypatch.setattr(sys, "argv", ["fault_trials", *arguments])
    assert fault_trials.main() == 0
    summary = json.loads((tmp_path / "summary.json").read_text())
    for kind in summary["process_and_session_kills"].values():
        assert kind["trials"] == kind["injected"] == kind["passed"] == 4
