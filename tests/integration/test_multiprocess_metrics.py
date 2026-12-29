import os
import subprocess
import sys
from pathlib import Path


def test_metrics_directory_is_created_on_import(tmp_path: Path) -> None:
    """The multi-worker server once crashed at startup because this directory was missing."""
    directory = tmp_path / "missing" / "metrics"
    code = (
        "from ledgerflow.observability import metrics as m; m.prepare_multiprocess_dir();"
        "m.DB_RETRIES.labels('deadlock').inc(); print(m.render().decode())"
    )
    env = os.environ | {"PROMETHEUS_MULTIPROC_DIR": str(directory)}
    done = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert directory.is_dir()
