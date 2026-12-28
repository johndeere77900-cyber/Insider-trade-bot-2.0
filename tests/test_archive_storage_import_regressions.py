"""Fresh-process import regression tests for the archive/storage circular import.

Each case runs in a separate Python subprocess so import ordering and module
initialization state cannot mask a circular import.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
TIMEOUT_SECONDS = 60


def _run_import(statement: str) -> subprocess.CompletedProcess:
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT) + os.pathsep + env.get("PYTHONPATH", "")
    return subprocess.run(
        [sys.executable, "-c", statement],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
    )


def _assert_import_ok(statement: str) -> None:
    result = _run_import(statement)
    assert result.returncode == 0, (
        f"Import failed for {statement!r} (exit {result.returncode}).\n"
        f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    )


def test_fresh_import_main() -> None:
    _assert_import_ok("import main")


def test_fresh_import_storage_repository() -> None:
    _assert_import_ok("import storage.repository")


def test_fresh_import_archive_normalized() -> None:
    _assert_import_ok("import archive.normalized")


def test_fresh_import_acquisition_state_then_archive_normalized() -> None:
    _assert_import_ok("import data.acquisition_state; import archive.normalized")


def test_fresh_import_archive_then_main() -> None:
    _assert_import_ok("import archive; import main")
