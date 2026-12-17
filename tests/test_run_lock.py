"""Regression tests for the OS-held main-analysis single-instance lock."""
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from src.utils.run_lock import SingleInstanceLock


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_same_process_excludes_second_instance_and_releases(tmp_path):
    path = tmp_path / "analysis.lock"
    first = SingleInstanceLock(path)
    second = SingleInstanceLock(path)
    assert first.acquire() is True
    try:
        assert second.acquire() is False
        holder = first.read_holder()
        assert holder["pid"] == os.getpid()
        assert holder["started_at"]
    finally:
        first.release()
    assert second.acquire() is True
    second.release()
    second.release()


def test_process_death_releases_lock_without_cleanup(tmp_path):
    path = tmp_path / "analysis.lock"
    child_code = (
        "import sys; "
        "from src.utils.run_lock import SingleInstanceLock; "
        "lock=SingleInstanceLock(sys.argv[1]); "
        "assert lock.acquire(); "
        "print('LOCKED', flush=True); "
        "sys.stdin.read()"
    )
    child = subprocess.Popen(
        [sys.executable, "-c", child_code, str(path)],
        cwd=PROJECT_ROOT,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    parent = SingleInstanceLock(path)
    try:
        assert child.stdout.readline().strip() == "LOCKED"
        assert parent.acquire() is False
    finally:
        child.terminate()
        child.wait(timeout=10)
        child.stdin.close()
        child.stdout.close()
        child.stderr.close()
    assert child.poll() is not None
    assert path.exists()  # stale file is harmless; the OS lock is gone
    # Windows may finish closing the terminated process's kernel handles just
    # after wait() returns. Bound the synchronization wait; never delete the file.
    deadline = time.monotonic() + 3
    while not parent.acquire():
        if time.monotonic() >= deadline:
            pytest.fail("OS lock remained held after child process death")
        time.sleep(0.02)
    parent.release()


def test_main_rejects_before_backup_and_records_holder(tmp_path, monkeypatch):
    import run_analysis as ra

    lock_path = tmp_path / "held.lock"
    held = SingleInstanceLock(lock_path)
    assert held.acquire()
    monkeypatch.setenv("RUN_ANALYSIS_LOCK_PATH", str(lock_path))
    monkeypatch.setattr(ra, "PROJECT_DIR", tmp_path)
    monkeypatch.setattr(ra, "setup_logging", lambda: None)

    def forbidden(*args, **kwargs):
        raise AssertionError("rejected instance must not enter pipeline")

    monkeypatch.setattr(ra, "run_database_backup", forbidden)
    monkeypatch.setattr(ra, "_install_interrupt_traps", forbidden)
    try:
        assert ra.main([]) == 75
    finally:
        held.release()
    records = [json.loads(line) for line in
               (tmp_path / "logs" / "run_lock_rejects.jsonl").read_text(encoding="utf-8").splitlines()]
    assert len(records) == 1
    assert records[0]["pid"] == os.getpid()
    assert "holder" in records[0]
