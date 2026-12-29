"""run_ohlc_fallback_pipeline.py（D 盘 I/O 重试壳）回归。

不触碰生产库、不发网络；mock subprocess / 各阶段函数驱动。
"""
import importlib.util
import os
import subprocess

import pytest

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SPEC = importlib.util.spec_from_file_location(
    "run_ohlc_fallback_pipeline",
    os.path.join(_ROOT, "scripts", "backfill", "run_ohlc_fallback_pipeline.py"),
)
pipe = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(pipe)


def test_disk_healthy_ok_on_writable_dir(tmp_path):
    import pathlib
    saved = pipe.DATABASE_PATH
    try:
        pipe.DATABASE_PATH = str(tmp_path / "p.db")
        ok, detail = pipe.disk_healthy(min_free_mb=0)
        assert ok is True
    finally:
        pipe.DATABASE_PATH = saved


def test_disk_healthy_false_on_bad_dir():
    saved = pipe.DATABASE_PATH
    try:
        pipe.DATABASE_PATH = "/nonexistent_drive_xyz/portfolio.db"
        ok, detail = pipe.disk_healthy()
        assert ok is False
    finally:
        pipe.DATABASE_PATH = saved


def test_run_retry_succeeds_after_transient_failures(monkeypatch):
    calls = {"n": 0}

    def _fake_run(cmd, capture_output=True, text=True, timeout=600):
        calls["n"] += 1
        if calls["n"] < 3:
            rc = 1
        else:
            rc = 0
        return subprocess.CompletedProcess(cmd, rc, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    rc, out, err = pipe._run(["x"], retries=3, backoff=0)
    assert rc == 0
    assert calls["n"] == 3


def test_run_retry_exhausted(monkeypatch):
    calls = {"n": 0}

    def _fake_run(cmd, capture_output=True, text=True, timeout=600):
        calls["n"] += 1
        return subprocess.CompletedProcess(cmd, 1, stdout="", stderr="boom")

    monkeypatch.setattr(subprocess, "run", _fake_run)
    rc, out, err = pipe._run(["x"], retries=3, backoff=0)
    assert rc == 1
    assert calls["n"] == 3
    assert "boom" in err


def test_run_check_parses_keys(monkeypatch):
    fake_out = (
        "MARKET_LAST=2026-11-11\n"
        "SNAPSHOTS_MAX=2026-11-11\n"
        "TAIL_GAPS=159220,510300\n"
        "MID_HOLES=NONE\n"
        "FULL_STOP_GAPS=NONE\n"
        "CALENDAR_NOTE=(none)\n"
        "SUMMARY=tail=2 mid=0 full_stop=0\n"
    )

    class _R:
        returncode = 1
        stdout = fake_out
        stderr = ""

    def _fake_run(cmd, capture_output=True, text=True, timeout=600):
        return _R()

    monkeypatch.setattr(subprocess, "run", _fake_run)
    res = pipe.run_check(pipe.CANONICAL)
    assert res["MARKET_LAST"] == "2026-11-11"
    assert res["TAIL_GAPS"] == "159220,510300"
    assert res["FULL_STOP_GAPS"] == "NONE"


def test_pipeline_no_gap_skips_fetch(monkeypatch):
    monkeypatch.setattr(pipe, "disk_healthy", lambda *a, **k: (True, "mock"))

    def _no_gap(codes):
        return {"rc": 0, "TAIL_GAPS": "NONE", "MID_HOLES": "NONE", "FULL_STOP_GAPS": "NONE"}

    monkeypatch.setattr(pipe, "run_check", _no_gap)
    fetched = {"called": False}

    def _fetch(codes, start, end, sleep=2):
        fetched["called"] = True
        return 0, "", ""

    monkeypatch.setattr(pipe, "run_fetch", _fetch)
    monkeypatch.setattr(pipe, "run_backfill", lambda *a, **k: 0)
    res = pipe.pipeline("2026-11-01", "2026-11-11", pipe.CANONICAL)
    assert fetched["called"] is False
    assert res.get("residual_gap") is False


def test_pipeline_gap_cleared(monkeypatch):
    monkeypatch.setattr(pipe, "disk_healthy", lambda *a, **k: (True, "mock"))
    states = {"n": 0}

    def _check(codes):
        states["n"] += 1
        if states["n"] == 1:  # before: 有缺口
            return {"rc": 1, "TAIL_GAPS": "159220", "MID_HOLES": "NONE", "FULL_STOP_GAPS": "NONE"}
        return {"rc": 0, "TAIL_GAPS": "NONE", "MID_HOLES": "NONE", "FULL_STOP_GAPS": "NONE"}  # after: 清除

    monkeypatch.setattr(pipe, "run_check", _check)
    monkeypatch.setattr(pipe, "run_fetch", lambda *a, **k: (0, "", ""))
    monkeypatch.setattr(pipe, "run_backfill", lambda *a, **k: 0)
    res = pipe.pipeline("2026-11-01", "2026-11-11", pipe.CANONICAL)
    assert res["gaps_cleared"] is True
    assert res.get("residual_gap") is False
