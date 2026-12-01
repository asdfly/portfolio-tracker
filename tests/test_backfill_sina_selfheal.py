"""Plan A（2026-11-13）回归测试：把新鲜 sina 兜底并入 15:30 主分析。

覆盖：
  1. 6 位代码 → prefix+code 的映射（sz/sh），与 _akshare_fetch_westock.py CODES 同口径。
  2. repair_from_sina 正确构造子进程参数并路由到 akshare-Sina **前复权**路径
     （--source akshare_sina / --safe / --verify / 隔离 --outdir），且解析 stdout 返回
     (ok, failed, rows)。全程 mock subprocess，无真实网络、无生产库。
  3. 缺口闸门在 ETF_GAP_AUTOREPAIR=1 且存在缺口时触发 _repair_sina；
     未设环境变量时**不**触发（向后兼容既有行为）。
  4. 系统性断崖（error 级，≥2 交易日滞后）触发全量 blast。

铁律护栏：本测试显式断言 repair_from_sina 绝不走未复权的 fetch_etf_ohlcv_sina——
路径锚定在 scripts/backfill/_akshare_fetch_westock.py + backfill_etf_price_history_westock.py。
"""
import datetime as _dt
import pathlib
import sqlite3
import subprocess
import tempfile

import pytest

from src.analysis import price_history_gate as gate
from src.analysis.predictor import price_history as ph
from src.utils.db_schema import init_all_tables


def _mkfiledb():
    """返回文件型临时库路径（:memory: 库无法被 check 内部 _connect 复用）。"""
    td = tempfile.mkdtemp()
    db = pathlib.Path(td) / "p.db"
    conn = sqlite3.connect(str(db))
    init_all_tables(conn)
    conn.close()
    return str(db)

# 复用 test_etf_gap_fixes 的真实口径
_HELD = ["159992", "515120", "159819", "159949", "159770",
         "515010", "159267", "159796", "561910"]
_OTHER = ["512010", "588000", "159915"]


def _snap(conn, date, codes):
    for c in codes:
        conn.execute(
            "INSERT OR REPLACE INTO portfolio_snapshots(date, code, name) VALUES(?,?,?)",
            (date, c, c))
    conn.commit()


def _ohlcv(conn, code, dates):
    for d in dates:
        conn.execute(
            "INSERT OR REPLACE INTO etf_price_history"
            "(date, code, open, high, low, close, volume, amount, adj_close, source)"
            " VALUES(?,?,1,1,1,1,1,1,1,'em')",
            (d, code))
    conn.commit()


def test_code6_to_symbol_mapping():
    """6 位代码 → sina/腾讯 symbol：15→sz，51/56/58→sh。"""
    assert ph._code6_to_symbol("159220") == "sz159220"
    assert ph._code6_to_symbol("510300") == "sh510300"
    assert ph._code6_to_symbol("511380") == "sh511380"
    assert ph._code6_to_symbol("588000") == "sh588000"
    assert ph._code6_to_symbol("561910") == "sh561910"


def test_repair_from_sina_routes_to_akshare_sina(monkeypatch):
    """repair_from_sina 必须路由到 akshare-Sina qfq 路径，且写隔离临时目录。"""
    calls = []
    last_syms = []

    def _fake_run(cmd, *a, **k):
        calls.append(list(cmd))
        script = cmd[1]
        if script.endswith("_akshare_fetch_westock.py"):
            idx = cmd.index("--codes")
            syms = cmd[idx + 1]
            last_syms[:] = syms.split(",")
            out = "".join(f"[OK] {s} ({s[2:]}): 12 nodes, max=2026-11-12\n"
                          for s in syms.split(","))
            return subprocess.CompletedProcess(cmd, 0, out, "")
        if script.endswith("backfill_etf_price_history_westock.py"):
            out = "".join(
                f"[OK] {s[2:]}: 写入 12 行（2026-10-28~2026-11-12）source=akshare_sina\n"
                for s in last_syms)
            return subprocess.CompletedProcess(cmd, 0, out, "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    ok, failed, rows = ph.repair_from_sina(
        ["159220", "510300"], "2026-10-28", "2026-11-12", log=lambda *a, **k: None)
    assert ok == ["159220", "510300"], ok
    assert failed == []
    assert rows == 24, rows  # 2 码 × 12 行（mock）

    fetch_call = [c for c in calls if c[1].endswith("_akshare_fetch_westock.py")][0]
    bf_call = [c for c in calls if c[1].endswith("backfill_etf_price_history_westock.py")][0]

    # fetch：隔离临时目录 + 正确前缀映射
    assert "--outdir" in fetch_call
    oi = fetch_call.index("--outdir")
    outdir = fetch_call[oi + 1]
    assert outdir, "必须传隔离 --outdir（不污染 07:20 巡检共享种子）"
    ci = fetch_call.index("--codes")
    syms = fetch_call[ci + 1]
    assert "sz159220" in syms and "sh510300" in syms

    # backfill：强制 akshare_sina + safe + verify + 同隔离目录
    assert bf_call[bf_call.index("--source") + 1] == "akshare_sina"
    assert "--safe" in bf_call
    assert "--verify" in bf_call
    assert bf_call[bf_call.index("--dir") + 1] == outdir


def test_repair_from_sina_parses_failures(monkeypatch):
    """取数 SKIP（瞬时失败）应进 failed；safe 拒写不计入 rows。"""
    def _fake_run(cmd, *a, **k):
        script = cmd[1]
        if script.endswith("_akshare_fetch_westock.py"):
            out = "[OK] sz159220 (159220): 12 nodes, max=2026-11-12\n"
            out += "[SKIP] sh510300: NODATA:empty response\n"  # 取数失败
            return subprocess.CompletedProcess(cmd, 1, out, "")
        if script.endswith("backfill_etf_price_history_westock.py"):
            # 仅 159220 成功写入；510300 无 JSON（取数失败）故不出现
            out = "[OK] 159220: 写入 12 行（2026-10-28~2026-11-12）source=akshare_sina\n"
            return subprocess.CompletedProcess(cmd, 0, out, "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", _fake_run)

    ok, failed, rows = ph.repair_from_sina(
        ["159220", "510300"], "2026-10-28", "2026-11-12", log=lambda *a, **k: None)
    assert ok == ["159220"]
    assert failed == ["510300"], failed
    assert rows == 12, rows


def test_gate_triggers_sina_selfheal_on_per_code_gap(monkeypatch):
    """ETF_GAP_AUTOREPAIR=1 + per-code 缺口（warning 级）⇒ 15:30 当轮 sina 自愈。"""
    monkeypatch.setenv("ETF_GAP_AUTOREPAIR", "1")
    monkeypatch.delenv("ETF_GAP_STRICT", raising=False)

    ref = _dt.date.today() - _dt.timedelta(days=4)
    d = lambda n: (ref - _dt.timedelta(days=n)).isoformat()  # noqa: E731

    db = _mkfiledb()
    conn = sqlite3.connect(db)
    _snap(conn, d(0), _HELD + _OTHER)
    for c in _OTHER:
        _ohlcv(conn, c, [d(3), d(2), d(1), d(0)])  # 参考日历覆盖到 d(0)
    target = "159992"
    _ohlcv(conn, target, [d(4), d(3), d(2)])        # 缺 d(1)/d(0) ⇒ per-code 缺口
    for c in _HELD:
        if c != target:
            _ohlcv(conn, c, [d(3), d(2), d(1), d(0)])
    conn.close()

    called = {}
    def _fake_repair(codes, start, end, log=None, **kw):
        called["codes"] = list(codes)
        called["start"] = start
        called["end"] = end
        return ([target], [], 3)
    monkeypatch.setattr(ph, "repair_from_sina", _fake_repair)

    res = gate.check_etf_price_history_gaps(db, auto_repair=True, log=lambda *a, **k: None)
    assert target in called["codes"], f"sina 兜底应针对缺口标的，实际: {called}"
    assert res["repaired"] == 3, res


def test_gate_no_sina_without_env(monkeypatch):
    """未设 ETF_GAP_AUTOREPAIR ⇒ 不触发 sina 兜底（向后兼容既有行为）。"""
    monkeypatch.delenv("ETF_GAP_AUTOREPAIR", raising=False)

    ref = _dt.date.today() - _dt.timedelta(days=4)
    d = lambda n: (ref - _dt.timedelta(days=n)).isoformat()  # noqa: E731

    db = _mkfiledb()
    conn = sqlite3.connect(db)
    _snap(conn, d(0), _HELD + _OTHER)
    for c in _OTHER:
        _ohlcv(conn, c, [d(3), d(2), d(1), d(0)])
    target = "159992"
    _ohlcv(conn, target, [d(4), d(3), d(2)])
    for c in _HELD:
        if c != target:
            _ohlcv(conn, c, [d(3), d(2), d(1), d(0)])
    conn.close()

    called = {}
    def _fake_repair(*a, **k):
        called["hit"] = True
        return ([], [], 0)
    monkeypatch.setattr(ph, "repair_from_sina", _fake_repair)

    res = gate.check_etf_price_history_gaps(db, auto_repair=True, log=lambda *a, **k: None)
    assert "hit" not in called, "未设 env 时不应触发 sina 兜底"
    assert res["repaired"] == 0


def test_gate_sina_blast_on_systemic_error(monkeypatch):
    """系统性断崖 error 级（≥2 交易日滞后）⇒ 全量 blast 全部活跃标的。"""
    monkeypatch.setenv("ETF_GAP_AUTOREPAIR", "1")

    db = _mkfiledb()
    conn = sqlite3.connect(db)
    _snap(conn, _dt.date.today().isoformat(), _HELD + _OTHER)
    for c in _HELD + _OTHER:
        _ohlcv(conn, c, [(_dt.date.today() - _dt.timedelta(days=10)).isoformat()])
    conn.close()

    called = {}
    def _fake_repair(codes, *a, **k):
        called["codes"] = list(codes)
        return (list(codes), [], len(codes))
    monkeypatch.setattr(ph, "repair_from_sina", _fake_repair)

    def _fake_detect(c):
        return [{"code": "(systemic)", "latest": "2026-01-01", "first_in_window": None,
                 "missing_count": 5, "missing_dates": [], "severity": "error", "note": "x"}]
    monkeypatch.setattr(gate, "detect_etf_price_gaps", _fake_detect)

    gate.check_etf_price_history_gaps(db, auto_repair=True, log=lambda *a, **k: None)
    expected = set(_HELD + _OTHER)
    assert expected.issubset(set(called["codes"])), \
        f"系统性 error 应全量补，缺: {expected - set(called['codes'])}"
