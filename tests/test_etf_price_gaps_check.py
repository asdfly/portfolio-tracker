"""check_etf_price_gaps.py 第四判据（全源停摆交易日检测）+ 既有三路判据回归。

使用内存库，不触碰生产库、不发网络请求（trade_calendar 直接注入，绕过 load_trade_calendar）。
"""
import datetime as _dt
import importlib.util
import os
import sqlite3

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SPEC = importlib.util.spec_from_file_location(
    "check_etf_price_gaps",
    os.path.join(_ROOT, "scripts", "backfill", "check_etf_price_gaps.py"),
)
check = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(check)

CODES = check.CODES


def _mkdb():
    conn = sqlite3.connect(":memory:")
    conn.execute(
        """CREATE TABLE etf_price_history(
               date TEXT, code TEXT, open REAL, high REAL, low REAL, close REAL,
               volume REAL, amount REAL, adj_close REAL, source TEXT)"""
    )
    conn.execute("CREATE TABLE portfolio_snapshots(date TEXT, code TEXT)")
    return conn


def _ins_price(conn, code, dates):
    conn.executemany(
        "INSERT INTO etf_price_history(date,code,source) VALUES(?,?,'t')",
        [(d, code) for d in dates],
    )


def _ins_snap(conn, dates, codes=None):
    cs = codes or CODES
    conn.executemany(
        "INSERT INTO portfolio_snapshots(date,code) VALUES(?,?)",
        [(d, c) for d in dates for c in cs],
    )


def test_full_stop_detects_empty_trading_day():
    """全源停摆：价格表 0 行、但交易日历有节点的交易日 ⇒ 被第四判据捕获。

    日期相对 today 生成，避免 60 自然日回溯窗随时钟漂移导致假红（断言语义不变）。
    """
    base = _dt.date.today() - _dt.timedelta(days=7)
    d0, d1, d2, d3 = [(base + _dt.timedelta(days=k)).isoformat() for k in range(4)]
    conn = _mkdb()
    for x in CODES:
        _ins_price(conn, x, [d0, d1])
    _ins_snap(conn, [d0, d1])
    cal = [d0, d1, d2, d3]
    r = check.run_check(conn, CODES, trade_calendar=cal)
    assert r["full_stop_gaps"] == [d2, d3]


def test_full_stop_ignores_non_trading_day():
    """非交易日（不在日历）即便 0 行也不误报。"""
    conn = _mkdb()
    for x in CODES:
        _ins_price(conn, x, ["2026-10-20", "2026-10-21"])
    _ins_snap(conn, ["2026-10-20", "2026-10-21"])
    cal = ["2026-10-20", "2026-10-21"]  # 10-22 不在日历
    r = check.run_check(conn, CODES, trade_calendar=cal)
    assert r["full_stop_gaps"] == []


def test_full_stop_ignores_covered_day():
    """有覆盖的交易日不误报。"""
    conn = _mkdb()
    for x in CODES:
        _ins_price(conn, x, ["2026-10-20", "2026-10-21", "2026-10-22"])
    _ins_snap(conn, ["2026-10-20", "2026-10-21", "2026-10-22"])
    cal = ["2026-10-20", "2026-10-21", "2026-10-22"]
    r = check.run_check(conn, CODES, trade_calendar=cal)
    assert r["full_stop_gaps"] == []


def test_full_stop_skipped_when_calendar_none():
    """日历不可用（None）时第四判据跳过、不误报（降级语义）。"""
    conn = _mkdb()
    for x in CODES:
        _ins_price(conn, x, ["2026-10-20", "2026-10-21"])
    _ins_snap(conn, ["2026-10-20", "2026-10-21"])
    r = check.run_check(conn, CODES, trade_calendar=None)
    assert r["full_stop_gaps"] == []


def test_full_stop_excludes_today():
    """今日（未收盘）即便 0 行也不应误报：t >= today 被严格排除。"""
    today = _dt.date.today().isoformat()
    conn = _mkdb()
    _ins_price(conn, CODES[0], ["2026-01-02"])
    _ins_price(conn, CODES[1], ["2026-01-02"])  # 两码保证 market_last 非空（min_codes=2）
    _ins_snap(conn, ["2026-01-02"])
    cal = [today]
    r = check.run_check(conn, CODES, trade_calendar=cal)
    assert today not in r["full_stop_gaps"]


def test_full_stop_respects_lookback_window():
    """超出回溯窗口（today-lookback_days 之前）的空交易日不误报。"""
    conn = _mkdb()
    for x in CODES:
        _ins_price(conn, x, ["2026-10-20", "2026-10-21"])
    _ins_snap(conn, ["2026-10-20", "2026-10-21"])
    # 远早于窗口的空交易日不应被报
    cal = ["2026-01-05", "2026-10-20", "2026-10-21"]
    r = check.run_check(conn, CODES, trade_calendar=cal, lookback_days=60)
    assert r["full_stop_gaps"] == []


def test_three_way_regression_split_coverage():
    """回归：9 只有 10-14、14 只只到 10-13 ⇒ tail_gaps=14；第四判据未触发（无日历）。"""
    conn = _mkdb()
    nine, rest = CODES[:9], CODES[9:]
    for x in nine:
        _ins_price(conn, x, ["2026-10-12", "2026-10-13", "2026-10-14"])
    for x in rest:
        _ins_price(conn, x, ["2026-10-12", "2026-10-13"])
    _ins_snap(conn, ["2026-10-12", "2026-10-13", "2026-10-14"])
    r = check.run_check(conn, CODES)
    assert r["market_last"] == "2026-10-14"
    assert {c for c, _ in r["tail_gaps"]} == set(rest)
    assert r["full_stop_gaps"] == []


def test_load_trade_calendar_degrades_on_failure(monkeypatch):
    """load_trade_calendar 在 akshare 不可用时返回 None（不抛、不误报）。"""
    import builtins
    real_import = builtins.__import__

    def _fake_import(name, *a, **k):
        if name == "akshare" or name.startswith("akshare."):
            raise ImportError("no akshare in this env")
        return real_import(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", _fake_import)
    # 同时清掉缓存命中：force_refresh 绕过缓存
    assert check.load_trade_calendar(force_refresh=True) is None
