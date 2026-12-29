"""#4 回归：主分析补采 backfill_etf_price_history 重叠日 source 标签保溯源。

不触碰生产库、不发网络请求；内存库 + 注入伪 fetcher 驱动。
铁律：勿改已入库行 source 历史标签。
- force=False（默认增量）：重叠日(date,code 已存在)只刷新 OHLCV 数值、保留既有 source；新行写入 used 源。
- force=True（标签/口径变更后重刷）：INSERT OR REPLACE 覆盖含 source。
"""
import importlib.util
import os
import sqlite3

import pandas as pd

from src.utils.db_schema import init_all_tables
from src.analysis.predictor import price_history as ph

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _mkdb():
    conn = sqlite3.connect(":memory:")
    init_all_tables(conn)
    return conn


def _fake_fetcher(code6, start=None, end=None):
    """伪 em fetcher：返回两行（重叠日 11-10 + 新日 11-11），数值刻意与既有行不同以验证刷新。"""
    rows = [
        {"date": "2026-11-10", "code": code6, "open": 2.1, "high": 2.2, "low": 2.0,
         "close": 2.15, "volume": 1100.0, "amount": 2200.0, "adj_close": 2.15, "source": "akshare_fund_etf_hist_em"},
        {"date": "2026-11-11", "code": code6, "open": 3.1, "high": 3.2, "low": 3.0,
         "close": 3.15, "volume": 1200.0, "amount": 3200.0, "adj_close": 3.15, "source": "akshare_fund_etf_hist_em"},
    ]
    return pd.DataFrame(rows)


def _seed_existing(conn, code):
    """预置一行 11-10、source=akshare_sina、数值=1.x（与伪 fetcher 的 2.x 区分）。"""
    conn.execute(
        """INSERT INTO etf_price_history
           (date, code, open, high, low, close, volume, amount, adj_close, source)
           VALUES (?,?,?,?,?,?,?,?,?,?)""",
        ("2026-11-10", code, 1.1, 1.2, 1.0, 1.15, 1000.0, 1200.0, 1.15, "akshare_sina"),
    )
    conn.commit()


def _get(conn, code, d):
    return conn.execute(
        "SELECT source,open,high,low,close,volume,amount,adj_close "
        "FROM etf_price_history WHERE date=? AND code=?", (d, code)).fetchone()


def test_overlap_preserves_existing_source_and_refreshes_ohlcv():
    conn = _mkdb()
    code = "510300"
    _seed_existing(conn, code)
    saved = dict(ph.FETCHERS)
    try:
        ph.FETCHERS["em"] = _fake_fetcher
        res = ph.backfill_etf_price_history(conn, [code], start="20180101",
                                            end="2026-11-11", force=False, sources=("em",))
    finally:
        ph.FETCHERS.clear()
        ph.FETCHERS.update(saved)

    assert res.rows == 2, res
    # 重叠日 11-10：source 必须保留 akshare_sina，OHLCV 必须被刷新为伪 fetcher 的 2.x
    ov = _get(conn, code, "2026-11-10")
    assert ov is not None
    assert ov[0] == "akshare_sina", f"重叠日 source 被改写: {ov[0]}"
    assert ov[4] == 2.15, f"重叠日 OHLCV 未刷新: {ov}"
    # 新日 11-11：应写入 used 源 em
    new = _get(conn, code, "2026-11-11")
    assert new is not None
    assert new[0] == "akshare_fund_etf_hist_em", f"新行 source 应为 em: {new[0]}"
    assert new[4] == 3.15


def test_force_overwrites_source():
    conn = _mkdb()
    code = "510300"
    _seed_existing(conn, code)
    saved = dict(ph.FETCHERS)
    try:
        ph.FETCHERS["em"] = _fake_fetcher
        res = ph.backfill_etf_price_history(conn, [code], start="20180101",
                                            end="2026-11-11", force=True, sources=("em",))
    finally:
        ph.FETCHERS.clear()
        ph.FETCHERS.update(saved)

    assert res.rows == 2, res
    # force 重刷：重叠日 source 应被覆盖为 em
    ov = _get(conn, code, "2026-11-10")
    assert ov[0] == "akshare_fund_etf_hist_em", f"force 未覆盖 source: {ov[0]}"
    assert ov[4] == 2.15


def test_new_codes_all_get_used_source():
    conn = _mkdb()
    code = "510300"
    # 不预置任何行：两行均为新行，应写入 used 源 em
    saved = dict(ph.FETCHERS)
    try:
        ph.FETCHERS["em"] = _fake_fetcher
        res = ph.backfill_etf_price_history(conn, [code], start="20180101",
                                            end="2026-11-11", force=False, sources=("em",))
    finally:
        ph.FETCHERS.clear()
        ph.FETCHERS.update(saved)

    assert res.rows == 2, res
    for d in ("2026-11-10", "2026-11-11"):
        row = _get(conn, code, d)
        assert row is not None
        assert row[0] == "akshare_fund_etf_hist_em", f"{d} 新行 source 应为 em: {row[0]}"
