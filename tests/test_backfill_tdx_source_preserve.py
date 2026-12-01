#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""backfill_etf_price_history_tdx.py 的保 source / 只填空缺语义单测（网络无关）。

通过 :memory: DB + 注入 tdx 格式 JSON，验证二段兜底腿不破坏溯源铁律：
- 重叠日若既有源非 tdx（akshare_sina 等）-> 跳过、保留既有 source 与数值；
- 重叠日若既有源为 tdx -> 容差内同值跳过，超容差默认刷新、--safe 拒改；
- 缺口日（库内无该行）-> 插入 source=tdx。
不触碰生产库。
"""
import json
import os
import sqlite3
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)
_BACKFILL_DIR = os.path.join(ROOT, "scripts", "backfill")
if _BACKFILL_DIR not in sys.path:
    sys.path.insert(0, _BACKFILL_DIR)

from src.utils.db_schema import init_all_tables  # noqa: E402
import backfill_etf_price_history_tdx as tdx  # noqa: E402


def _new_conn():
    conn = sqlite3.connect(":memory:")
    init_all_tables(conn)
    return conn


def _seed(conn, date, code, o, h, l, c, v, source):
    conn.execute(
        """INSERT INTO etf_price_history
           (date, code, open, high, low, close, volume, amount, adj_close, source)
           VALUES (?,?,?,?,?,?,?,?,?,?)""",
        (date, code, o, h, l, c, v, v * 1000.0, c, source),
    )
    conn.commit()


def _write_tdx(path, code, rows):
    """rows: list of (date, o, h, l, c, v)"""
    payload = {"source": "tdx", "code": code, "rows": [
        {"date": d, "open": o, "high": h, "low": l, "close": c, "volume": v, "amount": v * 1000.0}
        for (d, o, h, l, c, v) in rows
    ]}
    with open(path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)


def _get(conn, date, code):
    return conn.execute(
        "SELECT open, close, volume, source FROM etf_price_history WHERE date=? AND code=?",
        (date, code),
    ).fetchone()


def test_overlap_non_tdx_source_preserved():
    conn = _new_conn()
    # 巡检已写入 akshare_sina 行（1.x）
    _seed(conn, "2026-11-10", "159819", 1.10, 1.15, 1.08, 1.12, 1000, "akshare_sina")
    d = tempfile.mkdtemp()
    p = os.path.join(d, "etf_tdx_159819.json")
    # tdx 提供 11-10(2.x, 重叠) + 11-11(新)
    _write_tdx(p, "159819", [("2026-11-10", 2.10, 2.15, 2.08, 2.12, 2000),
                             ("2026-11-11", 2.20, 2.25, 2.18, 2.22, 2100)])
    n = tdx.upsert_from_file(p, "159819", conn, verify=True, safe=True, source="tdx")
    # 重叠的 akshare_sina 行必须原样保留
    row = _get(conn, "2026-11-10", "159819")
    assert row[3] == "akshare_sina", f"source 被改写: {row[3]}"
    assert abs(row[1] - 1.12) < 1e-9, f"close 被改写: {row[1]}"
    # 新行缺口插入为 tdx
    row2 = _get(conn, "2026-11-11", "159819")
    assert row2 is not None and row2[3] == "tdx", f"缺口未插入 tdx: {row2}"
    assert n == 1, f"应只写入 1 行(缺口)，实际 {n}"


def test_overlap_tdx_refreshed():
    conn = _new_conn()
    _seed(conn, "2026-11-10", "159819", 1.10, 1.15, 1.08, 1.12, 1000, "tdx")
    d = tempfile.mkdtemp()
    p = os.path.join(d, "etf_tdx_159819.json")
    _write_tdx(p, "159819", [("2026-11-10", 2.10, 2.15, 2.08, 2.12, 2000)])
    n = tdx.upsert_from_file(p, "159819", conn, verify=True, safe=False, source="tdx")
    row = _get(conn, "2026-11-10", "159819")
    assert row[3] == "tdx"
    assert abs(row[1] - 2.12) < 1e-9, f"同源超容差未刷新: {row[1]}"
    assert n == 1


def test_overlap_tdx_within_tol_skipped():
    conn = _new_conn()
    _seed(conn, "2026-11-10", "159819", 1.1000, 1.1500, 1.0800, 1.1200, 1000, "tdx")
    d = tempfile.mkdtemp()
    p = os.path.join(d, "etf_tdx_159819.json")
    # 同源、四价相对差 < 0.01%、量差 < 1 手 -> 同值应跳过（止 CHURN）
    _write_tdx(p, "159819", [("2026-11-10", 1.1000, 1.1500, 1.0800, 1.1200, 1000)])
    n = tdx.upsert_from_file(p, "159819", conn, verify=True, safe=False, source="tdx")
    row = _get(conn, "2026-11-10", "159819")
    assert row[3] == "tdx"
    assert abs(row[1] - 1.1200) < 1e-9
    assert n == 0, f"同源同值不应写入，实际 {n}"


def test_safe_refuses_tdx_change():
    conn = _new_conn()
    _seed(conn, "2026-11-10", "159819", 1.10, 1.15, 1.08, 1.12, 1000, "tdx")
    d = tempfile.mkdtemp()
    p = os.path.join(d, "etf_tdx_159819.json")
    _write_tdx(p, "159819", [("2026-11-10", 2.10, 2.15, 2.08, 2.12, 2000)])
    n = tdx.upsert_from_file(p, "159819", conn, verify=True, safe=True, source="tdx")
    row = _get(conn, "2026-11-10", "159819")
    assert row[3] == "tdx"
    assert abs(row[1] - 1.12) < 1e-9, f"--safe 不应改值: {row[1]}"
    assert n == 0, f"--safe 应拒改，实际 {n}"


def test_gap_insert_only():
    conn = _new_conn()
    d = tempfile.mkdtemp()
    p = os.path.join(d, "etf_tdx_159819.json")
    _write_tdx(p, "159819", [("2026-11-10", 2.10, 2.15, 2.08, 2.12, 2000),
                             ("2026-11-11", 2.20, 2.25, 2.18, 2.22, 2100)])
    n = tdx.upsert_from_file(p, "159819", conn, verify=True, safe=True, source="tdx")
    assert n == 2
    for dt in ("2026-11-10", "2026-11-11"):
        row = _get(conn, dt, "159819")
        assert row is not None and row[3] == "tdx"
