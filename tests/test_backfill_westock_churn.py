"""backfill_etf_price_history_westock.py 异源分歧容差（CHURN 治理）回归。

不触碰生产库、不发网络请求；用内存库 + 构造 JSON 驱动 upsert_from_file。
"""
import importlib.util
import json
import os
import sqlite3
import tempfile

from src.utils.db_schema import init_all_tables

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SPEC = importlib.util.spec_from_file_location(
    "backfill_etf_price_history_westock",
    os.path.join(_ROOT, "scripts", "backfill", "backfill_etf_price_history_westock.py"),
)
bf = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(bf)


def _mkdb():
    conn = sqlite3.connect(":memory:")
    init_all_tables(conn)
    return conn


def _write_json(td, code, nodes):
    path = os.path.join(td, f"etf_westock_{code}.json")
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"ok": True, "data": {"nodes": nodes}}, fh)
    return path


def _node(date, close, volume, o=None, h=None, l=None):
    o = o if o is not None else close
    h = h if h is not None else close
    l = l if l is not None else close
    return {"date": date, "open": o, "last": close, "high": h, "low": l,
            "volume": volume, "amount": close * volume}


def _seed(conn, code, close, volume, source):
    conn.execute(
        "INSERT INTO etf_price_history"
        "(date,code,open,high,low,close,volume,amount,adj_close,source)"
        " VALUES('2026-11-09',?,?,?,?,?,?,?,?,?)",
        (code, close, close, close, close, volume, close * volume, close, source))
    conn.commit()


def test_same_within_tol_skips_keeps_source():
    """异源但五行落在容差内 ⇒ 跳过不覆盖，保留原 source（消除 CHURN 噪音）。"""
    conn = _mkdb()
    code = "159992"
    _seed(conn, code, 1.0, 100, "westock_mcp")
    node = _node("2026-11-09", 1.00005, 100)  # close 差 0.005% < 0.01%，volume 同值
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, [node])
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    row = conn.execute(
        "SELECT source,close FROM etf_price_history WHERE code=? AND date='2026-11-09'", (code,)
    ).fetchone()
    assert written == 0, "容差内应跳过（written=0）"
    assert row[0] == "westock_mcp" and row[1] == 1.0, "容差内应保留原 source"


def test_divergent_beyond_tol_safe_rejects():
    """异源且超容差 + --safe ⇒ 拒写（返回 0），保留原行（不静默覆盖）。"""
    conn = _mkdb()
    code = "159992"
    _seed(conn, code, 1.0, 100, "westock_mcp")
    node = _node("2026-11-09", 1.5, 100)  # close 差 50% > 0.01%
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, [node])
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 0, "safe 下超容差应拒写"
    row = conn.execute(
        "SELECT source,close FROM etf_price_history WHERE code=? AND date='2026-11-09'", (code,)
    ).fetchone()
    assert row[0] == "westock_mcp" and row[1] == 1.0


def test_divergent_beyond_tol_no_safe_overwrites():
    """异源且超容差、无 --safe ⇒ 覆盖（保新鲜）+ CHURN 告警（返回写入行数）。"""
    conn = _mkdb()
    code = "159992"
    _seed(conn, code, 1.0, 100, "westock_mcp")
    node = _node("2026-11-09", 1.5, 100)
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, [node])
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=False, source="akshare_sina")
    assert written == 1, "非 safe 下超容差应覆盖"
    row = conn.execute(
        "SELECT source,close FROM etf_price_history WHERE code=? AND date='2026-11-09'", (code,)
    ).fetchone()
    assert row[0] == "akshare_sina" and row[1] == 1.5


def test_volume_only_divergence_safe_rejects():
    """OHLC 同值但 volume 差 >1 手（且相对 >0.5%）⇒ 视为分歧，--safe 拒写。"""
    conn = _mkdb()
    code = "159992"
    _seed(conn, code, 1.0, 100, "westock_mcp")
    node = _node("2026-11-09", 1.0, 5000)  # OHLC 同值，volume 差 4900 > 1 手
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, [node])
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 0


def test_no_existing_row_writes_gap():
    """无现存行（真缺口）⇒ 正常写入 akshare_sina，不受容差影响。"""
    conn = _mkdb()
    code = "159992"
    node = _node("2026-11-09", 1.5, 100)
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, [node])
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 1
    row = conn.execute(
        "SELECT source FROM etf_price_history WHERE code=? AND date='2026-11-09'", (code,)
    ).fetchone()
    assert row[0] == "akshare_sina"


def _seed_at(conn, code, date, close, volume, source):
    """在指定日期播种一行既有数据（_seed 固定 11-09，逐日隔离测试需自定义日期）。"""
    conn.execute(
        "INSERT INTO etf_price_history"
        "(date,code,open,high,low,close,volume,amount,adj_close,source)"
        " VALUES(?,?,?,?,?,?,?,?,?,?)",
        (date, code, close, close, close, close, volume, close * volume, close, source),
    )
    conn.commit()


def test_safe_isolate_divergent_day_but_writes_new_gap(capsys):
    """倾向②（2026-11-21）：--safe 下分歧日逐日隔离，同码新缺口日照常补入。

    复现 159220 结构：11-13 分歧 (DB 0.583 vs Sina 0.588) 挡住 11-20 缺口。
    要求：11-13 原值与 source 不变；11-20 缺口写入 akshare_sina；written=1。
    """
    conn = _mkdb()
    code = "159220"
    _seed_at(conn, code, "2026-11-13", 0.583, 171067, "akshare_sina")
    nodes = [
        _node("2026-11-13", 0.588, 171067),  # 分歧重叠日：应隔离
        _node("2026-11-20", 0.601, 180000),  # 新缺口日：应写入
    ]
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, nodes)
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 1, "分歧日隔离后新缺口日必须写入（written=1）"
    old = conn.execute(
        "SELECT close,source FROM etf_price_history WHERE code=? AND date='2026-11-13'", (code,)
    ).fetchone()
    assert old == (0.583, "akshare_sina"), "分歧日必须保留 DB 原值与 source（同源亦不覆盖）"
    new = conn.execute(
        "SELECT close,source FROM etf_price_history WHERE code=? AND date='2026-11-20'", (code,)
    ).fetchone()
    assert new == (0.601, "akshare_sina"), "新缺口日必须以 akshare_sina 写入"
    assert "隔离 1 分歧日(保原值)" in capsys.readouterr().out, "须保留 stdout 合约供 repair_from_sina 解析"


def test_safe_isolate_multiple_divergent_days_still_writes_gaps():
    """多个分歧日 + 多个缺口日共存 ⇒ 只隔离分歧日，缺口日全部写入。"""
    conn = _mkdb()
    code = "159220"
    _seed_at(conn, code, "2026-11-13", 0.583, 100, "akshare_sina")
    _seed_at(conn, code, "2026-11-17", 0.590, 110, "akshare_sina")
    nodes = [
        _node("2026-11-13", 0.588, 100),  # 分歧日 1
        _node("2026-11-17", 0.700, 110),  # 分歧日 2
        _node("2026-11-20", 0.601, 120),  # 缺口日 1
        _node("2026-11-21", 0.605, 130),  # 缺口日 2
    ]
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, nodes)
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 2, "两分歧日隔离、两缺口日应写入（written=2）"
    for d, close in (("2026-11-13", 0.583), ("2026-11-17", 0.590)):
        r = conn.execute(
            "SELECT close FROM etf_price_history WHERE code=? AND date=?", (code, d)
        ).fetchone()
        assert abs(r[0] - close) < 1e-9, f"分歧日 {d} 被改写"
    for d in ("2026-11-20", "2026-11-21"):
        r = conn.execute(
            "SELECT source FROM etf_price_history WHERE code=? AND date=?", (code, d)
        ).fetchone()
        assert r[0] == "akshare_sina", f"缺口日 {d} 未写入"


def test_safe_isolate_no_divergence_unchanged():
    """无分歧日 ⇒ 行为与旧版一致（异源同值跳过保溯源，新缺口写入）。"""
    conn = _mkdb()
    code = "159992"
    _seed_at(conn, code, "2026-11-09", 1.0, 100, "westock_mcp")
    nodes = [
        _node("2026-11-09", 1.00005, 100),  # 容差内同值
        _node("2026-11-10", 1.02, 120),      # 新缺口
    ]
    with tempfile.TemporaryDirectory() as td:
        p = _write_json(td, code, nodes)
        written = bf.upsert_from_file(p, code, conn, verify=True, safe=True, source="akshare_sina")
    assert written == 1, "同值跳过 + 缺口写入 ⇒ written=1"
    r = conn.execute(
        "SELECT source FROM etf_price_history WHERE code=? AND date='2026-11-09'", (code,)
    ).fetchone()
    assert r[0] == "westock_mcp", "容差内同值应保留原 source"
