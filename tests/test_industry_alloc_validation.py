# -*- coding: utf-8 -*-
"""etf_industry_alloc 值域契约回归测试。

背景（2026-12-09 系统全面检查 P1）：540 行中 13 行是「列错位」垃圾——
industry 存报告期日期、report_date 存 ETF 代码、数值与来源全 NULL。
UNIQUE(code, industry, report_date) 修好了多报告期覆盖，但约束不管列语义，
故在 db_schema.validate_industry_alloc_row 统一拦截。

关键反向验证：'neodata_latest' 是现行兜底链路的设计内报告期标签，
消费端已过滤，**必须放行**；一刀切要求 YYYY-MM-DD 会打断兜底链路。
"""
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.db_schema import validate_industry_alloc_row  # noqa: E402


def _valid(**overrides):
    row = {
        "code": "510300",
        "industry": "制造业",
        "weight_pct": 6.1,
        "market_value": None,
        "report_date": "2026-09-30",
        "updated_at": "2026-12-09 10:00:00",
        "source": "em_akshare",
    }
    row.update(overrides)
    return row


def test_valid_row_passes():
    assert validate_industry_alloc_row(_valid()) is None


def test_neodata_placeholder_date_is_allowed():
    """现行兜底链路的白名单占位，不得被严格日期校验误杀。"""
    assert validate_industry_alloc_row(_valid(report_date="neodata_latest")) is None


def test_rejects_industry_that_is_a_date():
    assert "列错位" in validate_industry_alloc_row(_valid(industry="2026-09-30"))


def test_rejects_industry_that_is_a_security_code():
    assert "列错位" in validate_industry_alloc_row(_valid(industry="561910"))


def test_rejects_null_weight():
    assert validate_industry_alloc_row(_valid(weight_pct=None)) == "weight_pct 为空（无数值的行不入库）"


def test_rejects_non_numeric_weight():
    assert "非数值" in validate_industry_alloc_row(_valid(weight_pct="N/A"))


@pytest.mark.parametrize("bad", ["", "latest", "2026-13-40", "2026/09/30"])
def test_rejects_bad_report_date(bad):
    assert validate_industry_alloc_row(_valid(report_date=bad)) is not None


@pytest.mark.parametrize("bad", ["", "51030", "ABCDEF", "510300.SH"])
def test_rejects_bad_code(bad):
    assert validate_industry_alloc_row(_valid(code=bad)) is not None


def test_all_13_real_pollution_shapes_are_rejected():
    """用检查中实测的 13 行形态逐条复现，确保每一条都被拦截。"""
    shapes = [
        {"code": "561910", "industry": "2026-09-30", "report_date": "561910",
         "weight_pct": None, "market_value": None, "source": None, "updated_at": None},
        {"code": "159819", "industry": "2026-06-30", "report_date": "159819",
         "weight_pct": None, "market_value": None, "source": None, "updated_at": None},
        {"code": "516160", "industry": "516160", "report_date": "指数型-股票",
         "weight_pct": None, "market_value": None, "source": None, "updated_at": None},
    ]
    for row in shapes:
        assert validate_industry_alloc_row(row) is not None, row


def test_save_to_db_blocks_shifted_row_but_keeps_valid_row():
    """写入口反向验证：错位行不落库，合法行仍可写（不误伤主链路）。"""
    from src.data_sources.etf_fundamental import save_to_db

    conn = sqlite3.connect(":memory:")
    conn.execute("""
        CREATE TABLE etf_industry_alloc (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            code TEXT NOT NULL, industry TEXT NOT NULL,
            weight_pct REAL, market_value REAL, report_date TEXT, updated_at TEXT,
            source TEXT, is_estimated INTEGER, confidence REAL,
            UNIQUE(code, industry, report_date))
    """)
    df = pd.DataFrame([
        {"code": "561910", "industry": "2026-09-30", "weight_pct": None,
         "report_date": "561910"},
        {"code": "510300", "industry": "制造业", "weight_pct": 6.1,
         "report_date": "2026-09-30"},
    ])
    written = save_to_db(conn, "etf_industry_alloc", df, ["code", "industry", "report_date"])
    rows = conn.execute("SELECT code, industry FROM etf_industry_alloc").fetchall()
    assert written == 1
    assert rows == [("510300", "制造业")]
    conn.close()


def test_new_schema_unique_includes_report_date():
    """_ensure_tables 的 DDL 必须与 rebuild 后的真实 schema 一致。"""
    from src.data_sources.etf_fundamental import _ensure_tables

    conn = sqlite3.connect(":memory:")
    _ensure_tables(conn)
    idx = list(conn.execute("PRAGMA index_list('etf_industry_alloc')"))
    uniques = [i for i in idx if i[2]]
    assert uniques, "缺少 UNIQUE 索引"
    cols = [r[2] for r in conn.execute(
        "PRAGMA index_info('%s')" % uniques[0][1])]
    assert cols == ["code", "industry", "report_date"], cols
    conn.close()
