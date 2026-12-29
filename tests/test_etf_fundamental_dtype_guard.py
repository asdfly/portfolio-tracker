# -*- coding: utf-8 -*-
"""回归：etf_fundamental 整列 NULL 导致 object dtype，nlargest 抛 TypeError。

事故形态（2026-11-30 生产快照）：MAX(date) 当日 23 行，
iopv / discount_rate / change_pct / turnover_rate / volume_ratio /
main_net_inflow / main_net_inflow_pct / shares / float_mv / total_mv
共 10 个 REAL 列整列为 NULL，仅 price / volume / amount 有值。
pd.read_sql_query 会把全 NULL 的 REAL 列推断成 object(None)，
于是 tabs/_helpers.py::_render_peer_comparison 的
peer_df.nlargest(..., "total_mv") 抛
TypeError: Column 'total_mv' has dtype object ...

修复口径：在读取边界统一收敛为 float64，缺失以 NaN 显式表达，
不填 0、不静默丢弃脏值；表现层另行显式提示缺失并跳过无信息雷达图。
"""
import logging
import sqlite3

import pandas as pd
import pytest

import data_loader
from data_loader import (
    ETF_FUNDAMENTAL_NUMERIC_COLS,
    load_etf_fundamental,
    normalize_etf_fundamental_numeric,
)


def _all_null_snapshot(n=23):
    """复刻 2026-11-30 形态：所有估值/规模/资金流列整列 NULL。"""
    return pd.DataFrame({
        "date": ["2026-11-30"] * n,
        "code": [f"{i:06d}" for i in range(n)],
        "name": [f"ETF_{i}" for i in range(n)],
        "price": [1.0 + i / 100 for i in range(n)],
        "volume": [1000.0 + i for i in range(n)],
        "amount": [100000.0 + i for i in range(n)],
        "total_mv": [None] * n,
        "discount_rate": [None] * n,
        "turnover_rate": [None] * n,
        "volume_ratio": [None] * n,
        "main_net_inflow": [None] * n,
        "iopv": [None] * n,
    })


class TestNormalizeNumeric:
    def test_all_null_object_column_becomes_float64(self):
        df = _all_null_snapshot(3)
        assert df["total_mv"].dtype == object  # 事故前置条件
        out = normalize_etf_fundamental_numeric(df)
        assert out["total_mv"].dtype == "float64"
        assert out["total_mv"].isna().all()      # 不填 0

    def test_nlargest_no_longer_raises(self):
        """直接复现报错调用，修复后必须可用。"""
        df = _all_null_snapshot(23)
        with pytest.raises(TypeError, match="dtype object"):
            df.nlargest(5, "total_mv")
        out = normalize_etf_fundamental_numeric(df)
        top5 = out.nlargest(5, "total_mv")
        assert len(top5) == 5

    def test_division_and_sort_values_still_work(self):
        """object 列做 /1e8 本就不抛，但需确认归一化后行为一致。"""
        out = normalize_etf_fundamental_numeric(_all_null_snapshot(5))
        scaled = out["total_mv"] / 1e8
        assert scaled.dtype == "float64" and scaled.isna().all()
        out.sort_values(by="total_mv", ascending=True)  # no raise

    def test_all_real_columns_converted(self):
        out = normalize_etf_fundamental_numeric(_all_null_snapshot(4))
        for col in ETF_FUNDAMENTAL_NUMERIC_COLS:
            if col in out.columns:
                assert out[col].dtype == "float64", col

    def test_valid_numeric_values_preserved(self):
        df = pd.DataFrame({
            "code": ["A", "B", "C"],
            "total_mv": [100e8, 50e8, 200e8],
            "price": [1.5, 2.5, 3.5],
        })
        out = normalize_etf_fundamental_numeric(df)
        assert out["total_mv"].tolist() == [100e8, 50e8, 200e8]
        assert out.nlargest(2, "total_mv")["code"].tolist() == ["C", "A"]

    def test_text_columns_untouched(self):
        out = normalize_etf_fundamental_numeric(_all_null_snapshot(3))
        assert out["code"].tolist() == ["000000", "000001", "000002"]
        assert out["name"].tolist() == ["ETF_0", "ETF_1", "ETF_2"]
        assert out["date"].tolist() == ["2026-11-30"] * 3

    def test_dirty_nonnull_values_warn_not_silently_dropped(self, caplog):
        """脏字符串必须显式告警，且不得被伪装成 0。"""
        df = pd.DataFrame({"code": ["A", "B", "C"],
                           "total_mv": [1e8, "N/A", None]})
        with caplog.at_level(logging.WARNING, logger="data_loader"):
            out = normalize_etf_fundamental_numeric(df)
        assert "total_mv" in caplog.text
        assert out["total_mv"].iloc[0] == 1e8
        assert pd.isna(out["total_mv"].iloc[1])
        assert pd.isna(out["total_mv"].iloc[2])
        assert (out["total_mv"] == 0).sum() == 0

    def test_idempotent_and_no_warning_on_clean_input(self, caplog):
        once = normalize_etf_fundamental_numeric(_all_null_snapshot(3))
        with caplog.at_level(logging.WARNING, logger="data_loader"):
            twice = normalize_etf_fundamental_numeric(once)
        assert caplog.text == ""
        assert twice["total_mv"].dtype == "float64"

    def test_missing_columns_tolerated(self):
        df = pd.DataFrame({"code": ["A"], "total_mv": [None]})
        out = normalize_etf_fundamental_numeric(df)
        assert out["total_mv"].dtype == "float64"

    def test_empty_and_none_are_safe(self):
        assert normalize_etf_fundamental_numeric(None) is None
        empty = pd.DataFrame()
        assert normalize_etf_fundamental_numeric(empty).empty


class TestLoadEtfFundamental:
    """端到端：用内存库模拟整列 NULL，验证读取边界已收敛 dtype。"""

    @staticmethod
    def _memory_conn():
        conn = sqlite3.connect(":memory:")
        conn.execute(
            "CREATE TABLE etf_fundamental ("
            "date TEXT, code TEXT, name TEXT, "
            "price REAL, volume REAL, amount REAL, "
            "total_mv REAL, discount_rate REAL, turnover_rate REAL, "
            "volume_ratio REAL, main_net_inflow REAL, "
            "main_net_inflow_pct REAL, iopv REAL, change_pct REAL)"
        )
        for i in range(23):
            conn.execute(
                "INSERT INTO etf_fundamental "
                "(date, code, name, price, volume, amount) VALUES (?,?,?,?,?,?)",
                ("2026-11-30", f"{i:06d}", f"ETF_{i}", 1.0 + i / 100,
                 1000.0 + i, 100000.0 + i),
            )
        conn.commit()
        return conn

    def test_returns_float64_for_all_null_real_columns(self, monkeypatch):
        monkeypatch.setattr(data_loader, "get_db_connection", self._memory_conn)
        df = load_etf_fundamental()
        assert len(df) == 23
        assert df["total_mv"].dtype == "float64"
        assert df["total_mv"].isna().all()
        assert df["price"].dtype == "float64"
        assert df["price"].notna().all()

    def test_consumer_nlargest_works_on_loaded_frame(self, monkeypatch):
        monkeypatch.setattr(data_loader, "get_db_connection", self._memory_conn)
        df = load_etf_fundamental()
        assert len(df.nlargest(5, "total_mv")) == 5

    def test_explicit_date_also_normalized(self, monkeypatch):
        monkeypatch.setattr(data_loader, "get_db_connection", self._memory_conn)
        df = load_etf_fundamental("2026-11-30")
        assert df["total_mv"].dtype == "float64"
