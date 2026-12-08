"""外汇投机情绪 DB 优先链路单元测试（方案 B+C+A）。

覆盖：
- collect_fx_sentiment: 交易日窗口收窄、长表记录转换、失败登记（不静默吞）
- international_comparison.load_fx_sentiment_from_db: 长表透视成宽表、缺列补齐、空数据
"""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


class TestCollectFxSentiment:
    """采集脚本的纯逻辑（不触网）。"""

    def setup_method(self):
        from scripts import collect_fx_sentiment as m
        self.m = m

    def test_trade_dates_window_is_bounded(self):
        """A 收窄：近 N 天只产出有限个工作日，远少于旧版 397 天。"""
        dates = self.m._trade_dates(30)
        assert 18 <= len(dates) <= 24, f"近30天工作日数异常: {len(dates)}"
        assert dates == sorted(dates)
        assert dates[0] <= dates[-1]
        assert len(dates[0]) == 8  # YYYYMMDD

    def test_to_records_two_indicators(self):
        ok = [
            {"date": "20261207", "xauusd": 60.8, "usdx": 29.1},
            {"date": "20261208", "xauusd": 61.2, "usdx": 28.5},
        ]
        recs = self.m._to_records(ok)
        assert len(recs) == 4
        codes = {r["indicator_code"] for r in recs}
        assert codes == {self.m.CODE_XAU, self.m.CODE_USDX}
        assert all(r["source"] == "JIN10_FX_SENTIMENT" for r in recs)
        assert recs[0]["date"] == "2026-12-07"
        assert {r["value"] for r in recs} == {60.8, 29.1, 61.2, 28.5}

    def test_to_records_partial_columns(self):
        """单日只有 XAUUSD 列时，只产一条记录，不臆造 USDX。"""
        recs = self.m._to_records([{"date": "20261208", "xauusd": 61.0}])
        assert len(recs) == 1
        assert recs[0]["indicator_code"] == self.m.CODE_XAU

    def test_collect_records_failure_not_silent(self):
        """C 并发：失败日被登记到 fail 列表，不再静默吞。"""
        def fake_fetch(ds):
            if ds == "20261205":
                return {"date": ds, "error": "KeyError: 'data'"}
            return {"date": ds, "xauusd": 60.0, "usdx": 30.0}

        dates = ["20261203", "20261204", "20261205"]
        with patch.object(self.m, "fetch_one_day", side_effect=fake_fetch):
            ok, fail = self.m.collect(dates, workers=2)
        assert len(ok) == 2
        assert len(fail) == 1
        assert fail[0]["date"] == "20261205"
        assert "error" in fail[0]

    def test_fetch_one_day_maps_columns(self):
        """单日请求把 XAUUSD/USDX 均值映射到宽表键。"""
        raw = pd.DataFrame({"XAUUSD": [60.0, 62.0], "USDX": [30.0, 32.0]})
        fake_ak = MagicMock()
        fake_ak.macro_fx_sentiment.return_value = raw
        with patch.dict(sys.modules, {"akshare": fake_ak}):
            r = self.m.fetch_one_day("20261207")
        assert r["xauusd"] == 61.0
        assert r["usdx"] == 31.0
        assert "error" not in r

    def test_fetch_one_day_error_registered(self):
        """上游异常时返回带 error 的登记项，不抛出中断整批。"""
        fake_ak = MagicMock()
        fake_ak.macro_fx_sentiment.side_effect = KeyError("data")
        with patch.dict(sys.modules, {"akshare": fake_ak}):
            r = self.m.fetch_one_day("20250101")
        assert "error" in r
        assert "KeyError" in r["error"]


class TestLoadFxSentimentFromDb:
    """渲染层 DB 优先读取逻辑。"""

    def setup_method(self):
        from tabs.gold_components.international_comparison import load_fx_sentiment_from_db
        self.fn = load_fx_sentiment_from_db

    def test_pivot_long_to_wide(self):
        long = pd.DataFrame({
            "date": ["2026-12-07", "2026-12-07", "2026-12-08", "2026-12-08"],
            "indicator_code": ["FX_XAUUSD_SENTIMENT", "FX_USDX_SENTIMENT"] * 2,
            "value": [60.8, 29.1, 61.2, 28.5],
        })
        conn = MagicMock()
        with patch("data_loader.get_db_connection", return_value=conn), \
             patch("pandas.read_sql_query", return_value=long):
            wide = self.fn()
        assert list(wide.columns) == ["date", "xauusd_sentiment", "usdx_sentiment"]
        assert len(wide) == 2
        assert wide["xauusd_sentiment"].iloc[0] == pytest.approx(60.8)
        assert wide["usdx_sentiment"].iloc[1] == pytest.approx(28.5)
        assert wide["date"].iloc[0] == pd.Timestamp("2026-12-07")

    def test_missing_column_filled_nan(self):
        """库内只有 XAUUSD 时，USDX 列补 NaN，不缺列。"""
        long = pd.DataFrame({
            "date": ["2026-12-07"],
            "indicator_code": ["FX_XAUUSD_SENTIMENT"],
            "value": [60.8],
        })
        conn = MagicMock()
        with patch("data_loader.get_db_connection", return_value=conn), \
             patch("pandas.read_sql_query", return_value=long):
            wide = self.fn()
        assert "usdx_sentiment" in wide.columns
        assert pd.isna(wide["usdx_sentiment"].iloc[0])

    def test_empty_db_returns_empty(self):
        conn = MagicMock()
        with patch("data_loader.get_db_connection", return_value=conn), \
             patch("pandas.read_sql_query", return_value=pd.DataFrame()):
            wide = self.fn()
        assert wide.empty

    def test_db_error_returns_empty_not_raise(self):
        with patch("data_loader.get_db_connection", side_effect=Exception("db down")):
            wide = self.fn()
        assert wide.empty


class TestFetchFxSentimentScheduled:
    """每日调度入口 macro_daily.fetch_fx_sentiment（src 层，不依赖 scripts）。"""

    def test_fetch_returns_records_structure(self, monkeypatch):
        import pandas as pd
        from src.data_sources import macro_daily

        mock_df = pd.DataFrame({"XAUUSD": [60.0, 62.0], "USDX": [30.0, 32.0]})
        calls = {"n": 0}

        def fake(start_date, end_date):
            calls["n"] += 1
            return mock_df

        monkeypatch.setattr("akshare.macro_fx_sentiment", fake)
        result = macro_daily.fetch_fx_sentiment(days=5, workers=2)
        assert isinstance(result, list)
        assert calls["n"] > 0
        codes = {r["indicator_code"] for r in result}
        assert codes == {"FX_XAUUSD_SENTIMENT", "FX_USDX_SENTIMENT"}
        assert all(r["source"] == "JIN10_FX_SENTIMENT" for r in result)

    def test_fetch_failure_not_silent(self, monkeypatch, caplog):
        import logging
        from src.data_sources import macro_daily

        def fake(start_date, end_date):
            raise KeyError("data")

        monkeypatch.setattr("akshare.macro_fx_sentiment", fake)
        with caplog.at_level(logging.INFO, logger="src.data_sources.macro_daily"):
            result = macro_daily.fetch_fx_sentiment(days=5, workers=2)
        assert result == []
        # 失败被登记进日志（不再静默吞）
        assert any("失败" in rec.message for rec in caplog.records)

    def test_fx_sentiment_is_in_sentiment_fetchers(self, monkeypatch):
        """fetch_all_macro_daily 必须包含 FX_SENTIMENT 采集任务。"""
        import inspect
        from src.data_sources import macro_daily

        src = inspect.getsource(macro_daily.fetch_all_macro_daily)
        assert "FX_SENTIMENT" in src
        assert "fetch_fx_sentiment" in src
