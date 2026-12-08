"""黄金季节性分析：数据充足性告警 + SGE 全量回填护栏单元测试。"""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)


class TestDataSufficiencyNotice:
    """seasonality.data_sufficiency_notice 的纯函数分支。"""

    def setup_method(self):
        from tabs.gold_components.seasonality import data_sufficiency_notice
        self.fn = data_sufficiency_notice

    def test_all_years_no_notice(self):
        assert self.fn(2, 23, 0) is None

    def test_sufficient_5y_no_notice(self):
        assert self.fn(10, 114, 5) is None

    def test_insufficient_2y_for_5y_warns(self):
        msg = self.fn(2, 23, 5)
        assert msg is not None
        assert "数据不足" in msg
        assert "5年" in msg and "2 个年份" in msg and "23" in msg
        assert "仅供参考" in msg

    def test_15y_exceeds_upstream_cap(self):
        msg = self.fn(10, 114, 15)
        assert msg is not None
        assert "超过上游" in msg and "15年" in msg and "10 年" in msg

    def test_cap_override(self):
        msg = self.fn(8, 90, 10, upstream_max_years=5)
        assert "超过上游" in msg

    def test_exact_boundary_no_notice(self):
        assert self.fn(5, 54, 5) is None


class TestRenderSeasonalityWarning:
    """验证 render_seasonality 在数据不足时确实调用 st.warning。"""

    def test_warning_emitted_when_data_short(self):
        import streamlit as st
        from tabs.gold_components import seasonality

        # 构造仅 2 年 / 23 个月度样本的数据（复刻 DB 现状）
        idx = pd.to_datetime(["2025-01-31", "2025-02-28"] + [f"2025-{m:02d}-28" for m in range(3, 13)]
                             + [f"2026-{m:02d}-28" for m in range(1, 12)])
        df = pd.DataFrame({"date": idx, "close": [100 + i for i in range(len(idx))]})

        with patch.object(seasonality, "fetch_sge_hist", return_value=df), \
             patch.object(st, "selectbox", side_effect=["Au99.99", "5年"]), \
             patch.object(st, "warning") as w, \
             patch.object(seasonality, "render_chart"):
            seasonality.render_seasonality()

        assert w.called
        joined = " ".join(str(c.args[0]) for c in w.call_args_list if c.args)
        assert "数据不足" in joined and "2 个年份" in joined


class TestBackfillGuard:
    """回填脚本写入前护栏：异常缩短数据必须拒绝，绝不覆盖健康数据。"""

    def setup_method(self):
        from scripts.backfill.backfill_sge_hist import _guard, _normalize, MIN_ROWS

        self.guard = _guard
        self.normalize = _normalize
        self.min_rows = MIN_ROWS

    def test_normalize_maps_akshare_columns(self):
        raw = pd.DataFrame({
            "日期": ["2020-01-02", "2020-01-03"],
            "开盘价": [100, 101], "最高价": [102, 103],
            "最低价": [99, 100], "收盘价": [101, 102], "成交量": [1000, 1100],
        })
        out = self.normalize(raw, "Au99.99")
        assert list(out.columns) == ["date", "symbol", "open", "high", "low", "close", "volume"]
        assert out["symbol"].eq("Au99.99").all()
        assert out["close"].notna().all()

    def test_guard_rejects_short_history(self):
        df = pd.DataFrame({
            "date": pd.date_range("2025-01-01", periods=100).strftime("%Y-%m-%d"),
            "symbol": "Au99.99", "close": [100.0] * 100,
            "open": [100.0] * 100, "high": [101.0] * 100,
            "low": [99.0] * 100, "volume": [1.0] * 100,
        })
        reason = self.guard(df, "Au99.99")
        assert reason is not None
        assert "行数仅" in reason

    def test_guard_rejects_low_close_fill(self):
        n = self.min_rows + 10
        df = pd.DataFrame({
            "date": pd.date_range("2016-01-01", periods=n).strftime("%Y-%m-%d"),
            "symbol": "Au99.99", "close": [100.0] * n,
            "open": [None] * n, "high": [None] * n, "low": [None] * n, "volume": [None] * n,
        })
        df.loc[10:, "close"] = None  # 仅 10 行非空
        reason = self.guard(df, "Au99.99")
        assert reason is not None
        assert "close 非空率" in reason

    def test_guard_accepts_full_history(self):
        n = 2400
        df = pd.DataFrame({
            "date": pd.date_range("2016-12-19", periods=n).strftime("%Y-%m-%d"),
            "symbol": "Au99.99", "close": [100.0] * n,
            "open": [100.0] * n, "high": [101.0] * n,
            "low": [99.0] * n, "volume": [1.0] * n,
        })
        assert self.guard(df, "Au99.99") is None


class TestSummaryMetricColor:
    """摘要区红涨绿跌着色：delta 带符号 + delta_color='inverse'。"""

    def _render_with(self, monthly):
        """用注入的 monthly 跑 render_seasonality，返回三个 column 的 metric 调用。"""
        import streamlit as st
        from tabs.gold_components import seasonality

        sge_df = pd.DataFrame({"date": pd.date_range("2016-01-01", periods=50),
                               "close": range(50)})
        cols = [MagicMock() for _ in range(3)]
        with patch.object(seasonality, "fetch_sge_hist", return_value=sge_df), \
             patch.object(seasonality, "calc_monthly_returns", return_value=monthly), \
             patch.object(st, "selectbox", side_effect=["Au99.99", "全部"]), \
             patch.object(st, "columns", return_value=cols), \
             patch.object(st, "warning"), patch.object(st, "markdown"), \
             patch.object(st, "caption"), \
             patch.object(seasonality, "render_chart"):
            seasonality.render_seasonality()
        return [c.metric.call_args for c in cols]

    def test_positive_month_red_negative_green(self):
        # 确定性构造：10 年，1 月平均 +5%，11 月平均 -3%
        rows = []
        for y in range(2016, 2026):
            for m in range(1, 13):
                r = 0.05 if m == 1 else (-0.03 if m == 11 else 0.001)
                rows.append({"year": y, "month": m, "monthly_return": r})
        monthly = pd.DataFrame(rows)

        calls = self._render_with(monthly)
        # 三个 card 参数：(label, value, delta), kwargs{delta_color}
        strongest = calls[0]  # 最强月份=1月, +5%
        weakest = calls[1]    # 最弱月份=11月, -3%
        prob = calls[2]       # 上涨概率, 中性

        assert strongest.args[0] == "最强月份"
        assert strongest.args[1] == "1月"
        assert strongest.args[2].startswith("+"), f"最强月 delta 须带+号: {strongest.args[2]}"
        assert strongest.kwargs["delta_color"] == "inverse"

        assert weakest.args[0] == "最弱月份"
        assert weakest.args[1] == "11月"
        assert weakest.args[2].startswith("-"), f"最弱月 delta 须带-号: {weakest.args[2]}"
        assert weakest.kwargs["delta_color"] == "inverse"

        assert prob.args[0] == "上涨概率最高"
        assert prob.kwargs["delta_color"] == "off", "概率非涨跌方向，须中性不着色"

    def test_no_old_average_prefix(self):
        """确保不再出现旧写法 '平均 X%'（不带符号 Streamlit 无法着色）。"""
        rows = []
        for y in range(2016, 2026):
            for m in range(1, 13):
                rows.append({"year": y, "month": m,
                             "monthly_return": 0.05 if m == 1 else (-0.03 if m == 11 else 0.001)})
        calls = self._render_with(pd.DataFrame(rows))
        for c in calls:
            assert "平均" not in str(c.args[2]), f"delta 不应含'平均'前缀: {c.args[2]}"
