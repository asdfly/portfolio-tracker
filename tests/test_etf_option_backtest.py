"""ETF 认沽对冲历史模拟引擎（Tier B）CI 回归

守护铁律：
- 零预算 / 零保护 / 零 Delta 档严格等价未对冲基线；
- 无未来函数（截断未来数据后历史输出不变）；
- 决策日 < 执行日，按执行日开盘价成交并留痕；
- 到期现金流守恒与赔付公式；
- 指标口径与 src/analysis/backtest.py 同源（ddof=1、扣 Rf 2.5%、年化天数口径）；
- 导出口径标注齐全（price_tier / vrpr / cost_assumption / calendar_degraded）。
"""
import sys
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_DIR))

from src.analysis.backtest import StrategyBacktester
from src.analysis.etf_option_backtest import (
    HedgeBacktestParams,
    compute_nav_metrics,
    diagnose_snapshots,
    export_rows,
    next_roll_expiry,
    round_strike,
    run_hedge_backtest,
    run_sensitivity,
)
from src.analysis.etf_option_pricing import option_expiry_date
from src.utils.trading_calendar import is_trading_day


# ---------------------------------------------------------------------------
# 合成数据夹具（不依赖生产库）
# ---------------------------------------------------------------------------
def _make_synthetic_data(n_days: int = 140, crash: bool = True, seed: int = 7):
    rng = np.random.default_rng(seed)
    rets = rng.normal(0, 0.012, n_days)
    if crash:
        rets[24:29] = -0.04          # 约 5 日累计 -18%，制造到期实值赔付
    prices = 3.0 * np.cumprod(1.0 + rets)
    dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2019-01-02", periods=n_days)]
    close = pd.DataFrame({"510300": prices}, index=dates)
    # 开盘价与收盘价有意略微不同，验证成交用开盘价
    open_px = close * 1.001
    qty = 1_000_000.0
    snap = pd.DataFrame({
        "date": dates,
        "code": "510300",
        "name": "沪深300ETF华泰柏瑞",
        "quantity": qty,
        "current_price": prices,
        "market_value": prices * qty,
    })
    data = {
        "close_panel": close,
        "open_panel": open_px,
        "nav_panel": pd.DataFrame(),
        "snapshots": snap,
        "void_set": set(),
    }
    data["snapshot_guard"] = diagnose_snapshots(snap, close.index, set())
    return data


BASE = HedgeBacktestParams(
    start="2019-01-02", end=None, protection_pct=5.0, target_delta_ratio=80.0,
    budget_pct=10.0, vrpr=0.02, cost_rate=0.002, min_cost_per_trade=5.0,
    min_corr=0.60, min_obs=60, is_end="2019-07-01",
)


# ---------------------------------------------------------------------------
# 基础数学与日历
# ---------------------------------------------------------------------------
class TestPricingHelpers:
    def test_round_strike_grid(self):
        assert round_strike(3.606, 3.8) == 3.6          # 3~5 元档 0.10 间距
        assert round_strike(1.225, 1.3) == 1.2          # <3 元档 0.05，正好同距取低
        assert round_strike(1.226, 1.3) == 1.25         # 更近 1.25
        assert round_strike(6.30, 7.0) == 6.25           # 5~10 元档 0.25
        assert round_strike(20.3, 22.0) == 20.0          # >15 元档 1.00

    def test_expiry_uses_holiday_calendar(self):
        """2023-01 第 4 个周三是 01-25（春节休市）→ 顺延至 01-30；旧退化日历会错判。"""
        assert option_expiry_date(2023, 1) == date(2023, 1, 30)

    def test_next_roll_expiry_after_decision(self):
        d = date(2019, 1, 30)
        exp = next_roll_expiry(d)
        assert exp > d
        assert (exp - d).days >= 7
        assert is_trading_day(exp)
        assert exp.weekday() == 2  # 周三（第 4 个周三，无节假日顺延时）


class TestMetricCaliber:
    def test_matches_backtest_engine_caliber(self):
        vals = pd.Series([100.0, 101.2, 99.8, 103.5, 105.0, 104.1, 108.3])
        mine = compute_nav_metrics(vals)
        ref = StrategyBacktester(None)._compute_metrics(vals, None, vals.iloc[0])
        # 引擎输出保留 4 位小数
        assert mine["total_return_pct"] == pytest.approx(ref["total_return"], abs=1e-3)
        assert mine["annualized_return_pct"] == pytest.approx(ref["annualized_return"], abs=1e-3)
        assert mine["volatility_pct"] == pytest.approx(ref["volatility"], abs=1e-3)
        assert mine["sharpe_ratio"] == pytest.approx(ref["sharpe_ratio"], abs=1e-3)
        assert mine["max_drawdown_pct"] == pytest.approx(ref["max_drawdown"], abs=1e-3)
        assert mine["calmar_ratio"] == pytest.approx(ref["calmar_ratio"], abs=1e-3)


# ---------------------------------------------------------------------------
# 配额为零 ⇒ 严格等价未对冲
# ---------------------------------------------------------------------------
class TestZeroAllocationInvariance:
    @pytest.mark.parametrize("override", [
        {"budget_pct": 0.0},
        {"protection_pct": 0.0},
        {"target_delta_ratio": 0.0},
    ])
    def test_zero_alloc_equals_unhedged(self, override):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, replace(BASE, **override))
        s = res["series"]
        assert s["hedged"] == s["unhedged"]
        assert all(abs(c) < 1e-9 for c in s["cash"])
        assert all(abs(v) < 1e-9 for v in s["option_mv"])
        assert res["trades"] == []
        assert res["settlements"] == []
        assert res["metrics"]["delta"]["net_contribution_amount"] == 0.0


# ---------------------------------------------------------------------------
# 无未来函数 & 执行时序
# ---------------------------------------------------------------------------
class TestNoLookahead:
    def test_truncation_invariance(self):
        data = _make_synthetic_data(n_days=140)
        full = run_hedge_backtest(data, BASE)
        cut = 90
        cut_date = full["series"]["dates"][cut]
        trunc = {
            "close_panel": data["close_panel"].loc[:cut_date],
            "open_panel": data["open_panel"].loc[:cut_date],
            "nav_panel": pd.DataFrame(),
            "snapshots": data["snapshots"][data["snapshots"]["date"] <= cut_date].copy(),
            "void_set": set(),
        }
        trunc["snapshot_guard"] = diagnose_snapshots(trunc["snapshots"], trunc["close_panel"].index, set())
        res_t = run_hedge_backtest(trunc, replace(BASE, end=cut_date))
        n = len(res_t["series"]["dates"])
        assert n == cut + 1
        for key in ("unhedged", "hedged", "cash", "option_mv"):
            assert res_t["series"][key] == pytest.approx(full["series"][key][:n], abs=1e-6)
        # 交易记录也只依赖 <= cut_date 的决策
        t_full = [t for t in full["trades"] if t.get("exec_date", "") <= cut_date]
        assert len(t_full) == len(res_t["trades"])

    def test_execution_day_after_decision_and_open_basis(self):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, BASE)
        opened = [t for t in res["trades"] if t.get("status") == "opened"]
        assert opened
        for t in opened:
            assert t["exec_date"] > t["decision_date"]
            assert t["exec_basis"] in ("exec_open", "exec_close(open_missing)")
        # 默认合成数据有开盘价 → 必须使用开盘价
        assert all(t["exec_basis"] == "exec_open" for t in opened)
        # 成交价 = 执行日开盘价（trades 中保留 6 位小数）
        for t in opened:
            assert t["spot_price"] == pytest.approx(float(data["open_panel"].at[t["exec_date"], "510300"]), abs=1e-5)


# ---------------------------------------------------------------------------
# 现金流与到期结算守恒
# ---------------------------------------------------------------------------
class TestCashflowConservation:
    def test_nav_identity_all_days(self):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, BASE)
        s = res["series"]
        for u, h, c, o in zip(s["unhedged"], s["hedged"], s["cash"], s["option_mv"]):
            assert h == pytest.approx(u + c + o, abs=0.02)

    def test_first_entry_cash_equals_premium_plus_cost(self):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, BASE)
        opened = [t for t in res["trades"] if t.get("status") == "opened"]
        first_exec = opened[0]["exec_date"]
        idx = res["series"]["dates"].index(first_exec)
        prem = sum(float(t["premium"]) + float(t["cost"]) for t in opened if t["exec_date"] == first_exec)
        assert prem > 0
        assert res["series"]["cash"][idx] == pytest.approx(-prem, abs=1.0)

    def test_settlement_payoff_formula_and_net(self):
        data = _make_synthetic_data(crash=True)
        res = run_hedge_backtest(data, BASE)
        assert res["settlements"], "应至少有一期到期结算"
        for s in res["settlements"]:
            intrinsic = max(float(s["strike"]) - float(s["spot_at_expiry"]), 0.0)
            expect = intrinsic * int(s["contracts"]) * 10_000
            tol = int(s["contracts"]) * 10_000 * 1e-6 + 0.05
            assert float(s["payoff"]) == pytest.approx(expect, abs=tol)
            assert float(s["net"]) == pytest.approx(
                float(s["payoff"]) - float(s["premium_paid"]) - float(s["cost"]), abs=0.02)
        # 合成数据含 -18% 崩盘 → 至少一次实值赔付
        assert sum(1 for s in res["settlements"] if float(s["payoff"]) > 0) >= 1
        st = res["metrics"]["option_stats"]
        assert st["hit_rate_pct"] == pytest.approx(st["n_hits"] / st["n_settlements"] * 100.0, abs=0.01)


# ---------------------------------------------------------------------------
# 快照守卫与口径标注
# ---------------------------------------------------------------------------
class TestSnapshotGuard:
    def test_flags_non_trading_and_frozen_days(self):
        dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2020-01-06", periods=6)]
        # dates: 01-06..01-10, 01-13(周一)
        rows = []
        for i, d in enumerate(dates[:-1]):
            for k, code in enumerate(("510300", "510500", "512100")):
                px = 4.0 + i * 0.01 + k * 0.5
                rows.append({"date": d, "code": code, "name": code,
                             "quantity": 1000, "current_price": px, "market_value": px * 1000})
        # 构造复制日：最后一个交易日（01-13）与上一日逐值相同（应被剔除）
        dup_day = dates[-1]
        last_day_rows = [r for r in rows if r["date"] == dates[-2]]
        for r in last_day_rows:
            rows.append({**r, "date": dup_day})
        # 非交易日（周六 01-11）快照（节假日冻结写行）
        for r in last_day_rows:
            rows.append({**r, "date": "2020-01-11"})
        snap = pd.DataFrame(rows)
        guard = diagnose_snapshots(snap, dates, set())
        assert "2020-01-11" in guard["non_trading_dates"]
        assert dup_day in guard["frozen_dates"]
        assert dup_day not in guard["valid_dates"]
        assert "2020-01-11" not in guard["valid_dates"]


class TestLabelsAndExport:
    def test_meta_and_export_labels(self):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, BASE)
        meta = res["meta"]
        assert meta["price_tier"] == "B"
        assert meta["vrpr_assumption"] == 0.02
        assert "cost_assumption" in meta and "0.20%" in meta["cost_assumption"]
        assert meta["calendar_degraded"] is False
        assert meta["unverifiable_items"]
        rows = export_rows(res)
        assert {r["period"] for r in rows} >= {"full", "IS", "OOS"}
        for r in rows:
            assert r["price_tier"] == "B"
            assert r["vrpr_pct"] == 2.0
            assert r["sample_start"] <= r["sample_end"]
            assert "calendar_degraded" in r

    def test_calendar_degraded_for_pre_2018(self):
        data = _make_synthetic_data()
        # 把日期整体平移到 2017-12（日历未覆盖）
        shift = pd.Timestamp("2017-12-01")
        dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range(shift, periods=len(data["close_panel"]))]
        remap = dict(zip(data["close_panel"].index, dates))
        data2 = {
            "close_panel": data["close_panel"].rename(index=remap),
            "open_panel": data["open_panel"].rename(index=remap),
            "nav_panel": pd.DataFrame(),
            "snapshots": data["snapshots"].assign(date=lambda df: df["date"].map(remap)),
            "void_set": set(),
        }
        data2["snapshot_guard"] = diagnose_snapshots(data2["snapshots"], data2["close_panel"].index, set())
        res = run_hedge_backtest(data2, replace(BASE, start=dates[0], end=dates[-1]))
        assert res["meta"]["calendar_degraded"] is True
        assert 2017 in res["meta"]["calendar_uncovered_years"]


# ---------------------------------------------------------------------------
# 结构性输出与敏感性
# ---------------------------------------------------------------------------
class TestStructureAndSensitivity:
    def test_required_sections_and_is_oos(self):
        data = _make_synthetic_data()
        res = run_hedge_backtest(data, BASE)
        for key in ("meta", "series", "metrics", "metrics_by_period", "by_year",
                    "by_regime", "stress_events", "trades", "settlements",
                    "coverage_by_round", "executability"):
            assert key in res
        assert "IS" in res["metrics_by_period"] and "OOS" in res["metrics_by_period"]
        assert res["metrics_by_period"]["IS"]["n_days"] < res["metrics_by_period"]["full"]["n_days"]
        # 分年度表与年度覆盖率
        assert isinstance(res["by_year"], list) and res["by_year"]
        assert isinstance(res["stress_events"]["worst_days"], list)
        assert len(res["stress_events"]["worst_days"]) >= 1
        assert res["executability"]["n_rounds"] >= 1
        assert 0 <= res["coverage_by_round"][0]["coverage_pct"] <= 100

    def test_sensitivity_grid_rows_and_vrpr_cost_monotonic(self):
        data = _make_synthetic_data()
        grid = {"protection_pct": (5.0,), "vrpr": (0.0, 0.02, 0.05)}
        rows = run_sensitivity(data, BASE, grid)
        assert len(rows) == 3
        costs = [r["annualized_cost_pct"] for r in rows]
        assert costs[0] <= costs[1] <= costs[2]
        assert all("net_contribution_pct" in r for r in rows)


class TestTab19HistoryBlockSmoke:
    """Tab19 ⑤ 历史模拟区块在已有结果时渲染不崩（独立 mock，避免污染其他测试）"""

    def test_render_history_block_with_result(self, monkeypatch):
        from unittest.mock import MagicMock

        fake_res = run_hedge_backtest(_make_synthetic_data(), BASE)
        mock_st = MagicMock()
        mock_st.session_state = {"hist_result": fake_res}
        mock_st.columns = lambda n: [MagicMock() for _ in range(n if isinstance(n, int) else len(n))]
        mock_st.expander = MagicMock(return_value=MagicMock())
        mock_st.cache_data = lambda *a, **kw: (lambda f: f)
        mock_st.selectbox = lambda label, options, index=0, **kw: options[index]
        mock_st.button = MagicMock(return_value=False)
        monkeypatch.setitem(sys.modules, "streamlit", mock_st)

        import tabs as tabs_pkg

        prev_mods = {k: v for k, v in sys.modules.items() if k.startswith("tabs.tab19")}
        for k in prev_mods:
            del sys.modules[k]
        prev_attr = getattr(tabs_pkg, "tab19_etf_option_hedge", None)
        if hasattr(tabs_pkg, "tab19_etf_option_hedge"):
            delattr(tabs_pkg, "tab19_etf_option_hedge")
        try:
            from tabs import tab19_etf_option_hedge as tab
            fake_chart = MagicMock()
            monkeypatch.setattr(tab, "render_chart", fake_chart)
            tab._render_history_block(5.0, 80.0, 10.0, False, 0.60)
        finally:
            # 还原 sys.modules 与包属性，避免把绑定到本用例 mock st 的模块留给后续用例
            # （test_etf_option_hedge::test_tab19_render_smoke 依赖 from tabs import 拿到新模块）
            for k in [k for k in sys.modules if k.startswith("tabs.tab19")]:
                del sys.modules[k]
            sys.modules.update(prev_mods)
            if prev_attr is not None:
                setattr(tabs_pkg, "tab19_etf_option_hedge", prev_attr)
            elif hasattr(tabs_pkg, "tab19_etf_option_hedge"):
                delattr(tabs_pkg, "tab19_etf_option_hedge")
        assert fake_chart.called
        assert mock_st.dataframe.called
        assert mock_st.download_button.called
        assert mock_st.warning.called
