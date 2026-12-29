"""V1 回测口径修复的 CI 不变量（2026-12-28）。

锁定三项语义，防止未来回归：
1. 买入持有基线为「漂移权重」（期初按权重买入、期间零调仓），非固定权重复利；
2. 期初建仓成本对所有策略对称计入，零调仓档超额严格为 0；
3. 所有策略 Sharpe 统一扣无风险利率、波动率用组合净值 ddof=1。
"""
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_DIR))

from config.settings import RISK_FREE_RATE, TRADING_DAYS_PER_YEAR
from src.analysis.backtest import StrategyBacktester


@pytest.fixture
def conn():
    return sqlite3.connect(":memory:")


@pytest.fixture
def diverging_prices():
    """两资产显著分化：用于区分漂移权重与固定权重复利"""
    dates = pd.date_range("2024-01-02", periods=120, freq="B")
    a = 100 * np.exp(np.linspace(0, np.log(1.60), len(dates)))
    b = 100 * np.exp(np.linspace(0, np.log(0.60), len(dates)))
    return pd.DataFrame({"A": a, "B": b}, index=dates)


class TestBuyAndHoldDriftWeights:
    def test_final_value_matches_drift_weight_formula(self, conn, diverging_prices):
        """期初按权重买入持有：V_end = (V0 - entry_cost) * Σ w_i * Π(1 + r_i,t)

        收益率序列由 pct_change().dropna() 产生，累积乘积望远镜相消为 P_end / P_0；
        每日漂移（含首日）是该恒等式成立的必要条件。
        """
        bt = StrategyBacktester(conn)
        w = {"A": 0.6, "B": 0.4}
        r = bt.backtest_buy_and_hold(diverging_prices, w, initial_value=100000)
        entry_cost = bt._entry_cost(100000)
        expected = (100000 - entry_cost) * sum(
            wi * diverging_prices[c].iloc[-1] / diverging_prices[c].iloc[0]
            for c, wi in w.items())
        assert abs(r.final_value - expected) < 1e-6

    def test_differs_from_constant_weight_compounding(self, conn, diverging_prices):
        """分化行情下，漂移权重净值不得退化为固定权重逐日复利"""
        bt = StrategyBacktester(conn, commission_rate=0, slippage_rate=0, min_commission=0)
        w = {"A": 0.6, "B": 0.4}
        r = bt.backtest_buy_and_hold(diverging_prices, w, initial_value=100000)
        rets = diverging_prices.pct_change().dropna()
        fixed_weight_value = 100000 * (1 + (rets * pd.Series(w)).sum(axis=1)).prod()
        assert abs(r.final_value - fixed_weight_value) > 100.0

    def test_weights_normalization_defensive(self, conn, diverging_prices):
        """输入权重未归一化时，与归一化权重结果一致"""
        bt = StrategyBacktester(conn)
        r_raw = bt.backtest_buy_and_hold(diverging_prices, {"A": 60, "B": 40})
        r_norm = bt.backtest_buy_and_hold(diverging_prices, {"A": 0.6, "B": 0.4})
        assert abs(r_raw.final_value - r_norm.final_value) < 1e-6


class TestZeroRebalanceInvariant:
    @pytest.mark.parametrize("cost_kwargs", [
        {},
        {"commission_rate": 0.0, "slippage_rate": 0.0, "min_commission": 0.0},
    ])
    def test_no_rebalance_excess_is_exactly_zero(self, conn, diverging_prices, cost_kwargs):
        """CI 不变量：永不触发的阈值档与买入持有基线逐日净值、收益与指标严格一致"""
        bt = StrategyBacktester(conn, **cost_kwargs)
        w = {"A": 0.5, "B": 0.5}
        base = bt.backtest_buy_and_hold(diverging_prices, w)
        # threshold=1.0 ⇒ 权重偏离绝不可能 >100%
        no_rebal = bt.backtest_threshold_rebalance(diverging_prices, w, threshold=1.0)
        assert no_rebal.rebalance_count == 0
        assert no_rebal.turnover == 0
        assert abs(base.annualized_return - no_rebal.annualized_return) < 1e-9
        assert abs(base.sharpe_ratio - no_rebal.sharpe_ratio) < 1e-9
        assert abs(base.max_drawdown - no_rebal.max_drawdown) < 1e-9
        assert abs(base.final_value - no_rebal.final_value) < 1e-6
        assert abs(base.cost_paid - no_rebal.cost_paid) < 1e-9
        np.testing.assert_allclose(
            base.daily_values["value"].to_numpy(),
            no_rebal.daily_values["value"].to_numpy(),
            rtol=1e-12, atol=1e-8)

    def test_entry_cost_symmetric_across_strategies(self, conn, diverging_prices):
        """期初建仓成本对称计入：基线/定期/阈值首笔成本一致"""
        bt = StrategyBacktester(conn)
        w = {"A": 0.5, "B": 0.5}
        base = bt.backtest_buy_and_hold(diverging_prices, w)
        per = bt.backtest_periodic_rebalance(diverging_prices, w, rebalance_days=20)
        th = bt.backtest_threshold_rebalance(diverging_prices, w, threshold=0.05)
        assert abs(base.cost_paid - bt._entry_cost(100000)) < 1e-9
        assert per.cost_paid >= base.cost_paid
        assert th.cost_paid >= base.cost_paid

    def test_costless_final_value_equals_gross_drift_formula(self, conn, diverging_prices):
        """零成本参数下，期末净值严格等于无摩擦漂移买入持有理论值"""
        bt = StrategyBacktester(conn, commission_rate=0, slippage_rate=0, min_commission=0)
        w = {"A": 0.5, "B": 0.5}
        r = bt.backtest_buy_and_hold(diverging_prices, w)
        expected = 100000 * sum(
            wi * diverging_prices[c].iloc[-1] / diverging_prices[c].iloc[0]
            for c, wi in w.items())
        assert r.cost_paid == 0
        assert abs(r.final_value - expected) < 1e-6


class TestUnifiedSharpeCaliber:
    def test_buy_and_hold_sharpe_matches_metrics_formula(self, conn, diverging_prices):
        """Sharpe=(年化-无风险利率)/组合净值波动率，且波动率 ddof=1"""
        bt = StrategyBacktester(conn)
        r = bt.backtest_buy_and_hold(diverging_prices, {"A": 0.5, "B": 0.5})
        expected_sharpe = (r.annualized_return - RISK_FREE_RATE * 100) / r.volatility
        assert abs(r.sharpe_ratio - expected_sharpe) < 1e-9
        expected_vol = (r.daily_values["value"].pct_change().std(ddof=1)
                        * np.sqrt(TRADING_DAYS_PER_YEAR) * 100)
        assert abs(r.volatility - expected_vol) < 1e-9
        # 确认已扣无风险利率，而非旧式 sharpe=annualized/vol
        assert abs(r.sharpe_ratio - r.annualized_return / r.volatility) > 1e-3

    def test_buy_and_hold_metrics_equal_compute_metrics(self, conn, diverging_prices):
        """基线指标与统一指标函数逐项一致"""
        bt = StrategyBacktester(conn)
        r = bt.backtest_buy_and_hold(diverging_prices, {"A": 0.5, "B": 0.5})
        m = bt._compute_metrics(r.daily_values["value"],
                                bt.calculate_returns(diverging_prices), 100000)
        for key in ("total_return", "annualized_return", "volatility",
                    "sharpe_ratio", "max_drawdown", "calmar_ratio"):
            assert abs(getattr(r, key) - m[key]) < 1e-9


class TestFundNavFallbackPriority:
    """场外基金真实净值优先于未复权快照价，且不污染 ETF 行情表"""

    def _seed(self, conn, with_nav_table=True):
        conn.execute("CREATE TABLE etf_price_history(date TEXT, code TEXT, adj_close REAL, source TEXT)")
        conn.execute("CREATE TABLE portfolio_snapshots(date TEXT, code TEXT, current_price REAL)")
        if with_nav_table:
            conn.execute("CREATE TABLE fund_nav_history(date TEXT, code TEXT, nav REAL, source TEXT)")
        conn.executemany("INSERT INTO etf_price_history VALUES(?,?,?,?)",
                         [('2026-01-02', 'A', 10.0, 'em'), ('2026-01-03', 'A', 11.0, 'em')])
        conn.executemany("INSERT INTO portfolio_snapshots VALUES(?,?,?)",
                         [('2026-01-02', c, 99.0) for c in ('A', 'B', 'C')] +
                         [('2026-01-03', c, 99.0) for c in ('A', 'B', 'C')])
        if with_nav_table:
            conn.executemany("INSERT INTO fund_nav_history VALUES(?,?,?,?)",
                             [('2026-01-02', 'B', 2.0, 'akshare_fund_open_fund_info_em_cum'),
                              ('2026-01-03', 'B', 2.2, 'akshare_fund_open_fund_info_em_cum')])
        conn.commit()

    def test_nav_priority_over_snapshot(self, conn):
        self._seed(conn, with_nav_table=True)
        df = StrategyBacktester(conn).get_historical_data(['A', 'B', 'C'], '2026-01-02', '2026-01-03')
        assert df.loc['2026-01-03', 'A'] == 11.0
        assert df.loc['2026-01-03', 'B'] == 2.2   # 真实累计净值，非快照 99.0
        assert df.loc['2026-01-03', 'C'] == 99.0  # 无净值才回退快照

    def test_legacy_db_without_nav_table(self, conn):
        self._seed(conn, with_nav_table=False)
        df = StrategyBacktester(conn).get_historical_data(['A', 'B'], '2026-01-02', '2026-01-03')
        assert df.loc['2026-01-03', 'B'] == 99.0
