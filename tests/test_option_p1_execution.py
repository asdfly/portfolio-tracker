"""P1 执行保真度与口径分离 CI 回归

守护铁律：
- 口径分离：持仓映射/HV 用复权价(map_panel)，期权成交/盯市用未复权价(close/open_panel)；
- 默认参数与 Phase 0/1 行为严格一致（legacy / always / 无门控）；
- budget_greedy 受硬预算约束且不劣于 legacy 的取整损耗；
- Tier A 流动性门控与真实价门控拒绝开仓时不回退 Tier B；
- drawdown 触发在无回撤时零开仓、严格等价未对冲基线；
- 零配额严格等价在全部新执行模式下均成立。
"""
import sys
from dataclasses import replace
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).parent.parent
sys.path.insert(0, str(PROJECT_DIR))

from src.analysis.etf_option_backtest import (  # noqa: E402
    HedgeBacktestParams, VOLUME_SENTINEL_INT32_MAX, diagnose_snapshots,
    next_roll_expiry, round_strike, run_hedge_backtest,
)
from src.analysis.option_tier_a import _clean_volume  # noqa: E402

U = ("510300", "510500", "588000")
BASE = HedgeBacktestParams(
    start="2019-01-02", end="2019-06-30", is_end="2019-04-01",
    protection_pct=5.0, target_delta_ratio=80.0, budget_pct=1.0, vrpr=0.02,
)


def _make_multi(n_days: int = 140, crash: bool = True, uptrend: bool = False):
    rng = np.random.default_rng(11)
    common = rng.normal(0, 0.011, n_days)
    if uptrend:
        common += 0.004
        common[:10] = np.linspace(-0.02, 0.004, 10)
    elif crash:
        common[24:29] = -0.04
    px = {}
    for j, u in enumerate(U):
        px[u] = (3.0 + j * 1.5) * np.cumprod(1.0 + common + rng.normal(0, 0.002, n_days))
    dates = [d.strftime("%Y-%m-%d") for d in pd.bdate_range("2019-01-02", periods=n_days)]
    close = pd.DataFrame(px, index=dates)
    open_px = close * 1.001
    qty = 500_000.0
    snap = pd.concat([
        pd.DataFrame({
            "date": dates, "code": u, "name": u,
            "quantity": qty, "current_price": close[u].values,
            "market_value": close[u].values * qty,
        })
        for u in U
    ], ignore_index=True)
    return {
        "close_panel": close, "open_panel": open_px,
        "nav_panel": pd.DataFrame(), "snapshots": snap, "void_set": set(),
        "snapshot_guard": diagnose_snapshots(snap, close.index, set()),
    }


def _simple_iv_lookup(data, *, real_price=True, volume=100000.0, price_missing_u=None, zero_vol_u=None):
    lk = {}
    dates = [str(d) for d in data["close_panel"].index]
    for i, d in enumerate(dates[:-1]):
        ed = dates[i + 1]
        exp = next_roll_expiry(pd.Timestamp(ed).date())
        for u in U:
            S = float(data["open_panel"].at[ed, u])
            K = round_strike(S * 0.95, S)
            price = None if (u == price_missing_u or not real_price) else 0.08
            vol = 0.0 if u == zero_vol_u else volume
            lk[(ed, u, exp.isoformat())] = {"strikes": {K: {
                "contract_id": "X", "security_id": "10000001",
                "iv": 0.30, "official_delta": -0.25, "price": price, "volume": vol,
            }}}
    return lk


class TestDefaults:
    def test_p1_defaults_match_phase1(self):
        p = HedgeBacktestParams()
        assert p.execution_mode == "legacy"
        assert p.trigger_mode == "always"
        assert p.min_exec_volume is None
        assert p.require_real_price is False
        assert p.trigger_drawdown_pct == 10.0

    def test_invalid_modes_rejected(self):
        data = _make_multi(n_days=60)
        with pytest.raises(ValueError, match="execution_mode"):
            run_hedge_backtest(data, replace(BASE, execution_mode="bogus"))
        with pytest.raises(ValueError, match="trigger_mode"):
            run_hedge_backtest(data, replace(BASE, trigger_mode="bogus"))


class TestPriceSpaceSeparation:
    def test_mapping_uses_map_panel_and_trading_uses_close_panel(self):
        data = _make_multi()
        # 真实未复权价与 qfq 的差异是「逐日累积的分红除息跳变」而非常数缩放：
        # 对不同标的施加错开的多次断点，使滚动 60 日相关性显著坍塌。
        unadj_close = data["close_panel"].copy()
        for j, u in enumerate(U):
            for offset in range(20, 120, 20):
                unadj_close.loc[unadj_close.index[offset + j * 3:], u] *= 0.88
        unadj = dict(data)
        unadj["close_panel"] = unadj_close
        unadj["open_panel"] = unadj_close * 1.001
        # 不传 map_panel ⇒ 映射在未复权价空间，相关性被除息断点破坏
        res_bad = run_hedge_backtest(unadj, BASE)
        # 传入 qfq map_panel ⇒ 映射与 HV 恢复复权价，成交/结算仍用未复权价
        res_ok = run_hedge_backtest({**unadj, "map_panel": data["close_panel"]}, BASE)
        assert res_ok["meta"]["price_spaces"]["mapping_and_hv"].startswith("map_panel")
        assert res_bad["meta"]["price_spaces"]["mapping_and_hv"].startswith("close_panel")
        assert (res_ok["executability"]["avg_coverage_pct"]
                > res_bad["executability"]["avg_coverage_pct"] + 20.0)
        # 成交价必须取自未复权 open_panel，而非 map_panel
        opened = [t for t in res_ok["trades"] if t["status"] == "opened"]
        assert opened
        first = opened[0]
        assert np.isclose(first["spot_price"],
                          float(unadj["open_panel"].at[first["exec_date"], first["underlying"]]))


class TestBudgetGreedy:
    def test_budget_hard_cap_and_no_worse_rounding_loss(self):
        data = _make_multi()
        tight = replace(BASE, budget_pct=0.05)
        legacy = run_hedge_backtest(data, tight)
        greedy = run_hedge_backtest(data, replace(tight, execution_mode="budget_greedy"))
        assert greedy["meta"]["execution_mode"] == "budget_greedy"
        assert legacy["meta"]["execution_mode"] == "legacy"
        assert greedy["executability"]["n_opened_legs"] > 0
        # 逐期权利金不超过当期预算（预算基数 = 前一日未对冲净值）
        nav = pd.Series(legacy["series"]["unhedged"], index=legacy["series"]["dates"])
        by_round = {}
        for t in greedy["trades"]:
            if t.get("status") == "opened":
                by_round[t["round"]] = by_round.get(t["round"], 0.0) + float(t["premium"])
        for rnd, prem in by_round.items():
            exec_d = next(t["exec_date"] for t in greedy["trades"] if t["round"] == rnd and t.get("status") == "opened")
            # 预算基数 = 决策日（执行日的前一交易日）未对冲净值
            base_d = nav.loc[:exec_d].index[-2]
            cap = float(nav.loc[base_d]) * tight.budget_pct / 100.0
            assert prem <= cap + 1e-2
        # 贪心的实际 Delta 覆盖不低于 legacy（等比 floor 会双重取整）
        def _covered(res):
            return sum(int(t["contracts"]) * float(t["per_contract_delta_cny"])
                       for t in res["trades"] if t.get("status") == "opened")
        assert _covered(greedy) >= _covered(legacy) * 0.999

    @pytest.mark.parametrize("mode", ["legacy", "budget_greedy"])
    def test_zero_allocation_invariance(self, mode):
        data = _make_multi()
        p = replace(BASE, execution_mode=mode, budget_pct=0.0)
        res = run_hedge_backtest(data, p)
        assert np.allclose(res["series"]["hedged"], res["series"]["unhedged"])
        assert not [t for t in res["trades"] if t["status"] == "opened"]


class TestTierAGates:
    def test_require_real_price_rejects_bs_fallback_without_tier_b_fallback(self):
        data = _make_multi()
        lk = _simple_iv_lookup(data, price_missing_u="588000")
        res = run_hedge_backtest(data, replace(BASE, require_real_price=True), iv_lookup=lk)
        assert res["meta"]["price_tier"] == "A"
        rejected = [t for t in res["trades"] if "真实价门控" in (t.get("reason") or "")]
        assert rejected and {t["underlying"] for t in rejected} == {"588000"}
        assert {t["underlying"] for t in res["trades"] if t["status"] == "opened"} <= {"510300", "510500"}

    def test_min_exec_volume_gate(self):
        data = _make_multi()
        lk = _simple_iv_lookup(data, zero_vol_u="510500")
        res = run_hedge_backtest(data, replace(BASE, min_exec_volume=1000.0), iv_lookup=lk)
        rejected = [t for t in res["trades"] if "流动性门控" in (t.get("reason") or "")]
        assert rejected and {t["underlying"] for t in rejected} == {"510500"}
        assert not any(t["status"] == "opened" and t["underlying"] == "510500" for t in res["trades"])

    def test_gates_zero_allocation_invariance(self):
        data = _make_multi()
        lk = _simple_iv_lookup(data, price_missing_u="588000", zero_vol_u="510500")
        p = replace(BASE, budget_pct=0.0, execution_mode="budget_greedy",
                    require_real_price=True, min_exec_volume=1000.0)
        res = run_hedge_backtest(data, p, iv_lookup=lk)
        assert np.allclose(res["series"]["hedged"], res["series"]["unhedged"])


class TestDrawdownTrigger:
    def test_no_drawdown_means_zero_opened_and_exact_baseline(self):
        data = _make_multi(n_days=140, uptrend=True)
        p = replace(BASE, trigger_mode="drawdown", trigger_drawdown_pct=10.0)
        res = run_hedge_backtest(data, p)
        assert res["meta"]["trigger_mode"] == "drawdown"
        assert not [t for t in res["trades"] if t["status"] == "opened"]
        assert np.allclose(res["series"]["hedged"], res["series"]["unhedged"])

    def test_deep_drawdown_triggers_entry_after_trough(self):
        data = _make_multi(n_days=140, crash=True)
        p = replace(BASE, trigger_mode="drawdown", trigger_drawdown_pct=5.0)
        res = run_hedge_backtest(data, p)
        opened = [t for t in res["trades"] if t["status"] == "opened"]
        assert opened
        # 首次开仓必在回撤达到阈值之后
        nav = pd.Series(res["series"]["unhedged"], index=res["series"]["dates"])
        first_exec = opened[0]["exec_date"]
        peak = float(nav.loc[:first_exec].max())
        assert float(nav.loc[:first_exec].iloc[-1]) / peak - 1.0 <= -p.trigger_drawdown_pct / 100.0 + 1e-6


class TestP3EngineeringDebt:
    def test_mtm_iv_fallback_ratio_quantified(self):
        """Tier A 持仓期盯市 IV 缺口必须显式量化，而不是静默回退 HV60+VRPR。"""
        data = _make_multi(n_days=140)
        lk = _simple_iv_lookup(data)
        for k in list(lk.keys())[::2]:
            del lk[k]
        res = run_hedge_backtest(data, BASE, iv_lookup=lk)
        ex = res["executability"]
        assert ex["mtm_iv_hit_days"] > 0 and ex["mtm_iv_fallback_days"] > 0
        assert 0.0 < ex["mtm_iv_fallback_pct"] < 100.0
        res_b = run_hedge_backtest(data, BASE)
        assert res_b["executability"]["mtm_iv_fallback_pct"] is None

    def test_int32_max_volume_sentinel_rejected(self):
        """INT32_MAX 成交量哨兵在读取边界清洗、在门控处显式拒绝，不得当「天量」放行。"""
        assert _clean_volume(VOLUME_SENTINEL_INT32_MAX) is None
        assert _clean_volume(1000) == 1000.0
        data = _make_multi(n_days=140)
        lk = _simple_iv_lookup(data, volume=float(VOLUME_SENTINEL_INT32_MAX))
        res = run_hedge_backtest(data, replace(BASE, min_exec_volume=1.0), iv_lookup=lk)
        assert res["meta"]["n_volume_sentinel_in_lookup"] > 0
        assert res["executability"]["n_volume_sentinel_rejects"] > 0
        assert not [t for t in res["trades"] if t["status"] == "opened"]
        assert any("哨兵" in str(t.get("reason")) for t in res["trades"])
