# -*- coding: utf-8 -*-
"""Tier A 官方 IV 校准 CI：查表、对账、严格模式不开仓回退、无未来函数。"""
import sqlite3
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from src.analysis import option_tier_a as tier_a  # noqa: E402
from src.analysis.etf_option_backtest import (  # noqa: E402
    HedgeBacktestParams, _compute_hv_panel, next_roll_expiry, run_hedge_backtest,
)
from tests.test_etf_option_backtest import BASE, _make_synthetic_data  # noqa: E402


def _mk_iv_db(conn: sqlite3.Connection, rows):
    conn.execute("""CREATE TABLE option_iv_daily(
        date TEXT, security_id TEXT, contract_id TEXT, underlying TEXT,
        cp TEXT, expiry_ym TEXT, strike REAL, delta REAL, iv REAL)""")
    conn.executemany("INSERT INTO option_iv_daily VALUES(?,?,?,?,?,?,?,?,?)", rows)
    conn.execute("""CREATE TABLE option_contract_daily(
        date TEXT, security_id TEXT, open REAL, high REAL, low REAL, close REAL, volume REAL)""")


class TestBuildIvLookup:
    def test_lookup_merges_official_iv_and_sina_price(self):
        conn = sqlite3.connect(":memory:")
        try:
            _mk_iv_db(conn, [
                ("2024-09-30", "10007832", "510300P2410M03800", "510300", "P", "2410", 3.8, -0.35, 0.22),
                ("2024-09-30", "10007833", "510300C2410M03800", "510300", "C", "2410", 3.8, 0.65, 0.21),
            ])
            conn.execute("INSERT INTO option_contract_daily VALUES(?,?,?,?,?,?,?)",
                         ("2024-09-30", "10007832", 0.03, 0.035, 0.025, 0.028, 5000))
            lk = tier_a.build_iv_lookup(conn, start="2024-09-30", end="2024-09-30")
            assert list(lk.keys()) == [("2024-09-30", "510300", "2024-10-23")]
            entry = lk[("2024-09-30", "510300", "2024-10-23")]["strikes"][3.8]
            assert entry["iv"] == 0.22 and entry["official_delta"] == -0.35
            assert entry["open"] == 0.03 and entry["volume"] == 5000 and entry["price"] == 0.03
            assert entry["contract_id"] == "510300P2410M03800"
        finally:
            conn.close()

    def test_invalid_iv_excluded(self):
        conn = sqlite3.connect(":memory:")
        try:
            _mk_iv_db(conn, [
                ("2024-09-30", "1", "510300P2410M03800", "510300", "P", "2410", 3.8, -0.35, 0.0),
                ("2024-09-30", "2", "510300P2410M03900", "510300", "P", "2410", 3.9, -0.45, 0.24),
            ])
            lk = tier_a.build_iv_lookup(conn)
            assert set(lk[("2024-09-30", "510300", "2024-10-23")]["strikes"]) == {3.9}
        finally:
            conn.close()


class TestUnadjustedSpotInference:
    def test_recovers_unadjusted_scale_from_official_delta(self):
        from src.analysis.etf_option_pricing import bs_put_greeks, expiry_from_ym
        conn = sqlite3.connect(":memory:")
        try:
            _mk_iv_db(conn, [])
            d = "2024-09-30"
            qfq_close, qfq_open = 4.0, 4.01
            s_true = 4.45  # 未复权真实价（含历史分红差）
            cp = pd.DataFrame({"510300": [qfq_close]}, index=pd.Index([d]))
            op = pd.DataFrame({"510300": [qfq_open]}, index=pd.Index([d]))
            exp = expiry_from_ym("2410")
            T = (exp - pd.Timestamp(d).date()).days / 365.0
            rows = []
            for k, iv in [(3.8, 0.24), (3.9, 0.23), (4.0, 0.22), (4.1, 0.21), (4.2, 0.20), (4.3, 0.19)]:
                delta = bs_put_greeks(s_true, k, T, 0.025, iv)["delta"]
                rows.append((d, "10000001", "X", "510300", "P", "2410", k, delta, iv))
            conn.executemany("INSERT INTO option_iv_daily VALUES(?,?,?,?,?,?,?,?,?)", rows)
            uc, uo, diag = tier_a.infer_unadjusted_spot(conn, cp, op, ("510300",))
            assert abs(float(uc.at[d, "510300"]) - s_true) < 0.01
            assert abs(float(uo.at[d, "510300"]) - qfq_open * (s_true / qfq_close)) < 0.02
            assert diag["n_fit_points"] == 1 and diag["rmse_median"] < 0.01
        finally:
            conn.close()


class TestReconcile:
    def test_reconcile_produces_vrpr_implied_and_delta_diff(self):
        conn = sqlite3.connect(":memory:")
        data = _make_synthetic_data()
        try:
            d1 = str(data["close_panel"].index[40])
            S = float(data["open_panel"].at[d1, "510300"])
            exp = next_roll_expiry(pd.Timestamp(d1).date())
            ym = exp.strftime("%y%m")
            from src.analysis.etf_option_backtest import round_strike
            K = round_strike(S * 0.95, S)
            _mk_iv_db(conn, [(d1, "10000001", "510300P1901M02900", "510300", "P", ym, K, -0.30, 0.30)])
            df, summary = tier_a.reconcile_iv_vs_hv(
                conn, data, start=d1, end=d1, underlyings=("510300",), protection_pcts=(5.0,))
            assert summary["n_matched"] >= 1
            assert "vrpr_implied" in df.columns and "delta_diff" in df.columns
            assert df["iv_official"].iloc[0] == 0.30
            assert np.isfinite(df["vrpr_implied"].iloc[0])
            assert summary["vrpr_implied_all"]["n"] >= 1
        finally:
            conn.close()


class TestTierAStrictBacktest:
    def test_price_tier_a_and_strict_iv_source(self):
        from src.analysis.etf_option_backtest import round_strike
        data = _make_synthetic_data()
        hv = _compute_hv_panel(data["close_panel"], BASE)
        # 为全部执行日构造官方 IV 字典（覆盖所有 round_strike 档位）
        lookup = {}
        for d in data["close_panel"].index:
            dt = pd.Timestamp(d).date()
            exp = next_roll_expiry(dt)
            strikes = {}
            for u in BASE.underlying_codes:
                if u not in data["open_panel"].columns:
                    continue
                S = float(data["open_panel"].at[d, u])
                K = round_strike(S * (1 - BASE.protection_pct / 100), S)
                strikes[K] = {"iv": 0.30, "official_delta": -0.25,
                              "contract_id": "X", "security_id": "10000001", "price": None, "volume": 100}
                lookup[(str(d), u, exp.isoformat())] = {"strikes": strikes}
        res = run_hedge_backtest(data, BASE, iv_lookup=lookup)
        assert res["meta"]["price_tier"] == "A"
        assert "tier_a_strict_mode" in res["meta"]
        opened = [t for t in res["trades"] if t["status"] == "opened"]
        assert opened
        assert all(t.get("iv_source") == "official_sse" and t["official_iv"] == 0.30 for t in opened)
        assert all(t["sigma_used"] == 0.30 for t in opened)

    def test_missing_iv_never_falls_back_to_tier_b(self):
        res = run_hedge_backtest(_make_synthetic_data(), BASE, iv_lookup={})
        assert res["meta"]["price_tier"] == "A"
        assert not [t for t in res["trades"] if t["status"] == "opened"]
        # 零持仓 ⇒ 对冲后严格等于未对冲基线
        assert np.allclose(res["series"]["hedged"], res["series"]["unhedged"])

    @staticmethod
    def _full_lookup(data, pct=5.0, iv=0.30):
        from src.analysis.etf_option_backtest import round_strike
        lookup = {}
        for d in data["close_panel"].index:
            exp = next_roll_expiry(pd.Timestamp(d).date())
            strikes = {}
            for u in data["open_panel"].columns:
                S = float(data["open_panel"].at[d, u])
                K = round_strike(S * (1 - pct / 100), S)
                strikes[K] = {"iv": iv, "official_delta": -0.25,
                              "contract_id": "X", "security_id": "10000001", "price": None, "volume": 100}
            lookup[(str(d), u, exp.isoformat())] = {"strikes": strikes}
        return lookup

    def test_zero_allocation_invariance_under_tier_a(self):
        data = _make_synthetic_data()
        zero = HedgeBacktestParams(**{**BASE.__dict__, "budget_pct": 0.0})
        res = run_hedge_backtest(data, zero, iv_lookup=self._full_lookup(data))
        assert np.allclose(res["series"]["hedged"], res["series"]["unhedged"])

    def test_truncation_invariance_under_tier_a(self):
        from dataclasses import replace
        from src.analysis.etf_option_backtest import diagnose_snapshots
        data = _make_synthetic_data()
        lk = self._full_lookup(data)
        full = run_hedge_backtest(data, BASE, iv_lookup=lk)
        cut_date = str(data["close_panel"].index[90])
        sub = {
            "close_panel": data["close_panel"].loc[:cut_date],
            "open_panel": data["open_panel"].loc[:cut_date],
            "nav_panel": pd.DataFrame(),
            "snapshots": data["snapshots"][data["snapshots"]["date"] <= cut_date].copy(),
            "void_set": set(),
        }
        sub["snapshot_guard"] = diagnose_snapshots(sub["snapshots"], sub["close_panel"].index, set())
        sub_lk = {k: v for k, v in lk.items() if k[0] <= cut_date}
        trunc = run_hedge_backtest(sub, replace(BASE, end=cut_date), iv_lookup=sub_lk)
        n = len(trunc["series"]["dates"])
        assert n == 91
        for key in ("unhedged", "hedged", "cash", "option_mv"):
            assert np.allclose(full["series"][key][:n], trunc["series"][key])
