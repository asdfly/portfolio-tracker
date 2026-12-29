#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 对账与重跑：只读生产库，输出 JSON/CSV 供中文报告引用。"""
import json
import sqlite3
import sys
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))

from src.analysis.etf_option_backtest import (  # noqa: E402
    HedgeBacktestParams, _compute_hv_panel, load_backtest_data, run_hedge_backtest, run_sensitivity,
)
from src.analysis.option_tier_a import (  # noqa: E402
    build_iv_lookup, infer_unadjusted_spot, reconcile_iv_vs_hv,
)

DB = ROOT / "data" / "database" / "portfolio.db"
START = "2019-12-23"
END = "2026-12-28"
UNDERLYINGS = ("510300", "510500", "588000")
BASE = HedgeBacktestParams(start=START, end=END, is_end="2021-12-31")


def brief(res):
    full = res["metrics_by_period"]["full"]
    return {
        "unhedged": full.get("unhedged"),
        "hedged": full.get("hedged"),
        "delta": full.get("delta"),
        "tail_capture": {k: full.get(k) for k in ("downside_capture_pct", "upside_capture_pct")},
        "option_stats": full.get("option_stats"),
        "executability": res.get("executability"),
        "by_period": {k: {"unhedged": v.get("unhedged"), "hedged": v.get("hedged"),
                          "delta": v.get("delta"), "option_stats": v.get("option_stats")}
                      for k, v in res["metrics_by_period"].items()},
        "n_trades": len([t for t in res["trades"] if t.get("status") == "opened"]),
        "n_no_iv": len([t for t in res["trades"] if t.get("reason", "").startswith("Tier A")]),
        "meta": {k: res["meta"].get(k) for k in ("price_tier", "pricing_model", "sample_start",
                                                  "sample_end", "n_trading_days", "nav_source",
                                                  "tier_a_strict_mode", "vrpr_assumption")},
    }


def main():
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    out = {"start": START, "end": END, "underlyings": list(UNDERLYINGS)}
    print("[1/5] cache verify", flush=True)
    out["cache"] = {
        "iv_rows": conn.execute("SELECT COUNT(*) FROM option_iv_daily").fetchone()[0],
        "iv_dates": conn.execute("SELECT COUNT(DISTINCT date) FROM option_iv_daily").fetchone()[0],
        "iv_min_max": conn.execute("SELECT MIN(date), MAX(date) FROM option_iv_daily").fetchone(),
        "contract_rows": conn.execute("SELECT COUNT(*) FROM option_contract_daily").fetchone()[0],
        "contract_securities": conn.execute("SELECT COUNT(DISTINCT security_id) FROM option_contract_daily").fetchone()[0],
        "by_underlying": {u: conn.execute(
            "SELECT COUNT(*), COUNT(DISTINCT date), MIN(date), MAX(date) FROM option_iv_daily "
            "WHERE underlying=? AND cp='P' AND iv>0.005 AND iv<2", (u,)).fetchone()
            for u in UNDERLYINGS},
        "valid_iv_ratio": conn.execute(
            "SELECT ROUND(1.0*SUM(CASE WHEN iv>0.005 AND iv<2 THEN 1 ELSE 0 END)/COUNT(*),4) "
            "FROM option_iv_daily").fetchone()[0],
    }
    print("[2/5] load backtest data + infer unadjusted spot from official delta", flush=True)
    data = load_backtest_data(conn, start="2018-12-01", end=END, lookback_days=220)
    unadj_close, unadj_open, spot_diag = infer_unadjusted_spot(
        conn, data["close_panel"], data["open_panel"], UNDERLYINGS)
    out["spot_inference"] = spot_diag
    hv_qfq = _compute_hv_panel(data["close_panel"], BASE)  # 沿用 qfq 收益率，避免分红跳变抬高波动
    data_u = dict(data)
    data_u["close_panel"] = unadj_close
    data_u["open_panel"] = unadj_open
    data_u["hv_panel"] = hv_qfq
    data["hv_panel"] = hv_qfq
    print("[3/5] reconcile IV vs HV60 (unadjusted spot)", flush=True)
    df, summary = reconcile_iv_vs_hv(conn, data, START, END, UNDERLYINGS, (3.0, 5.0, 10.0),
                                     spot_open_override=unadj_open)
    out["reconcile_summary"] = summary
    df.to_csv(HERE / "tier_a_reconcile_rows.csv", index=False, encoding="utf-8-sig")

    print("[4/5] Tier A strict backtest + Tier B baseline (same unadjusted spot)", flush=True)
    lk = build_iv_lookup(conn, START, END, UNDERLYINGS, include_contract_daily=True)
    out["iv_lookup_keys"] = len(lk)
    res_a = run_hedge_backtest(data_u, BASE, iv_lookup=lk)
    res_b = run_hedge_backtest(data_u, BASE)
    res_b_qfq = run_hedge_backtest(data, BASE)
    out["tier_a"] = brief(res_a)
    out["tier_b"] = brief(res_b)
    out["tier_b_qfq_reference"] = brief(res_b_qfq)
    pd.DataFrame(res_a["series"]).to_csv(HERE / "tier_a_series.csv", index=False, encoding="utf-8-sig")
    pd.DataFrame(res_a["trades"]).to_csv(HERE / "tier_a_trades.csv", index=False, encoding="utf-8-sig")

    print("[5/5] sensitivity Tier A(3/5/10 protection) vs Tier B(VRPR 0/2/5%)", flush=True)
    grid_a = [HedgeBacktestParams(**{**BASE.__dict__, "protection_pct": p}) for p in (3.0, 5.0, 10.0)]
    sens_a = []
    for p in grid_a:
        r = run_hedge_backtest(data_u, p, iv_lookup=lk)
        pm = r["metrics_by_period"]["full"]
        sens_a.append({"protection_pct": p.protection_pct, "tier": "A",
                       "net_contribution_pct": pm["delta"]["net_contribution_pct"],
                       "max_dd_improvement_pct": pm["delta"]["max_drawdown_improvement_pct"],
                       "sharpe_diff": pm["delta"]["sharpe_diff"],
                       "annualized_cost_pct": pm["option_stats"].get("annualized_cost_pct"),
                       "hit_rate_pct": pm["option_stats"].get("hit_rate_pct"),
                       "n_opened": len([t for t in r["trades"] if t.get("status") == "opened"])})
    rows_b = run_sensitivity(data_u, BASE, grid={"protection_pct": (3.0, 5.0, 10.0),
                                                 "vrpr": (0.0, 0.02, 0.05)})
    out["sensitivity_tier_a"] = sens_a
    out["sensitivity_tier_b"] = rows_b
    (HERE / "p0_analysis.json").write_text(json.dumps(out, ensure_ascii=False, indent=2, default=str),
                                           encoding="utf-8")
    print("DONE", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
