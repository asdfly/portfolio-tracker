#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1 执行保真度 A/B：只读生产库，口径分离 + 执行模式/门控/触发对照。"""
import json
import sqlite3
import sys
from dataclasses import replace
from pathlib import Path

import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))

from src.analysis.etf_option_backtest import (  # noqa: E402
    HedgeBacktestParams, _compute_hv_panel, load_backtest_data, run_hedge_backtest,
)
from src.analysis.option_tier_a import build_iv_lookup, infer_unadjusted_spot  # noqa: E402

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
        "by_year": res.get("by_year"),
        "n_trades": len([t for t in res["trades"] if t.get("status") == "opened"]),
        "n_no_iv": len([t for t in res["trades"] if (t.get("reason") or "").startswith("Tier A 严格模式")]),
        "meta": {k: res["meta"].get(k) for k in (
            "price_tier", "sample_start", "sample_end", "n_trading_days",
            "execution_mode", "trigger_mode", "trigger_drawdown_pct",
            "min_exec_volume", "require_real_price", "price_spaces")},
    }


def main():
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    out = {"start": START, "end": END, "underlyings": list(UNDERLYINGS), "variants": {}}
    print("[1/4] load data + unadjusted spot inference", flush=True)
    data = load_backtest_data(conn, start="2018-12-01", end=END, lookback_days=220)
    unadj_close, unadj_open, spot_diag = infer_unadjusted_spot(
        conn, data["close_panel"], data["open_panel"], UNDERLYINGS)
    hv_qfq = _compute_hv_panel(data["close_panel"], BASE)
    # P0 口径（全未复权，映射与定价同空间）
    data_p0 = {**data, "close_panel": unadj_close, "open_panel": unadj_open, "hv_panel": hv_qfq}
    # P1 口径分离：map_panel=qfq 供持仓映射/HV，close/open_panel=未复权供期权定价/结算/盯市
    data_sep = {**data_p0, "map_panel": data["close_panel"]}
    out["spot_inference"] = spot_diag
    lk = build_iv_lookup(conn, START, END, UNDERLYINGS, include_contract_daily=True)
    out["iv_lookup_keys"] = len(lk)

    variants = [
        ("L0_p0_baseline", data_p0, BASE, lk, "P0 原口径：全未复权 + legacy + Tier A 严格模式"),
        ("L1_sep_legacy", data_sep, BASE, lk, "P1 口径分离 + legacy + Tier A"),
        ("L2_sep_greedy", data_sep, replace(BASE, execution_mode="budget_greedy"), lk,
         "P1 口径分离 + 预算内 Delta 贪心 + Tier A"),
        ("L3_sep_greedy_realprice", data_sep,
         replace(BASE, execution_mode="budget_greedy", require_real_price=True), lk,
         "L2 + 仅接受真实合约成交价（拒 B-S 回退）"),
        ("L4_sep_greedy_liq", data_sep,
         replace(BASE, execution_mode="budget_greedy", min_exec_volume=10000.0), lk,
         "L2 + 执行日成交量门控 ≥10000"),
        ("L5_sep_greedy_dd10", data_sep,
         replace(BASE, execution_mode="budget_greedy", trigger_mode="drawdown",
                 trigger_drawdown_pct=10.0), lk,
         "L2 + 未对冲净值回撤 ≥10% 才开仓"),
        ("L6_sep_greedy_dd15", data_sep,
         replace(BASE, execution_mode="budget_greedy", trigger_mode="drawdown",
                 trigger_drawdown_pct=15.0), lk,
         "L2 + 未对冲净值回撤 ≥15% 才开仓"),
        ("L7_sep_greedy_dd20", data_sep,
         replace(BASE, execution_mode="budget_greedy", trigger_mode="drawdown",
                 trigger_drawdown_pct=20.0), lk,
         "L2 + 未对冲净值回撤 ≥20% 才开仓"),
        ("B1_sep_greedy_tierb", data_sep, replace(BASE, execution_mode="budget_greedy"), None,
         "口径分离 + 预算贪心 + Tier B(HV60+2%) 对照"),
        ("B2_sep_greedy_dd10_tierb", data_sep,
         replace(BASE, execution_mode="budget_greedy", trigger_mode="drawdown",
                 trigger_drawdown_pct=10.0), None,
         "口径分离 + 预算贪心 + drawdown10 + Tier B 对照"),
    ]
    print(f"[2/4] run {len(variants)} variants", flush=True)
    for name, d, p, iv, desc in variants:
        print("  ->", name, flush=True)
        r = run_hedge_backtest(d, p, iv_lookup=iv)
        b = brief(r)
        b["description"] = desc
        out["variants"][name] = b
        pd.DataFrame(r["series"]).to_csv(HERE / f"series_{name}.csv", index=False, encoding="utf-8-sig")
        # 保存关键交易明细用于审计
        tr = pd.DataFrame(r["trades"])
        if not tr.empty:
            tr.to_csv(HERE / f"trades_{name}.csv", index=False, encoding="utf-8-sig")

    print("[3/4] protection sensitivity under L2 vs L3", flush=True)
    sens = []
    for pct in (3.0, 5.0, 10.0):
        for tag, extra in (("L2_greedy", {}), ("L3_greedy_realprice", {"require_real_price": True})):
            p = replace(BASE, protection_pct=pct, execution_mode="budget_greedy", **extra)
            r = run_hedge_backtest(data_sep, p, iv_lookup=lk)
            pm = r["metrics_by_period"]["full"]
            sens.append({
                "protection_pct": pct, "variant": tag,
                "net_contribution_pct": pm["delta"]["net_contribution_pct"],
                "max_dd_improvement_pct": pm["delta"]["max_drawdown_improvement_pct"],
                "sharpe_diff": pm["delta"]["sharpe_diff"],
                "annualized_cost_pct": pm["option_stats"].get("annualized_cost_pct"),
                "hit_rate_pct": pm["option_stats"].get("hit_rate_pct"),
                "n_opened": len([t for t in r["trades"] if t["status"] == "opened"]),
                "avg_rounding_loss_pct": r["executability"].get("avg_rounding_loss_pct"),
            })
    out["sensitivity"] = sens

    print("[4/4] write json", flush=True)
    (HERE / "p1_analysis.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print("DONE", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
