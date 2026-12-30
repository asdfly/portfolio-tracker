#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""2025–2026 各急跌月份 ETF 认沽对冲单月效果回测（只读生产库，2026-12-30）。

复用 P1 L3 基准与上一轮扩展引擎：Tier A 官方 IV 严格模式 + 口径分离 + 真实价门控
+ budget_greedy；全周期 2019-12-23~2026-12-28 跑完后切出 2025/2026 逐月，
避免截断造成的持仓/回撤/HV 状态偏差。无未来函数；不写生产库。
"""
import csv
import json
import sqlite3
import sys
import time
from dataclasses import replace
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(HERE))

from src.analysis.etf_option_backtest import (  # noqa: E402
    CONTRACT_MULTIPLIER, _compute_hv_panel, load_backtest_data, run_hedge_backtest,
)
from src.analysis.option_tier_a import build_iv_lookup, infer_unadjusted_spot  # noqa: E402
import research_correct_hedging as R  # noqa: E402

DB = R.DB
START, END, U, BASE = R.START, R.END, R.U, R.BASE
YEARS = ("2025", "2026")
SHARP_DROP_THRESHOLD = -2.0  # 未对冲单月收益 <= -2% 定义为急跌月


def _mdd(vals):
    arr = np.asarray(vals, dtype=float)
    peak = np.maximum.accumulate(arr)
    return round(float(((arr / peak - 1.0).min()) * 100.0), 3) if len(arr) else 0.0


def _cashflow_by_month(res):
    """按 exec_date / settle_date 归月；价差空腿赔付按 short_strike 修正。"""
    short_lookup = {}
    for t in res["trades"]:
        if t.get("status") == "opened":
            short_lookup[(t.get("round"), t.get("underlying"), t.get("exec_date"))] = {
                "short_strike": t.get("short_strike"),
                "contracts": t.get("contracts"),
            }
    cf = {}
    for t in res["trades"]:
        if t.get("status") != "opened":
            continue
        ym = str(t["exec_date"])[:7]
        d = cf.setdefault(ym, {"premium": 0.0, "cost": 0.0, "payoff": 0.0,
                               "n_opened": 0, "n_settled": 0, "n_hits": 0})
        d["premium"] += float(t.get("premium", 0) or 0)
        d["cost"] += float(t.get("cost", 0) or 0)
        d["n_opened"] += 1
    for s in res["settlements"]:
        ym = str(s["settle_date"])[:7]
        d = cf.setdefault(ym, {"premium": 0.0, "cost": 0.0, "payoff": 0.0,
                               "n_opened": 0, "n_settled": 0, "n_hits": 0})
        pay = float(s["payoff"])
        key = (s.get("round"), s.get("underlying"))
        candidates = [v for k, v in short_lookup.items() if k[:2] == key and v["short_strike"] is not None]
        if candidates:
            meta = candidates[0]
            spot = float(s["spot_at_expiry"])
            pay = (max(float(s["strike"]) - spot, 0.0)
                   - max(float(meta["short_strike"]) - spot, 0.0)) * float(meta["contracts"]) * CONTRACT_MULTIPLIER
        d["payoff"] += pay
        d["n_settled"] += 1
        if pay > 0:
            d["n_hits"] += 1
    return {k: {**v, "net_cashflow": round(v["payoff"] - v["premium"] - v["cost"], 2),
                "premium": round(v["premium"], 2), "cost": round(v["cost"], 2),
                "payoff": round(v["payoff"], 2)} for k, v in cf.items()}


def monthly_table(dates, series_map, cf_map=None, active_ratio=None):
    """series_map: name -> list[float]，长度与 dates 一致。"""
    df = pd.DataFrame({"date": dates, **series_map}, index=dates)
    df = df.loc[[d for d in dates if d[:4] in YEARS]].copy()
    if df.empty:
        return []
    months = sorted({d[:7] for d in df.index})
    # 每个月的上月末锚点
    all_dates = list(dates)
    out = []
    prev = None
    for ym in months:
        m = df.loc[[d for d in df.index if d[:7] == ym]]
        anchor_date = prev if prev is not None else max([d for d in all_dates if d < m.index[0]])
        # 锚点值从原始全序列取
        anchor_idx = all_dates.index(anchor_date)
        row = {"month": ym, "trading_days": len(m), "start_anchor": anchor_date,
               "end_date": m.index[-1]}
        for name in series_map:
            full = pd.Series(series_map[name], index=dates, dtype=float)
            v0 = float(full.loc[anchor_date])
            v1 = float(full.loc[m.index[-1]])
            seg = [v0] + [float(full.loc[d]) for d in m.index]
            row[f"{name}_ret_pct"] = round((v1 / v0 - 1.0) * 100.0, 3) if v0 else None
            row[f"{name}_mdd_pct"] = _mdd(seg)
            row[f"{name}_end"] = round(v1, 2)
        u0 = float(pd.Series(series_map["unhedged"], index=dates, dtype=float).loc[anchor_date])
        h0 = float(pd.Series(series_map["A0_hedged"], index=dates, dtype=float).loc[anchor_date])
        h1 = float(pd.Series(series_map["A0_hedged"], index=dates, dtype=float).loc[m.index[-1]])
        u1 = float(pd.Series(series_map["unhedged"], index=dates, dtype=float).loc[m.index[-1]])
        row["A0_net_contrib_amount"] = round((h1 - u1) - (h0 - u0), 2)
        row["A0_net_contrib_pct"] = round(((h1 - u1) - (h0 - u0)) / u0 * 100.0, 3) if u0 else None
        row["A0_protection_gain_pct"] = round(row["A0_hedged_ret_pct"] - row["unhedged_ret_pct"], 3)
        # 月内最差单日（按未对冲日收益）
        u_full = pd.Series(series_map["unhedged"], index=dates, dtype=float)
        h_full = pd.Series(series_map["A0_hedged"], index=dates, dtype=float)
        days = list(m.index)
        u_prev = [float(u_full.loc[anchor_date])] + [float(u_full.loc[d]) for d in days[:-1]]
        h_prev = [float(h_full.loc[anchor_date])] + [float(h_full.loc[d]) for d in days[:-1]]
        du = [(float(u_full.loc[d]) / p - 1.0) * 100.0 for d, p in zip(days, u_prev)]
        dh = [(float(h_full.loc[d]) / p - 1.0) * 100.0 for d, p in zip(days, h_prev)]
        wi = int(np.argmin(du))
        row["worst_day"] = days[wi]
        row["worst_day_unhedged_pct"] = round(du[wi], 3)
        row["worst_day_hedged_pct"] = round(dh[wi], 3)
        row["worst_day_gain_pct"] = round(dh[wi] - du[wi], 3)
        row["A0_end_cash"] = round(float(pd.Series(series_map["A0_cash"], index=dates, dtype=float).loc[m.index[-1]]), 2)
        row["A0_end_option_mv"] = round(float(pd.Series(series_map["A0_option_mv"], index=dates, dtype=float).loc[m.index[-1]]), 2)
        row["A0_opt_mv_change"] = round(row["A0_end_option_mv"] - float(pd.Series(series_map["A0_option_mv"], index=dates, dtype=float).loc[anchor_date]), 2)
        row["delta_bench_gain_pct"] = round(row["delta_bench_ret_pct"] - row["unhedged_ret_pct"], 3)
        row["A4_gain_pct"] = round(row["A4_hedged_ret_pct"] - row["unhedged_ret_pct"], 3)
        row["B1_gain_pct"] = round(row["B1_hedged_ret_pct"] - row["unhedged_ret_pct"], 3)
        row["C2_gain_pct"] = round(row["C2_hedged_ret_pct"] - row["unhedged_ret_pct"], 3)
        if cf_map:
            d = cf_map.get(ym, {"premium": 0.0, "cost": 0.0, "payoff": 0.0,
                                "net_cashflow": 0.0, "n_opened": 0, "n_settled": 0, "n_hits": 0})
            row.update({f"A0_{k}": v for k, v in d.items()})
        if active_ratio is not None:
            ratios = [float(active_ratio[i]) for i, d in enumerate(dates) if d[:7] == ym]
            opt_mv = series_map["A0_option_mv"]
            idxs = [i for i, d in enumerate(dates) if d[:7] == ym]
            held = sum(1 for i in idxs if abs(opt_mv[i]) > 0.01)
            row["A0_held_day_ratio_pct"] = round(held / len(idxs) * 100.0, 2) if idxs else 0.0
            row["A0_avg_delta_ratio_pct"] = round(float(np.mean(ratios)) * 100.0, 2) if ratios else 0.0
        out.append(row)
        prev = m.index[-1]
    return out


def main():
    t0 = time.time()
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    data = load_backtest_data(conn, start="2018-12-01", end=END, lookback_days=220)
    unadj_close, unadj_open, spot_diag = infer_unadjusted_spot(conn, data["close_panel"], data["open_panel"], U)
    hv_qfq = _compute_hv_panel(data["close_panel"], BASE)
    data_sep = {**data, "close_panel": unadj_close, "open_panel": unadj_open,
                "hv_panel": hv_qfq, "map_panel": data["close_panel"]}
    lk = build_iv_lookup(conn, START, END, U, include_contract_daily=True)
    plan_cache = {}
    print(f"[load] {time.time()-t0:.1f}s, lookup={len(lk)}", flush=True)

    native = run_hedge_backtest(data_sep, BASE, plan_cache=plan_cache, iv_lookup=lk)
    r_a0 = R.run_hedge_ext(data_sep, BASE, lk, plan_cache=plan_cache, delta_cash_benchmark=True)
    maxdiff = float(np.max(np.abs(np.array(native["series"]["hedged"]) - np.array(r_a0["series"]["hedged"]))))
    assert maxdiff < 0.01, f"等价性断言失败：{maxdiff}"
    assert abs(native["metrics_by_period"]["full"]["delta"]["net_contribution_pct"] + 27.137) < 0.02
    print(f"[equiv] max_abs_diff={maxdiff:.6f}", flush=True)

    dates = [str(d) for d in r_a0["series"]["dates"]]
    series_map = {
        "unhedged": [float(x) for x in r_a0["series"]["unhedged"]],
        "A0_hedged": [float(x) for x in r_a0["series"]["hedged"]],
        "A0_cash": [float(x) for x in r_a0["series"]["cash"]],
        "A0_option_mv": [float(x) for x in r_a0["series"]["option_mv"]],
        "delta_bench": [float(x) for x in r_a0["delta_cash_benchmark"]["series"]],
    }
    active_ratio = r_a0["delta_cash_benchmark"]["active_ratio"]
    cf_a0 = _cashflow_by_month(r_a0)
    runs = {"A0": r_a0}
    specs = [
        ("A4", replace(BASE, protection_pct=3.0, target_delta_ratio=40.0), None, None),
        ("B1", BASE, 15.0, None),
        ("C2", replace(BASE, protection_pct=3.0, target_delta_ratio=40.0), None, {"vrpr_max": 0.03}),
    ]
    for name, params, width, gate in specs:
        ts = time.time()
        r = R.run_hedge_ext(data_sep, params, lk, plan_cache=plan_cache, spread_width=width, gate=gate)
        runs[name] = r
        series_map[f"{name}_hedged"] = [float(x) for x in r["series"]["hedged"]]
        print(f"[run] {name} {time.time()-ts:.1f}s", flush=True)

    rows = monthly_table(dates, series_map, cf_a0, active_ratio)
    for r in rows:
        r["is_sharp_drop"] = bool(r["unhedged_ret_pct"] is not None and r["unhedged_ret_pct"] <= SHARP_DROP_THRESHOLD)
        r["is_negative"] = bool(r["unhedged_ret_pct"] is not None and r["unhedged_ret_pct"] < 0)

    # 逐日序列落盘（便于复核与画图）
    with (HERE / "monthly_hedge_2025_2026_daily.csv").open("w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["date", *series_map.keys(), "A0_active_delta_ratio"])
        for i, d in enumerate(dates):
            w.writerow([d, *[round(series_map[k][i], 2) for k in series_map], active_ratio[i]])

    def _agg(sub):
        if not sub:
            return None
        n = len(sub)
        prem = sum(r["A0_premium"] for r in sub)
        cost = sum(r["A0_cost"] for r in sub)
        pay = sum(r["A0_payoff"] for r in sub)
        return {
            "n_months": n,
            "mean_unhedged_pct": round(float(np.mean([r["unhedged_ret_pct"] for r in sub])), 3),
            "mean_A0_gain_pct": round(float(np.mean([r["A0_protection_gain_pct"] for r in sub])), 3),
            "median_A0_gain_pct": round(float(np.median([r["A0_protection_gain_pct"] for r in sub])), 3),
            "mean_delta_bench_gain_pct": round(float(np.mean([r["delta_bench_gain_pct"] for r in sub])), 3),
            "mean_A4_gain_pct": round(float(np.mean([r["A4_gain_pct"] for r in sub])), 3),
            "mean_B1_gain_pct": round(float(np.mean([r["B1_gain_pct"] for r in sub])), 3),
            "mean_C2_gain_pct": round(float(np.mean([r["C2_gain_pct"] for r in sub])), 3),
            "A0_positive_months": sum(1 for r in sub if r["A0_protection_gain_pct"] > 0),
            "delta_bench_positive_months": sum(1 for r in sub if r["delta_bench_gain_pct"] > 0),
            "A0_net_contrib_amount": round(sum(r["A0_net_contrib_amount"] for r in sub), 2),
            "A0_premium": round(prem, 2),
            "A0_cost": round(cost, 2),
            "A0_payoff": round(pay, 2),
            "A0_payoff_to_premium": round(pay / prem, 4) if prem > 0 else None,
            "A0_net_cashflow": round(pay - prem - cost, 2),
            "A0_n_opened": sum(r["A0_n_opened"] for r in sub),
            "A0_n_settled": sum(r["A0_n_settled"] for r in sub),
            "A0_n_hits": sum(r["A0_n_hits"] for r in sub),
            "mean_held_day_ratio_pct": round(float(np.mean([r["A0_held_day_ratio_pct"] for r in sub])), 2),
        }

    sharp = [r for r in rows if r["is_sharp_drop"]]
    neg = [r for r in rows if r["is_negative"]]
    thresh_sens = {}
    for th in (-1.0, -2.0, -3.0, -4.0):
        sub = [r for r in rows if r["unhedged_ret_pct"] <= th]
        a = _agg(sub)
        thresh_sens[str(th)] = {
            "months": [r["month"] for r in sub],
            "n": len(sub), "mean_A0_gain_pct": a["mean_A0_gain_pct"] if a else None,
            "A0_positive_months": a["A0_positive_months"] if a else None,
            "mean_delta_bench_gain_pct": a["mean_delta_bench_gain_pct"] if a else None,
        }

    out = {
        "start": START, "end": END, "window": "2025-01 ~ 2026-12",
        "protocol": "Tier A 官方 IV 严格模式 + 口径分离 + 真实价门控 + budget_greedy",
        "sharp_drop_threshold_pct": SHARP_DROP_THRESHOLD,
        "equivalence_max_abs_diff": maxdiff,
        "spot_inference": spot_diag,
        "iv_lookup_keys": len(lk),
        "n_months": len(rows),
        "months": rows,
        "agg": {
            "all_24": _agg(rows),
            "sharp_drops": _agg(sharp),
            "negative_months": _agg(neg),
            "year_2025": _agg([r for r in rows if r["month"].startswith("2025")]),
            "year_2026": _agg([r for r in rows if r["month"].startswith("2026")]),
        },
        "threshold_sensitivity": thresh_sens,
        "settlements_A0_2025_2026": [
            {k: s.get(k) for k in ("settle_date", "expiry_date", "underlying", "strike",
                                   "spot_at_expiry", "contracts", "premium_paid", "cost",
                                   "payoff", "net", "round")}
            for s in r_a0["settlements"] if str(s["settle_date"])[:4] in YEARS
        ],
        "configs": {
            "A0": "P1 L3 基准：5% OTM / Delta80% / 预算1% / 常年滚动",
            "delta_bench": "与 A0 每日净 Delta 覆盖率相同、零保费的现货降仓对照",
            "A4": "3% OTM / Delta40% / 预算1%",
            "B1": "买5% OTM + 卖20% OTM 熊市价差 / Delta80% / 预算1%",
            "C2": "3% OTM / Delta40% + VRPR<=3% 才买（门控）",
        },
    }
    (HERE / "monthly_hedge_2025_2026.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"DONE {time.time()-t0:.1f}s, months={len(rows)}, sharp={len(sharp)}", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
