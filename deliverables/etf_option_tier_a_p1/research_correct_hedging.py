#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 认沽对冲「如何正确发挥作用」实证矩阵（只读生产库，2026-12-30）。

在同一 V1 协议下复用 P1 口径分离 + Tier A 官方 IV 严格模式：
  - 先做等价性断言：扩展引擎在 gate=None, spread_width=None 时须逐日复现原生引擎；
  - 再对照：部分 Delta / 浅护跌 / 预算 / 回撤触发 / 熊市价差 / 估值与波动率择时 /
    等 Delta 降仓基准（零保费）。
无未来函数；不写生产库；IS<=2021-12-31, OOS>2021-12-31。
"""
import json
import math
import sqlite3
import sys
import time
from dataclasses import asdict, replace
from datetime import date
from pathlib import Path
from typing import Optional

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))

from src.analysis.etf_option_backtest import (  # noqa: E402
    CONTRACT_MULTIPLIER, HedgeBacktestParams, _assemble_result, _build_entry_plan,
    _compute_hv_panel, _period_metrics, _valid_iv, compute_nav_metrics, load_backtest_data,
    next_roll_expiry, round_strike, run_hedge_backtest,
)
from src.analysis.etf_option_pricing import bs_put_greeks, bs_put_price  # noqa: E402
from src.analysis.option_tier_a import build_iv_lookup, infer_unadjusted_spot  # noqa: E402

DB = ROOT / "data" / "database" / "portfolio.db"
START, END = "2019-12-23", "2026-12-28"
U = ("510300", "510500", "588000")
BASE = HedgeBacktestParams(
    start=START, end=END, is_end="2021-12-31",
    execution_mode="budget_greedy", require_real_price=True,
)


def _match_strike(bucket: Optional[dict], target: float, S: float) -> Optional[dict]:
    strikes = (bucket or {}).get("strikes") or {}
    if not strikes:
        return None
    k = min(strikes.keys(), key=lambda x: abs(x - target))
    if abs(k - target) > max(0.05, S * 0.005):
        return None
    return {"K": k, **strikes[k]}


def _leg_price(info: dict, S: float, T: float, r: float, require_real_price: bool):
    real = info.get("price")
    if require_real_price and not (real is not None and float(real) > 0):
        return None, None
    if real is not None and float(real) > 0:
        return float(real), "sina_real_price"
    iv = info.get("iv")
    if not _valid_iv(iv):
        return None, None
    return bs_put_price(S, float(info["K"]), T, r, float(iv)), "bs_at_official_iv"


def run_hedge_ext(
    data: dict,
    params: HedgeBacktestParams,
    iv_lookup: Optional[dict],
    plan_cache: Optional[dict] = None,
    spread_width: Optional[float] = None,
    gate: Optional[dict] = None,
    delta_cash_benchmark: bool = False,
) -> dict:
    """原生 run_hedge_backtest 的最小扩展：
    - spread_width: 买 protection_pct OTM 认沽 + 卖 (protection_pct+spread_width) OTM 认沽，同到期同张数；
      任一腿无官方 IV / 无真实价（require_real_price 时）⇒ 该笔不开仓。
    - gate: {'vrpr_max': float, 'hv_pct_min': float, 'dd_min': float,
             'gate_check_days': int}；均只用决策日及之前信息。
    - delta_cash_benchmark: 额外输出「等 Delta 覆盖率、零保费」的现货降仓对照净值。
    """
    if iv_lookup is None:
        raise ValueError("run_hedge_ext 仅支持 Tier A 官方 IV 严格模式")
    if spread_width is not None and spread_width <= 0:
        raise ValueError("spread_width 须为正数")

    gate = gate or {}
    close_panel = data["close_panel"]
    open_panel = data.get("open_panel", close_panel)
    map_panel = data.get("map_panel", close_panel)
    hv_panel = data.get("hv_panel")
    if hv_panel is None:
        hv_panel = _compute_hv_panel(map_panel, params)
    snapshots = data["snapshots"]

    all_dates = [str(d) for d in close_panel.index]
    start, end = params.start, params.resolved_end(all_dates[-1])
    dates = [d for d in all_dates if start <= d <= end]

    guard = data.get("snapshot_guard")
    pnav = data.get("portfolio_nav")
    pn = pnav.copy()
    pn["date"] = pn["date"].astype(str)
    pn = pn.drop_duplicates("date").set_index("date").sort_index()
    un = pd.to_numeric(pn["unit_nav"], errors="coerce").reindex(dates).ffill().bfill()
    base_mv = float(un.iloc[0])
    tv = pd.to_numeric(pn["total_value"], errors="coerce").dropna()
    tv = tv[tv.index <= dates[0]]
    if len(tv) and float(tv.iloc[-1]) > 0:
        base_mv = float(tv.iloc[-1])
    unhedged_nav = (un / float(un.iloc[0])) * base_mv

    cash, option_mv = 0.0, 0.0
    positions, hedged_nav, cash_series, opt_series = [], [], [], []
    trades_all, settlements, exclusions_all, coverage_by_round = [], [], [], []
    mtm_stats = {"iv_hit_days": 0, "iv_fallback_days": 0}
    entry_round = 0
    next_entry_exec: Optional[str] = None
    pending_decision: Optional[str] = None
    gate_cooldown = -1
    short_fail_count = 0
    gate_reject_count = 0
    ratio_by_round = {}  # entry_round -> 开仓时锁定的净 Delta 覆盖率
    active_ratio_list = []  # 每交易日生效的覆盖率（与期权持仓同步）

    def _iv_at(t, u, exp, k):
        bucket = iv_lookup.get((t, u, exp)) or {}
        info = bucket.get("strikes", {}).get(round(k, 4))
        return float(info["iv"]) if info and _valid_iv(info.get("iv")) else None

    def _mark(t, S_map):
        val, hit, fall = 0.0, 0, 0
        for p in positions:
            S = S_map.get(p["underlying"])
            if S is None or S <= 0:
                continue
            T_days = (date.fromisoformat(p["expiry_date"]) - date.fromisoformat(t)).days
            if T_days <= 0:
                short_pay = max(p["short_strike"] - S, 0.0) if p.get("short_strike") is not None else 0.0
                val += (max(p["strike"] - S, 0.0) - short_pay) * p["contracts"] * CONTRACT_MULTIPLIER
                continue
            T = T_days / 365.0
            sig_l = _iv_at(t, p["underlying"], p["expiry_date"], p["strike"])
            if sig_l is None:
                fall += 1
                sig_l = max((_annualized_vol(hv_panel, t, p["underlying"]) or p["sigma_used"]) + params.vrpr, 0.01)
            else:
                hit += 1
            v = bs_put_price(S, p["strike"], T, params.risk_free_rate, sig_l)
            if p.get("short_strike") is not None:
                sig_s = _iv_at(t, p["underlying"], p["expiry_date"], p["short_strike"])
                if sig_s is None:
                    fall += 1
                    sig_s = max((_annualized_vol(hv_panel, t, p["underlying"]) or p.get("short_sigma_used") or sig_l) + params.vrpr, 0.01)
                else:
                    hit += 1
                v -= bs_put_price(S, p["short_strike"], T, params.risk_free_rate, sig_s)
            val += p["contracts"] * CONTRACT_MULTIPLIER * v
        return val, hit, fall

    def _gate_ok(t, i):
        if not gate:
            return True
        if "dd_min" in gate:
            peak = float(unhedged_nav.iloc[:i + 1].max())
            dd = (float(unhedged_nav.iloc[i]) / peak - 1.0) if peak > 0 else 0.0
            if dd > -float(gate["dd_min"]) / 100.0:
                return False
        if "hv_pct_min" in gate:
            pcts = []
            for u in U:
                if u not in hv_panel.columns or t not in hv_panel.index:
                    continue
                s = hv_panel[u].loc[:t].dropna().iloc[-252:]
                cur = hv_panel.at[t, u]
                if len(s) >= 60 and np.isfinite(cur):
                    pcts.append(float((s <= cur).mean()))
            if not pcts or float(np.mean(pcts)) < float(gate["hv_pct_min"]):
                return False
        if "vrpr_max" in gate:
            try:
                exec_d = dates[min(i + 1, len(dates) - 1)]
                exp = next_roll_expiry(date.fromisoformat(exec_d)).isoformat()
            except Exception:
                return False
            diffs = []
            for u in U:
                if u not in hv_panel.columns or t not in hv_panel.index:
                    continue
                hv = hv_panel.at[t, u]
                bucket = iv_lookup.get((t, u, exp)) or iv_lookup.get((exec_d, u, exp)) or {}
                ivs = [v["iv"] for v in bucket.get("strikes", {}).values() if _valid_iv(v.get("iv"))]
                if np.isfinite(hv) and hv > 0 and ivs:
                    diffs.append(float(np.median(ivs) - hv))
            if not diffs or float(np.median(diffs)) > float(gate["vrpr_max"]):
                return False
        return True

    u_cols = [u for u in U if u in hv_panel.columns]
    has_any_hv = hv_panel.reindex(dates)[u_cols].notna().any(axis=1) if u_cols else pd.Series(False, index=dates)
    hv_ready = [d for d in dates if bool(has_any_hv.get(d, False))]
    if hv_ready and dates.index(hv_ready[0]) < len(dates) - 1:
        pending_decision = hv_ready[0]
        next_entry_exec = dates[dates.index(hv_ready[0]) + 1]

    for i, t in enumerate(dates):
        S_map = {}
        for u in U:
            if u in close_panel.columns:
                v = close_panel.at[t, u] if t in close_panel.index else np.nan
                if pd.notna(v) and v > 0:
                    S_map[u] = float(v)
                else:
                    prev = close_panel.loc[:t, u].dropna()
                    if len(prev):
                        S_map[u] = float(prev.iloc[-1])

        # 1) 到期结算（价差两条腿净赔付）
        still_open = []
        for p in positions:
            if date.fromisoformat(t) >= date.fromisoformat(p["expiry_date"]):
                S = S_map.get(p["underlying"], 0.0)
                short_pay = max(p["short_strike"] - S, 0.0) if p.get("short_strike") is not None else 0.0
                payoff = (max(p["strike"] - S, 0.0) - short_pay) * p["contracts"] * CONTRACT_MULTIPLIER
                payoff = max(payoff, 0.0)
                cash += payoff
                settlements.append({
                    "expiry_date": p["expiry_date"], "settle_date": t,
                    "underlying": p["underlying"], "strike": p["strike"],
                    "short_strike": p.get("short_strike"),
                    "spot_at_expiry": round(S, 6), "contracts": p["contracts"],
                    "premium_paid": p["premium"], "cost": p["cost"],
                    "payoff": round(payoff, 2),
                    "net": round(payoff - p["premium"] - p["cost"], 2), "round": p["round"],
                })
            else:
                still_open.append(p)
        positions = still_open

        # 2) 执行建仓
        executed_today = False
        opened_any = False
        ratio_delta_cny = 0.0
        ratio_base = float(unhedged_nav.iloc[max(i - 1, 0)])
        if next_entry_exec == t and pending_decision is not None:
            entry_round += 1
            executed_today = True
            trades, ex_rows, cov = _build_entry_plan(
                data, snapshots, pending_decision, t, params,
                close_panel, open_panel, hv_panel, entry_round,
                plan_cache=plan_cache, budget_base_mv=ratio_base,
                iv_lookup=iv_lookup, map_panel=map_panel,
            )
            cov["round"] = entry_round
            cov["decision_date"] = pending_decision
            cov["exec_date"] = t
            coverage_by_round.append(cov)
            exclusions_all.extend(ex_rows)

            for tr in trades:
                if tr.get("status") != "opened" or int(tr.get("contracts", 0)) <= 0:
                    trades_all.append(tr)
                    continue
                n = int(tr["contracts"])
                prem_l, cost_l = float(tr["premium"]), float(tr["cost"])
                S = float(tr["spot_price"])
                T = float(tr["days_to_expiry"]) / 365.0
                exp = str(tr["expiry_date"])
                u = str(tr["underlying"])
                bucket = iv_lookup.get((t, u, exp)) or {}
                short_info = None
                prem_s, cost_s, short_strike, short_sigma, short_delta = 0.0, 0.0, None, None, 0.0
                if spread_width is not None:
                    target_s = S * (1.0 - (params.protection_pct + spread_width) / 100.0)
                    short_info = _match_strike(bucket, target_s, S)
                    if short_info is None or short_info["K"] >= float(tr["strike"]) - 1e-9:
                        short_fail_count += 1
                        trades_all.append({**tr, "status": "no_valid_contract",
                                           "reason": "价差空腿：无合格更深虚值合约"})
                        continue
                    sp, s_basis = _leg_price(short_info, S, T, params.risk_free_rate, params.require_real_price)
                    if sp is None:
                        short_fail_count += 1
                        trades_all.append({**tr, "status": "no_valid_contract",
                                           "reason": "价差空腿：无真实成交价或有效官方 IV（严格双腿拒绝）"})
                        continue
                    prem_s = n * CONTRACT_MULTIPLIER * sp
                    cost_s = max(prem_s * params.cost_rate, params.min_cost_per_trade)
                    short_strike = float(short_info["K"])
                    short_sigma = float(short_info["iv"])
                    sd = short_info.get("official_delta")
                    if sd is None:
                        sd = bs_put_greeks(S, short_strike, T, params.risk_free_rate, short_sigma).get("delta")
                    short_delta = abs(float(sd)) * CONTRACT_MULTIPLIER * S * n if sd is not None else 0.0

                net_prem = prem_l - prem_s
                net_cost = cost_l + cost_s
                cash -= (net_prem + net_cost)
                delta_l = abs(float(tr["delta"])) * CONTRACT_MULTIPLIER * S * n if tr.get("delta") is not None else 0.0
                ratio_delta_cny += (delta_l - short_delta)
                rec = {
                    **tr, "premium": round(net_prem, 2), "cost": round(net_cost, 2),
                    "long_premium": round(prem_l, 2), "short_premium": round(prem_s, 2),
                    "short_strike": short_strike, "short_iv": short_sigma,
                    "short_price_basis": "sina_real_price" if (
                        short_info and short_info.get("price") and float(short_info["price"]) > 0) else (
                        "bs_at_official_iv" if short_info else None),
                    "net_delta_cny": round(delta_l - short_delta, 2),
                }
                trades_all.append(rec)
                positions.append({
                    "round": entry_round, "underlying": u, "strike": float(tr["strike"]),
                    "short_strike": short_strike, "expiry_date": exp, "contracts": n,
                    "sigma_used": float(tr["sigma_used"]), "short_sigma_used": short_sigma,
                    "premium": net_prem, "cost": net_cost,
                })
                opened_any = True
            if delta_cash_benchmark and ratio_delta_cny > 0:
                ratio_by_round[entry_round] = min(ratio_delta_cny / ratio_base, 1.0)
            next_entry_exec, pending_decision = None, None

        # 3) 盯市
        option_mv, hit, fall = _mark(t, S_map)
        active_ratio_list.append(ratio_by_round.get(positions[0]["round"], 0.0) if positions else 0.0)
        mtm_stats["iv_hit_days"] += hit
        mtm_stats["iv_fallback_days"] += fall
        hedged_nav.append(float(unhedged_nav.iloc[i]) + cash + option_mv)
        cash_series.append(cash)
        opt_series.append(option_mv)

        # 4) 安排下一期
        if params.budget_pct > 0 and params.target_delta_ratio > 0 and params.protection_pct > 0:
            if i < len(dates) - 1 and next_entry_exec is None and not positions:
                if i < gate_cooldown:
                    pass
                elif not _gate_ok(t, i):
                    gate_reject_count += 1
                    gate_cooldown = i + int(gate.get("gate_check_days", 21))
                else:
                    allow = True
                    if params.trigger_mode == "drawdown":
                        peak = float(unhedged_nav.iloc[:i + 1].max())
                        dd = (float(unhedged_nav.iloc[i]) / peak - 1.0) if peak > 0 else 0.0
                        allow = dd <= -params.trigger_drawdown_pct / 100.0
                    if allow:
                        step = 21 if (executed_today and not opened_any) else 1
                        next_entry_exec = dates[min(i + step, len(dates) - 1)]
                        pending_decision = t

    result = _assemble_result(
        dates, unhedged_nav, hedged_nav, cash_series, opt_series,
        trades_all, settlements, exclusions_all, coverage_by_round, positions,
        params, guard, hv_panel, snapshots, data,
        price_tier="A", mtm_stats=mtm_stats, iv_lookup=iv_lookup,
    )
    result["meta"]["nav_source"] = "portfolio_nav.unit_nav（TWR）× 期初总市值"
    result["meta"]["extension"] = {
        "spread_width_pct": spread_width, "gate": gate or None,
        "short_fail_count": short_fail_count, "gate_reject_count": gate_reject_count,
    }
    if delta_cash_benchmark:
        # 等 Delta 覆盖率、零保费的现货降仓对照：r_bench = (1 - ratio_t) * r_unhedged
        # ratio_t 与当日实际期权持仓同步（空仓期为 0），完全由开仓日信息锁定，无未来函数
        bench_nav = [float(unhedged_nav.iloc[0])]
        for i in range(1, len(dates)):
            cur_ratio = active_ratio_list[i]
            ru = float(unhedged_nav.iloc[i]) / float(unhedged_nav.iloc[i - 1]) - 1.0
            bench_nav.append(bench_nav[-1] * (1.0 + (1.0 - cur_ratio) * ru))
        bs = pd.Series(bench_nav, index=dates)
        pm = _period_metrics(unhedged_nav, bs, [], [], params, "full")
        vals = [v for v in active_ratio_list if v > 0]
        result["delta_cash_benchmark"] = {
            "metrics": pm,
            "avg_delta_ratio_pct": round(float(np.mean(vals)) * 100, 2) if vals else 0.0,
            "hedged_day_ratio_pct": round(len(vals) / max(len(active_ratio_list), 1) * 100.0, 2),
            "series": [round(float(x), 2) for x in bench_nav],
            "active_ratio": [round(float(x), 6) for x in active_ratio_list],
        }
    return result


def _annualized_vol(hv_panel, t, u):
    v = hv_panel.at[t, u] if (t in hv_panel.index and u in hv_panel.columns) else np.nan
    return float(v) if np.isfinite(v) else None


def brief(res):
    full = res["metrics_by_period"]["full"]
    out = {
        "unhedged": full["unhedged"], "hedged": full["hedged"], "delta": full["delta"],
        "tail_capture": {k: full.get(k) for k in ("downside_capture_pct", "upside_capture_pct")},
        "option_stats": full["option_stats"],
        "executability": res["executability"],
        "by_period": {k: {"unhedged": v.get("unhedged"), "hedged": v.get("hedged"),
                          "delta": v.get("delta"), "option_stats": v.get("option_stats")}
                      for k, v in res["metrics_by_period"].items()},
        "by_year": res.get("by_year"),
        "extension": res["meta"].get("extension"),
        "n_opened": len([t for t in res["trades"] if t.get("status") == "opened"]),
        "n_rejected": len([t for t in res["trades"] if t.get("status") == "no_valid_contract"]),
    }
    if "delta_cash_benchmark" in res:
        b = res["delta_cash_benchmark"]
        out["delta_cash_benchmark"] = {
            "full": b["metrics"], "avg_delta_ratio_pct": b["avg_delta_ratio_pct"],
            "hedged_day_ratio_pct": b["hedged_day_ratio_pct"],
        }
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

    # 等价性断言
    native = run_hedge_backtest(data_sep, BASE, plan_cache=plan_cache, iv_lookup=lk)
    ext = run_hedge_ext(data_sep, BASE, lk, plan_cache=plan_cache, delta_cash_benchmark=True)
    maxdiff = float(np.max(np.abs(np.array(native["series"]["hedged"]) - np.array(ext["series"]["hedged"]))))
    print(f"[equiv] max_abs_diff={maxdiff:.6f}, native={native['metrics_by_period']['full']['delta']['net_contribution_pct']}, "
          f"ext={ext['metrics_by_period']['full']['delta']['net_contribution_pct']}", flush=True)
    assert maxdiff < 0.01, f"扩展引擎与原生引擎不等价：maxdiff={maxdiff}"
    assert abs(native["metrics_by_period"]["full"]["delta"]["net_contribution_pct"] + 27.137) < 0.02

    out = {"start": START, "end": END, "is_end": BASE.is_end, "underlyings": list(U),
           "protocol": "Tier A 官方 IV 严格模式 + 口径分离 + 真实价门控 + budget_greedy",
           "spot_inference": spot_diag, "iv_lookup_keys": len(lk), "variants": {}}
    out["variants"]["A0_L3_base"] = brief(ext)
    out["variants"]["A0_L3_base"]["description"] = "P1 L3 基准：5% OTM / Delta80% / 预算1% / 常年滚动"

    variants = [
        # A 组：引擎原生可调（部分对冲、浅护跌、预算、回撤触发）
        ("A1_delta40", dict(target_delta_ratio=40.0), None, None, "5% OTM / Delta40% / 预算1%"),
        ("A2_delta20", dict(target_delta_ratio=20.0), None, None, "5% OTM / Delta20% / 预算1%"),
        ("A3_prot3_d80", dict(protection_pct=3.0), None, None, "3% OTM / Delta80% / 预算1%"),
        ("A4_prot3_d40", dict(protection_pct=3.0, target_delta_ratio=40.0), None, None, "3% OTM / Delta40% / 预算1%"),
        ("A5_prot2_d40", dict(protection_pct=2.0, target_delta_ratio=40.0), None, None, "2% OTM / Delta40% / 预算1%"),
        ("A6_prot3_d40_b05", dict(protection_pct=3.0, target_delta_ratio=40.0, budget_pct=0.5), None, None,
         "3% OTM / Delta40% / 预算0.5%"),
        ("A7_prot3_d40_dd10", dict(protection_pct=3.0, target_delta_ratio=40.0,
                                   trigger_mode="drawdown", trigger_drawdown_pct=10.0), None, None,
         "3% OTM / Delta40% + 回撤10%才开仓"),
        ("A8_prot5_d40_dd10", dict(target_delta_ratio=40.0,
                                   trigger_mode="drawdown", trigger_drawdown_pct=10.0), None, None,
         "5% OTM / Delta40% + 回撤10%才开仓"),
        # B 组：熊市价差（双腿，净权利金降低、赔付封顶）
        ("B1_spread5_15_d80", {}, 15.0, None, "买5% OTM + 卖20% OTM / Delta80% / 预算1%"),
        ("B2_spread5_10_d80", {}, 10.0, None, "买5% OTM + 卖15% OTM / Delta80% / 预算1%"),
        ("B3_spread3_10_d80", dict(protection_pct=3.0), 10.0, None, "买3% OTM + 卖13% OTM / Delta80% / 预算1%"),
        ("B4_spread3_10_d40", dict(protection_pct=3.0, target_delta_ratio=40.0), 10.0, None,
         "买3% OTM + 卖13% OTM / Delta40% / 预算1%"),
        # C 组：估值/波动率/回撤状态门控（只用决策日及之前信息）
        ("C1_vrpr_le_1pct", dict(protection_pct=3.0, target_delta_ratio=40.0), None,
         {"vrpr_max": 0.01}, "3% OTM / Delta40% + VRPR<=1% 才买"),
        ("C2_vrpr_le_3pct", dict(protection_pct=3.0, target_delta_ratio=40.0), None,
         {"vrpr_max": 0.03}, "3% OTM / Delta40% + VRPR<=3% 才买"),
        ("C3_hvpct_ge_60", dict(protection_pct=3.0, target_delta_ratio=40.0), None,
         {"hv_pct_min": 0.60}, "3% OTM / Delta40% + HV60 分位>=60% 才买"),
        ("C4_vrpr3_hv60", dict(protection_pct=3.0, target_delta_ratio=40.0), None,
         {"vrpr_max": 0.03, "hv_pct_min": 0.60}, "3% OTM / Delta40% + 低VRPR且高HV分位"),
        ("C5_dd15_vrpr3", dict(protection_pct=3.0, target_delta_ratio=40.0), None,
         {"dd_min": 15.0, "vrpr_max": 0.03}, "3% OTM / Delta40% + 回撤>=15% 且 VRPR<=3%"),
        # B+C 组合：价差 + 门控
        ("D1_spread3_10_vrpr3_hv60", dict(protection_pct=3.0, target_delta_ratio=40.0), 10.0,
         {"vrpr_max": 0.03, "hv_pct_min": 0.60}, "买3%卖13%价差 / Delta40% + 低VRPR高HV分位"),
    ]
    for name, kw, width, gate, desc in variants:
        ts = time.time()
        p = replace(BASE, **kw)
        r = run_hedge_ext(data_sep, p, lk, plan_cache=plan_cache, spread_width=width,
                          gate=gate, delta_cash_benchmark=name in ("A1_delta40", "A4_prot3_d40", "B1_spread5_15_d80"))
        b = brief(r)
        b["description"] = desc
        b["params"] = {k: (list(v) if isinstance(v, tuple) else v) for k, v in asdict(p).items()
                       if k in ("protection_pct", "target_delta_ratio", "budget_pct", "trigger_mode",
                                "trigger_drawdown_pct", "require_real_price", "execution_mode")}
        out["variants"][name] = b
        d = r["metrics_by_period"]["full"]["delta"]
        print(f"  {name:28s} net={d['net_contribution_pct']:8.2f}%  dd_imp={d['max_drawdown_improvement_pct']:7.2f}% "
              f"cost={r['metrics_by_period']['full']['option_stats']['annualized_cost_pct']:6.2f}% "
              f"n={b['n_opened']:3d}  {time.time()-ts:.1f}s", flush=True)

    (HERE / "correct_hedging_research.json").write_text(
        json.dumps(out, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    print(f"DONE total={time.time()-t0:.1f}s", flush=True)
    conn.close()


if __name__ == "__main__":
    main()
