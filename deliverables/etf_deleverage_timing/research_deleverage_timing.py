#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 降仓时机：基于历史数据的判定方法与实证（只读生产库，2026-12-30）。

三层证据链：
  ① 信号可观测性与可得时点（全部 t 日及之前数据，t+1 执行）；
  ② 信号与「未来风险状态」（20/60 日最大回撤与波动）的历史关联，非方向预测；
  ③ 降仓规则在成本对称、IS/OOS 与阈值网格下的风险调整结果。
关键纪律：分位一律用截至 t 的滚动窗口，禁止全样本分位；分组边界由 IS 期固定；
不挑 OOS 最优参数；ORACLE 完美信息仅作不可实现的上界诊断。
"""
import json
import sqlite3
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT))
from src.analysis.etf_option_backtest import compute_nav_metrics  # noqa: E402

DB = ROOT / "data" / "database" / "portfolio.db"
IS_END = "2021-12-31"
TRADING_DAYS = 252
COST_GRID_BPS = (0.0, 5.0, 10.0, 20.0)
CASH_MAX_GRID = (0.30, 0.50, 0.80)
SHARP_MONTHS_JSON = ROOT / "deliverables" / "etf_option_tier_a_p1" / "monthly_hedge_2025_2026.json"


def rolling_pct(s, win=252, minp=120):
    """截至当前行的滚动历史分位（含当前值）。"""
    return pd.Series(s, dtype=float).rolling(win, min_periods=minp).apply(
        lambda x: float((x <= x[-1]).mean()), raw=True)


def load():
    conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True)
    nav = pd.read_sql_query("SELECT date,unit_nav,total_value FROM portfolio_nav ORDER BY date", conn)
    nav["date"] = nav["date"].astype(str)
    nav["unit_nav"] = pd.to_numeric(nav["unit_nav"], errors="coerce")
    feat = pd.read_sql_query(
        "SELECT date,code,ma20,ma60,rsi_14,boll_mid FROM etf_features", conn)
    price = pd.read_sql_query("SELECT date,code,close FROM etf_price_history", conn)
    pe = pd.read_sql_query(
        "SELECT date,index_code,pe FROM index_pe_history WHERE pe IS NOT NULL", conn)
    sent = pd.read_sql_query(
        "SELECT date,indicator_code,value FROM market_sentiment WHERE indicator_code='MARGIN_TOTAL'", conn)
    sigstats = pd.read_sql_query(
        "SELECT indicator,signal_value,signal_direction,forward_window,market_regime,scope,"
        "sample_count,hit_count,hit_rate,weighted_hit_rate,stability_score FROM signal_backtest_stats", conn)
    conn.close()
    for d in (feat, price, pe, sent):
        d["date"] = d["date"].astype(str)
    return nav, feat, price, pe, sent, sigstats


def build_signals(nav, feat, price, pe, sent):
    dates = nav["date"].tolist()
    u = nav.set_index("date")["unit_nav"].astype(float)
    r = u.pct_change()

    out = pd.DataFrame(index=pd.Index(dates, name="date"))
    out["unit_nav"] = u
    out["ret"] = r
    # 1) 组合回撤（相对历史峰值）
    out["dd"] = u / u.cummax() - 1.0
    # 2) 已实现波动的滚动历史分位
    vol60 = r.rolling(60, min_periods=40).std(ddof=1) * np.sqrt(TRADING_DAYS)
    out["vol60"] = vol60
    out["vol_pct"] = rolling_pct(vol60)
    # 3) 趋势（净值低于 60 日均线）
    out["ma60_nav"] = u.rolling(60, min_periods=40).mean()
    out["trend_bad"] = (u < out["ma60_nav"]).astype(float)

    # 4) ETF 横截面：跌破 MA60 占比 / RSI 超买占比
    # 口径分离铁律：etf_price_history.close 为前复权(qfq)，etf_features.ma60 由未复权价算出，
    # 二者直接比较会使 below 恒为 0（实测 2186/2186 行全 False）。故用同一 qfq 序列自算 MA60。
    px = price.copy()
    px["close"] = pd.to_numeric(px["close"], errors="coerce")
    px = px.dropna(subset=["close"]).sort_values(["code", "date"])
    px["ma60_qfq"] = px.groupby("code")["close"].transform(
        lambda s: s.rolling(60, min_periods=40).mean())
    m = px.merge(feat[["date", "code", "rsi_14"]], on=["date", "code"], how="left")
    m["rsi_14"] = pd.to_numeric(m["rsi_14"], errors="coerce")
    m = m.dropna(subset=["ma60_qfq"])
    below = (m["close"] < m["ma60_qfq"]).astype(float)
    rsi_hot = (m["rsi_14"] > 70).astype(float)
    m = m.assign(below=below, hot=rsi_hot)
    cs_below = m.groupby("date")["below"].mean()
    cs_hot = m.groupby("date")["hot"].mean()
    cs_n = m.groupby("date")["below"].count()
    # 5) 指数 PE 的滚动历史分位（000300 主口径；另存 000905 / 000688 备核）
    pe["pe"] = pd.to_numeric(pe["pe"], errors="coerce")
    for code, label in (("000300", "pe300"), ("000905", "pe905"), ("000688", "pe688")):
        s = pe[pe["index_code"] == code].dropna(subset=["pe"]).groupby("date")["pe"].mean().sort_index()
        p = rolling_pct(s)
        out[label + "_pct"] = p.reindex(dates).ffill().values
    # 6) 两融余额 20 观测期变化率的滚动历史分位
    sv = sent[["date", "value"]].dropna().groupby("date")["value"].mean().sort_index()
    sv = pd.to_numeric(sv, errors="coerce")
    mom20 = sv.pct_change(20)
    out["margin_mom_pct"] = rolling_pct(mom20).reindex(dates).ffill().values

    out["below_ma60_ratio"] = cs_below.reindex(dates).ffill().values
    out["rsi_hot_ratio"] = cs_hot.reindex(dates).ffill().values
    out["breadth_n_codes"] = cs_n.reindex(dates).ffill().values

    # 覆盖率（显式标记，避免静默缺口）
    coverage = {k: round(float(out[k].notna().mean()) * 100, 2) for k in
                ("dd", "vol_pct", "trend_bad", "below_ma60_ratio", "rsi_hot_ratio",
                 "pe300_pct", "pe905_pct", "pe688_pct", "margin_mom_pct")}
    return out, coverage


def binary_signals(df):
    """各信号族的二元「降仓」判定（t 日可得）；信号不可用时显式取 0（不降仓）。"""
    b = pd.DataFrame(index=df.index)

    def rule(src, op, th):
        v = pd.Series(src, index=df.index, dtype=float)
        ok = v.notna()
        hit = (v >= th) if op == "ge" else (v <= th)
        return (ok & hit).astype(float)

    for name, th in (("dd5", -0.05), ("dd10", -0.10), ("dd15", -0.15), ("dd20", -0.20)):
        b[name] = rule(df["dd"], "le", th)
    for name, q in (("vol60", 0.60), ("vol70", 0.70), ("vol80", 0.80), ("vol90", 0.90)):
        b[name] = rule(df["vol_pct"], "ge", q)
    b["trend"] = df["trend_bad"].fillna(0.0).astype(float)
    for name, q in (("breadth50", 0.50), ("breadth60", 0.60), ("breadth70", 0.70)):
        b[name] = rule(df["below_ma60_ratio"], "ge", q)
    b["rsi_hot"] = rule(df["rsi_hot_ratio"], "ge", 0.30)
    for name, q in (("pe70", 0.70), ("pe80", 0.80), ("pe90", 0.90)):
        b[name] = rule(df["pe300_pct"], "ge", q)
    for name, q in (("margin30", 0.30), ("margin20", 0.20)):
        b[name] = rule(df["margin_mom_pct"], "le", q)
    # 多信号投票（6 个主族各取一个代表阈值）
    cols = ["dd10", "vol70", "trend", "breadth60", "pe80", "margin30"]
    vote = b[cols].sum(axis=1)
    b["vote2"] = (vote >= 2).astype(float)
    b["vote3"] = (vote >= 3).astype(float)
    b["vote4"] = (vote >= 4).astype(float)
    return b, vote, cols


def backtest(df, cash_t, cost_bps=10.0, base=None):
    """t 日信号 → t+1 现金比例；现金收益按 0（保守）；换手按单边费率扣费。"""
    c = pd.Series(cash_t, index=df.index, dtype=float).fillna(0.0).clip(0.0, 1.0)
    c_prev = c.shift(1).fillna(0.0)
    r = df["ret"].fillna(0.0)
    turnover = c_prev.diff().abs().fillna(c_prev)
    cost = turnover * cost_bps / 10000.0
    rr = (1.0 - c_prev) * r - cost
    nav = (1.0 + rr).cumprod()
    if base is not None:
        nav = nav * base
    return nav, c_prev, turnover, cost


def metrics(nav):
    return compute_nav_metrics(nav, 0.0, TRADING_DAYS)


def safe_round(v, nd=4):
    try:
        f = float(v)
        return round(f, nd) if np.isfinite(f) else None
    except (TypeError, ValueError):
        return None


def clean_nan(obj):
    """递归把 NaN/Inf 转为 None，保证 JSON 合规（不静默写 NaN 字面量）。"""
    if isinstance(obj, dict):
        return {k: clean_nan(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [clean_nan(v) for v in obj]
    if isinstance(obj, (float, np.floating)) and not np.isfinite(obj):
        return None
    return obj


def period_slice(idx, start=None, end=None):
    m = np.ones(len(idx), dtype=bool)
    if start:
        m &= np.array([d >= start for d in idx])
    if end:
        m &= np.array([d <= end for d in idx])
    return m


def main():
    t0 = time.time()
    nav, feat, price, pe, sent, sigstats = load()
    df, coverage = build_signals(nav, feat, price, pe, sent)
    b, vote, vote_cols = binary_signals(df)
    dates = list(df.index)
    base = float(nav["total_value"].iloc[0])
    idx = pd.Index(dates, name="date")

    # 基准（买入持有）
    nav_u = df["unit_nav"] / float(df["unit_nav"].iloc[0]) * base
    m_u_full = metrics(nav_u)
    m_u_is = metrics(nav_u[period_slice(idx, end=IS_END)])
    m_u_oos = metrics(nav_u[period_slice(idx, start="2022-01-01")])
    print(f"[load] {time.time()-t0:.1f}s days={len(dates)} base={base:.0f}", flush=True)
    print("[baseline]", m_u_full, flush=True)

    # ── 风险状态关联检验 ──────────────────────────────────────────────────
    u = df["unit_nav"].astype(float)
    arr = u.values
    r_arr = df["ret"].fillna(0.0).values
    fwd_dd20 = pd.Series(index=idx, dtype=float)
    fwd_dd60 = pd.Series(index=idx, dtype=float)
    fwd_vol20 = pd.Series(index=idx, dtype=float)
    fwd_ret20 = pd.Series(index=idx, dtype=float)
    for i in range(len(arr)):
        if np.isfinite(arr[i]) and arr[i] > 0:
            seg = arr[i:min(i + 21, len(arr))]
            fwd_dd20.iloc[i] = float((seg / arr[i] - 1.0).min()) * 100.0 if len(seg) > 1 else np.nan
            seg60 = arr[i:min(i + 61, len(arr))]
            fwd_dd60.iloc[i] = float((seg60 / arr[i] - 1.0).min()) * 100.0 if len(seg60) > 1 else np.nan
            rr = r_arr[i + 1:min(i + 21, len(r_arr))]
            fwd_vol20.iloc[i] = float(np.std(rr, ddof=1) * np.sqrt(TRADING_DAYS) * 100.0) if len(rr) > 1 else np.nan
            fwd_ret20.iloc[i] = float((arr[min(i + 20, len(arr) - 1)] / arr[i] - 1.0) * 100.0)
    df["fwd_dd20"], df["fwd_dd60"] = fwd_dd20, fwd_dd60
    df["fwd_vol20"], df["fwd_ret20"] = fwd_vol20, fwd_ret20

    cont_signals = {
        "dd": ("回撤深度（-dd，越大越深）", -df["dd"]),
        "vol_pct": ("60日波动历史分位", df["vol_pct"]),
        "below_ma60_ratio": ("ETF跌破MA60占比", df["below_ma60_ratio"]),
        "rsi_hot_ratio": ("RSI超买占比", df["rsi_hot_ratio"]),
        "pe300_pct": ("沪深300 PE历史分位", df["pe300_pct"]),
        "margin_mom_pct": ("两融20期动量分位（越小越弱）", -df["margin_mom_pct"]),
        "vote": ("六族信号投票数", vote.astype(float)),
    }
    is_mask = period_slice(idx, end=IS_END)
    oos_mask = period_slice(idx, start="2022-01-01")
    assoc = {}
    for key, (label, s) in cont_signals.items():
        s = pd.Series(s, index=idx, dtype=float)
        vals_is = s[is_mask].dropna().values.astype(float)
        raw_edges = np.nanquantile(vals_is, [0.2, 0.4, 0.6, 0.8])
        edges = np.unique(raw_edges)
        sv = s.values.astype(float)
        if len(edges) >= 2:
            grp_all = np.where(np.isnan(sv), -1, np.digitize(sv, edges))
            n_groups, mode = len(edges) + 1, "IS分位边界(去重)"
        else:
            med = float(np.nanmedian(vals_is))
            grp_all = np.where(np.isnan(sv), -1, (sv > med).astype(int))
            n_groups, mode = 2, "二元(低变异降级)"
        row = {"label": label, "edges_is": [round(float(x), 4) for x in edges],
               "grouping_mode": mode, "n_groups": n_groups, "groups": []}
        for g in range(n_groups):
            sel = (grp_all == g)
            sub = df[sel]
            row["groups"].append({
                "group": g + 1, "n": int(sel.sum()),
                "mean_signal": safe_round(s[sel].mean()) if sel.any() else None,
                "mean_fwd_dd20": safe_round(sub["fwd_dd20"].mean(), 3) if len(sub) else None,
                "mean_fwd_dd60": safe_round(sub["fwd_dd60"].mean(), 3) if len(sub) else None,
                "mean_fwd_vol20": safe_round(sub["fwd_vol20"].mean(), 3) if len(sub) else None,
                "mean_fwd_ret20": safe_round(sub["fwd_ret20"].mean(), 3) if len(sub) else None,
            })
        # 单调性：信号值 vs 未来 20 日最大回撤 / 波动 / 收益 的 Spearman
        for target in ("fwd_dd20", "fwd_vol20", "fwd_ret20"):
            pair = pd.DataFrame({"s": s, "t": df[target]}).dropna()
            row[f"spearman_{target}_full"] = safe_round(pair["s"].corr(pair["t"], method="spearman")) if len(pair) > 20 else None
            pair_is = pair.loc[pair.index <= IS_END]
            pair_oos = pair.loc[pair.index > IS_END]
            row[f"spearman_{target}_is"] = safe_round(pair_is["s"].corr(pair_is["t"], method="spearman")) if len(pair_is) > 20 else None
            row[f"spearman_{target}_oos"] = safe_round(pair_oos["s"].corr(pair_oos["t"], method="spearman")) if len(pair_oos) > 20 else None
        assoc[key] = row

    # ── 规则网格 ─────────────────────────────────────────────────────────
    results = {}
    families = {
        "dd5": "回撤≥5%", "dd10": "回撤≥10%", "dd15": "回撤≥15%", "dd20": "回撤≥20%",
        "vol60": "波动分位≥60%", "vol70": "波动分位≥70%", "vol80": "波动分位≥80%", "vol90": "波动分位≥90%",
        "trend": "净值<MA60", "breadth50": "跌破MA60占比≥50%", "breadth60": "≥60%", "breadth70": "≥70%",
        "rsi_hot": "RSI超买占比≥30%", "pe70": "PE分位≥70%", "pe80": "PE分位≥80%", "pe90": "PE分位≥90%",
        "margin30": "两融动量分位≤30%", "margin20": "≤20%",
        "vote2": "六族投票≥2", "vote3": "六族投票≥3", "vote4": "六族投票≥4",
    }
    for name, sig in b.items():
        for cmax in CASH_MAX_GRID:
            cash = sig * cmax
            key = f"{name}__c{int(cmax * 100)}"
            for bps in COST_GRID_BPS:
                nv, cp, to, co = backtest(df, cash, bps, base)
                mf = metrics(nv)
                mi = metrics(nv[period_slice(idx, end=IS_END)])
                mo = metrics(nv[period_slice(idx, start="2022-01-01")])
                results.setdefault(key, {"signal": name, "desc": families.get(name, name),
                                         "cash_max": cmax, "by_cost": {}})
                results[key]["by_cost"][str(bps)] = {
                    "full": mf, "IS": mi, "OOS": mo,
                    "delta_full": {k: round((mf[k] or 0) - (m_u_full[k] or 0), 4) for k in mf},
                    "delta_OOS": {k: round((mo[k] or 0) - (m_u_oos[k] or 0), 4) for k in mo},
                    "deleveraged_day_pct": round(float((cp > 0).mean()) * 100, 2),
                    "mean_cash_pct": round(float(cp.mean()) * 100, 2),
                    "n_rebalance": int((to > 1e-9).sum()),
                    "annualized_cost_pct": round(float(co.mean()) * TRADING_DAYS * 100, 4),
                }

    # 主口径 = 10bp 成本；IS 选参 → OOS 检验（不挑 OOS 最优）
    primary = {k: v["by_cost"]["10.0"] for k, v in results.items()}
    is_best_calmar = max(primary, key=lambda k: (primary[k]["IS"]["calmar_ratio"] or -1e9))
    oos_by_calmar = sorted(primary, key=lambda k: (primary[k]["delta_OOS"]["calmar_ratio"] or -1e9), reverse=True)

    # 早期预警能力诊断：以「未来 20 日最大回撤 ≤ -8%」为事后风险事件标签（仅评估，不可实现）
    y = (df["fwd_dd20"] <= -8.0).astype(float)
    y.loc[df["fwd_dd20"].isna()] = np.nan
    base_rate = float(y.mean())

    def auc_score(s):
        pair = pd.DataFrame({"s": pd.Series(s, index=idx, dtype=float), "y": y}).dropna()
        pos, neg = pair[pair["y"] == 1]["s"], pair[pair["y"] == 0]["s"]
        if len(pos) == 0 or len(neg) == 0:
            return None
        ranks = pd.concat([pos, neg]).rank(method="average").values
        n1, n0 = len(pos), len(neg)
        return safe_round((ranks[:n1].sum() - n1 * (n1 + 1) / 2) / (n1 * n0))

    early = {"event": "未来20日最大回撤≥8%（事后标签，仅评估）",
             "event_base_rate_pct": round(base_rate * 100, 2), "binary": {}, "continuous_auc": {}}
    for name in ("dd5", "dd10", "dd15", "vol70", "vol80", "trend", "breadth50", "breadth60",
                 "rsi_hot", "pe80", "margin30", "margin20", "vote2", "vote3", "vote4"):
        sig = b[name].astype(float)
        valid = y.notna()
        tp = float(((sig == 1) & (y == 1) & valid).sum())
        fp = float(((sig == 1) & (y == 0) & valid).sum())
        npos, nneg = float(((y == 1) & valid).sum()), float(((y == 0) & valid).sum())
        nsig = float(((sig == 1) & valid).sum())
        hit = tp / npos if npos else None
        far = fp / nneg if nneg else None
        early["binary"][name] = {
            "trigger_rate_on_event_pct": safe_round(hit * 100, 2) if hit is not None else None,
            "false_alarm_pct": safe_round(far * 100, 2) if far is not None else None,
            "precision_pct": safe_round(tp / nsig * 100, 2) if nsig else None,
            "lift": safe_round(hit / far, 3) if (hit is not None and far and far > 0) else None,
            "signal_fire_pct": safe_round(nsig / float(valid.sum()) * 100, 2),
        }
    for key, (label, s) in cont_signals.items():
        early["continuous_auc"][key] = {"label": label, "auc": auc_score(s)}
    # ORACLE 上界（事后完美信息，仅诊断，不可实现）
    oracle = {}
    for th in (-5.0, -8.0, -10.0):
        sig = (df["fwd_dd20"] <= th).astype(float)
        nv, cp, to, co = backtest(df, sig * 0.8, 10.0, base)
        oracle[str(th)] = {"metrics": metrics(nv), "deleveraged_day_pct": round(float((cp > 0).mean()) * 100, 2),
                           "note": "使用未来 20 日实际最大回撤，属事后完美信息，不可实现，仅作上界诊断"}

    # 年度分化 + 急跌月（引用上一轮只读 JSON 的月份清单）
    monthly = []
    best_sig = is_best_calmar.split("__")[0]
    best_cmax = float(is_best_calmar.split("__c")[1]) / 100
    nv_is, cp_is, _, _ = backtest(df, b[best_sig] * best_cmax, 10.0, base)
    oos_best_key = oos_by_calmar[0]
    oos_sig = oos_best_key.split("__")[0]
    oos_cmax = float(oos_best_key.split("__c")[1]) / 100
    nv_oos, cp_oos, _, _ = backtest(df, b[oos_sig] * oos_cmax, 10.0, base)
    for ym in sorted({d[:7] for d in dates if d[:4] in ("2025", "2026")}):
        ds = [d for d in dates if d[:7] == ym]
        if not ds:
            continue
        anchor = max([d for d in dates if d < ds[0]])
        u0, u1 = float(nav_u.loc[anchor]), float(nav_u.loc[ds[-1]])
        h0, h1 = float(nv_is.loc[anchor]), float(nv_is.loc[ds[-1]])
        o0, o1 = float(nv_oos.loc[anchor]), float(nv_oos.loc[ds[-1]])
        monthly.append({"month": ym, "unhedged_pct": round((u1 / u0 - 1) * 100, 3),
                        "deleveraged_pct": round((h1 / h0 - 1) * 100, 3),
                        "gain_pct": round((h1 / h0 - u1 / u0) * 100, 3),
                        "mean_cash_pct": round(float(cp_is.loc[ds].mean()) * 100, 2),
                        "oos_best_pct": round((o1 / o0 - 1) * 100, 3),
                        "oos_best_gain_pct": round((o1 / o0 - u1 / u0) * 100, 3),
                        "oos_best_mean_cash_pct": round(float(cp_oos.loc[ds].mean()) * 100, 2)})
    sharp_months = []
    if SHARP_MONTHS_JSON.exists():
        prev = json.loads(SHARP_MONTHS_JSON.read_text(encoding="utf-8"))
        sharp_months = [r["month"] for r in prev["months"] if r["is_sharp_drop"]]

    # 既有信号回测统计盘点（独立证据，非决策变量）
    ss20 = sigstats[sigstats["forward_window"] == 20].copy()
    ss_summary = []
    for ind, sub in ss20.groupby("indicator"):
        w = pd.to_numeric(sub["weighted_hit_rate"], errors="coerce")
        h = pd.to_numeric(sub["hit_rate"], errors="coerce")
        ss_summary.append({"indicator": ind, "n": int(len(sub)),
                           "mean_hit_rate": safe_round(h.mean()),
                           "mean_weighted_hit_rate": safe_round(w.mean()),
                           "mean_stability": safe_round(pd.to_numeric(sub["stability_score"], errors="coerce").mean())})

    # 信号质量显式标记：恒定性 / 离散度 / 覆盖率（防「恒 0 信号」静默进入网格）
    signal_quality = {}
    for key, (label, s) in cont_signals.items():
        v = pd.Series(s, index=idx, dtype=float)
        signal_quality[key] = {
            "label": label, "n_valid": int(v.notna().sum()),
            "coverage_pct": round(float(v.notna().mean()) * 100, 2),
            "n_unique": int(v.nunique()),
            "mean": safe_round(v.mean(), 5), "std": safe_round(v.std(), 5),
            "is_constant": bool(v.dropna().nunique() <= 1),
        }

    out = {
        "start": dates[0], "end": dates[-1], "is_end": IS_END, "n_days": len(dates),
        "base_value": round(base, 2), "cost_grid_bps": list(COST_GRID_BPS),
        "cash_max_grid": list(CASH_MAX_GRID), "primary_cost_bps": 10.0,
        "protocol": "t 日信号（仅历史数据、滚动分位）→ t+1 现金比例；现金收益 0；换手单边费率；无未来函数",
        "coverage_pct": coverage,
        "signal_quality": signal_quality,
        "baseline": {"full": m_u_full, "IS": m_u_is, "OOS": m_u_oos},
        "association": assoc,
        "signal_families": families, "vote_components": vote_cols,
        "grid": results,
        "grid_summary": {
            "n_combos": len(primary),
            "oos_dcalmar_median": round(float(np.median([v["delta_OOS"]["calmar_ratio"] for v in primary.values()])), 4),
            "oos_dcalmar_positive_pct": round(float(np.mean([v["delta_OOS"]["calmar_ratio"] > 0 for v in primary.values()])) * 100, 2),
            "oos_dmdd_median": round(float(np.median([v["delta_OOS"]["max_drawdown_pct"] for v in primary.values()])), 4),
            "oos_dmdd_improved_pct": round(float(np.mean([v["delta_OOS"]["max_drawdown_pct"] > 0 for v in primary.values()])) * 100, 2),
            "oos_dann_median": round(float(np.median([v["delta_OOS"]["annualized_return_pct"] for v in primary.values()])), 4),
            "oos_dann_positive_pct": round(float(np.mean([v["delta_OOS"]["annualized_return_pct"] > 0 for v in primary.values()])) * 100, 2),
            "is_best_by_calmar": is_best_calmar,
            "is_best_oos_calmar_rank": oos_by_calmar.index(is_best_calmar) + 1,
            "oos_top5": oos_by_calmar[:5],
        },
        "oracle": oracle,
        "early_warning": early,
        "monthly_rules": {"is_best": is_best_calmar, "oos_best": oos_best_key},
        "monthly_2025_2026": monthly,
        "sharp_months_from_previous": sharp_months,
        "existing_signal_stats": ss_summary,
    }
    (HERE / "deleverage_timing_research.json").write_text(
        json.dumps(clean_nan(out), ensure_ascii=False, indent=2, default=str, allow_nan=False), encoding="utf-8")

    # 逐日面板（便于复核）
    nv_best, cp_best, _, _ = backtest(df, b[best_sig] * best_cmax, 10.0, base)
    panel = df[["unit_nav", "dd", "vol_pct", "below_ma60_ratio", "rsi_hot_ratio", "pe300_pct",
                "margin_mom_pct", "fwd_dd20", "fwd_vol20"]].copy()
    panel["vote"] = vote
    panel["nav_buy_hold"] = nav_u
    panel["nav_deleveraged"] = nv_best
    panel["cash_ratio"] = cp_best
    panel.to_csv(HERE / "deleverage_timing_daily.csv", encoding="utf-8-sig")
    print(f"[grid] combos={len(results)}, IS_best={is_best_calmar}, OOS_rank={out['grid_summary']['is_best_oos_calmar_rank']}", flush=True)
    print(f"[assoc] done, [monthly] {len(monthly)} rows", flush=True)
    print(f"DONE {time.time()-t0:.1f}s", flush=True)


if __name__ == "__main__":
    main()
