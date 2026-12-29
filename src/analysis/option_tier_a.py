# -*- coding: utf-8 -*-
"""Tier A 官方 IV 校准与 Tier A/B 对账（只读缓存表，不写库）。

核心产出
--------
1. build_iv_lookup: 将 option_iv_daily(+option_contract_daily) 组织成
   (exec_date, underlying, expiry_date) -> {strike: {iv, delta, contract_id, ...}}
   供 etf_option_backtest.run_hedge_backtest(iv_lookup=...) 严格模式使用。
2. reconcile_iv_vs_hv: 在「同日、同标的、同到期月、同执行规则」下量化
   官方 IV 相对 HV60 的隐含波动率风险溢价（VRPR_implied = IV_official - HV60），
   并核对官方 Delta 与 B-S(官方 IV) Delta、B-S 价与新浪真实成交价。
"""
from __future__ import annotations

import math
import sqlite3
from datetime import date
from typing import Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.analysis.etf_option_backtest import (
    CONTRACT_MULTIPLIER, VOLUME_SENTINEL_INT32_MAX, _annualized_vol_window,
    next_roll_expiry, round_strike,
)
from src.analysis.etf_option_pricing import bs_put_greeks, bs_put_price, expiry_from_ym


def _to_f(v):
    if v is None or (isinstance(v, float) and math.isnan(v)):
        return None
    try:
        f = float(v)
        return None if math.isnan(f) else f
    except (TypeError, ValueError):
        return None


def _clean_volume(v):
    """INT32_MAX 哨兵非真实成交量，统一清洗为缺失（None），禁止当「天量」通过流动性门控。"""
    f = _to_f(v)
    return None if (f is None or f >= VOLUME_SENTINEL_INT32_MAX) else f


def _sentinel_row_count(conn: sqlite3.Connection) -> int:
    try:
        return int(pd.read_sql_query(
            f"SELECT COUNT(*) AS n FROM option_contract_daily WHERE volume >= {VOLUME_SENTINEL_INT32_MAX}",
            conn).iloc[0]["n"])
    except pd.errors.DatabaseError:
        return 0


def build_iv_lookup(
    conn: sqlite3.Connection,
    start: Optional[str] = None,
    end: Optional[str] = None,
    underlyings: Iterable[str] = ("510300", "510500", "588000"),
    include_contract_daily: bool = True,
) -> dict:
    """从缓存表构建严格 Tier A 定价字典。

    key = (date, underlying, expiry_iso)
    value = {"strikes": {strike: {"iv", "official_delta", "contract_id", "security_id",
                                  "open", "close", "price", "volume"}}}
    """
    u_list = list(underlyings)
    sql = ("SELECT date, security_id, contract_id, underlying, cp, expiry_ym, strike, "
           "delta, iv FROM option_iv_daily WHERE cp='P' AND iv>0.005 AND iv<2.0 "
           "AND underlying IN ({})").format(",".join("?" for _ in u_list))
    params: List = list(u_list)
    if start:
        sql += " AND date>=?"
        params.append(start)
    if end:
        sql += " AND date<=?"
        params.append(end)
    df = pd.read_sql_query(sql, conn, params=params)
    contract_map: Dict[str, dict] = {}
    if include_contract_daily:
        try:
            cd = pd.read_sql_query(
                "SELECT date, security_id, open, high, low, close, volume FROM option_contract_daily", conn)
            for r in cd.to_dict("records"):
                contract_map[(str(r["date"]), str(r["security_id"]))] = {
                    "open": _to_f(r["open"]), "close": _to_f(r["close"]),
                    "volume": _clean_volume(r["volume"]),
                }
        except pd.errors.DatabaseError:
            contract_map = {}

    lookup: dict = {}
    for r in df.to_dict("records"):
        k = _to_f(r["strike"])
        iv = _to_f(r["iv"])
        if k is None or k <= 0 or iv is None:
            continue
        exp = expiry_from_ym(str(r["expiry_ym"]))
        if exp is None:
            continue
        key = (str(r["date"]), str(r["underlying"]), exp.isoformat())
        cd = contract_map.get((str(r["date"]), str(r["security_id"])), {})
        real_open = cd.get("open")
        bucket = lookup.setdefault(key, {"strikes": {}})
        bucket["strikes"][round(k, 4)] = {
            "iv": iv,
            "official_delta": _to_f(r["delta"]),
            "contract_id": str(r["contract_id"]),
            "security_id": str(r["security_id"]),
            "open": real_open,
            "close": cd.get("close"),
            "volume": cd.get("volume"),
            "price": real_open,  # 执行价优先新浪开盘价；缺失时引擎退守 B-S(官方 IV)
        }
    return lookup


def infer_unadjusted_spot(
    conn: sqlite3.Connection,
    close_panel: pd.DataFrame,
    open_panel: pd.DataFrame,
    underlyings: Iterable[str] = ("510300", "510500", "588000"),
    risk_free_rate: float = 0.025,
    min_contracts: int = 5,
) -> Tuple[pd.DataFrame, pd.DataFrame, dict]:
    """用上交所官方 Delta + IV 反推未复权现货价，消除 qfq 价与期权行权价口径错配。

    原理：对同日同标的近月认沽，以 B-S Delta 对标的价 S 做最小二乘拟合；
    2026-12-28（qfq=不复权）实测反推 S=3.970 vs 真实 3.971，RMSE<0.01。
    返回 (unadj_close_panel, unadj_open_panel, diagnostics)。
    """
    from scipy.optimize import minimize_scalar
    u_list = list(underlyings)
    df = pd.read_sql_query(
        "SELECT date, underlying, expiry_ym, strike, iv, delta FROM option_iv_daily "
        "WHERE cp='P' AND iv>0.05 AND iv<1.0 AND delta<0 AND delta>-0.999 "
        "AND underlying IN ({})".format(",".join("?" for _ in u_list)), conn, params=u_list)
    if df.empty:
        raise ValueError("option_iv_daily 无有效认沽 IV/Delta，无法反推未复权现货价")
    df["expiry_ym"] = df["expiry_ym"].astype(str)
    exp_date = {ym: expiry_from_ym(ym) for ym in df["expiry_ym"].unique()}
    df["_exp"] = df["expiry_ym"].map(exp_date)
    df["date"] = df["date"].astype(str)
    df = df[df["_exp"].notna()]
    df["_dt"] = [(e - date.fromisoformat(d)).days for d, e in zip(df["date"], df["_exp"])]
    df = df[df["_dt"] > 0]

    factor_records: List[dict] = []
    rmse_list: List[float] = []
    for (d, u), sub in df.groupby(["date", "underlying"], sort=True):
        if u not in close_panel.columns or d not in close_panel.index:
            continue
        qfq = float(close_panel.at[d, u])
        if not np.isfinite(qfq) or qfq <= 0:
            continue
        near = sub[sub["_dt"] == sub["_dt"].min()]
        if len(near) < min_contracts:
            continue
        T = float(near["_dt"].iloc[0]) / 365.0
        ks = near["strike"].astype(float).to_numpy()
        ivs = near["iv"].astype(float).to_numpy()
        deltas = near["delta"].astype(float).to_numpy()

        def sse(s):
            g = np.array([bs_put_greeks(s, float(k), T, risk_free_rate, float(v))["delta"]
                          for k, v in zip(ks, ivs)], dtype=float)
            return float(np.sum((g - deltas) ** 2))

        lo, hi = qfq * 0.80, qfq * 1.60
        opt = minimize_scalar(sse, bounds=(lo, hi), method="bounded",
                              options={"xatol": 1e-4})
        if not opt.success or not np.isfinite(opt.x):
            continue
        rmse = math.sqrt(opt.fun / len(near))
        if rmse > 0.03:
            continue
        rmse_list.append(rmse)
        factor_records.append({"date": d, "underlying": u, "factor": opt.x / qfq, "rmse": rmse})
    if not factor_records:
        raise ValueError("官方 Delta 反推未复权现货价全部失败，禁止继续对账")
    fac_df = pd.DataFrame(factor_records)
    factor_panel = fac_df.pivot(index="date", columns="underlying", values="factor")
    factor_panel = factor_panel.reindex(close_panel.index).sort_index().ffill().bfill()
    unadj_close = close_panel.astype(float) * factor_panel.reindex_like(close_panel)
    unadj_open = open_panel.astype(float) * factor_panel.reindex_like(open_panel)
    diag = {
        "n_fit_points": len(factor_records),
        "rmse_median": round(float(np.median(rmse_list)), 5),
        "rmse_p95": round(float(np.quantile(rmse_list, 0.95)), 5),
        "rmse_max": round(float(np.max(rmse_list)), 5),
        "factor_by_year": {
            str(y): {str(u): round(float(fac_df[(fac_df["date"].str[:4] == y) &
                                               (fac_df["underlying"] == u)]["factor"].median()), 4)
                     for u in u_list if len(fac_df[(fac_df["date"].str[:4] == y) &
                                                  (fac_df["underlying"] == u)])}
            for y in sorted(fac_df["date"].str[:4].unique())
        },
    }
    return unadj_close, unadj_open, diag


def reconcile_iv_vs_hv(
    conn: sqlite3.Connection,
    data: dict,
    start: str,
    end: str,
    underlyings: Iterable[str] = ("510300", "510500", "588000"),
    protection_pcts: Iterable[float] = (3.0, 5.0, 10.0),
    risk_free_rate: float = 0.025,
    spot_open_override: Optional[pd.DataFrame] = None,
) -> Tuple[pd.DataFrame, dict]:
    """同日同合约口径对账：官方 IV vs HV60，B-S 价 vs 新浪真实开盘价。"""
    close_panel = data["close_panel"]
    open_panel = spot_open_override if spot_open_override is not None else data.get("open_panel", close_panel)
    hv_panel = data.get("hv_panel")
    if hv_panel is None:
        from src.analysis.etf_option_backtest import _compute_hv_panel, HedgeBacktestParams
        hv_panel = _compute_hv_panel(close_panel, HedgeBacktestParams())
    lookup = build_iv_lookup(conn, start, end, underlyings)
    full_dates = [str(d) for d in close_panel.index]
    dates = [d for d in full_dates if start <= d <= end]
    u_list = list(underlyings)

    rows: List[dict] = []
    for d in dates:
        dt = date.fromisoformat(d)
        exp = next_roll_expiry(dt)
        tenor = (exp - dt).days
        pos = full_dates.index(d)
        prev_d = full_dates[pos - 1] if pos > 0 else None
        for u in u_list:
            S = open_panel.at[d, u] if (d in open_panel.index and u in open_panel.columns) else np.nan
            if not (pd.notna(S) and float(S) > 0):
                S = close_panel.at[d, u] if (d in close_panel.index and u in close_panel.columns) else np.nan
            if not (pd.notna(S) and float(S) > 0):
                continue
            S = float(S)
            hv = _annualized_vol_window(hv_panel, prev_d, u) if prev_d else None
            bucket = lookup.get((d, u, exp.isoformat()))
            if not bucket or not bucket.get("strikes"):
                continue
            strikes = bucket["strikes"]
            for pct in protection_pcts:
                K = round_strike(S * (1.0 - pct / 100.0), S)
                tol = max(0.05, S * 0.005)
                matched_k = min(strikes.keys(), key=lambda k: abs(k - K))
                if abs(matched_k - K) > tol:
                    continue
                info = strikes[matched_k]
                iv = float(info["iv"])
                T = tenor / 365.0
                p_official = bs_put_price(S, matched_k, T, risk_free_rate, iv)
                hv_for_b = hv if hv is not None else float("nan")
                p_tierb = bs_put_price(S, matched_k, T, risk_free_rate, max(hv_for_b + 0.02, 0.01)) if hv is not None else None
                g_off = bs_put_greeks(S, matched_k, T, risk_free_rate, iv)
                real_open = info.get("open")
                rows.append({
                    "date": d, "year": d[:4], "underlying": u, "protection_pct": pct,
                    "expiry_date": exp.isoformat(), "tenor_days": tenor,
                    "contract_id": info["contract_id"], "security_id": info["security_id"],
                    "spot_open": S, "strike": matched_k, "hv60": hv, "iv_official": iv,
                    "vrpr_implied": (iv - hv) if hv is not None else None,
                    "price_bs_official": p_official, "price_bs_tierb": p_tierb,
                    "price_sina_open": real_open, "volume_sina": info.get("volume"),
                    "official_delta": info.get("official_delta"),
                    "bs_delta_official": g_off.get("delta"),
                    "delta_diff": (float(info["official_delta"]) - g_off.get("delta"))
                    if info.get("official_delta") is not None and g_off.get("delta") is not None else None,
                    "price_diff_bs_vs_sina": (p_official - real_open) if real_open else None,
                    "price_ratio_bs_vs_sina": (p_official / real_open) if real_open and real_open > 0 else None,
                })

    df = pd.DataFrame(rows)
    valid = df[df["vrpr_implied"].notna()] if not df.empty else df

    def _q(s: pd.Series) -> dict:
        s = pd.to_numeric(s, errors="coerce").dropna()
        if s.empty:
            return {"n": 0}
        return {
            "n": int(len(s)), "mean": round(float(s.mean()), 4),
            "median": round(float(s.median()), 4),
            "p10": round(float(s.quantile(0.10)), 4),
            "p25": round(float(s.quantile(0.25)), 4),
            "p75": round(float(s.quantile(0.75)), 4),
            "p90": round(float(s.quantile(0.90)), 4),
            "share_pos_pct": round(float((s > 0).mean() * 100), 2),
            "share_gt_2pct": round(float((s > 0.02).mean() * 100), 2),
            "share_gt_5pct": round(float((s > 0.05).mean() * 100), 2),
        }

    summary = {
        "n_matched": int(len(df)),
        "n_with_hv": int(len(valid)),
        "n_with_sina": int(df["price_sina_open"].notna().sum()) if not df.empty else 0,
        "n_with_volume": int(df["volume_sina"].notna().sum()) if not df.empty else 0,
        "n_volume_sentinel_in_db": _sentinel_row_count(conn),
        "vrpr_implied_all": _q(valid["vrpr_implied"]) if not valid.empty else {"n": 0},
        "by_year": {str(y): _q(g["vrpr_implied"]) for y, g in valid.groupby("year")} if not valid.empty else {},
        "by_underlying": {str(u): _q(g["vrpr_implied"]) for u, g in valid.groupby("underlying")} if not valid.empty else {},
        "by_protection": {str(p): _q(g["vrpr_implied"]) for p, g in valid.groupby("protection_pct")} if not valid.empty else {},
        "delta_diff": _q(df["delta_diff"]) if not df.empty else {"n": 0},
        "price_ratio_bs_vs_sina": _q(df["price_ratio_bs_vs_sina"]) if not df.empty else {"n": 0},
        "price_diff_bs_vs_sina": _q(df["price_diff_bs_vs_sina"]) if not df.empty else {"n": 0},
        "sina_volume_zero_pct": round(float((df["volume_sina"] == 0).mean() * 100), 2)
        if not df.empty and df["volume_sina"].notna().any() else None,
    }
    return df, summary
