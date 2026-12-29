#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 认沽期权下跌对冲参考方案生成与评估（数据层 + 逻辑层，无 Streamlit 依赖）

设计原则
1. 只做风险对冲**参考方案**，不预测方向、不自动下单、不构成投资建议。
2. 所有数值来自本地生产库（只读）+ 上交所官方 ETF 期权 T 型报价；
   无法核实的字段一律标 None / "—"，严禁编造或静默填 0。
3. 两层映射：
   - DIRECT：持仓本身即为已挂牌 ETF 期权标的（如 510300 / 510500 / 588000）
   - PROXY：其余场内权益 ETF 通过历史日收益相关性与 OLS β 映射到相关性最高的
     可交易期权标的；相关性不足则显式排除，不强行对冲。
4. 期权链无 Greeks 字段：用真实认沽价反解隐含波动率（IV），再由 B-S 自洽计算
   Delta / Theta / Vega / Gamma；反解失败则回退 60 日已实现波动率并显式标注。
5. 情景损益为「到期日线性 β 近似」：现货端按等效敞口 × 标的冲击线性估算，
   认沽端按 max(K − S_T, 0) 精算；不模拟路径、不计保证金与行权交收成本。
"""
from __future__ import annotations

import logging
import math
import re
from datetime import date, datetime
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.analysis.etf_option_pricing import (
    CONTRACT_MULTIPLIER,
    DEFAULT_RISK_FREE_RATE,
    annualized_volatility,
    bs_put_greeks,
    bs_put_price,
    days_to_expiry,
    expiry_from_ym,
    implied_vol_put,
)

logger = logging.getLogger(__name__)

# 上交所 ETF 期权标的白名单（akshare.option_finance_board 官方接口覆盖）
OPTION_UNDERLYINGS: Dict[str, Dict[str, str]] = {
    "510300": {"symbol": "华泰柏瑞沪深300ETF期权", "name": "沪深300ETF"},
    "510500": {"symbol": "南方中证500ETF期权", "name": "中证500ETF"},
    "588000": {"symbol": "华夏科创50ETF期权", "name": "科创50ETF"},
    "510050": {"symbol": "华夏上证50ETF期权", "name": "上证50ETF"},
    "588080": {"symbol": "易方达科创50ETF期权", "name": "科创板50ETF"},
    "159919": {"symbol": "嘉实沪深300ETF期权", "name": "沪深300ETF(嘉实)"},
}

CONTRACT_RE = re.compile(r"^(\d{6})([CP])(\d{4})M(\d{5})$")
BOND_OR_CASH_CODES = {"511520", "159650", "511380", "880013"}
BOND_OR_CASH_KEYWORDS = ("债", "天添利", "现金", "货币")

DEFAULT_SHOCKS = (-30.0, -20.0, -15.0, -10.0, -5.0, 0.0, 5.0, 10.0)


# ---------------------------------------------------------------------------
# 合约解析与期权链获取
# ---------------------------------------------------------------------------
def parse_contract_code(code: str) -> Optional[dict]:
    """解析上交所期权合约代码，如 510300P2701M03900"""
    m = CONTRACT_RE.match(str(code).strip().upper())
    if not m:
        return None
    underlying, cp, ym, strike5 = m.groups()
    return {
        "contract": str(code).strip().upper(),
        "underlying": underlying,
        "cp": cp,
        "expiry_ym": ym,
        # 上交所期权合约行权价 5 位编码单位为 0.001 元：03800 -> 3.800 元
        "strike": int(strike5) / 1_000.0,
    }


def available_expiry_months(as_of: date) -> List[str]:
    """按上交所 ETF 期权挂牌规则推导当月、下月与随后两个季月（YYMM）"""
    y, m = as_of.year, as_of.month
    months = [(y, m), (y + (m == 12), m % 12 + 1)]
    last = months[-1]
    for k in (1, 2):
        q_end = ((last[1] - 1) // 3 + k) * 3
        yy = last[0] + (q_end - 1) // 12
        mm = (q_end - 1) % 12 + 1
        months.append((yy, mm))
    return [f"{yy % 100:02d}{mm:02d}" for yy, mm in months]


def _parse_quote_time(s) -> Optional[str]:
    """解析上交所 T 型报价日期；时间后缀保留原文，避免猜测秒/十分秒位数导致伪时间"""
    digits = re.sub(r"\D", "", str(s))
    if len(digits) < 8:
        return None
    d = digits[:8]
    date_str = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
    clock = digits[8:]
    return f"{date_str} {clock}" if clock else date_str


def normalize_chain(df: pd.DataFrame, underlying: str) -> pd.DataFrame:
    """把 akshare.option_finance_board 原始列标准化并解析合约要素

    盘前/集合竞价时段上交所会把「当前价」置 0，而「前结价」保留上一交易日结算价。
    此时显式降级为前结算价并标记 price_basis，绝不把 0 当有效报价参与定价。
    """
    if df is None or df.empty:
        return pd.DataFrame()
    required = {"合约交易代码", "当前价", "行权价"}
    if not required.issubset(set(df.columns)):
        return pd.DataFrame()
    out = df.copy()
    parsed = out["合约交易代码"].apply(parse_contract_code)
    out["contract"] = parsed.apply(lambda d: d["contract"] if d else None)
    out["underlying"] = parsed.apply(lambda d: d["underlying"] if d else underlying)
    out["cp"] = parsed.apply(lambda d: d["cp"] if d else None)
    out["expiry_ym"] = parsed.apply(lambda d: d["expiry_ym"] if d else None)
    out["strike"] = pd.to_numeric(out["行权价"], errors="coerce")
    raw_price = pd.to_numeric(out["当前价"], errors="coerce")
    out["prev_settle"] = pd.to_numeric(out.get("前结价"), errors="coerce")
    raw_ok = raw_price.fillna(0) > 0
    prev_ok = out["prev_settle"].fillna(0) > 0
    out["price"] = np.where(raw_ok, raw_price, out["prev_settle"])
    out["price_basis"] = np.where(raw_ok, "当前价(实时/收盘)",
                                  np.where(prev_ok, "前结算价(盘前无成交价)", "无有效价格"))
    out["change_pct"] = pd.to_numeric(out.get("涨跌幅"), errors="coerce")
    raw_time = out["日期"] if "日期" in out.columns else pd.Series(dtype=str)
    out["quote_time"] = raw_time.apply(_parse_quote_time)
    out["quote_date"] = out["quote_time"].str.slice(0, 10)
    out = out.dropna(subset=["contract", "cp", "strike", "price"])
    out = out[out["price"] > 0]
    return out.reset_index(drop=True)


def fetch_option_chain(
    underlying: str,
    expiry_ym: str,
    fetcher: Optional[Callable[[str, str], pd.DataFrame]] = None,
) -> Tuple[pd.DataFrame, Optional[str]]:
    """拉取并标准化单标的单月份 T 型报价。返回 (df, error_reason)。"""
    meta = OPTION_UNDERLYINGS.get(underlying)
    if not meta:
        return pd.DataFrame(), f"无期权标的资格: {underlying}"
    if fetcher is None:
        try:
            import akshare as ak
            fetcher = ak.option_finance_board
        except Exception as e:  # pragma: no cover - 环境缺依赖
            return pd.DataFrame(), f"akshare 不可用: {e}"
    try:
        raw = fetcher(meta["symbol"], expiry_ym)
    except Exception as e:
        return pd.DataFrame(), f"{type(e).__name__}: {str(e)[:180]}"
    df = normalize_chain(raw, underlying)
    if df.empty:
        return pd.DataFrame(), f"空报价: {meta['symbol']} {expiry_ym}"
    df["source"] = "SSE官方T型报价(akshare.option_finance_board)"
    return df, None


# ---------------------------------------------------------------------------
# 本地只读数据加载
# ---------------------------------------------------------------------------
def load_holdings(conn, latest_date: Optional[str] = None) -> Tuple[pd.DataFrame, str]:
    """读取最新持仓快照。返回 (df, snapshot_date)"""
    q = "SELECT code, name, quantity, current_price, market_value FROM portfolio_snapshots"
    if latest_date:
        q += " WHERE date = ?"
        params = (latest_date,)
    else:
        q += " WHERE date = (SELECT MAX(date) FROM portfolio_snapshots)"
        params = ()
    df = pd.read_sql_query(q, conn, params=params)
    if not df.empty:
        df["code"] = df["code"].astype(str).str.zfill(6)
        for c in ("quantity", "current_price", "market_value"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df[(df["quantity"].fillna(0) > 0) & (df["market_value"].fillna(0) > 0)].copy()
    snap_date = conn.execute("SELECT MAX(date) FROM portfolio_snapshots").fetchone()[0]
    return df.reset_index(drop=True), snap_date


def load_price_panel(conn, since: str = "2025-01-01") -> pd.DataFrame:
    """加载 ETF 收盘价宽表（只读）"""
    q = """
        SELECT date, code, close FROM etf_price_history
        WHERE date >= ? AND close IS NOT NULL AND close > 0
        ORDER BY date, code
    """
    df = pd.read_sql_query(q, conn, params=(since,))
    if df.empty:
        return pd.DataFrame()
    df["code"] = df["code"].astype(str).str.zfill(6)
    return df.pivot_table(index="date", columns="code", values="close", aggfunc="last").sort_index()


def load_nav_panel(conn, since: str = "2025-01-01") -> pd.DataFrame:
    """加载场外基金累计净值宽表（只读，仅收益率口径有效，T+1 滞后）"""
    try:
        q = """
            SELECT date, code, nav FROM fund_nav_history
            WHERE date >= ? AND nav IS NOT NULL AND nav > 0
            ORDER BY date, code
        """
        df = pd.read_sql_query(q, conn, params=(since,))
    except Exception:
        return pd.DataFrame()
    if df.empty:
        return pd.DataFrame()
    df["code"] = df["code"].astype(str).str.zfill(6)
    return df.pivot_table(index="date", columns="code", values="nav", aggfunc="last").sort_index()


def latest_prices(price_panel: pd.DataFrame) -> Tuple[dict, Optional[str]]:
    """返回每只标的最新收盘价与对应日期"""
    if price_panel.empty:
        return {}, None
    last_row = price_panel.dropna(how="all").iloc[-1]
    date_str = str(price_panel.index[-1])
    prices = {str(k): float(v) for k, v in last_row.items() if pd.notna(v)}
    return prices, date_str


def is_defensive_asset(code: str, name: str) -> bool:
    """债券/现金管理类不纳入权益下跌对冲敞口"""
    nm = str(name or "")
    return code in BOND_OR_CASH_CODES or any(k in nm for k in BOND_OR_CASH_KEYWORDS)


def compute_beta_corr(
    ret_all: pd.DataFrame,
    holding_code: str,
    underlying_code: str,
    min_obs: int = 60,
) -> Optional[dict]:
    """OLS β 与皮尔逊相关系数；样本不足或方差为 0 返回 None"""
    if holding_code not in ret_all.columns or underlying_code not in ret_all.columns:
        return None
    pair = ret_all[[holding_code, underlying_code]].dropna()
    if len(pair) < min_obs:
        return None
    y = pair[holding_code].to_numpy(dtype=float)
    x = pair[underlying_code].to_numpy(dtype=float)
    var_x = float(np.var(x, ddof=1))
    if var_x <= 1e-12 or float(np.std(y, ddof=1)) <= 1e-12:
        return None
    beta = float(np.cov(y, x, ddof=1)[0, 1] / var_x)
    corr = float(np.corrcoef(y, x)[0, 1])
    if not (math.isfinite(beta) and math.isfinite(corr)):
        return None
    return {"beta": beta, "corr": corr, "n_obs": len(pair)}


def map_holdings(
    holdings: pd.DataFrame,
    price_panel: pd.DataFrame,
    nav_panel: pd.DataFrame,
    underlying_codes: List[str],
    include_otc: bool = False,
    min_corr: float = 0.60,
    min_obs: int = 60,
    price_date: Optional[str] = None,
) -> Tuple[dict, list, dict]:
    """把持仓映射到期权标的。返回 (by_underlying, excluded, price_map)

    - 场内 ETF 用最新收盘价重估市值（与期权报价日对齐）
    - 场外基金仅在 include_otc=True 时纳入；以累计净值最近收益为代理，显式标注 T+1
    """
    spot_prices, _ = latest_prices(price_panel)
    nav_prices: dict = {}
    if not nav_panel.empty:
        last_nav = nav_panel.dropna(how="all").iloc[-1]
        nav_prices = {str(k): float(v) for k, v in last_nav.items() if pd.notna(v)}

    ret_parts = []
    if not price_panel.empty:
        ret_parts.append(price_panel.pct_change(fill_method=None))
    if include_otc and not nav_panel.empty:
        ret_parts.append(nav_panel.pct_change(fill_method=None))
    ret_all = pd.concat(ret_parts, axis=1) if ret_parts else pd.DataFrame()
    if not ret_all.empty:
        ret_all = ret_all.loc[:, ~ret_all.columns.duplicated()]

    by_u: dict = {u: [] for u in underlying_codes}
    excluded: list = []
    price_map: dict = {}

    for r in holdings.itertuples():
        code, name = str(r.code), str(r.name)
        qty = float(r.quantity)
        if is_defensive_asset(code, name):
            excluded.append({"code": code, "name": name, "market_value": float(r.market_value),
                             "reason": "债券/现金类，不纳入权益下跌对冲"})
            continue
        in_price = code in spot_prices
        in_nav = code in nav_prices
        if in_price:
            px = spot_prices[code]
            # 若传入价格日期且该标的在该日无价，退回到可用最新价并标注
            if price_date and price_date in price_panel.index:
                px_at = price_panel.at[price_date, code]
                if pd.notna(px_at):
                    px = float(px_at)
            source = "场内收盘价"
            mv = qty * px
            price_map[code] = {"price": px, "source": source}
        elif in_nav and include_otc:
            px = nav_prices[code]
            source = "场外累计净值(T+1滞后)"
            mv = float(r.market_value)  # 净值与份额口径不同，沿用快照市值
            price_map[code] = {"price": px, "source": source}
        else:
            excluded.append({"code": code, "name": name, "market_value": float(r.market_value),
                             "reason": "无可用日线/净值序列（或场外基金未勾选纳入）"})
            continue

        if code in by_u:
            by_u[code].append({
                "code": code, "name": name, "market_value": mv, "quantity": qty,
                "link": "DIRECT", "beta": 1.0, "corr": 1.0, "n_obs": None,
                "price_source": source,
            })
            continue

        best = None
        for u in underlying_codes:
            stat = compute_beta_corr(ret_all, code, u, min_obs=min_obs)
            if stat and stat["corr"] > 0 and (best is None or stat["corr"] > best["corr"]):
                stat["underlying"] = u
                best = stat
        if best is None or best["corr"] < min_corr or best["beta"] <= 0 or best["beta"] > 3.0:
            excluded.append({
                "code": code, "name": name, "market_value": mv,
                "reason": f"无合格代理（最高 corr={best['corr']:.2f}, β={best['beta']:.2f}）"
                if best else f"共同样本不足 {min_obs} 日，无法代理",
            })
            continue
        by_u[best["underlying"]].append({
            "code": code, "name": name, "market_value": mv, "quantity": qty,
            "link": "PROXY", "beta": best["beta"], "corr": best["corr"],
            "n_obs": best["n_obs"], "proxy_underlying": best["underlying"],
            "price_source": source,
        })

    return by_u, excluded, price_map


# ---------------------------------------------------------------------------
# 方案生成与评估
# ---------------------------------------------------------------------------
def _choose_put_row(puts: pd.DataFrame, target_strike: float) -> Optional[pd.Series]:
    """选择行权价最接近目标保护价的认沽合约（同价位优先实值一档，保护更确定）"""
    if puts is None or puts.empty:
        return None
    cand = puts[(puts["strike"] > 0) & (puts["price"] > 0)].copy()
    if cand.empty:
        return None
    cand["dist"] = (cand["strike"] - target_strike).abs()
    # 同距离优先较低行权价（更深实值，含内在价值更高、delta 绝对值更大）
    cand = cand.sort_values(["dist", "strike"], ascending=[True, True])
    return cand.iloc[0]


def _scenario_pnl(spot_exposure: float, S: float, K: float, contracts: int,
                  premium: float, shocks=DEFAULT_SHOCKS) -> List[dict]:
    """到期情景损益（等效敞口线性近似 + 认沽到期 payoff）"""
    rows = []
    for sh in shocks:
        st = S * (1.0 + sh / 100.0)
        spot_pnl = spot_exposure * sh / 100.0
        payoff = contracts * CONTRACT_MULTIPLIER * max(K - st, 0.0)
        net = spot_pnl + payoff - premium
        rows.append({
            "shock_pct": sh,
            "spot_price": round(st, 4),
            "spot_pnl": round(spot_pnl, 2),
            "put_payoff": round(payoff, 2),
            "premium": round(premium, 2),
            "option_net": round(payoff - premium, 2),
            "hedged_pnl": round(net, 2),
        })
    return rows


def _grade_row(actual_delta_ratio: float, target_delta_ratio: float,
               iv: Optional[float], hv: Optional[float],
               avg_corr: Optional[float], budget_limited: bool,
               days_left: int, over_hedge: bool = False) -> Tuple[str, List[str]]:
    """输出主评级与全部风险标签（确定性规则，非主观打分）"""
    tags: List[str] = []
    if budget_limited:
        tags.append("全局预算受限")
    if days_left <= 0:
        tags.append("已到期/无效")
    elif days_left > 90:
        tags.append("期限偏长(Theta成本)")
    if iv is None and hv is None:
        tags.append("波动率无法核实")
    elif iv is not None and hv is not None and (iv - hv) * 100 > 8.0:
        tags.append(f"IV较HV溢价{(iv-hv)*100:.1f}pct(偏贵)")
    if avg_corr is not None and avg_corr < 0.75:
        tags.append(f"代理相关性偏低({avg_corr:.2f})")
    if actual_delta_ratio < target_delta_ratio * 0.8:
        tags.append("保护覆盖不足")
    if over_hedge:
        tags.append("深跌超额赔付(Gamma非线性)")

    if "已到期/无效" in tags or "波动率无法核实" in tags:
        return "数据/期限不可用", tags
    for s in ("全局预算受限", "保护覆盖不足"):
        if s in tags:
            return s, tags
    if any(t.startswith("IV较HV溢价") or t.startswith("代理相关性偏低") or over_hedge for t in tags):
        return "成本高/代理失真", tags
    if tags:
        return "参考可行(有提示)", tags
    return "参考可行", tags


def _apply_contracts(r: dict, contracts: int, target_delta_ratio: float,
                     budget_limited: bool) -> None:
    """按给定张数重算权利金、Delta 覆盖率、评级与情景损益（就地更新）"""
    exposure = float(r["effective_exposure"])
    S = float(r["spot_price"])
    K = float(r["strike"])
    premium = contracts * float(r["put_price"]) * CONTRACT_MULTIPLIER
    per_contract_delta = float(r["per_contract_delta_cny"])
    actual_delta = contracts * per_contract_delta if per_contract_delta is not None else None
    actual_delta_ratio = (actual_delta / exposure * 100.0) if (actual_delta is not None and exposure > 0) else None
    r["contracts"] = contracts
    r["premium"] = round(premium, 2)
    r["premium_pct_of_portfolio"] = round(premium / r["_total_mv"] * 100.0, 3) if r["_total_mv"] > 0 else None
    r["actual_delta_pct"] = round(actual_delta_ratio, 2) if actual_delta_ratio is not None else None
    r["budget_limited"] = budget_limited
    sc = _scenario_pnl(exposure, S, K, contracts, premium, r["_shocks"])
    deep = next((x for x in sc if x["shock_pct"] <= -30.0), None)
    over_hedge = bool(deep and deep["spot_pnl"] < 0 and deep["put_payoff"] / abs(deep["spot_pnl"]) > 1.5)
    grade, tags = _grade_row(
        actual_delta_ratio or 0.0, target_delta_ratio, r.get("iv"), r.get("hv60"),
        r.get("avg_corr"), budget_limited, int(r["days_left"]), over_hedge=over_hedge,
    )
    r["grade"] = grade
    r["tags"] = tags
    r["deep_payoff_ratio"] = round(deep["put_payoff"] / abs(deep["spot_pnl"]), 2) if deep and deep["spot_pnl"] < 0 else None
    r["shocks"] = sc


def generate_hedge_plan(
    conn,
    expiry_ym: str,
    protection_pct: float = 10.0,
    target_delta_ratio: float = 0.80,
    budget_pct: float = 1.0,
    include_otc: bool = False,
    min_corr: float = 0.60,
    min_obs: int = 60,
    risk_free_rate: float = DEFAULT_RISK_FREE_RATE,
    chain_by_underlying: Optional[Dict[str, pd.DataFrame]] = None,
    chain_errors: Optional[Dict[str, str]] = None,
    holdings_date: Optional[str] = None,
    as_of: Optional[date] = None,
    shocks=DEFAULT_SHOCKS,
) -> dict:
    """生成并评估当前持仓 ETF 的认沽期权下跌对冲参考方案（只读生产库）"""
    as_of = as_of or date.today()
    holdings, snapshot_date = load_holdings(conn, holdings_date)
    price_panel = load_price_panel(conn)
    nav_panel = load_nav_panel(conn)
    spot_prices, price_date = latest_prices(price_panel)

    chain_errors = dict(chain_errors or {})
    chain_by_underlying = dict(chain_by_underlying or {})
    u_codes = [u for u in OPTION_UNDERLYINGS
               if u in chain_by_underlying and not chain_by_underlying[u].empty]

    by_u, excluded, price_map = map_holdings(
        holdings, price_panel, nav_panel, u_codes,
        include_otc=include_otc, min_corr=min_corr, min_obs=min_obs,
        price_date=price_date,
    )
    total_mv = float(sum(float(r.market_value) for r in holdings.itertuples()))
    budget_cap = total_mv * (budget_pct / 100.0)
    expiry = expiry_from_ym(expiry_ym)
    days_left = days_to_expiry(expiry, as_of) if expiry else -1
    from src.utils.trading_calendar import has_official_calendar
    calendar_degraded = bool(expiry and not has_official_calendar(expiry.year))

    ret_panel = price_panel.pct_change(fill_method=None)
    rows: list = []
    all_mappings: list = []
    for u in OPTION_UNDERLYINGS:
        for item in by_u.get(u, []):
            all_mappings.append({**item, "underlying": u})

    for u, items in by_u.items():
        if not items:
            continue
        meta = OPTION_UNDERLYINGS[u]
        S = spot_prices.get(u)
        exposure = sum(float(it["market_value"]) * float(it["beta"]) for it in items)
        avg_corr = (sum(float(it["corr"]) * float(it["market_value"]) for it in items) / exposure
                    if exposure > 0 else None)
        chain = chain_by_underlying.get(u)
        puts = chain[chain["cp"] == "P"] if chain is not None and not chain.empty else pd.DataFrame()

        base = {
            "underlying": u,
            "underlying_name": meta["name"],
            "option_symbol": meta["symbol"],
            "linked_holdings": [f"{it['code']} {it['name']}" for it in items],
            "n_linked": len(items),
            "direct_count": sum(1 for it in items if it["link"] == "DIRECT"),
            "proxy_count": sum(1 for it in items if it["link"] == "PROXY"),
            "effective_exposure": round(exposure, 2),
            "avg_corr": round(avg_corr, 3) if avg_corr is not None else None,
            "spot_price": round(S, 4) if S else None,
            "expiry_ym": expiry_ym,
            "expiry_date": str(expiry) if expiry else None,
            "days_left": days_left,
            "quote_date": str(puts["quote_date"].mode().iloc[0]) if not puts.empty and puts["quote_date"].notna().any() else None,
            "price_basis": str(puts["price_basis"].mode().iloc[0]) if not puts.empty and "price_basis" in puts.columns else None,
            "quote_source": "SSE官方T型报价(akshare.option_finance_board)" if not puts.empty else None,
            "target_strike": round(S * (1.0 - protection_pct / 100.0), 4) if S else None,
        }
        if S is None or S <= 0:
            rows.append({**base, "status": "数据不足", "reason": "标的无本地收盘价"})
            continue
        if chain_errors.get(u):
            rows.append({**base, "status": "数据不足", "reason": chain_errors[u]})
            continue
        pick = _choose_put_row(puts, base["target_strike"])
        if pick is None:
            rows.append({**base, "status": "数据不足", "reason": "当月无有效认沽报价"})
            continue

        K = float(pick["strike"])
        premium_per_share = float(pick["price"])
        premium_per_contract = premium_per_share * CONTRACT_MULTIPLIER
        T = days_left / 365.0 if days_left > 0 else 0.0
        iv = implied_vol_put(premium_per_share, S, K, T, risk_free_rate) if T > 0 else None
        hv = annualized_volatility(ret_panel[u].dropna().tail(60)) if u in ret_panel.columns else None
        iv_source = "真实报价反解IV" if iv is not None else "回退60日已实现波动率"
        sigma = iv if iv is not None else hv
        greeks = bs_put_greeks(S, K, T, risk_free_rate, sigma) if sigma else {
            "delta": None, "gamma": None, "theta": None, "vega": None, "price": None,
        }
        delta = greeks.get("delta")
        per_contract_delta = abs(delta) * CONTRACT_MULTIPLIER * S if delta is not None else None
        target_delta_amount = exposure * (target_delta_ratio / 100.0)
        if per_contract_delta and per_contract_delta > 0:
            contracts = int(round(target_delta_amount / per_contract_delta))
        else:
            contracts = 0
        row = {
            **base,
            "status": "已生成",
            "contract": pick["contract"],
            "strike": K,
            "put_price": round(premium_per_share, 4),
            "prev_settle": float(pick["prev_settle"]) if pd.notna(pick.get("prev_settle")) else None,
            "change_pct": float(pick["change_pct"]) if pd.notna(pick.get("change_pct")) else None,
            "iv": round(iv, 4) if iv is not None else None,
            "hv60": round(hv, 4) if hv is not None else None,
            "iv_source": iv_source,
            "delta": round(delta, 4) if delta is not None else None,
            "gamma": round(greeks["gamma"], 6) if greeks.get("gamma") is not None else None,
            "theta": round(greeks["theta"], 5) if greeks.get("theta") is not None else None,
            "vega": round(greeks["vega"], 5) if greeks.get("vega") is not None else None,
            "theoretical_price": round(bs_put_price(S, K, T, risk_free_rate, sigma), 4) if sigma else None,
            "per_contract_delta_cny": round(per_contract_delta, 2) if per_contract_delta else None,
            "target_delta_pct": target_delta_ratio,
            "breakeven": round(K - premium_per_share, 4),
            "_total_mv": total_mv,
            "_shocks": shocks,
        }
        _apply_contracts(row, contracts, target_delta_ratio, budget_limited=False)
        row.pop("_total_mv")
        row.pop("_shocks")
        rows.append(row)

    generated = [r for r in rows if r["status"] == "已生成"]
    # 全局预算约束：先按目标 Delta 生成全部张数，再按组合总预算等比缩放并向下取整
    raw_premium = sum(float(r["premium"]) for r in generated)
    budget_scaled = False
    if raw_premium > budget_cap and budget_cap > 0 and raw_premium > 0:
        scale = budget_cap / raw_premium
        budget_scaled = True
        for r in generated:
            r["_total_mv"] = total_mv
            r["_shocks"] = shocks
            _apply_contracts(r, int(math.floor(r["contracts"] * scale)),
                             target_delta_ratio, budget_limited=True)
            r.pop("_total_mv")
            r.pop("_shocks")
    tot_premium = sum(float(r["premium"]) for r in generated)
    tot_exposure = sum(float(r["effective_exposure"]) for r in generated)
    tot_delta = sum(float(r["actual_delta_pct"]) * float(r["effective_exposure"]) / 100.0
                    for r in generated if r["actual_delta_pct"] is not None)
    weighted_delta_pct = round(tot_delta / tot_exposure * 100.0, 2) if tot_exposure > 0 else None
    port_scenarios = []
    for i, sh in enumerate(shocks):
        port_scenarios.append({
            "shock_pct": sh,
            "spot_pnl": round(sum(float(r["shocks"][i]["spot_pnl"]) for r in generated), 2),
            "put_payoff": round(sum(float(r["shocks"][i]["put_payoff"]) for r in generated), 2),
            "premium": round(tot_premium, 2),
            "option_net": round(sum(float(r["shocks"][i]["option_net"]) for r in generated), 2),
            "hedged_pnl": round(sum(float(r["shocks"][i]["hedged_pnl"]) for r in generated), 2),
        })

    quote_dates = sorted({r["quote_date"] for r in generated if r.get("quote_date")})
    return {
        "as_of": str(as_of),
        "snapshot_date": snapshot_date,
        "price_date": price_date,
        "quote_dates": quote_dates,
        "price_quote_aligned": bool(price_date and quote_dates and price_date == quote_dates[0]),
        "quote_date_missing": bool(generated) and not quote_dates,
        "price_basis": generated[0].get("price_basis") if generated else None,
        "calendar_degraded": calendar_degraded,
        "budget_scaled": budget_scaled,
        "quote_source": "SSE官方T型报价(akshare.option_finance_board)" if generated else None,
        "params": {
            "expiry_ym": expiry_ym,
            "protection_pct": protection_pct,
            "target_delta_ratio": target_delta_ratio,
            "budget_pct": budget_pct,
            "include_otc": include_otc,
            "min_corr": min_corr,
            "risk_free_rate": risk_free_rate,
        },
        "total_portfolio_mv": round(total_mv, 2),
        "budget_cap": round(budget_cap, 2),
        "rows": rows,
        "mappings": all_mappings,
        "excluded": excluded,
        "chain_errors": chain_errors,
        "scenarios": port_scenarios,
        "totals": {
            "n_generated": len(generated),
            "n_contracts": sum(int(r["contracts"]) for r in generated),
            "total_premium": round(tot_premium, 2),
            "premium_pct_of_portfolio": round(tot_premium / total_mv * 100.0, 3) if total_mv > 0 else None,
            "hedged_exposure": round(tot_exposure, 2),
            "hedged_pct_of_portfolio": round(tot_exposure / total_mv * 100.0, 2) if total_mv > 0 else None,
            "weighted_delta_pct": weighted_delta_pct,
            "excluded_mv": round(sum(float(e["market_value"]) for e in excluded), 2),
        },
        "limits": ([
            f"⚠ 到期日 {expiry} 落在本地交易日历未覆盖年份，按「仅周末」规则顺延，法定节假日需人工复核。"
        ] if calendar_degraded else []) + [
            "仅为下跌对冲参考方案，不构成投资建议，不自动下单。",
            "期权报价来自上交所官方 T 型报价（akshare.option_finance_board），无 Greeks 字段；"
            "Delta/Theta/Vega/Gamma 由真实认沽价反解 IV 后按 B-S 模型自洽推导，非交易所官方 Greeks。",
            "A 股 ETF 期权仅覆盖少数宽基标的；非标的持仓采用历史相关性/β 代理，存在基差与跟踪误差风险。",
            "情景损益为到期日线性 β 近似，忽略路径依赖、提前平仓、行权交收、保证金与流动性冲击成本。",
            "每张合约乘数 10,000 份，张数取整导致保护比例呈阶梯状；深度虚值/临近到期合约的 IV 可能不可识别。",
        ],
    }
