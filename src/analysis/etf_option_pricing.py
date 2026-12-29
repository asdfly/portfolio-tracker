#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 认沽期权定价与 Greeks（纯数学层，无外部行情依赖）

设计约束
- 仅实现欧式认沽（上交所/深交所 ETF 期权均为欧式行权）。
- 标准库实现正态 CDF/PDF（math.erf），不强制依赖 scipy。
- 隐含波动率由真实认沽成交/报价反解（二分法，带无套利边界检查）；
  反解失败返回 None，调用方必须显式降级并标注来源，严禁静默填 0。
- 到期日：上交所/深交所 ETF 期权到期日为到期月份第 4 个星期三，
  遇非交易日顺延至下一交易日（按本地交易日历）。

量纲约定
- S / K / price 单位：元/份
- sigma / r / T：年化小数（如 0.20 表示 20%）
- Delta 为对标的 1 元变动的期权价格变动（认沽为负，取值范围 [-1, 0]）
- Theta 为每自然日时间损耗（元/份/日，基于 365 天）
- Vega 为隐含波动率变动 1%（0.01）对应的期权价格变动（元/份）
- 合约乘数 10,000 份/张（A 股 ETF 期权标准）
"""
from __future__ import annotations

import math
from datetime import date, datetime, timedelta
from typing import Optional

CONTRACT_MULTIPLIER = 10_000
DAYS_PER_YEAR = 365.0
DEFAULT_RISK_FREE_RATE = 0.025  # 与 src/analysis/backtest.py 的无风险利率口径一致


def norm_cdf(x: float) -> float:
    """标准正态分布 CDF"""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def norm_pdf(x: float) -> float:
    """标准正态分布 PDF"""
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def bs_put_price(S: float, K: float, T: float, r: float, sigma: float) -> float:
    """Black-Scholes 欧式认沽理论价（连续复利无风险利率）"""
    if S <= 0 or K <= 0 or T <= 0 or sigma <= 0:
        return max(K * math.exp(-r * max(T, 0.0)) - S, 0.0)
    sqrt_t = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    return K * math.exp(-r * T) * norm_cdf(-d2) - S * norm_cdf(-d1)


def bs_put_greeks(S: float, K: float, T: float, r: float, sigma: float) -> dict:
    """欧式认沽 Greeks。T<=0 或 sigma<=0 时返回临近到期的确定性值。"""
    if S <= 0 or K <= 0:
        return {"delta": None, "gamma": None, "theta": None, "vega": None, "rho": None}
    if T <= 0 or sigma <= 0:
        intrinsic_put = max(K - S, 0.0)
        return {
            "delta": -1.0 if S < K else 0.0,
            "gamma": 0.0,
            "theta": 0.0,
            "vega": 0.0,
            "rho": 0.0,
            "price": intrinsic_put,
        }
    sqrt_t = math.sqrt(T)
    d1 = (math.log(S / K) + (r + 0.5 * sigma * sigma) * T) / (sigma * sqrt_t)
    d2 = d1 - sigma * sqrt_t
    disc = math.exp(-r * T)
    delta = norm_cdf(d1) - 1.0
    gamma = norm_pdf(d1) / (S * sigma * sqrt_t)
    # 日历日 Theta（/365），不含股息
    theta = (
        -(S * norm_pdf(d1) * sigma) / (2.0 * sqrt_t)
        + r * K * disc * norm_cdf(-d2)
    ) / DAYS_PER_YEAR
    vega = S * norm_pdf(d1) * sqrt_t * 0.01  # 每 1 个波动率百分点
    rho = -K * T * disc * norm_cdf(-d2) * 0.01  # 每 1 个利率百分点
    return {
        "delta": delta,
        "gamma": gamma,
        "theta": theta,
        "vega": vega,
        "rho": rho,
        "price": bs_put_price(S, K, T, r, sigma),
    }


def put_no_arbitrage_bounds(S: float, K: float, T: float, r: float) -> tuple[float, float]:
    """欧式认沽无套利价格区间 [lower, upper]"""
    disc = math.exp(-r * max(T, 0.0))
    return max(disc * K - S, 0.0), disc * K


def implied_vol_put(
    price: float,
    S: float,
    K: float,
    T: float,
    r: float = DEFAULT_RISK_FREE_RATE,
    tol: float = 1e-8,
    max_iter: int = 100,
    sigma_high: float = 3.0,
) -> Optional[float]:
    """由认沽价格二分反解隐含波动率；越界或无解返回 None（不静默填值）"""
    if not all(math.isfinite(float(x)) for x in (price, S, K, T, r)):
        return None
    price, S, K, T, r = map(float, (price, S, K, T, r))
    if price <= 0 or S <= 0 or K <= 0 or T <= 0:
        return None
    lo, hi = put_no_arbitrage_bounds(S, K, T, r)
    # 允许 1e-6 的报价最小变动单位容差
    eps = 1e-6
    if price < lo - eps or price > hi + eps:
        return None
    if price <= lo + eps:
        return None  # 深度实值/临近到期，IV 不可识别
    a, b = 1e-4, sigma_high
    fa = bs_put_price(S, K, T, r, a) - price
    fb = bs_put_price(S, K, T, r, b) - price
    if fa > 0 or fb < 0:
        return None
    for _ in range(max_iter):
        mid = 0.5 * (a + b)
        fm = bs_put_price(S, K, T, r, mid) - price
        if abs(fm) < tol:
            return mid
        if fm < 0:
            a = mid
        else:
            b = mid
    return 0.5 * (a + b)


def option_expiry_date(year: int, month: int) -> date:
    """到期月份第 4 个星期三，遇非交易日顺延至下一交易日。

    超出本地交易日历覆盖年份（2024~2026）时退化为「仅周末」规则，
    由调用方决定是否标注日历退化风险。
    """
    from src.utils.trading_calendar import is_trading_day, next_trading_day

    first = date(year, month, 1)
    offset = (2 - first.weekday()) % 7  # Wednesday == 2
    fourth_wed = first + timedelta(days=offset + 21)
    d = fourth_wed
    for _ in range(15):
        if is_trading_day(d):
            return d
        d = next_trading_day(d)
    return fourth_wed


def expiry_from_ym(expiry_ym: str) -> Optional[date]:
    """合约中的 YYMM -> 到期日"""
    try:
        s = str(expiry_ym).strip()
        if len(s) != 4 or not s.isdigit():
            return None
        return option_expiry_date(2000 + int(s[:2]), int(s[2:]))
    except (ValueError, TypeError):
        return None


def days_to_expiry(expiry: date, as_of: date) -> int:
    """自然日剩余天数；已过期返回 <=0"""
    if isinstance(expiry, datetime):
        expiry = expiry.date()
    if isinstance(as_of, datetime):
        as_of = as_of.date()
    return (expiry - as_of).days


def annualized_volatility(returns, min_obs: int = 20) -> Optional[float]:
    """由日收益率序列计算年化已实现波动率（样本标准差 × sqrt(252)）"""
    import math as _m

    vals = [float(x) for x in returns if x is not None and _m.isfinite(float(x))]
    if len(vals) < min_obs:
        return None
    mean = sum(vals) / len(vals)
    var = sum((x - mean) ** 2 for x in vals) / (len(vals) - 1)
    return _m.sqrt(var * 252.0)
