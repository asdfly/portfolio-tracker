#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 认沽对冲历史模拟引擎（Tier B：本地行情 + B-S 合成价 + 点内时间持仓）

定位：评估「若按规则在过去一段时间持续买入认沽保护，组合净值 / 回撤 / 成本如何」，
属风险约束层评估，不预测方向、不构成投资建议。

与 Tab19 静态到期情景的区别
- 静态情景只回答「今天买入、到期跌多少」的单期剖面；
- 本引擎按真实历史路径逐日盯市：期初扣权利金与成本、逐日按 B-S 重估期权市值、
  到期按实值结算赔付、到期后按新一期 PIT 持仓重新生成合约，得到连续净值序列，
  进而计算收益/风险、尾部保护、上行代价、期权统计与可执行性五组 KPI。

铁律（均有 CI 用例守护，见 tests/test_etf_option_backtest.py）
1. 无未来函数：决策日 d 只使用 <= d 的行情、波动率、持仓；执行日为 d 之后第一个交易日，
   按执行日开盘价成交（无开盘价时退回收盘价并显式留痕）。
2. 点内时间（PIT）持仓：每个决策日按当日 `portfolio_snapshots` 重算映射关系与等效敞口，
   严禁用最新持仓回套历史。
3. 零预算 / 零保护 / 零 Delta 档必须严格等价未对冲基线（不产生任何期权现金流）。
4. 口径显式标注：price_tier="B"、vrpr_assumption、cost_assumption、
   strike_grid_assumption、calendar_degraded、sample_start/end、unverifiable_items。
5. Tier B 合成价用 HV60 + 显式波动率风险溢价（VRPR）假设定价，不加 VRPR 会系统性低估
   权利金；结果不得表述为实盘可成交收益。
"""
from __future__ import annotations

import logging
import math
from dataclasses import dataclass, asdict
from datetime import date, timedelta
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.analysis.etf_option_hedge import (
    map_holdings,
)
from src.analysis.etf_option_pricing import (
    CONTRACT_MULTIPLIER,
    DEFAULT_RISK_FREE_RATE,
    bs_put_greeks,
    bs_put_price,
)
from src.utils.trading_calendar import uncovered_years

logger = logging.getLogger(__name__)

TRADING_DAYS_PER_YEAR = 252
RISK_FREE_RATE = DEFAULT_RISK_FREE_RATE  # 0.025，与 src/analysis/backtest.py 同口径
# 新浪日线 volume 偶现 INT32_MAX 哨兵，非真实成交量：读取与门控均视为缺失，禁止当「天量」通过流动性门控
VOLUME_SENTINEL_INT32_MAX = 2147483647

# 默认使用本地有完整日线的三个期权标的（510050/588080/159919 本地 0 行行情）
DEFAULT_UNDERLYINGS: Tuple[str, ...] = ("510300", "510500", "588000")

# 全区间内认定的重大压力窗口（用于压力回放视角的固定锚点；仍按本地行情实算）
STRESS_WINDOWS: Tuple[Tuple[str, str, str], ...] = (
    ("2020-01-20", "2020-03-23", "2020 新冠疫情冲击"),
    ("2022-03-01", "2022-04-26", "2022 上海疫情/俄乌冲突"),
    ("2022-10-08", "2022-10-31", "2022 十月调整"),
    ("2024-01-01", "2024-02-05", "2024 年初小微盘流动性冲击"),
    ("2024-09-24", "2024-10-08", "2024 九二四行情启动"),
    ("2025-04-01", "2025-04-08", "2025 关税冲击"),
    ("2026-07-01", "2026-07-31", "2026 七月科创调整"),
)


# ---------------------------------------------------------------------------
# 参数与数据结构
# ---------------------------------------------------------------------------
@dataclass
class HedgeBacktestParams:
    """回测参数。默认值对应调研方案的基准档位。"""
    start: str = "2018-01-02"
    end: Optional[str] = None
    underlying_codes: Tuple[str, ...] = DEFAULT_UNDERLYINGS
    protection_pct: float = 5.0          # 目标保护幅度（行权价 = S×(1−p)）
    target_delta_ratio: float = 80.0     # 目标 Delta 覆盖率（%）
    budget_pct: float = 1.0              # 每期权利金预算上限（% 组合市值）
    vrpr: float = 0.02                   # 波动率风险溢价假设（HV60 + vrpr = 合成 IV）
    cost_rate: float = 0.002             # 期权单边成本率（占权利金比例，含滑点与佣金）
    min_cost_per_trade: float = 5.0      # 单笔最低成本（元）
    include_otc: bool = False            # 是否纳入场外基金（累计净值 T+1 代理）
    min_corr: float = 0.60               # 代理最低相关性
    min_obs: int = 60                    # 相关性最小共同样本数
    hv_window: int = 60                  # 已实现波动率窗口（交易日）
    hv_min_periods: int = 20             # HV 最小样本（与 annualized_volatility 一致）
    risk_free_rate: float = RISK_FREE_RATE
    is_end: str = "2021-12-31"           # IS/OOS 切分日（含）
    trading_days_per_year: int = TRADING_DAYS_PER_YEAR
    # P1 执行保真度与条件触发（默认值与 Phase 0/1 完全一致）
    execution_mode: str = "legacy"          # legacy=round+等比floor | budget_greedy=预算内Delta效率贪心
    min_exec_volume: Optional[float] = None  # Tier A 执行日合约成交量下限（缺失即拒，不回退）
    require_real_price: bool = False         # Tier A 仅接受真实合约成交价，拒绝 B-S 回退价
    trigger_mode: str = "always"             # always=每期滚动 | drawdown=回撤达阈值才开仓
    trigger_drawdown_pct: float = 10.0       # drawdown 触发阈值（% 距未对冲净值历史高点）

    def resolved_end(self, available_max: str) -> str:
        return self.end or available_max


def strike_step(ref_price: float) -> float:
    """ETF 期权行权价间距（按标的价格分档；调研阶段拟定的近似挂牌规则）"""
    if ref_price < 3.0:
        return 0.05
    if ref_price < 5.0:
        return 0.10
    if ref_price < 10.0:
        return 0.25
    if ref_price < 15.0:
        return 0.50
    return 1.00


def round_strike(target: float, ref_price: float) -> float:
    """把目标行权价落到最近档位；同距离优先较低行权价（与 _choose_put_row 一致）"""
    step = strike_step(ref_price)
    if target <= 0 or not math.isfinite(target):
        return 0.0
    units = math.ceil(target / step - 0.5 - 1e-12)
    return round(max(units, 0) * step, 4)


def _valid_iv(v) -> bool:
    """上交所风险指标含 0 值（深度实值/异常合约）；仅接受正且合理的年化 IV。"""
    try:
        f = float(v)
    except (TypeError, ValueError):
        return False
    return math.isfinite(f) and 0.005 <= f <= 2.0


def next_roll_expiry(d: date, min_days: int = 7) -> date:
    """决策日 d 之后最近一个可用于新仓的到期日（第 4 个周三顺延，至少剩 min_days 天）"""
    from src.analysis.etf_option_pricing import option_expiry_date

    y, m = d.year, d.month
    for k in range(0, 4):
        yy = y + (m - 1 + k) // 12
        mm = (m - 1 + k) % 12 + 1
        exp = option_expiry_date(yy, mm)
        if exp > d and (exp - d).days >= min_days:
            return exp
    return option_expiry_date(y + (m == 12), (m % 12) + 1)


# ---------------------------------------------------------------------------
# 数据加载与快照守卫
# ---------------------------------------------------------------------------
def load_backtest_data(
    conn,
    start: str = "2018-01-02",
    end: Optional[str] = None,
    lookback_days: int = 220,
) -> dict:
    """只读加载回测所需的历史面板（不写库、不联网）

    行情/净值向前多取 lookback_days（默认 220 自然日），保证 start 当日的
    HV60 与 60 日相关性窗口有足够历史样本；快照仍只从 start 取。
    """
    lookback_start = (date.fromisoformat(str(start)) - timedelta(days=lookback_days)).isoformat()
    # 行情宽表（close / open）
    px = pd.read_sql_query(
        "SELECT date, code, open, close FROM etf_price_history "
        "WHERE date >= ? AND close IS NOT NULL AND close > 0 ORDER BY date, code",
        conn, params=(lookback_start,),
    )
    if px.empty:
        raise ValueError("etf_price_history 在区间内无行情")
    px["code"] = px["code"].astype(str).str.zfill(6)
    close_panel = px.pivot_table(index="date", columns="code", values="close", aggfunc="last").sort_index()
    open_panel = px.pivot_table(index="date", columns="code", values="open", aggfunc="last").sort_index()

    # 场外基金累计净值宽表
    try:
        nav = pd.read_sql_query(
            "SELECT date, code, nav FROM fund_nav_history "
            "WHERE date >= ? AND nav IS NOT NULL AND nav > 0 ORDER BY date, code",
            conn, params=(lookback_start,),
        )
    except Exception:
        nav = pd.DataFrame()
    if not nav.empty:
        nav["code"] = nav["code"].astype(str).str.zfill(6)
        nav_panel = nav.pivot_table(index="date", columns="code", values="nav", aggfunc="last").sort_index()
    else:
        nav_panel = pd.DataFrame()

    # 组合 TWR 净值序列（未对冲基线；unit_nav 已剔除申赎影响，比快照市值合计稳健：
    # 快照在 2021-06-25 / 2026-07-01 等日存在缺行，直接求和会出现 -67% 的伪跳变）
    try:
        pnav = pd.read_sql_query(
            "SELECT date, unit_nav, total_units, total_value, is_suspect FROM portfolio_nav "
            "WHERE date >= ? ORDER BY date",
            conn, params=(str(start),),
        )
    except Exception:
        pnav = pd.DataFrame()

    # 快照（PIT 用）
    snap = pd.read_sql_query(
        "SELECT date, code, name, quantity, current_price, market_value "
        "FROM portfolio_snapshots WHERE date >= ? ORDER BY date, code",
        conn, params=(str(start),),
    )
    if not snap.empty:
        snap["code"] = snap["code"].astype(str).str.zfill(6)
        for c in ("quantity", "current_price", "market_value"):
            snap[c] = pd.to_numeric(snap[c], errors="coerce")

    # 已登记的复制行 void 集合（仅 2026 有登记；历史仍靠下方守卫规则）
    try:
        void_rows = pd.read_sql_query(
            "SELECT date, code FROM portfolio_snapshots_replica_void", conn,
        )
        void_set = {(str(r.date), str(r.code).zfill(6)) for r in void_rows.itertuples()}
    except Exception:
        void_set = set()

    if end:
        close_panel = close_panel.loc[:str(end)]
        open_panel = open_panel.loc[:str(end)]
        if not nav_panel.empty:
            nav_panel = nav_panel.loc[:str(end)]
        if not snap.empty:
            snap = snap[snap["date"] <= str(end)]
        if not pnav.empty:
            pnav = pnav[pnav["date"] <= str(end)]

    data = {
        "close_panel": close_panel,
        "open_panel": open_panel.reindex(index=close_panel.index),
        "nav_panel": nav_panel,
        "snapshots": snap,
        "void_set": void_set,
        "portfolio_nav": pnav,
    }
    data["snapshot_guard"] = diagnose_snapshots(data["snapshots"], close_panel.index, void_set)
    return data


def diagnose_snapshots(
    snapshots: pd.DataFrame,
    trading_index,
    void_set: Optional[set] = None,
) -> dict:
    """Phase 0 快照守卫诊断：区分真实观测日 / 非交易日冻结日 / 复制行日

    返回
    - valid_dates: 有效观测日（升序）
    - non_trading_dates: 有快照但非交易日（冻结价写行）
    - frozen_dates: 交易日但整组市值与上一有效日几乎逐值相同（fill-forward 复制行）
    - missing_dates: 交易日无快照（需向后结转）
    """
    void_set = void_set or set()
    if snapshots is None or snapshots.empty:
        return {"valid_dates": [], "non_trading_dates": [], "frozen_dates": [],
                "missing_dates": [], "void_rows": 0}
    tds = sorted(str(d) for d in trading_index)
    td_set = set(tds)
    dates = sorted(snapshots["date"].astype(str).unique())
    non_trading = [d for d in dates if d not in td_set]
    cand = [d for d in dates if d in td_set]

    # 逐日 code->market_value 指纹，检测「整组同值」的复制日
    by_date: Dict[str, Dict[str, float]] = {}
    for r in snapshots.itertuples():
        d = str(r.date)
        mv = r.market_value
        if mv is None or (isinstance(mv, float) and math.isnan(mv)):
            continue
        # 当日被登记为 void 的行不参与指纹（它们是待结转的复制值）
        if (d, str(r.code).zfill(6)) in void_set:
            continue
        by_date.setdefault(d, {})[str(r.code).zfill(6)] = float(mv)

    valid_cand: List[str] = []
    frozen: List[str] = []
    prev_map: Optional[Dict[str, float]] = None
    for d in cand:
        cur = by_date.get(d, {})
        if prev_map and len(cur) >= 3:
            shared = [c for c in cur if c in prev_map]
            if len(shared) >= 3:
                same = sum(1 for c in shared if abs(cur[c] - prev_map[c]) <= 1e-9)
                if len(shared) >= 3 and same / len(shared) >= 0.9:
                    frozen.append(d)
                    continue
        valid_cand.append(d)
        prev_map = cur

    valid_set = set(valid_cand)
    missing = [d for d in tds if d not in valid_set and (not tds or d <= tds[-1])]
    return {
        "valid_dates": valid_cand,
        "non_trading_dates": non_trading,
        "frozen_dates": frozen,
        "missing_dates": missing,
        "void_rows": len(void_set),
    }


# ---------------------------------------------------------------------------
# 指标计算（与 src/analysis/backtest.py::_compute_metrics 同口径）
# ---------------------------------------------------------------------------
def compute_nav_metrics(
    nav: pd.Series,
    risk_free_rate: float = RISK_FREE_RATE,
    periods_per_year: int = TRADING_DAYS_PER_YEAR,
) -> dict:
    """单条净值序列的收益/风险指标（百分比口径，ddof=1，扣 Rf）"""
    nav = pd.Series(nav).dropna()
    if len(nav) < 2 or float(nav.iloc[0]) <= 0:
        return {
            "total_return_pct": None, "annualized_return_pct": None,
            "volatility_pct": None, "sharpe_ratio": None,
            "max_drawdown_pct": None, "calmar_ratio": None, "cvar95_pct": None,
        }
    rets = nav.pct_change().dropna()
    total_return = (float(nav.iloc[-1]) / float(nav.iloc[0]) - 1.0) * 100.0
    # 与 src/analysis/backtest.py::StrategyBacktester._compute_metrics 同口径：
    # days = len(portfolio_values)（含首日），年化用 252/days 指数
    days = len(nav)
    ann = ((1 + total_return / 100.0) ** (periods_per_year / days) - 1.0) * 100.0 if days > 0 else 0.0
    vol = float(rets.std(ddof=1) * math.sqrt(periods_per_year) * 100.0) if len(rets) > 1 else 0.0
    rf_pct = risk_free_rate * 100.0
    sharpe = (ann - rf_pct) / vol if vol > 1e-12 else 0.0
    cummax = nav.cummax()
    dd = nav / cummax - 1.0
    mdd = float(dd.min() * 100.0)
    calmar = ann / abs(mdd) if abs(mdd) > 1e-12 else 0.0
    if len(rets) > 1:
        q = float(rets.quantile(0.05))
        tail = rets[rets <= q]
        cvar = float(tail.mean() * 100.0) if len(tail) else None
    else:
        cvar = None
    return {
        "total_return_pct": round(total_return, 4),
        "annualized_return_pct": round(ann, 4),
        "volatility_pct": round(vol, 4),
        "sharpe_ratio": round(sharpe, 4),
        "max_drawdown_pct": round(mdd, 4),
        "calmar_ratio": round(calmar, 4),
        "cvar95_pct": round(cvar, 4) if cvar is not None else None,
    }


def _annualized_vol_window(hv_panel: pd.DataFrame, date_str: str, code: str) -> Optional[float]:
    if code not in hv_panel.columns or date_str not in hv_panel.index:
        return None
    v = hv_panel.at[date_str, code]
    return float(v) if pd.notna(v) and v > 0 else None


# ---------------------------------------------------------------------------
# 回测主循环
# ---------------------------------------------------------------------------
def _snapshot_holdings_frame(snapshots: pd.DataFrame, date_str: str) -> pd.DataFrame:
    """取某日快照并整理为 map_holdings 需要的列结构"""
    sub = snapshots[snapshots["date"].astype(str) == str(date_str)].copy()
    if sub.empty:
        return pd.DataFrame(columns=["code", "name", "quantity", "current_price", "market_value"])
    return sub[["code", "name", "quantity", "current_price", "market_value"]].reset_index(drop=True)


def _build_entry_plan(
    data: dict,
    snapshots: pd.DataFrame,
    holdings_date: str,
    exec_date: str,
    params: HedgeBacktestParams,
    close_panel: pd.DataFrame,
    open_panel: pd.DataFrame,
    hv_panel: pd.DataFrame,
    entry_round: int,
    plan_cache: Optional[dict] = None,
    budget_base_mv: Optional[float] = None,
    iv_lookup: Optional[dict] = None,
    map_panel: Optional[pd.DataFrame] = None,
) -> Tuple[List[dict], List[dict], dict]:
    """生成一期建仓计划：返回 (trades, excluded, coverage)

    plan_cache 仅缓存与定价参数无关的 PIT 映射结果（敏感性分析复用，避免重复算相关性）。
    iv_lookup 非 None 时启用 Tier A 官方 IV 定价（严格模式：无官方 IV ⇒ 不开仓，不回退 Tier B）。
    map_panel：持仓映射/相关性专用价格面板（P1 口径分离：通常用 qfq，与未复权期权价空间隔离）。
    """
    holdings = _snapshot_holdings_frame(snapshots, holdings_date)
    if holdings.empty:
        return [], [], {"mapped_mv": 0.0, "total_mv": 0.0, "coverage_pct": None, "n_holdings": 0}

    mapping_prices = map_panel if map_panel is not None else close_panel
    u_codes = [u for u in params.underlying_codes if u in close_panel.columns]
    cache_key = (holdings_date, tuple(u_codes), bool(params.include_otc),
                 float(params.min_corr), int(params.min_obs))
    if plan_cache is not None and cache_key in plan_cache:
        by_u, excluded, coverage = plan_cache[cache_key]
    else:
        price_hist = mapping_prices.loc[:holdings_date]
        nav_hist = data["nav_panel"].loc[:holdings_date] if not data["nav_panel"].empty else pd.DataFrame()
        by_u, excluded, _ = map_holdings(
            holdings, price_hist, nav_hist, u_codes,
            include_otc=params.include_otc, min_corr=params.min_corr, min_obs=params.min_obs,
            price_date=holdings_date,
        )
        holdings_total = float(holdings["market_value"].fillna(0).sum())
        mapped_mv = 0.0
        for u, items in by_u.items():
            for it in items:
                mapped_mv += float(it["market_value"])
        coverage = {
            "mapped_mv": round(mapped_mv, 2),
            "total_mv": round(holdings_total, 2),
            "coverage_pct": round(mapped_mv / holdings_total * 100.0, 2) if holdings_total > 0 else None,
            "n_holdings": int(len(holdings)),
        }
        if plan_cache is not None:
            plan_cache[cache_key] = (by_u, excluded, coverage)
    holdings_total = float(coverage.get("total_mv") or 0.0)
    budget_base = float(budget_base_mv) if budget_base_mv and budget_base_mv > 0 else holdings_total
    ex_rows = [{
        "date": exec_date, "code": e["code"], "name": e["name"],
        "market_value": round(float(e["market_value"]), 2), "reason": e["reason"],
    } for e in excluded]

    # 执行日标的参考价（优先开盘价，缺失退回收盘价并留痕）
    if exec_date not in close_panel.index:
        return [], ex_rows, coverage
    expiry = next_roll_expiry(date.fromisoformat(exec_date))
    T_days = (expiry - date.fromisoformat(exec_date)).days
    T = T_days / 365.0
    trades: List[dict] = []
    raw: List[dict] = []
    for u, items in by_u.items():
        if not items:
            continue
        exposure = sum(float(it["market_value"]) * float(it["beta"]) for it in items)
        items_mv = sum(float(it["market_value"]) for it in items)
        avg_corr = (sum(float(it["corr"]) * float(it["market_value"]) for it in items) / items_mv
                    if items_mv > 0 else None)
        s_open = np.nan
        if u in open_panel.columns and exec_date in open_panel.index:
            s_open = open_panel.at[exec_date, u]
        s_close = close_panel.at[exec_date, u] if u in close_panel.columns else np.nan
        if pd.notna(s_open) and float(s_open) > 0:
            S_exec, basis = float(s_open), "exec_open"
        elif pd.notna(s_close) and float(s_close) > 0:
            S_exec, basis = float(s_close), "exec_close(open_missing)"
        else:
            continue
        sigma = _annualized_vol_window(hv_panel, holdings_date, u)
        if sigma is None or sigma <= 0:
            trades.append({
                "round": entry_round, "decision_date": holdings_date, "exec_date": exec_date,
                "underlying": u, "status": "no_valid_contract",
                "reason": "决策日 HV 不足 20 日样本，无法合成定价",
                "effective_exposure": round(exposure, 2), "avg_corr": round(avg_corr, 3) if avg_corr else None,
            })
            continue
        target_strike = S_exec * (1.0 - params.protection_pct / 100.0)
        K = round_strike(target_strike, S_exec)
        if K <= 0:
            continue
        tier_a_info: Optional[dict] = None
        if iv_lookup is not None:
            bucket = iv_lookup.get((exec_date, u, expiry.isoformat())) or {}
            strikes = bucket.get("strikes") or {}
            if strikes:
                tol = max(0.05, S_exec * 0.005)
                matched_k = min(strikes.keys(), key=lambda k: abs(k - K))
                if abs(matched_k - K) <= tol:
                    tier_a_info = {"K": matched_k, **strikes[matched_k]}
            def _reject(reason: str):
                trades.append({
                    "round": entry_round, "decision_date": holdings_date, "exec_date": exec_date,
                    "underlying": u, "status": "no_valid_contract", "reason": reason,
                    "effective_exposure": round(exposure, 2),
                    "avg_corr": round(avg_corr, 3) if avg_corr else None,
                })

            if tier_a_info is None or not _valid_iv(tier_a_info.get("iv")):
                _reject("Tier A 严格模式：执行日无可用官方 IV 合约")
                continue
            K = float(tier_a_info["K"])
            sigma_iv = float(tier_a_info["iv"])
            real_price = tier_a_info.get("price")
            if params.require_real_price and not (real_price is not None and float(real_price) > 0):
                _reject("Tier A 真实价门控：无当日真实合约成交价，拒绝 B-S 回退")
                continue
            if params.min_exec_volume is not None:
                try:
                    vol_val = float(tier_a_info.get("volume"))
                except (TypeError, ValueError):
                    vol_val = None
                if vol_val is not None and vol_val >= VOLUME_SENTINEL_INT32_MAX:
                    _reject(f"Tier A 流动性门控：执行日成交量 {int(vol_val)} 为 INT32_MAX 哨兵，视为缺失")
                    continue
                if vol_val is None or vol_val < params.min_exec_volume:
                    _reject(f"Tier A 流动性门控：执行日成交量 {vol_val} < {params.min_exec_volume}")
                    continue
            price = float(real_price) if real_price is not None and float(real_price) > 0 else bs_put_price(
                S_exec, K, T, params.risk_free_rate, sigma_iv)
            price_basis = "sina_real_price" if real_price else "bs_at_official_iv"
        else:
            sigma_iv = max(sigma + params.vrpr, 0.01)
            price = bs_put_price(S_exec, K, T, params.risk_free_rate, sigma_iv)
            price_basis = "bs_hv_plus_vrpr"
        greeks = bs_put_greeks(S_exec, K, T, params.risk_free_rate, sigma_iv)
        delta = tier_a_info.get("official_delta") if tier_a_info and tier_a_info.get("official_delta") is not None else greeks.get("delta")
        per_contract_delta = abs(delta) * CONTRACT_MULTIPLIER * S_exec if delta is not None else None
        target_delta_amount = exposure * (params.target_delta_ratio / 100.0)
        if per_contract_delta and per_contract_delta > 0 and target_delta_amount > 0:
            contracts = int(round(target_delta_amount / per_contract_delta))
        else:
            contracts = 0
        row = {
            "round": entry_round, "decision_date": holdings_date, "exec_date": exec_date,
            "underlying": u, "expiry_date": expiry.isoformat(), "days_to_expiry": T_days,
            "effective_exposure": exposure, "avg_corr": avg_corr,
            "spot_price": S_exec, "exec_basis": basis, "strike": K, "target_strike": round(target_strike, 4),
            "hv60": sigma, "vrpr": params.vrpr, "sigma_used": sigma_iv,
            "put_price": price, "price_basis": price_basis, "delta": delta,
            "per_contract_delta_cny": per_contract_delta,
            "raw_contracts": contracts,
            "contracts": contracts,
            "premium": contracts * CONTRACT_MULTIPLIER * price,
        }
        if tier_a_info:
            row.update({
                "iv_source": "official_sse", "official_iv": sigma_iv,
                "vrpr_implied": sigma_iv - sigma,
                "contract_id": tier_a_info.get("contract_id"),
                "security_id": tier_a_info.get("security_id"),
                "exec_volume": tier_a_info.get("volume"),
            })
        raw.append(row)

    # 全局预算：等比缩放并向下取整（预算基数 = 组合 TWR 口径市值，与净值序列一致）
    budget_cap = budget_base * (params.budget_pct / 100.0)
    raw_premium = sum(r["premium"] for r in raw)
    budget_limited = False
    if budget_cap <= 0:
        for r in raw:
            r["contracts"] = 0
        budget_limited = raw_premium > 0
    elif raw_premium > budget_cap > 0:
        if params.execution_mode == "budget_greedy":
            # 预算内整数张分配：按「单位权利金可买到的 Delta 保护」贪心，
            # 先补齐各腿未达标的 Delta 缺口，再在总目标未满足时补至 raw_contracts 上限。
            alloc = [0] * len(raw)
            unit_p = [CONTRACT_MULTIPLIER * float(r["put_price"]) for r in raw]
            raw_c = [int(r["contracts"]) for r in raw]
            pd_cny = [abs(float(r.get("per_contract_delta_cny") or 0)) for r in raw]
            td = [float(r.get("effective_exposure") or 0) * (params.target_delta_ratio / 100.0) for r in raw]
            total_td = sum(td)
            rem = budget_cap
            cur_delta = 0.0
            budget_limited = True
            while True:
                best = None
                for j in range(len(raw)):
                    if alloc[j] >= raw_c[j] or unit_p[j] <= 0 or unit_p[j] > rem or pd_cny[j] <= 0:
                        continue
                    if alloc[j] * pd_cny[j] >= td[j] and cur_delta >= total_td:
                        continue
                    score = pd_cny[j] / unit_p[j]
                    if best is None or score > best[0]:
                        best = (score, j)
                if best is None:
                    break
                j = best[1]
                alloc[j] += 1
                rem -= unit_p[j]
                cur_delta += pd_cny[j]
            for r, c in zip(raw, alloc):
                r["contracts"] = c
        else:
            scale = budget_cap / raw_premium
            budget_limited = True
            for r in raw:
                r["contracts"] = int(math.floor(r["contracts"] * scale))

    for r in raw:
        c = int(r["contracts"])
        premium = c * CONTRACT_MULTIPLIER * r["put_price"]
        cost = max(premium * params.cost_rate, params.min_cost_per_trade) if c > 0 else 0.0
        trades.append({
            **{k: (round(v, 6) if isinstance(v, float) else v) for k, v in r.items()},
            "contracts": c,
            "premium": round(premium, 2),
            "cost": round(cost, 2),
            "budget_limited": budget_limited,
            "status": "opened" if c > 0 else "no_contracts",
        })
    return trades, ex_rows, coverage


def run_hedge_backtest(
    data: dict,
    params: Optional[HedgeBacktestParams] = None,
    plan_cache: Optional[dict] = None,
    iv_lookup: Optional[dict] = None,
) -> dict:
    """执行认沽对冲历史模拟，返回完整结果对象

    plan_cache：可选的 PIT 映射缓存（供敏感性网格复用，不影响单次调用的结果）。
    iv_lookup：非 None 时启用 Tier A 官方 IV 定价与盯市（严格模式，无 IV 不开仓）。
    """
    params = params or HedgeBacktestParams()
    if params.execution_mode not in ("legacy", "budget_greedy"):
        raise ValueError(f"未知 execution_mode: {params.execution_mode}")
    if params.trigger_mode not in ("always", "drawdown"):
        raise ValueError(f"未知 trigger_mode: {params.trigger_mode}")
    close_panel = data["close_panel"]
    open_panel = data.get("open_panel", close_panel)
    map_panel = data.get("map_panel", close_panel)  # P1 口径分离：映射/HV 用复权价，期权价用未复权价
    hv_panel = data.get("hv_panel")
    if hv_panel is None:
        hv_panel = _compute_hv_panel(map_panel, params)
    snapshots = data["snapshots"]

    all_dates = [str(d) for d in close_panel.index]
    start = params.start
    end = params.resolved_end(all_dates[-1]) if all_dates else start
    dates = [d for d in all_dates if start <= d <= end]
    if len(dates) < 2:
        raise ValueError("回测区间交易日不足 2 日")

    guard = data.get("snapshot_guard") or diagnose_snapshots(snapshots, close_panel.index, data.get("void_set"))
    valid_snap_dates = guard["valid_dates"]

    # 未对冲基线净值：优先用项目 TWR 组合净值 portfolio_nav.unit_nav（剔除申赎、无缺行跳变），
    # 按首个交易日 portfolio_nav.total_value 折算为人民币口径；缺失时退化到 PIT 快照市值合计。
    pnav = data.get("portfolio_nav")
    nav_source = None
    unhedged_nav = None
    if pnav is not None and isinstance(pnav, pd.DataFrame) and not pnav.empty and "unit_nav" in pnav.columns:
        pn = pnav.copy()
        pn["date"] = pn["date"].astype(str)
        pn = pn.drop_duplicates("date").set_index("date").sort_index()
        un = pd.to_numeric(pn["unit_nav"], errors="coerce").reindex(dates).ffill().bfill()
        if un.notna().all() and float(un.iloc[0]) > 0:
            base_mv = float(un.iloc[0])
            if "total_value" in pn.columns:
                tv = pd.to_numeric(pn["total_value"], errors="coerce").dropna()
                tv = tv[tv.index <= dates[0]]
                if len(tv) and float(tv.iloc[-1]) > 0:
                    base_mv = float(tv.iloc[-1])
            unhedged_nav = (un / float(un.iloc[0])) * base_mv
            nav_source = "portfolio_nav.unit_nav（TWR 口径，剔除申赎）× 期初总市值"
    if unhedged_nav is None:
        # 兜底：PIT 快照市值合计，非有效日向后结转
        snap_mv_by_date: Dict[str, float] = {}
        if not snapshots.empty:
            snap_mv_by_date = snapshots.groupby("date")["market_value"].sum().to_dict()
        valid_mv = pd.Series({d: float(snap_mv_by_date.get(d, np.nan)) for d in valid_snap_dates},
                             dtype=float).dropna()
        valid_mv = valid_mv[valid_mv.index <= end]
        if valid_mv.empty:
            raise ValueError("区间内无有效快照市值")
        snap_mv = valid_mv.reindex(sorted(set(valid_mv.index) | set(dates))).sort_index().ffill()
        unhedged_nav = snap_mv.reindex(dates).astype(float).ffill().bfill()
        nav_source = "portfolio_snapshots 市值合计（PIT 守卫过滤，缺失日向后结转）"

    # 期权现金流与持仓状态
    cash = 0.0
    option_mv = 0.0
    positions: List[dict] = []
    mtm_stats = {"iv_hit_days": 0, "iv_fallback_days": 0}
    hedged_nav = []
    cash_series = []
    opt_series = []
    trades_all: List[dict] = []
    settlements: List[dict] = []
    exclusions_all: List[dict] = []
    coverage_by_round: List[dict] = []
    entry_round = 0
    next_entry_exec: Optional[str] = None  # 待执行的建仓日（决策日=前一个交易日）
    pending_decision: Optional[str] = None
    last_decision_date: Optional[str] = None

    def _current_option_value(t: str, S_map: Dict[str, float]) -> float:
        """对未到期持仓按 B-S 逐日重估（不含已到期头寸）"""
        val = 0.0
        for p in positions:
            S = S_map.get(p["underlying"])
            if S is None or S <= 0:
                continue
            exp = date.fromisoformat(p["expiry_date"])
            T_days = (exp - date.fromisoformat(t)).days
            if T_days <= 0:
                val += max(p["strike"] - S, 0.0) * p["contracts"] * CONTRACT_MULTIPLIER
                continue
            sig = None
            iv_hit = False
            if iv_lookup is not None:
                bucket = iv_lookup.get((t, p["underlying"], p["expiry_date"])) or {}
                strikes = bucket.get("strikes") or {}
                if p["strike"] in strikes and _valid_iv(strikes[p["strike"]].get("iv")):
                    sig = float(strikes[p["strike"]]["iv"])
                    iv_hit = True
            if sig is None:
                hv = _annualized_vol_window(hv_panel, t, p["underlying"])
                sig = max((hv if hv is not None else p["sigma_used"]) + params.vrpr, 0.01)
            if iv_lookup is not None:
                if iv_hit:
                    mtm_stats["iv_hit_days"] += 1
                else:
                    mtm_stats["iv_fallback_days"] += 1
            val += (p["contracts"] * CONTRACT_MULTIPLIER
                    * bs_put_price(S, p["strike"], T_days / 365.0, params.risk_free_rate, sig))
        return val

    # 零预算 / 零保护 / 零 Delta ⇒ 不启用任何对冲分配（严格等价未对冲基线）
    allocation_enabled = (params.budget_pct > 0 and params.target_delta_ratio > 0
                          and params.protection_pct > 0)

    # 首个建仓：取首个「任一期权标的 HV 可用」的交易日为决策日，次一交易日执行
    u_cols = [u for u in params.underlying_codes if u in hv_panel.columns]
    has_any_hv = (hv_panel.reindex(dates)[u_cols].notna().any(axis=1)
                  if u_cols else pd.Series(False, index=dates))
    hv_ready = [d for d in dates if bool(has_any_hv.get(d, False))]
    if (allocation_enabled and params.trigger_mode == "always" and len(dates) >= 2
            and len(hv_ready) >= 1 and hv_ready[0] in dates
            and dates.index(hv_ready[0]) < len(dates) - 1):
        first_idx = dates.index(hv_ready[0])
        pending_decision = dates[first_idx]
        next_entry_exec = dates[first_idx + 1]

    for i, t in enumerate(dates):
        S_map: Dict[str, float] = {}
        for u in params.underlying_codes:
            if u in close_panel.columns:
                v = close_panel.at[t, u] if t in close_panel.index else np.nan
                if pd.notna(v) and v > 0:
                    S_map[u] = float(v)
        # 若某标的当日无价，用截至当日最近价
        for u in params.underlying_codes:
            if u not in S_map and u in close_panel.columns:
                prev = close_panel.loc[:t, u].dropna()
                if len(prev):
                    S_map[u] = float(prev.iloc[-1])

        # 1) 到期结算（t 日即为到期日或之后）
        still_open: List[dict] = []
        for p in positions:
            exp = date.fromisoformat(p["expiry_date"])
            if date.fromisoformat(t) >= exp:
                S = S_map.get(p["underlying"], 0.0)
                payoff = max(p["strike"] - S, 0.0) * p["contracts"] * CONTRACT_MULTIPLIER
                cash += payoff
                settlements.append({
                    "expiry_date": p["expiry_date"], "settle_date": t,
                    "underlying": p["underlying"], "strike": p["strike"],
                    "spot_at_expiry": round(S, 6), "contracts": p["contracts"],
                    "premium_paid": p["premium"], "cost": p["cost"],
                    "payoff": round(payoff, 2),
                    "net": round(payoff - p["premium"] - p["cost"], 2),
                    "round": p["round"],
                })
            else:
                still_open.append(p)
        positions = still_open

        # 2) 执行建仓（决策日前一交易日已定）
        opened_any = False
        executed_today = False
        if next_entry_exec == t and pending_decision is not None:
            entry_round += 1
            executed_today = True
            trades, ex_rows, cov = _build_entry_plan(
                data, snapshots, pending_decision, t, params,
                close_panel, open_panel, hv_panel, entry_round,
                plan_cache=plan_cache,
                budget_base_mv=float(unhedged_nav.iloc[max(i - 1, 0)]),
                iv_lookup=iv_lookup,
                map_panel=map_panel,
            )
            cov["round"] = entry_round
            cov["decision_date"] = pending_decision
            cov["exec_date"] = t
            coverage_by_round.append(cov)
            trades_all.extend(trades)
            exclusions_all.extend(ex_rows)
            for tr in trades:
                if tr.get("status") == "opened" and tr.get("contracts", 0) > 0:
                    opened_any = True
                    prem, cost = float(tr["premium"]), float(tr["cost"])
                    cash -= (prem + cost)
                    positions.append({
                        "round": entry_round, "underlying": tr["underlying"],
                        "strike": float(tr["strike"]), "expiry_date": tr["expiry_date"],
                        "contracts": int(tr["contracts"]), "sigma_used": float(tr["sigma_used"]),
                        "premium": prem, "cost": cost,
                    })
            next_entry_exec = None
            pending_decision = None

        # 3) 盯市
        option_mv = _current_option_value(t, S_map)
        hedged_nav.append(float(unhedged_nav.iloc[i]) + cash + option_mv)
        cash_series.append(cash)
        opt_series.append(option_mv)

        # 4) 安排下一期：无持仓且无待执行 → 决策日 t，执行日下一交易日；
        #    若本轮执行未能开出任何合约（数据不足等），跳过约一个月再试，避免逐日空转
        if allocation_enabled and i < len(dates) - 1 and next_entry_exec is None and not positions:
            allow_entry = True
            if params.trigger_mode == "drawdown":
                peak = float(unhedged_nav.iloc[:i + 1].max())
                dd = (float(unhedged_nav.iloc[i]) / peak - 1.0) if peak > 0 else 0.0
                allow_entry = dd <= -params.trigger_drawdown_pct / 100.0
            if allow_entry:
                step = 21 if (executed_today and not opened_any) else 1
                next_entry_exec = dates[min(i + step, len(dates) - 1)]
                pending_decision = t

    # 若期末仍有未到期持仓 → 以盯市价值计入（未平仓），显式记录
    open_at_end = [p for p in positions]

    result = _assemble_result(
        dates, unhedged_nav, hedged_nav, cash_series, opt_series,
        trades_all, settlements, exclusions_all, coverage_by_round, open_at_end,
        params, guard, hv_panel, snapshots, data,
        price_tier="A" if iv_lookup is not None else "B",
        mtm_stats=mtm_stats, iv_lookup=iv_lookup,
    )
    result["meta"]["nav_source"] = nav_source
    if iv_lookup is not None:
        result["meta"]["tier_a_strict_mode"] = "执行日无官方 IV 不开仓（不回退 HV60+VRPR）；盯市用当日官方 IV"
    return result


def _compute_hv_panel(close_panel: pd.DataFrame, params: HedgeBacktestParams) -> pd.DataFrame:
    ret = close_panel.pct_change(fill_method=None)
    return ret.rolling(params.hv_window, min_periods=params.hv_min_periods).std(ddof=1) * math.sqrt(TRADING_DAYS_PER_YEAR)


# ---------------------------------------------------------------------------
# 结果组装：KPI / 分化 / 压力 / 可执行性
# ---------------------------------------------------------------------------
def _series_returns(nav: pd.Series) -> pd.Series:
    return nav.pct_change().dropna()


def _tail_capture(unhedged: pd.Series, hedged: pd.Series) -> dict:
    ru, rh = _series_returns(unhedged), _series_returns(hedged)
    idx = ru.index.intersection(rh.index)
    ru, rh = ru.loc[idx], rh.loc[idx]
    down_u, down_h = ru[ru < 0], rh[ru < 0]
    up_u, up_h = ru[ru > 0], rh[ru > 0]
    downside = float(down_h.sum() / down_u.sum() * 100.0) if len(down_u) and abs(down_u.sum()) > 1e-12 else None
    upside = float(up_h.sum() / up_u.sum() * 100.0) if len(up_u) and abs(up_u.sum()) > 1e-12 else None
    return {
        "downside_capture_pct": round(downside, 2) if downside is not None else None,
        "upside_capture_pct": round(upside, 2) if upside is not None else None,
    }


def _period_metrics(
    nav_u: pd.Series, nav_h: pd.Series,
    settlements: List[dict], trades: List[dict],
    params: HedgeBacktestParams, label: str,
) -> dict:
    mu = compute_nav_metrics(nav_u, params.risk_free_rate, params.trading_days_per_year)
    mh = compute_nav_metrics(nav_h, params.risk_free_rate, params.trading_days_per_year)
    cap = _tail_capture(nav_u, nav_h)
    initial = float(nav_u.iloc[0]) if len(nav_u) else 0.0
    years = max((len(nav_u) - 1) / params.trading_days_per_year, 1e-9)
    # 期权利金与成本按已开仓腿（status=opened）汇总，含期末未平仓；
    # 赔付只来自已结算合约（未平仓浮盈已体现在 hedged 净值中）
    premium_paid = sum(float(t.get("premium", 0) or 0) for t in trades if t.get("status") == "opened")
    cost_paid = sum(float(t.get("cost", 0) or 0) for t in trades if t.get("status") == "opened")
    payoff_total = sum(float(s["payoff"]) for s in settlements)
    n_settle = len(settlements)
    n_hit = sum(1 for s in settlements if float(s["payoff"]) > 0)
    net_contribution = float(nav_h.iloc[-1] - nav_u.iloc[-1]) if len(nav_h) and len(nav_u) else 0.0
    return {
        "label": label,
        "n_days": int(len(nav_u)),
        "unhedged": mu,
        "hedged": mh,
        "delta": {
            "annualized_return_diff_pct": _diff(mh.get("annualized_return_pct"), mu.get("annualized_return_pct")),
            "max_drawdown_improvement_pct": _diff(mh.get("max_drawdown_pct"), mu.get("max_drawdown_pct")),
            "cvar95_improvement_pct": _diff(mh.get("cvar95_pct"), mu.get("cvar95_pct")),
            "sharpe_diff": _diff(mh.get("sharpe_ratio"), mu.get("sharpe_ratio")),
            "net_contribution_amount": round(net_contribution, 2),
            "net_contribution_pct": round(net_contribution / initial * 100.0, 4) if initial > 0 else None,
        },
        **cap,
        "option_stats": {
            "premium_paid_total": round(premium_paid, 2),
            "cost_paid_total": round(cost_paid, 2),
            "payoff_total": round(payoff_total, 2),
            "n_settlements": n_settle,
            "n_hits": n_hit,
            "hit_rate_pct": round(n_hit / n_settle * 100.0, 2) if n_settle else None,
            "annualized_cost_pct": round((premium_paid + cost_paid) / initial / years * 100.0, 3) if initial > 0 else None,
            "premium_to_payoff_ratio": round(payoff_total / premium_paid, 3) if premium_paid > 0 else None,
            "vrpr_assumption": params.vrpr,
        },
    }


def _diff(a, b) -> Optional[float]:
    if a is None or b is None:
        return None
    return round(float(a) - float(b), 4)


def _assemble_result(
    dates: List[str], unhedged: pd.Series, hedged_nav: List[float],
    cash_series: List[float], opt_series: List[float],
    trades: List[dict], settlements: List[dict], exclusions: List[dict],
    coverage_by_round: List[dict], open_at_end: List[dict],
    params: HedgeBacktestParams, guard: dict, hv_panel: pd.DataFrame,
    snapshots: pd.DataFrame, data: dict,
    price_tier: str = "B",
    mtm_stats: Optional[dict] = None,
    iv_lookup: Optional[dict] = None,
) -> dict:
    stats = mtm_stats or {"iv_hit_days": 0, "iv_fallback_days": 0, "volume_sentinel_rejects": 0}
    unhedged = pd.Series(unhedged.values, index=dates, dtype=float)
    hedged = pd.Series(hedged_nav, index=dates, dtype=float)
    cash_s = pd.Series(cash_series, index=dates, dtype=float)
    opt_s = pd.Series(opt_series, index=dates, dtype=float)

    overall = _period_metrics(unhedged, hedged, settlements, trades, params, "full")
    # IS / OOS 切分
    is_mask = pd.Series([d <= params.is_end for d in dates], index=dates)
    periods = {"full": overall}
    for label, mask in (("IS", is_mask), ("OOS", ~is_mask)):
        sub_u, sub_h = unhedged[mask], hedged[mask]
        if len(sub_u) >= 2:
            settlements_sub = [s for s in settlements if (s["settle_date"] <= params.is_end) == (label == "IS")]
            trades_sub = [t for t in trades if t.get("status") == "opened" and
                          ((t["exec_date"] <= params.is_end) == (label == "IS"))]
            periods[label] = _period_metrics(sub_u, sub_h, settlements_sub, trades_sub, params, label)

    # 分年度分化
    df = pd.DataFrame({"unhedged": unhedged, "hedged": hedged, "cash": cash_s, "option_mv": opt_s})
    df["year"] = [d[:4] for d in df.index]
    by_year = []
    for y, sub in df.groupby("year"):
        if len(sub) < 2:
            continue
        mu = compute_nav_metrics(sub["unhedged"], params.risk_free_rate, params.trading_days_per_year)
        mh = compute_nav_metrics(sub["hedged"], params.risk_free_rate, params.trading_days_per_year)
        prem = sum(float(t.get("premium", 0) or 0) + float(t.get("cost", 0) or 0)
                   for t in trades if t.get("status") == "opened" and str(t["exec_date"]).startswith(y))
        pay = sum(float(s["payoff"]) for s in settlements if str(s["settle_date"]).startswith(y))
        by_year.append({
            "year": y,
            "unhedged_return_pct": mu["total_return_pct"],
            "hedged_return_pct": mh["total_return_pct"],
            "unhedged_max_drawdown_pct": mu["max_drawdown_pct"],
            "hedged_max_drawdown_pct": mh["max_drawdown_pct"],
            "max_drawdown_improvement_pct": _diff(mh["max_drawdown_pct"], mu["max_drawdown_pct"]),
            "premium_paid": round(prem, 2),
            "payoff_received": round(pay, 2),
            "net_contribution_amount": round(float(sub["hedged"].iloc[-1] - sub["unhedged"].iloc[-1]), 2),
            "net_contribution_pct": round(
                float(sub["hedged"].iloc[-1] - sub["unhedged"].iloc[-1]) / float(sub["unhedged"].iloc[0]) * 100.0, 3),
        })

    # 市况分组：按未对冲年度波动率三分位（高/中/低）
    regime_rows = _regime_breakdown(df, trades, settlements, params)

    # 压力事件：自动识别最大单日跌幅 5 天 + 固定重大窗口
    stress = _stress_events(df, unhedged, hedged, params)

    # 可执行性
    n_rounds = len(coverage_by_round) or 1
    cov_vals = [c["coverage_pct"] for c in coverage_by_round if c.get("coverage_pct") is not None]
    opened = [t for t in trades if t.get("status") == "opened"]
    no_contract = [t for t in trades if t.get("status") in ("no_contracts", "no_valid_contract")]
    budget_limited_n = sum(1 for t in opened if t.get("budget_limited"))
    executability = {
        "n_rounds": len(coverage_by_round),
        "avg_coverage_pct": round(float(np.mean(cov_vals)), 2) if cov_vals else None,
        "min_coverage_pct": round(float(np.min(cov_vals)), 2) if cov_vals else None,
        "max_coverage_pct": round(float(np.max(cov_vals)), 2) if cov_vals else None,
        "n_opened_legs": len(opened),
        "n_no_contract_legs": len(no_contract),
        "n_budget_limited_legs": budget_limited_n,
        "excluded_mv_total": round(sum(float(e["market_value"]) for e in exclusions), 2),
        "n_excluded_rows": len(exclusions),
        "n_open_at_end": len(open_at_end),
        "avg_rounding_loss_pct": _rounding_loss(opened, params.target_delta_ratio),
        # Tier A 持仓存续期逐日盯市的官方 IV 覆盖率（缺口即退用 HV60+VRPR，显式量化不静默）
        "mtm_iv_hit_days": stats["iv_hit_days"],
        "mtm_iv_fallback_days": stats["iv_fallback_days"],
        "mtm_iv_fallback_pct": (
            round(stats["iv_fallback_days"]
                  / max(stats["iv_hit_days"] + stats["iv_fallback_days"], 1) * 100.0, 2)
            if price_tier == "A" else None
        ),
        "n_volume_sentinel_rejects": sum(
            1 for t in trades if "INT32_MAX 哨兵" in str(t.get("reason") or "")),
    }

    from src.utils.trading_calendar import CALENDAR_COVERED_YEARS
    covered = set(CALENDAR_COVERED_YEARS)
    expiry_years = sorted({int(str(t.get("expiry_date"))[:4]) for t in trades if t.get("expiry_date")})
    calendar_missing = sorted(
        set(uncovered_years(params.start, dates[-1])) | {y for y in expiry_years if y not in covered}
    )
    calendar_degraded = bool(calendar_missing)

    meta = {
        "price_tier": price_tier,
        "pricing_model": (
            "上交所官方日风险指标 IV（option_iv_daily）+ B-S 盯市（Tier A）"
            if price_tier == "A" else
            "B-S 欧式认沽合成价：sigma = HV60 + VRPR（显式假设，非真实成交 IV）"
        ),
        "sample_start": dates[0],
        "sample_end": dates[-1],
        "n_trading_days": len(dates),
        "params": {k: (list(v) if isinstance(v, tuple) else v) for k, v in asdict(params).items()},
        "vrpr_assumption": params.vrpr,
        "cost_assumption": (
            f"期权买入单边成本率 {params.cost_rate * 100:.2f}%（占权利金，含滑点与佣金），"
            f"单笔最低 ¥{params.min_cost_per_trade:.0f}；到期按实值自动结算、无平仓成本；现货无交易成本"
        ),
        "strike_grid_assumption": "行权价间距近似挂牌规则：<3元 0.05 / 3~5元 0.10 / 5~10元 0.25 / 10~15元 0.50 / >15元 1.00，同距优先低行权价",
        "execution_basis": "决策日收盘信息（PIT 持仓/HV60/映射）/ 次一交易日开盘价成交；开盘价缺失退回收盘价并记 exec_close(open_missing)",
        "execution_mode": params.execution_mode,
        "trigger_mode": params.trigger_mode,
        "trigger_drawdown_pct": params.trigger_drawdown_pct if params.trigger_mode == "drawdown" else None,
        "min_exec_volume": params.min_exec_volume,
        "require_real_price": params.require_real_price,
        "price_spaces": {
            "mapping_and_hv": "map_panel（复权价，避免除息跳变破坏相关性）" if "map_panel" in data else "close_panel（默认，未分离）",
            "option_pricing_and_marking": "close_panel / open_panel（与行权价同口径的未复权价空间）",
        },
        "volume_sentinel_policy": f"volume >= {VOLUME_SENTINEL_INT32_MAX}（INT32_MAX 哨兵）视为缺失，不通过流动性门控",
        "n_volume_sentinel_in_lookup": (
            sum(1 for b in iv_lookup.values() for info in (b.get("strikes") or {}).values()
                if info.get("volume") is not None and float(info["volume"]) >= VOLUME_SENTINEL_INT32_MAX)
            if iv_lookup is not None else 0
        ),
        "calendar_degraded": calendar_degraded,
        "calendar_uncovered_years": calendar_missing,
        "is_end": params.is_end,
        "snapshot_guard": {
            "n_valid_days": len(guard.get("valid_dates", [])),
            "n_non_trading_days": len(guard.get("non_trading_dates", [])),
            "n_frozen_days": len(guard.get("frozen_dates", [])),
            "n_missing_days": len(guard.get("missing_dates", [])),
            "frozen_dates_sample": guard.get("frozen_dates", [])[:10],
        },
        "unverifiable_items": [
            "真实期权成交价与 IV 偏斜（Tier B 用 HV60+VRPR 合成，未接入官方历史 IV/合约日线）",
            "期权流动性与盘口滑点（无历史成交量/持仓量过滤）",
            "合约实际挂牌档位与名称（按近似行权价网格取整）",
            "提前平仓/移仓成本、保证金与行权交收（仅持有至到期）",
            "映射 β/相关性基于历史 60 日窗口重估，非实盘对冲比例",
        ],
        "limits": [
            "Tier B 结果为机制量级评估，不得表述为实盘可成交收益，不构成投资建议。",
            "连续买入虚值认沽在长期是负期望的尾部保险：核心看「付出成本换回撤改善」，而非收益提升。",
            "历史模拟不含税费、融券与保证金约束；节假日/停牌日按日历与 ffill 处理。",
            "若结果出现「稳赚」，优先怀疑未来函数、成本漏计或 IV 低估。",
        ],
    }

    series = {
        "dates": dates,
        "unhedged": [round(float(x), 2) for x in unhedged.values],
        "hedged": [round(float(x), 2) for x in hedged.values],
        "cash": [round(float(x), 2) for x in cash_s.values],
        "option_mv": [round(float(x), 2) for x in opt_s.values],
    }

    return {
        "meta": meta,
        "series": series,
        "metrics": overall,
        "metrics_by_period": periods,
        "by_year": by_year,
        "by_regime": regime_rows,
        "stress_events": stress,
        "trades": trades,
        "settlements": settlements,
        "exclusions": exclusions,
        "coverage_by_round": coverage_by_round,
        "open_positions_at_end": open_at_end,
        "executability": executability,
    }


def _rounding_loss(opened: List[dict], target_delta_ratio: float = 80.0) -> Optional[float]:
    """张数取整损耗：|实际 Delta 金额 − 目标 Delta 金额| / 目标 Delta 金额（逐腿平均，%）"""
    vals = []
    for t in opened:
        exposure = float(t.get("effective_exposure") or 0)
        per_delta = float(t.get("per_contract_delta_cny") or 0)
        contracts = int(t.get("contracts") or 0)
        if exposure <= 0 or per_delta <= 0:
            continue
        target = exposure * (target_delta_ratio / 100.0)
        if target <= 0:
            continue
        actual = contracts * per_delta
        vals.append(abs(actual - target) / target * 100.0)
    return round(float(np.mean(vals)), 2) if vals else None


def _regime_breakdown(df: pd.DataFrame, trades, settlements, params) -> List[dict]:
    """按年度已实现波动率三分位（高/中/低）分组，比较对冲净贡献结构"""
    rows = []
    ret_by_year = {}
    for y, sub in df.groupby("year"):
        r = sub["unhedged"].pct_change().dropna()
        ret_by_year[y] = float(r.std(ddof=1) * math.sqrt(params.trading_days_per_year)) if len(r) > 1 else np.nan
    vals = sorted(v for v in ret_by_year.values() if not math.isnan(v))
    if len(vals) < 3:
        return rows
    q1, q2 = np.quantile(vals, [1 / 3, 2 / 3])
    for y, sub in df.groupby("year"):
        v = ret_by_year.get(y)
        if v is None or math.isnan(v):
            continue
        regime = "高波动" if v > q2 else ("低波动" if v < q1 else "中波动")
        prem = sum(float(t.get("premium", 0) or 0) + float(t.get("cost", 0) or 0)
                   for t in trades if t.get("status") == "opened" and str(t["exec_date"]).startswith(y))
        pay = sum(float(s["payoff"]) for s in settlements if str(s["settle_date"]).startswith(y))
        rows.append({
            "year": y, "regime": regime, "annualized_vol_pct": round(v * 100.0, 2),
            "unhedged_return_pct": round((float(sub["unhedged"].iloc[-1]) / float(sub["unhedged"].iloc[0]) - 1) * 100, 2),
            "premium_paid": round(prem, 2), "payoff_received": round(pay, 2),
            "net_contribution_amount": round(float(sub["hedged"].iloc[-1] - sub["unhedged"].iloc[-1]), 2),
        })
    rows.sort(key=lambda r: (r["regime"], r["year"]))
    return rows


def _stress_events(df: pd.DataFrame, unhedged: pd.Series, hedged: pd.Series, params) -> dict:
    ret_u = unhedged.pct_change()
    ret_h = hedged.pct_change()
    top = ret_u.nsmallest(5).dropna()
    worst_days = []
    for d, ru in top.items():
        worst_days.append({
            "date": str(d),
            "unhedged_daily_return_pct": round(float(ru) * 100.0, 3),
            "hedged_daily_return_pct": round(float(ret_h.get(d, np.nan)) * 100.0, 3),
            "hedge_contribution_amount": round(float(hedged.get(d) - unhedged.get(d)) -
                                               float(hedged.shift(1).get(d, hedged.get(d)) - unhedged.shift(1).get(d, unhedged.get(d))), 2),
        })
    windows = []
    idx = [str(x) for x in unhedged.index]
    for w_start, w_end, label in STRESS_WINDOWS:
        sub_idx = [d for d in idx if w_start <= d <= w_end]
        if len(sub_idx) < 2:
            continue
        u0, h0 = float(unhedged.loc[sub_idx[0]]), float(hedged.loc[sub_idx[0]])
        u1, h1 = float(unhedged.loc[sub_idx[-1]]), float(hedged.loc[sub_idx[-1]])
        # 窗口前一日作为基准（事件冲击从窗口前收盘算起）
        prev_candidates = [d for d in idx if d < w_start]
        if prev_candidates:
            base = prev_candidates[-1]
            u0, h0 = float(unhedged.loc[base]), float(hedged.loc[base])
        windows.append({
            "label": label, "start": w_start, "end": w_end, "n_days": len(sub_idx),
            "unhedged_return_pct": round((u1 / u0 - 1) * 100.0, 2),
            "hedged_return_pct": round((h1 / h0 - 1) * 100.0, 2),
            "protection_gain_pct": round(((h1 / h0) - (u1 / u0)) * 100.0, 2),
            "net_contribution_amount": round((h1 - u1) - (h0 - u0), 2),
        })
    return {"worst_days": worst_days, "stress_windows": windows}


# ---------------------------------------------------------------------------
# 敏感性网格与导出摘要
# ---------------------------------------------------------------------------
DEFAULT_SENSITIVITY_GRID = {
    "protection_pct": (3.0, 5.0, 10.0),
    "vrpr": (0.0, 0.02, 0.05),
}


def run_sensitivity(
    data: dict,
    base: Optional[HedgeBacktestParams] = None,
    grid: Optional[dict] = None,
    iv_lookup: Optional[dict] = None,
) -> List[dict]:
    """参数敏感性矩阵：保护幅度 × VRPR（输出分布与稳健区间，不输出单点最优参数）"""
    base = base or HedgeBacktestParams()
    grid = grid or DEFAULT_SENSITIVITY_GRID
    rows = []
    from dataclasses import replace
    plan_cache: dict = {}
    for prot in grid.get("protection_pct", (base.protection_pct,)):
        for vrpr in grid.get("vrpr", (base.vrpr,)):
            p = replace(base, protection_pct=float(prot), vrpr=float(vrpr))
            res = run_hedge_backtest(data, p, plan_cache=plan_cache, iv_lookup=iv_lookup)
            m = res["metrics"]
            rows.append({
                "protection_pct": float(prot),
                "vrpr_pct": round(float(vrpr) * 100.0, 2),
                "unhedged_annualized_return_pct": m["unhedged"]["annualized_return_pct"],
                "hedged_annualized_return_pct": m["hedged"]["annualized_return_pct"],
                "net_contribution_pct": m["delta"]["net_contribution_pct"],
                "max_drawdown_improvement_pct": m["delta"]["max_drawdown_improvement_pct"],
                "annualized_cost_pct": m["option_stats"]["annualized_cost_pct"],
                "hit_rate_pct": m["option_stats"]["hit_rate_pct"],
                "sharpe_diff": m["delta"]["sharpe_diff"],
            })
    return rows


def export_rows(result: dict) -> List[dict]:
    """扁平导出摘要（供 CSV / UI 表格；首列即 price_tier 口径标注）"""
    m = result["metrics"]
    meta = result["meta"]
    base = {
        "price_tier": meta["price_tier"],
        "sample_start": meta["sample_start"],
        "sample_end": meta["sample_end"],
        "vrpr_pct": round(meta["vrpr_assumption"] * 100.0, 2),
        "protection_pct": meta["params"]["protection_pct"],
        "budget_pct": meta["params"]["budget_pct"],
        "target_delta_ratio": meta["params"]["target_delta_ratio"],
        "calendar_degraded": meta["calendar_degraded"],
        "cost_assumption": meta["cost_assumption"],
    }
    rows = []
    for label, pm in result["metrics_by_period"].items():
        rows.append({
            **base,
            "period": label,
            "unhedged_annualized_return_pct": pm["unhedged"]["annualized_return_pct"],
            "hedged_annualized_return_pct": pm["hedged"]["annualized_return_pct"],
            "unhedged_max_drawdown_pct": pm["unhedged"]["max_drawdown_pct"],
            "hedged_max_drawdown_pct": pm["hedged"]["max_drawdown_pct"],
            "max_drawdown_improvement_pct": pm["delta"]["max_drawdown_improvement_pct"],
            "sharpe_unhedged": pm["unhedged"]["sharpe_ratio"],
            "sharpe_hedged": pm["hedged"]["sharpe_ratio"],
            "net_contribution_pct": pm["delta"]["net_contribution_pct"],
            "annualized_cost_pct": pm["option_stats"]["annualized_cost_pct"],
            "hit_rate_pct": pm["option_stats"]["hit_rate_pct"],
            "downside_capture_pct": pm["downside_capture_pct"],
            "upside_capture_pct": pm["upside_capture_pct"],
        })
    return rows
