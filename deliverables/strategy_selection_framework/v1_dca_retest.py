# -*- coding: utf-8 -*-
"""V1 protocol retest of uniform DCA (read-only production DB).

Free baseline: lump-sum investment of the SAME total cash on the first DCA execution day.
Metrics: total return on cum-invested cash, XIRR (money-weighted), time-weighted
Sharpe (Rf=2.5%), drawdown of value/cum-invested-cash ratio.
Cost: single-side commission 0.03% + slippage 0.05%, min 5 yuan per leg, T+1 close-to-close.
"""
from __future__ import annotations

import html
import json
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from config.settings import RISK_FREE_RATE, TRADING_DAYS_PER_YEAR
from src.analysis.backtest import StrategyBacktester

OUT = Path(__file__).resolve().parent
DB = ROOT / 'data' / 'database' / 'portfolio.db'
CORE6 = ['159949', '510300', '510500', '512010', '512100', '512810']
SNAP_DATE = '2026-12-25'
PERIOD_CASH = 6000.0      # 月度定投每期总现金（含成本）
COST_RATE = 0.0008
MIN_COMM = 5.0


def xirr(cashflows: list[tuple[pd.Timestamp, float]]) -> float | None:
    """Money-weighted annualized IRR via bisection (percent)."""
    d0 = cashflows[0][0]
    def npv(r):
        return sum(amt / ((1 + r) ** ((d - d0).days / 365.25)) for d, amt in cashflows)
    lo, hi = -0.95, 5.0
    try:
        if npv(lo) * npv(hi) > 0:
            return None
        for _ in range(200):
            mid = (lo + hi) / 2
            if npv(lo) * npv(mid) <= 0:
                hi = mid
            else:
                lo = mid
        return (lo + hi) / 2 * 100
    except OverflowError:
        return None


def metrics_from_twr(twr: np.ndarray, xirr_pct: float | None,
                     final_value: float, total_invest: float,
                     cum_invest_series: np.ndarray, value_series: np.ndarray,
                     cost_paid: float) -> dict:
    twr = np.asarray(twr, dtype=float)
    cum = np.cumprod(1 + twr)
    yrs = len(twr) / TRADING_DAYS_PER_YEAR
    twr_ann = (cum[-1] ** (1 / yrs) - 1) * 100 if yrs > 0 and cum[-1] > 0 else 0.0
    vol = np.std(np.diff(cum) / np.maximum(cum[:-1], 1e-12), ddof=1) * np.sqrt(TRADING_DAYS_PER_YEAR) * 100
    sharpe = (twr_ann - RISK_FREE_RATE * 100) / vol if vol > 0 else 0.0
    mask = cum_invest_series > 0
    if mask.any():
        unit_nav = value_series[mask] / cum_invest_series[mask]
        mdd = float((unit_nav / np.maximum.accumulate(unit_nav) - 1).min() * 100)
    else:
        mdd = 0.0
    return {
        'total_invest': round(total_invest, 2),
        'final_value': round(final_value, 2),
        'total_return_pct': round((final_value / total_invest - 1) * 100, 2),
        'xirr_pct': None if xirr_pct is None else round(xirr_pct, 2),
        'twr_annualized_pct': round(twr_ann, 2),
        'twr_volatility_pct': round(vol, 2),
        'twr_sharpe': round(sharpe, 3),
        'mdd_unit_nav_pct': round(mdd, 2),
        'cost_paid': round(cost_paid, 2),
        'cost_pct_of_invest': round(cost_paid / total_invest * 100, 3),
    }


def run_panel(bt: StrategyBacktester, conn, codes: list[str],
              start: str, end: str, label: str) -> dict:
    prices = bt.get_historical_data(codes, start, end)
    n = len(codes)
    idx = prices.index
    # 每月最后交易日收盘决策，次一交易日成交（T+1）
    month_ends = prices.resample('ME').last().index
    decision_pos = sorted({int(idx.get_loc(idx[idx <= me][-1])) for me in month_ends
                           if len(idx[idx <= me]) > 0 and idx[idx <= me][-1] >= idx[1]})
    exec_pos = {p + 1: p for p in decision_pos if p + 1 < len(idx)}
    exec_days = sorted(exec_pos.values())

    shares = {c: 0.0 for c in codes}
    V = 0.0
    cum_invest = 0.0
    cost_paid = 0.0
    twr, vals, cums, flows = [], [], [], []
    for t in range(1, len(idx)):
        date = idx[t]
        inflow = 0.0
        if t in exec_pos:
            per_leg = PERIOD_CASH / n
            for c in codes:
                cost = max(per_leg * COST_RATE, MIN_COMM)
                shares[c] += (per_leg - cost) / float(prices.iloc[t][c])
                inflow += per_leg
                cost_paid += cost
                flows.append((date, -per_leg))
        prev_V = V
        V = sum(shares[c] * float(prices.iloc[t][c]) for c in codes)
        cum_invest += inflow
        twr.append((V - inflow) / prev_V - 1 if prev_V > 0 else 0.0)
        vals.append(V)
        cums.append(cum_invest)
    flows.append((idx[-1], V))
    dca = metrics_from_twr(twr, xirr(flows), V, cum_invest,
                           np.array(cums), np.array(vals), cost_paid)
    dca['periods'] = len(exec_days)
    dca['decision_dates'] = [str(idx[p].date()) for p in decision_pos]
    dca['first_exec_date'] = str(idx[exec_days[0]].date()) if exec_days else None

    # Free baseline: identical total cash lump-sum on first DCA execution day
    ls_cost, ls_shares = 0.0, {}
    total_cash = PERIOD_CASH * len(exec_days)
    per_leg_ls = total_cash / n
    t0 = exec_days[0]
    for c in codes:
        cost = max(per_leg_ls * COST_RATE, MIN_COMM)
        ls_shares[c] = (per_leg_ls - cost) / float(prices.iloc[t0][c])
        ls_cost += cost
    ls_vals = np.array([sum(ls_shares[c] * float(prices.iloc[t][c]) for c in codes)
                        for t in range(t0, len(idx))])
    ls_twr = np.diff(ls_vals) / ls_vals[:-1]
    ls_xirr = xirr([(idx[t0], -total_cash), (idx[-1], float(ls_vals[-1]))])
    ls = metrics_from_twr(ls_twr, ls_xirr, float(ls_vals[-1]), total_cash,
                          np.full(len(ls_vals), total_cash), ls_vals, ls_cost)

    # XIRR 受现金流久期影响（DCA 与 LS 在场时间不同），仅作资金加权辅助；
    # 主门槛必须用时间加权收益 TWR，避免把「晚入场」误记成策略 alpha
    dca['xirr_excess_pct'] = round((dca['xirr_pct'] or 0) - (ls['xirr_pct'] or 0), 2)
    dca['twr_excess_pct'] = round(dca['twr_annualized_pct'] - ls['twr_annualized_pct'], 2)
    dca['twr_sharpe_delta'] = round(dca['twr_sharpe'] - ls['twr_sharpe'], 3)
    dca['mdd_delta_pct'] = round(dca['mdd_unit_nav_pct'] - ls['mdd_unit_nav_pct'], 2)
    checks = {
        'twr_excess_ge_2pct': bool(dca['twr_excess_pct'] >= 2.0),
        'twr_sharpe_delta_ge_0p2': bool(dca['twr_sharpe_delta'] >= 0.20),
        'mdd_not_worse_than_1pct': bool(dca['mdd_delta_pct'] >= -1.0),
    }
    dca['v1_checks'] = checks
    dca['verdict'] = 'PASS' if all(checks.values()) else 'VETO(收益维度)'
    return {'label': label, 'codes': codes, 'start': str(prices.index[0].date()),
            'end': str(prices.index[-1].date()), 'n_days': len(prices),
            'dca': dca, 'lump_sum': ls}


def main():
    conn = sqlite3.connect(f'file:{DB.as_posix()}?mode=ro', uri=True)
    bt = StrategyBacktester(conn)
    snap = pd.read_sql_query('SELECT code FROM portfolio_snapshots WHERE date=?',
                             conn, params=(SNAP_DATE,))
    prod_codes = sorted(snap['code'].tolist())
    nav_codes = set(r[0] for r in conn.execute('SELECT DISTINCT code FROM fund_nav_history'))
    price_codes = set(r[0] for r in conn.execute('SELECT DISTINCT code FROM etf_price_history'))
    prod_real = [c for c in prod_codes if c in price_codes or c in nav_codes]

    panels = {
        'P1_IS': run_panel(bt, conn, CORE6, '2018-01-02', '2021-12-31', 'P1-IS 核心6只'),
        'P1_OOS': run_panel(bt, conn, CORE6, '2022-01-01', '2026-12-25', 'P1-OOS 核心6只'),
        'P1_FULL': run_panel(bt, conn, CORE6, '2018-01-02', '2026-12-25', 'P1-FULL 核心6只'),
        'P3_Prod34': run_panel(bt, conn, prod_real, '2024-06-05', '2026-12-25',
                               f'P3 生产{len(prod_real)}只(真实序列)'),
    }
    out = {
        'meta': {
            'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'protocol': 'V1 现金流策略补充协议',
            'data_baseline': SNAP_DATE,
            'db': 'data/database/portfolio.db (read-only)',
            'strategy': '月度均匀定投（每期 ¥6000 等权分配，月末收盘决策、次一交易日收盘成交）',
            'free_baseline': '同一总现金在首次定投执行日一次性等权买入持有（Lump-Sum）',
            'cost_model': '单边佣金0.03%+滑点0.05%，最低佣金5元/腿，T+1；每期投入含成本',
            'note': '日线收盘价近似成交价（净值表无开盘价）；TWR剔除现金流，XIRR为资金加权年化',
            'thresholds': '主门槛：TWR年化超额≥2.0pct 且 TWR Sharpe增量≥0.20 且 单位净值回撤不劣于1.0pct；XIRR 仅作资金加权辅助（久期不可比，不参与判定）',
        },
        'universe': {'production': len(prod_codes), 'real_series': len(prod_real),
                     'fallback': [c for c in prod_codes if c not in prod_real]},
        'panels': panels,
    }
    (OUT / 'v1_dca_retest.json').write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding='utf-8')

    oos = panels['P1_OOS']['dca']
    print('OOS DCA', oos['total_return_pct'], 'XIRR', oos['xirr_pct'], 'LS_XIRR',
          panels['P1_OOS']['lump_sum']['xirr_pct'], 'excess', oos['xirr_excess_pct'],
          'sharpe_d', oos['twr_sharpe_delta'], 'mdd_d', oos['mdd_delta_pct'], oos['verdict'])
    for k, v in panels.items():
        d = v['dca']
        print(k, 'periods', d['periods'], 'ret', d['total_return_pct'], 'xirr', d['xirr_pct'],
              'vs', v['lump_sum']['xirr_pct'], 'verdict', d['verdict'])
    print('chain OK')


if __name__ == '__main__':
    main()
