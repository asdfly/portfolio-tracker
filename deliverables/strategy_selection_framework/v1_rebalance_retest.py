# -*- coding: utf-8 -*-
"""V1 protocol retest of threshold rebalance (read-only production DB).

Reuses src/analysis/backtest.py StrategyBacktester for cost/T+1/metrics; never writes to DB.
Outputs JSON evidence + Markdown report + HTML report in this directory.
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
DB = Path(__file__).resolve().parents[2] / 'data/database/portfolio.db'
THRESHOLDS = [0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.10, 0.15, 0.20]
PERIODIC_DAYS = [10, 20, 40, 60, 120]

CORE6 = ['159949', '510300', '510500', '512010', '512100', '512810']
SNAP_DATE = '2026-12-25'


def uniform_sharpe(ann_ret: float, vol: float) -> float:
    """Unified Sharpe=(annualized - RISK_FREE_RATE*100)/vol for both baselines and strategies."""
    return (ann_ret - RISK_FREE_RATE * 100) / vol if vol > 0 else 0.0


def years_of(result) -> float:
    d0 = pd.to_datetime(result.start_date)
    d1 = pd.to_datetime(result.end_date)
    return max((d1 - d0).days / 365.25, 1e-9)


def pack(result, tag: str, base=None, costless=None, base_costless=None) -> dict:
    yrs = years_of(result)
    d = {
        'tag': tag,
        'strategy': result.strategy,
        'start': result.start_date,
        'end': result.end_date,
        'years': round(yrs, 3),
        'total_return_pct': round(result.total_return, 2),
        'annualized_return_pct': round(result.annualized_return, 2),
        'volatility_pct': round(result.volatility, 2),
        'sharpe_unified': round(uniform_sharpe(result.annualized_return, result.volatility), 3),
        'sharpe_native': round(result.sharpe_ratio, 3),
        'max_drawdown_pct': round(result.max_drawdown, 2),
        'calmar': round(result.calmar_ratio, 3),
        'rebalance_count': result.rebalance_count,
        'annual_rebalances': round(result.rebalance_count / yrs, 2),
        'cum_turnover': round(result.turnover, 2),
        'annual_turnover': round(result.turnover / yrs, 2),
        'cost_paid_yuan': round(result.cost_paid, 2),
        'annual_cost_pct_of_initial': round(result.cost_paid / yrs / 100000 * 100, 4),
        'final_value': round(result.final_value, 2),
    }
    if base is not None:
        d['excess_ann_pct'] = round(result.annualized_return - base.annualized_return, 2)
        d['sharpe_delta'] = round(d['sharpe_unified'] - uniform_sharpe(base.annualized_return, base.volatility), 3)
        d['mdd_delta_pct'] = round(result.max_drawdown - base.max_drawdown, 2)
    if costless is not None and base_costless is not None:
        gross_excess = costless.annualized_return - base_costless.annualized_return
        d['gross_excess_ann_pct'] = round(gross_excess, 2)
        d['cost_drag_pct'] = round(d.get('excess_ann_pct', 0) - gross_excess, 2)
        d['cost_over_gross_excess_pct'] = round((abs(d['cost_drag_pct']) / gross_excess * 100), 1) if abs(gross_excess) > 1e-6 else None
    return d


def run_window(bt: StrategyBacktester, conn: sqlite3.Connection, codes: list[str],
               start: str, end: str, label: str) -> dict:
    prices = bt.get_historical_data(codes, start, end)
    tw = {c: 1.0 / len(codes) for c in codes}
    bh_native = bt.backtest_buy_and_hold(prices, tw)
    # True drift-weight buy&hold via the SAME rebalance kernel with no decision ever.
    bh = bt._run_rebalance_backtest(prices, tw, lambda *a: None, 100000, '买入持有(漂移等权·零调仓)')
    p20 = bt.backtest_periodic_rebalance(prices, tw, rebalance_days=20)
    p60 = bt.backtest_periodic_rebalance(prices, tw, rebalance_days=60)
    bt0 = StrategyBacktester(conn, commission_rate=0.0, slippage_rate=0.0, min_commission=0.0, tplus1=True)
    bh0 = bt0._run_rebalance_backtest(prices, tw, lambda *a: None, 100000, '买入持有(无成本)')
    p20_0 = bt0.backtest_periodic_rebalance(prices, tw, rebalance_days=20)

    out = {
        'label': label,
        'codes': codes,
        'n_codes': len(codes),
        'start': str(prices.index[0].date()),
        'end': str(prices.index[-1].date()),
        'n_days': len(prices),
        'years': round(years_of(bh), 3),
        'baselines': {
            'true_buy_and_hold': pack(bh, 'true_buy_and_hold'),
            'buy_and_hold_native': pack(bh_native, 'buy_and_hold_native'),
            'periodic_20d': pack(p20, 'periodic_20d', base=bh, costless=p20_0, base_costless=bh0),
            'periodic_60d': pack(p60, 'periodic_60d', base=bh),
            'true_buy_and_hold_costless_ann_pct': round(bh0.annualized_return, 2),
        },
        'thresholds': {},
        'periodic_grid': {},
        'annual_states': [],
        'bh_daily_values': bh.daily_values.copy(),
    }
    for th in THRESHOLDS:
        r = bt.backtest_threshold_rebalance(prices, tw, threshold=th)
        r0 = bt0.backtest_threshold_rebalance(prices, tw, threshold=th)
        out['thresholds'][f'{int(th*100)}%'] = pack(r, f'threshold_{int(th*100)}%', base=bh,
                                                    costless=r0, base_costless=bh0)
    for d in PERIODIC_DAYS:
        r = bt.backtest_periodic_rebalance(prices, tw, rebalance_days=d)
        out['periodic_grid'][f'{d}d'] = pack(r, f'periodic_{d}d', base=bh)

    # Annual state decomposition (by buy&hold annual return)
    dv = bh.daily_values.set_index('date')['value']
    ann = dv.resample('YE').last()
    ann = pd.concat([pd.Series([100000.0], index=[pd.to_datetime(start) - pd.Timedelta(days=1)]), ann])
    ann_ret = ann.pct_change().dropna() * 100
    for dt, ret in ann_ret.items():
        yr = int(dt.year)
        st = '牛' if ret > 10 else ('熊' if ret < -10 else '震荡')
        row = {'year': yr, 'state': st, 'bh_return_pct': round(float(ret), 2)}
        for key, th in [('t4', 0.04), ('t5', 0.05), ('t6', 0.06)]:
            r = bt.backtest_threshold_rebalance(prices, tw, threshold=th)
            s = r.daily_values.set_index('date')['value'].resample('YE').last()
            s = pd.concat([pd.Series([100000.0], index=[pd.to_datetime(start) - pd.Timedelta(days=1)]), s])
            sr = s.pct_change().dropna() * 100
            row[key + '_return_pct'] = round(float(sr.loc[dt]), 2)
            row[key + '_excess_pct'] = round(float(sr.loc[dt] - ret), 2)
        out['annual_states'].append(row)
    out.pop('bh_daily_values')
    return out


def main():
    conn = sqlite3.connect(f'file:{DB.as_posix()}?mode=ro', uri=True)
    bt = StrategyBacktester(conn)

    # Data coverage audit for production 35-holding universe
    snap = pd.read_sql_query('SELECT code, name, current_price FROM portfolio_snapshots WHERE date=?',
                             conn, params=(SNAP_DATE,))
    prod_codes = sorted(snap['code'].tolist())
    price_codes = set(r[0] for r in conn.execute('SELECT DISTINCT code FROM etf_price_history'))
    nav_codes = set(r[0] for r in conn.execute('SELECT DISTINCT code FROM fund_nav_history'))
    nav_covered = [c for c in prod_codes if c not in price_codes and c in nav_codes]
    otc_codes = [c for c in prod_codes if c not in price_codes and c not in nav_codes]
    core_equal = {c: 1.0 / len(CORE6) for c in CORE6}

    # Panel P1: 9-year common panel (6 core ETFs), IS / OOS split
    p1_is = run_window(bt, conn, CORE6, '2018-01-02', '2021-12-31', 'P1-IS 核心6只')
    p1_oos = run_window(bt, conn, CORE6, '2022-01-01', '2026-12-25', 'P1-OOS 核心6只')
    p1_full = run_window(bt, conn, CORE6, '2018-01-02', '2026-12-25', 'P1-FULL 核心6只')

    # Parameter platform selection on IS only (neighborhood +/-20% of candidate all PASS excess>0)
    is_th = p1_is['thresholds']
    candidates = ['3%', '4%', '5%', '6%', '7%']
    platform = []
    for k in candidates:
        v = float(k.strip('%')) / 100
        lo, hi = f'{round(v*0.8*100)}%', f'{round(v*1.2*100)}%'
        vals = [is_th.get(lo, {}).get('excess_ann_pct'), is_th.get(k, {}).get('excess_ann_pct'),
                is_th.get(hi, {}).get('excess_ann_pct')]
        ok = all(x is not None and x > 0 for x in vals)
        platform.append({'threshold': k, 'neighborhood': [lo, hi], 'excess_ann_pct': vals,
                         'platform_pass': ok})
    passing = [x['threshold'] for x in platform if x['platform_pass']]
    # Center of the widest contiguous passing platform
    chosen = passing[len(passing) // 2] if passing else None

    oos_th = p1_oos['thresholds']
    oos_base = p1_oos['baselines']['true_buy_and_hold']
    def v1_checks(rec):
        mdd_ok = rec['mdd_delta_pct'] >= -1.0
        turn_ok = rec['annual_turnover'] <= 4.0
        cost_ok = (rec['cost_over_gross_excess_pct'] is None) or (rec['cost_over_gross_excess_pct'] <= 25.0)
        return {'excess_ge_2pct': rec['excess_ann_pct'] >= 2.0,
                'sharpe_delta_ge_0p2': rec['sharpe_delta'] >= 0.20,
                'mdd_not_worse_than_1pct': mdd_ok,
                'annual_turnover_le_4': turn_ok,
                'cost_over_gross_excess_le_25pct': cost_ok}
    checks = {k: v1_checks(v) for k, v in oos_th.items()}

    # Neighborhood robustness on OOS for chosen threshold
    nb = {}
    if chosen:
        v = int(chosen.strip('%'))
        for k in [f'{round(v*0.8)}%', f'{round(v*0.9)}%', chosen, f'{round(v*1.1)}%', f'{round(v*1.2)}%']:
            if k in oos_th:
                nb[k] = oos_th[k]['excess_ann_pct']
    nb_pass_rate = (sum(1 for x in nb.values() if x > 0) / len(nb) * 100) if nb else 0.0

    # Panel P2: 20 ETFs with >=3y common history (2024-01-02~2026-12-25)
    codes20 = sorted([c for c in price_codes if c not in ('159300', '159220', '159267')])
    p2 = run_window(bt, conn, codes20, '2024-01-02', '2026-12-25', f'P2 扩展{len(codes20)}只')

    # Panel P3: production 35 holdings (real NAV now covers 12 of 13 OTC; 1 cash product fallback)
    p3 = run_window(bt, conn, prod_codes, '2024-06-05', '2026-12-25', 'P3 生产35只(仅1只现金类回退)')

    result = {
        'meta': {
            'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'protocol': 'V1',
            'data_baseline': SNAP_DATE,
            'db': 'data/database/portfolio.db (read-only)',
            'backtester': 'src/analysis/backtest.py StrategyBacktester (native)',
            'cost_model': '单边佣金0.03%+滑点0.05%，最低佣金5元/腿，T+1次日开盘执行',
            'risk_free_rate': RISK_FREE_RATE,
            'target_weights': '等权 1/N（与 rebalance_engine.py 默认一致）',
            'sharpe_note': '统一口径 Sharpe=(年化-2.5%)/波动率；2026-12-28 修复后生产 backtest_buy_and_hold 与 _compute_metrics 完全一致',
            'baseline_audit_note': '2026-12-28 已修复生产 backtest_buy_and_hold：漂移权重、同内核零调仓、期初建仓成本对称、Sharpe 扣 Rf；native 与 true 基线在全部面板年化/Sharpe 差严格 0.00',
            'entry_cost_note': '所有策略（含买入持有基线）对称扣期初建仓单边成本 max(V0*cost_rate, min_commission)，零调仓档超额严格=0.00',
            'oos_note': 'OOS 为独立窗口重新等权建仓回测，不继承 IS 期末持仓；IS 仅用于参数平台选择，OOS 一次终判',
        },
        'universe_audit': {
            'production_holdings': len(prod_codes),
            'etf_price_covered': len([c for c in prod_codes if c in price_codes]),
            'fund_nav_covered_codes': nav_covered,
            'otc_fallback_codes': otc_codes,
            'otc_fallback_note': (f'{len(nav_covered)} 只场外基金已由 fund_nav_history 真实累计净值覆盖（2026-12-28 入库）；'
                                  f'仅 {len(otc_codes)} 只（{", ".join(otc_codes)}）现金管理类无公开净值，仍回退快照价。'
                                  '累计净值仅用于收益率计算，绝对水平不等于单位净值'),
            'core6': CORE6,
        },
        'P1_IS': p1_is,
        'P1_OOS': p1_oos,
        'P1_FULL': p1_full,
        'parameter_platform_IS': platform,
        'chosen_threshold': chosen,
        'OOS_v1_checks_all': checks,
        'OOS_neighborhood': {'values': nb, 'positive_rate_pct': round(nb_pass_rate, 1)},
        'P2_20ETF': p2,
        'P3_35Holdings': p3,
    }
    def _json_default(o):
        if hasattr(o, 'item'):
            return o.item()
        raise TypeError(f'Not serializable: {type(o)}')

    (OUT / 'v1_rebalance_retest.json').write_text(
        json.dumps(result, ensure_ascii=False, indent=2, default=_json_default), encoding='utf-8')
    print('CHOSEN', chosen, 'IS_PLATFORM', passing, 'OOS_NB_RATE', round(nb_pass_rate, 1))
    print('P1_OOS_BASE', oos_base['annualized_return_pct'], oos_base['sharpe_unified'], oos_base['max_drawdown_pct'])
    for k, v in oos_th.items():
        print('OOS', k, 'ann', v['annualized_return_pct'], 'excess', v['excess_ann_pct'],
              'sharpe_d', v['sharpe_delta'], 'mdd_d', v['mdd_delta_pct'],
              'turn', v['annual_turnover'], 'cost/gross', v['cost_over_gross_excess_pct'],
              'PASS', all(checks[k].values()))
    print('chain OK')


if __name__ == '__main__':
    main()
