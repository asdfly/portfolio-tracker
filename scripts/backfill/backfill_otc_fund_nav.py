# -*- coding: utf-8 -*-
"""场外基金历史净值采集（独立表 fund_nav_history，不污染 etf_price_history）。

数据源：akshare fund_open_fund_info_em(symbol=<6位代码>, indicator='累计净值走势')
口径说明：
  - 使用「累计净值」计算收益率（含分红再投资近似），绝对水平不等于单位净值；
  - 仅供收益率/回测使用，不含 OHLCV、成交量，禁止与 etf_price_history 混表；
  - 标的域由 portfolio_snapshots 最新快照驱动（非硬编码白名单）；
  - 仅处理 etf_price_history 未覆盖的代码；无公开净值的现金管理类产品显式跳过并标注。
"""
from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DB = PROJECT_ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = PROJECT_ROOT / 'data' / 'backups'
OUT_DIR = PROJECT_ROOT / 'deliverables' / 'strategy_selection_framework'
SOURCE_TAG = 'akshare_fund_open_fund_info_em_cum'
SNAP_DATE = '2026-12-25'


def fetch_cum_nav(code: str) -> pd.DataFrame:
    import akshare as ak
    df = ak.fund_open_fund_info_em(symbol=code, indicator='累计净值走势')
    df = df.rename(columns={'净值日期': 'date', '累计净值': 'nav'})
    df = df[['date', 'nav']].copy()
    df['date'] = pd.to_datetime(df['date']).dt.strftime('%Y-%m-%d')
    df['nav'] = pd.to_numeric(df['nav'], errors='coerce')
    df = df.dropna(subset=['nav'])
    df = df[df['nav'] > 0].sort_values('date').drop_duplicates('date', keep='last')
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--write', action='store_true', help='write to production DB (default dry-run)')
    ap.add_argument('--date', default=SNAP_DATE, help='snapshot date driving universe')
    args = ap.parse_args()

    conn = sqlite3.connect(f'file:{DB.as_posix()}?mode=ro', uri=True)
    snap = pd.read_sql_query('SELECT code, name, current_price FROM portfolio_snapshots WHERE date=?',
                             conn, params=(args.date,))
    covered = set(r[0] for r in conn.execute('SELECT DISTINCT code FROM etf_price_history'))
    conn.close()
    otc = snap[~snap['code'].isin(covered)].sort_values('code')

    rows, failures = [], []
    for _, r in otc.iterrows():
        code = str(r['code']).zfill(6)
        try:
            df = fetch_cum_nav(code)
            if df.empty:
                failures.append({'code': code, 'name': r['name'], 'reason': 'empty_response'})
                continue
            jump = df['nav'].pct_change().abs()
            rows.append((code, df, {
                'code': code, 'name': r['name'], 'rows': len(df),
                'min_date': df['date'].iloc[0], 'max_date': df['date'].iloc[-1],
                'first_nav': float(df['nav'].iloc[0]), 'last_nav': float(df['nav'].iloc[-1]),
                'snapshot_unit_nav': float(r['current_price']),
                'cum_over_unit_ratio': round(float(df['nav'].iloc[-1]) / float(r['current_price']), 4)
                                       if r['current_price'] else None,
                'jumps_gt_20pct': int((jump > 0.2).sum()),
            }))
            print('OK', code, r['name'], len(df), df['date'].iloc[0], df['date'].iloc[-1], flush=True)
        except Exception as e:
            failures.append({'code': code, 'name': r['name'],
                             'reason': f'{type(e).__name__}: {str(e)[:160]}'})
            print('FAIL', code, r['name'], type(e).__name__, str(e)[:80], flush=True)

    report = {
        'generated_at': datetime.now().isoformat(timespec='seconds'),
        'snapshot_date': args.date,
        'source': SOURCE_TAG,
        'mode': 'write' if args.write else 'dry_run',
        'universe': int(len(snap)), 'etf_covered': len(covered), 'otc_candidates': int(len(otc)),
        'fetched': [x[2] for x in rows], 'failures': failures,
        'total_rows': sum(len(x[1]) for x in rows),
    }

    if args.write and rows:
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        bak = BACKUP_DIR / f'portfolio_pre_otc_nav_{ts}.db'
        shutil.copy2(DB, bak)
        report['backup'] = str(bak)
        conn = sqlite3.connect(DB)
        conn.execute("""CREATE TABLE IF NOT EXISTS fund_nav_history(
                            date TEXT NOT NULL, code TEXT NOT NULL, nav REAL, source TEXT,
                            PRIMARY KEY(date, code))""")
        payload = [(d, c, float(v), SOURCE_TAG)
                   for c, df, _ in rows for d, v in zip(df['date'], df['nav'])]
        conn.executemany('INSERT OR REPLACE INTO fund_nav_history(date, code, nav, source) VALUES(?,?,?,?)',
                         payload)
        conn.commit()
        verify = conn.execute('SELECT COUNT(*), COUNT(DISTINCT code), MAX(date) FROM fund_nav_history').fetchone()
        report['verify'] = {'rows': verify[0], 'codes': verify[1], 'max_date': verify[2],
                            'expected_rows': len(payload)}
        assert verify[0] == len(payload) and verify[1] == len(rows), 'write verification failed'
        conn.close()
        print('WRITE VERIFY', report['verify'], flush=True)

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    (OUT_DIR / 'otc_nav_backfill_report.json').write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print('SUMMARY', json.dumps({k: report[k] for k in
                                ('mode', 'universe', 'etf_covered', 'otc_candidates', 'total_rows')}),
          'failures', len(failures), flush=True)


if __name__ == '__main__':
    main()
