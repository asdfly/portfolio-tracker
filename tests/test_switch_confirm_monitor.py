# -*- coding: utf-8 -*-
"""四项切换确认监测模块回归测试（生产库只读，合成场景用临时库）。"""
import json
import os
import sqlite3
import sys

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, 'scripts'))
import switch_confirm_monitor as m  # noqa: E402


def test_parse_amt_formats():
    assert m.parse_amt({'strip': [{'k': '两市成交额', 'v': '11346.11亿（约1.13万亿）'}]}) == 11346.11
    assert m.parse_amt({'strip': [{'k': '两市成交额', 'v': '13,500.00亿'}]}) == 13500.0
    assert m.parse_amt({'indices': [{'n': '上证指数', 'amt': '5205.28亿'},
                                    {'n': '深证成指', 'amt': '6140.83亿'}]}) == 11346.11
    assert m.parse_amt({'strip': []}) is None


def test_sector_flow_real_baseline():
    hist = json.load(open(os.path.join(ROOT, 'outputs', 'history.json'), encoding='utf-8'))
    s = [x for x in hist['snapshots'] if x['date'] == '2026-12-28'][0]
    f_sum, e, c, nn, n = m.sector_flow(s)
    assert (f_sum, e, c, nn, n) == (-97.46, -36.53, -19.61, 31, 31)


def test_evaluate_real_baseline_all_fail():
    res = m.evaluate('2026-12-28')
    assert res['pass_count'] == 0 and res['required'] == 3
    assert [c['passed'] for c in res['conditions']] == [False, False, False, False]
    assert '维持观察' in res['decision']
    assert res['conditions'][2]['metrics']['x'] == 33.8


def test_etf_check_real_baseline():
    conn = sqlite3.connect('file:' + os.path.join(ROOT, 'data', 'database', 'portfolio.db') + '?mode=ro', uri=True)
    try:
        r = m.etf_check(conn, '159267', '2026-12-28')
    finally:
        conn.close()
    assert r['ok'] is False and r['r20'] == -5.93 and r['up2'] is False


def test_synthetic_all_four_pass(tmp_path, monkeypatch):
    """合成 3 日快照 + 合成 ETF 价格库：四项全过 ⇒ 切换确认。"""
    dates = ['2026-12-26', '2026-12-27', '2026-12-28']
    amts = [13100.0, 13500.0, 14000.0]
    fs = [10.0, 20.0, 30.0]
    snaps = []
    for i, d in enumerate(dates):
        snaps.append({
            'date': d,
            'strip': [{'k': '两市成交额', 'v': '%.2f亿（约1.4万亿）' % amts[i]}],
            'sectors': [{'n': '电子', 'f': -5.0}, {'n': '计算机', 'f': -8.0}] +
                       [{'n': '其他%02d' % k, 'f': (fs[i] + 13.0) / 29.0} for k in range(29)],
            'compass': {'today': {'x': 65.0, 'y': 40.0}},
        })
    hp = tmp_path / 'history.json'
    hp.write_text(json.dumps({'snapshots': snaps}, ensure_ascii=False), encoding='utf-8')

    dbp = tmp_path / 'test.db'
    conn = sqlite3.connect(str(dbp))
    conn.execute('create table etf_price_history (code text, date text, close real)')
    conn.execute('create table portfolio_snapshots (code text, date text, name text)')
    for code in m.DEFAULT_TARGET_ETFS:
        conn.execute('insert into portfolio_snapshots values (?,?,?)', (code, dates[-1], '测试ETF'))
        # 21 根收盘：日期 2026-12-01..12-21（k=20 为最新日），p20=1.00；
        # 最近 3 日 12-19/12-20/12-21 收盘 0.97/0.98/0.99 ⇒ 20日 -1% 且连续 2 日收红
        # 日期必须与 evaluate(date) 同格式且 <= date，否则 date<=? 字符串比较会全部过滤掉
        for k in range(20, -1, -1):
            date = '2026-12-%02d' % (k + 1)
            close = (0.96 + (k - 17) * 0.01) if k >= 18 else 1.00
            conn.execute('insert into etf_price_history values (?,?,?)', (code, date, close))
    conn.commit()
    conn.close()

    monkeypatch.setattr(m, 'HIST', str(hp))
    monkeypatch.setattr(m, 'DB', str(dbp))
    res = m.evaluate(dates[-1])
    assert res['pass_count'] == 4
    assert [c['passed'] for c in res['conditions']] == [True, True, True, True]
    assert '切换确认' in res['decision']
