#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""tests/test_backfill_sector_flow_20261016_29.py — C 批全板块回补脚本回归。"""
import sqlite3
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'scripts' / 'backfill'))
import backfill_sector_flow_20261016_29 as m  # noqa: E402


SRC = (ROOT / 'scripts' / 'backfill' / 'backfill_sector_flow_20261016_29.py').read_text(encoding='utf-8')


def _ok_parsed():
    return {d: {'net': 1.0e8, 'in': 6.0e8, 'out': 5.0e8} for d in m.EXPECTED_DATES}


def test_window_is_ten_trading_days():
    assert len(m.EXPECTED_DATES) == 10
    assert m.EXPECTED_DATES[0] == '20261016' and m.EXPECTED_DATES[-1] == '20261029'
    assert '20261022' in m.EXPECTED_DATES and '20261023' in m.EXPECTED_DATES  # 故障日须覆盖


def test_validate_window_happy_path():
    ok, detail = m.validate_window(_ok_parsed(), {}, '01801712.PT')
    assert ok and detail == 'ok'


def test_validate_window_missing_date_rejected():
    p = _ok_parsed()
    del p['20261022']
    ok, detail = m.validate_window(p, {}, '01801712.PT')
    assert not ok and 'missing' in detail


def test_validate_window_extra_date_rejected():
    p = _ok_parsed()
    p['20261102'] = {'net': 1.0, 'in': 1.0, 'out': 0.0}
    ok, detail = m.validate_window(p, {}, '01801712.PT')
    assert not ok and 'extra' in detail


def test_validate_window_noise_rejected():
    p = _ok_parsed()
    p['20261016'] = {'net': 1.0e8, 'in': 6.0e8, 'out': 4.0e8}  # 差 1 亿
    ok, detail = m.validate_window(p, {}, '01801712.PT')
    assert not ok and 'noise' in detail


def test_validate_window_anchor_only_for_securities():
    """MCP 锚点仅对证券Ⅱ适用，不得误伤其他板块（曾犯此 bug）。"""
    p = _ok_parsed()
    anchors = {'20261016': -1.45e9}
    ok, _ = m.validate_window(p, anchors, '01801712.PT')  # 非证券Ⅱ：不校验
    assert ok
    ok, detail = m.validate_window(p, anchors, m.SEC_CODE)  # 证券Ⅱ：必须失配
    assert not ok and '锚点' in detail


def test_validate_window_sec_anchor_match():
    p = _ok_parsed()
    p['20261016'] = {'net': -1450721531.62, 'in': 6.0e8, 'out': 2.05e9}
    ok, _ = m.validate_window(p, {'20261016': -1450721531.62}, m.SEC_CODE)
    assert ok


def test_no_delete_whole_day():
    """禁 DELETE 整日（会误伤证券Ⅱ已补行与其他源）——写库只 INSERT 缺口。"""
    assert 'DELETE FROM fund_flows' not in SRC
    assert 'INSERT INTO fund_flows' in SRC
    assert 'gap_keys' in SRC


def test_only_gap_rows_written():
    assert '(d, name) not in gap_keys' in SRC, '已有行跳过守卫缺失'


def test_select_gaps_skips_existing(tmp_path):
    db = tmp_path / 't.db'
    conn = sqlite3.connect(db)
    cur = conn.cursor()
    cur.execute('CREATE TABLE fund_flows (date TEXT, name TEXT, category TEXT, net_inflow REAL)')
    cur.execute("INSERT INTO fund_flows VALUES ('2026-10-16','证券Ⅱ','sector',-1.0)")
    codes = [('01801193.PT', '证券Ⅱ'), ('01801081.PT', '半导体')]
    gaps = m.select_gaps(cur, codes, ['20261016'])
    assert gaps == [('20261016', '01801081.PT', '半导体')]
    conn.close()


def test_source_explicit():
    assert m.SOURCE == 'neodata_mcp'
    assert 'TOKEN_EXPIRED' not in SRC or 'TokenExpired' in SRC  # 过期立即拒写
