# -*- coding: utf-8 -*-
"""backfill_sector_flow_neodata 纯函数回归：解析/校验/锚点/幂等插入（无网络）。

2026-11-30 回填脚本新增行为的 CI 用例；样例 content 取自 2026-11-30 实测 NL 代理召回原文。
"""
import importlib.util
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_SPEC = importlib.util.spec_from_file_location(
    'bsfn', ROOT / 'scripts' / 'backfill' / 'backfill_sector_flow_neodata.py')
bsfn = importlib.util.module_from_spec(_SPEC)
sys.modules['bsfn'] = bsfn
_SPEC.loader.exec_module(bsfn)

SAMPLE = (
    "半导体(01801081.PT) 2026-11-27 资金流向：主力净流入 23298528084.72元。下表为明细：\n"
    "  ### 交易日期：20261127\n"
    "  | 指标 | 值 |\n"
    "  | 主力净流入(元) | 23298528084.7199 |\n"
    "  | 主力流入(元) | 143384966786.8814 |\n"
    "  | 主力流出(元) | 120086438702.1615 |\n"
    "  | 散户净流入(元) | -23298528084.7177 |\n"
    "  ### 交易日期：20261126\n"
    "  | 主力净流入(元) | -2610483832.1703 |\n"
    "  | 主力流入(元) | 58968099970.2001 |\n"
    "  | 主力流出(元) | 61578583802.3704 |\n"
)


def test_parse_content_extracts_dates_and_fields():
    out = bsfn.parse_content(SAMPLE)
    assert set(out) == {'20261127', '20261126'}
    assert abs(out['20261127']['net'] - 23298528084.7199) < 0.01
    assert abs(out['20261126']['out'] - 61578583802.3704) < 0.01


def test_parse_content_missing_field_is_none():
    out = bsfn.parse_content("### 交易日期：20261125\n  | 主力净流入(元) | -1.0 |\n")
    assert out['20261125']['net'] == -1.0
    assert out['20261125']['in'] is None
    assert out['20261125']['out'] is None


def test_validate_window_ok():
    parsed = bsfn.parse_content(SAMPLE)
    ok, detail = bsfn.validate_window(parsed, ['20261127', '20261126'], '01801125.PT')
    assert ok, detail


def test_validate_window_missing_date_rejected():
    parsed = bsfn.parse_content(SAMPLE)
    ok, detail = bsfn.validate_window(parsed, ['20261127', '20261126', '20261125'], '01801125.PT')
    assert not ok and 'dates missing' in detail


def test_validate_window_extra_date_rejected():
    parsed = bsfn.parse_content(SAMPLE)
    ok, detail = bsfn.validate_window(parsed, ['20261127'], '01801125.PT')
    assert not ok and 'dates extra' in detail


def test_validate_window_noise_rejected():
    parsed = {'20261127': {'net': 0.0, 'in': 3.0e6, 'out': 0.0}, '20261126': parsed_ok()}
    ok, detail = bsfn.validate_window(parsed, ['20261127', '20261126'], '01801125.PT')
    assert not ok and 'noise' in detail


def parsed_ok():
    return {'net': 0.0, 'in': 1.0, 'out': 1.0}


def test_validate_window_anchor_mismatch_rejected():
    parsed = bsfn.parse_content(SAMPLE)
    # 01801081.PT 是锚点板块：11-27 净流入被改写后必须拒收
    bad = dict(parsed)
    bad['20261127'] = {'net': 23298528084.7199 + 1e5, 'in': 143384966786.8814,
                       'out': 120086438702.1615}
    ok, detail = bsfn.validate_window(bad, ['20261127', '20261126'], bsfn.SEMI_CODE)
    assert not ok and 'anchor mismatch' in detail


def _tmp_db(tmp_path):
    conn = sqlite3.connect(tmp_path / 't.db')
    cur = conn.cursor()
    cur.execute("CREATE TABLE index_quotes (date TEXT, code TEXT, close REAL)")
    for d in ('2026-11-16', '2026-11-17', '2026-11-20'):
        for c in ('sh000001', 'sz399001'):
            cur.execute("INSERT INTO index_quotes VALUES (?,?,?)", (d, c, 1.0))
    cur.execute("CREATE TABLE sector_fund_flow (date TEXT, main_net_inflow REAL)")
    cur.execute("INSERT INTO sector_fund_flow VALUES ('2026-11-16', 100.0)")
    conn.commit()
    return conn, cur


def test_load_expected_dates_dedup_and_order(tmp_path):
    conn, cur = _tmp_db(tmp_path)
    dates = bsfn.load_expected_dates(cur, ('20261116', '20261120'))
    assert dates == ['20261116', '20261117', '20261120']
    conn.close()


def test_load_sw1_sums(tmp_path):
    conn, cur = _tmp_db(tmp_path)
    sums = bsfn.load_sw1_sums(cur)
    assert sums == {'2026-11-16': 100.0}
    conn.close()


def test_semi_anchors_span_both_windows():
    assert bsfn.SEMI_ANCHORS['20261102'] and bsfn.SEMI_ANCHORS['20261113']  # 窗口 A
    assert bsfn.SEMI_ANCHORS['20261116'] and bsfn.SEMI_ANCHORS['20261127']  # 窗口 B
