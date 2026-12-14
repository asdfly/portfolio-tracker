# -*- coding: utf-8 -*-
"""方案 E1：东财板块资金流（BK 码）采集层回归测试（2026-12-01）。

覆盖：daykline 解析与自洽恒等式守卫、source 标签、盘中守卫、缺口回填幂等、
BK 映射常量、run_analysis 日更接入与报告层参照源清单（源码断言）。
纪律：主线 P0-1 决策信号（name='证券'）不得受影响——测试断言写入路径不落主线名。
"""

import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest

PROJECT_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_DIR))

from src.data_sources import fund_flow as ff


# ---------------- 常量与映射 ----------------

def test_bk_map_securities():
    """证券Ⅱ → BK0473（东财接口返回板块名即「证券Ⅱ」，与 neodata 同名对齐）。"""
    assert ff.EM_SECTOR_BK_MAP.get('证券Ⅱ') == 'BK0473'


def test_source_tag_constants():
    """东财源标签：真实采集、完全可信，且不与既有补数源重名。"""
    assert ff.EM_SECTOR_FLOW_SOURCE == 'em_bk_push2his'
    assert ff.EM_SECTOR_FLOW_SOURCE not in ('westock_mcp', 'neodata_mcp', 'ths')


# ---------------- parse_em_fflow_daykline ----------------

def _row(date, main, small, medium, large):
    # 主力+小+中 ≈ 0 的合法行：超大 = 主力-大 ⇒ 四类合计为零
    return '%s,%s,%s,%s,%s' % (date, main, small, medium, large)


def test_parse_basic_mapping_and_units():
    """合法行：f52=主力(net_inflow)、f53/f54/f55=小/中/大，超大=主力-大，单位元。"""
    kl = [_row('2026-11-30', 210731008.0, -247683072.0, 36952320.0, 216713216.0)]
    df = ff.parse_em_fflow_daykline(kl, name='证券Ⅱ', code='BK0473')
    assert len(df) == 1
    r = df.iloc[0]
    assert r['date'] == '2026-11-30' and r['name'] == '证券Ⅱ' and r['code'] == 'BK0473'
    assert r['category'] == 'sector'
    assert r['net_inflow'] == pytest.approx(210731008.0)
    assert r['small_inflow'] == pytest.approx(-247683072.0)
    assert r['medium_inflow'] == pytest.approx(36952320.0)
    assert r['large_inflow'] == pytest.approx(216713216.0)
    assert r['super_large_inflow'] == pytest.approx(210731008.0 - 216713216.0)


def test_parse_real_sample_identity_holds():
    """实测 2026-11-27 真实行（主力 33.99 亿）通过恒等式守卫。"""
    kl = [_row('2026-11-27', 3398745856.0, -1408301312.0, -1990444544.0, 397264640.0)]
    df = ff.parse_em_fflow_daykline(kl, name='证券Ⅱ', code='BK0473')
    assert len(df) == 1
    assert df.iloc[0]['net_inflow'] == pytest.approx(3398745856.0)


def test_parse_drops_identity_violation():
    """字段语义漂移（主力+小+中 远离 0）⇒ 行显式丢弃，不静默写坏值。"""
    kl = [_row('2026-11-30', 1e9, 5e8, 5e8, 3e8)]  # 残差 2e9 >> 容差 5e6
    df = ff.parse_em_fflow_daykline(kl, name='证券Ⅱ', code='BK0473')
    assert df.empty


def test_parse_drops_malformed_rows():
    """字段数不对 / 非数值 ⇒ 丢弃；合法行保留。"""
    kl = ['2026-11-30,1.0,2.0', '2026-11-30,abc,0.0,0.0,0.0',
          _row('2026-11-30', 2e8, -1e8, -1e8, 1e8)]
    df = ff.parse_em_fflow_daykline(kl, name='证券Ⅱ', code='BK0473')
    assert len(df) == 1 and df.iloc[0]['date'] == '2026-11-30'


def test_parse_empty_and_dedup():
    """空输入返回空表；同日重复行取末行。"""
    assert ff.parse_em_fflow_daykline(None, '证券Ⅱ', 'BK0473').empty
    assert ff.parse_em_fflow_daykline([], '证券Ⅱ', 'BK0473').empty
    kl = [_row('2026-11-30', 1e8, -1e8, 0.0, 0.0),
          _row('2026-11-30', 2e8, -2e8, 0.0, 0.0)]
    df = ff.parse_em_fflow_daykline(kl, name='证券Ⅱ', code='BK0473')
    assert len(df) == 1 and df.iloc[0]['net_inflow'] == pytest.approx(2e8)


# ---------------- fetch_sector_fund_flow_em ----------------

def _mock_urllib(monkeypatch, klines, calls=None):
    def fake(url, retries=3, delay=1.0):
        if calls is not None:
            calls.append(url)
        return {'data': {'name': '证券Ⅱ', 'klines': klines}}
    monkeypatch.setattr(ff, '_urllib_get_json', fake)


def test_fetch_stamps_source_metadata(monkeypatch):
    """fetch 输出统一打标：source=em_bk_push2his / is_estimated=0 / confidence=1.0。"""
    kl = [_row('2026-11-27', 3398745856.0, -1408301312.0, -1990444544.0, 397264640.0),
          _row('2026-11-30', 210731008.0, -247683072.0, 36952320.0, 216713216.0)]
    _mock_urllib(monkeypatch, kl)
    now = datetime(2026, 12, 1, 13, 30)  # 盘中
    df = ff.fetch_sector_fund_flow_em(now_fn=lambda: now)
    assert list(df['source'].unique()) == ['em_bk_push2his']
    assert list(df['is_estimated'].unique()) == [0]
    assert list(df['confidence'].unique()) == [1.0]
    # 盘中(<15:05) 当日 12-01 行即使接口返回也丢弃；此处无 12-01 行，历史行全保留
    assert '2026-12-01' not in set(df['date'])
    assert set(df['date']) == {'2026-11-27', '2026-11-30'}


def test_fetch_intraday_guard_drops_today(monkeypatch):
    """盘中当日行是未收盘累计值 ⇒ <15:05 强制丢弃；15:30 后保留。"""
    kl = [_row('2026-11-30', 2e8, -2e8, 0.0, 0.0),
          _row('2026-12-01', 9e8, -5e8, -4e8, 3e8)]
    _mock_urllib(monkeypatch, kl)
    noon = datetime(2026, 12, 1, 13, 30)
    df_noon = ff.fetch_sector_fund_flow_em(now_fn=lambda: noon)
    assert '2026-12-01' not in set(df_noon['date'])
    after = datetime(2026, 12, 1, 15, 30)
    df_after = ff.fetch_sector_fund_flow_em(now_fn=lambda: after)
    assert '2026-12-01' in set(df_after['date'])


def test_fetch_failure_returns_empty_not_raise(monkeypatch):
    """采集源重试耗尽 ⇒ 记 error 返回空 DataFrame（调用方降级），不抛异常。"""
    def boom(url, retries=3, delay=1.0):
        raise OSError('RemoteDisconnected')
    monkeypatch.setattr(ff, '_urllib_get_json', boom)
    df = ff.fetch_sector_fund_flow_em(now_fn=lambda: datetime(2026, 12, 1, 15, 30))
    assert df.empty


# ---------------- collect_sector_fund_flow_em（缺口回填幂等） ----------------

def _mk_conn():
    conn = sqlite3.connect(':memory:')
    conn.execute("""CREATE TABLE fund_flows (
        id INTEGER PRIMARY KEY AUTOINCREMENT, date TEXT, code TEXT, name TEXT,
        category TEXT, change_pct REAL, net_inflow REAL, buy_amount REAL,
        sell_amount REAL, source TEXT, is_estimated INTEGER, confidence REAL,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP)""")
    return conn


def test_collect_gapfill_only_missing_dates(monkeypatch):
    """已有行（任何 source，含补数）的日期跳过；只写缺口；不 DELETE。"""
    conn = _mk_conn()
    conn.execute("INSERT INTO fund_flows(date,code,name,category,net_inflow,source) "
                 "VALUES('2026-11-27','01801193','证券Ⅱ','sector',-1.4e9,'neodata_mcp')")
    conn.commit()
    kl = [_row('2026-11-27', 3398745856.0, -1408301312.0, -1990444544.0, 397264640.0),
          _row('2026-11-28', 2e8, -2e8, 0.0, 0.0)]
    _mock_urllib(monkeypatch, kl)
    written = {}

    def fake_save(c, d):
        written['df'] = d
        return len(d)
    monkeypatch.setattr(ff, 'save_fund_flows', fake_save)
    n = ff.collect_sector_fund_flow_em(conn, now_fn=lambda: datetime(2026, 12, 1, 15, 30))
    assert n == 1
    dates = list(written['df']['date'])
    assert dates == ['2026-11-28']          # 11-27 已有 neodata 行 ⇒ 跳过
    srcs = list(written['df']['source'])
    assert srcs == ['em_bk_push2his']


def test_collect_no_gap_writes_nothing(monkeypatch):
    """全部日期已存在 ⇒ 零写入（save_fund_flows 不被调用）。"""
    conn = _mk_conn()
    conn.execute("INSERT INTO fund_flows(date,code,name,category,net_inflow,source) "
                 "VALUES('2026-11-27','01801193','证券Ⅱ','sector',-1.4e9,'neodata_mcp')")
    conn.commit()
    kl = [_row('2026-11-27', 3398745856.0, -1408301312.0, -1990444544.0, 397264640.0)]
    _mock_urllib(monkeypatch, kl)
    called = []
    monkeypatch.setattr(ff, 'save_fund_flows', lambda c, d: called.append(d) or len(d))
    n = ff.collect_sector_fund_flow_em(conn, now_fn=lambda: datetime(2026, 12, 1, 15, 30))
    assert n == 0 and not called


def test_collect_idempotent_repeat(monkeypatch):
    """同一次采集连跑两遍：第二遍全跳过（幂等）。"""
    conn = _mk_conn()
    kl = [_row('2026-11-28', 2e8, -2e8, 0.0, 0.0)]
    _mock_urllib(monkeypatch, kl)
    saved = []
    monkeypatch.setattr(ff, 'save_fund_flows', lambda c, d: saved.append(d) or len(d))
    n1 = ff.collect_sector_fund_flow_em(conn, now_fn=lambda: datetime(2026, 12, 1, 15, 30))
    assert n1 == 1
    # 模拟落库后的状态
    conn.execute("INSERT INTO fund_flows(date,code,name,category,net_inflow,source) "
                 "VALUES('2026-11-28','BK0473','证券Ⅱ','sector',2e8,'em_bk_push2his')")
    conn.commit()
    n2 = ff.collect_sector_fund_flow_em(conn, now_fn=lambda: datetime(2026, 12, 1, 15, 30))
    assert n2 == 0


# ---------------- 接入面（源码断言，与审计测试同惯例） ----------------

def _src(path):
    import io
    return io.open(PROJECT_DIR / path, encoding='utf-8').read()


def test_run_analysis_pipeline_integration():
    """15:30 主分析阶段3.2 已接入东财 BK 采集：import + 调用 + 独立容错。"""
    src = _src('run_analysis.py')
    assert 'collect_sector_fund_flow_em' in src
    assert 'n_em_bk = collect_sector_fund_flow_em(conn)' in src


def test_report_patch_window_includes_em_source():
    """报告层「证券Ⅱ补数口径」参照源清单含 em_bk_push2his（crossday + gen 两处）。"""
    cross = _src('src/analysis/crossday_signals.py')
    gen = _src('scripts/gen_combo_report.py')
    for s in (cross, gen):
        assert "em_bk_push2his" in s


def test_stage2_decision_signal_uses_all_three_sources():
    """🔴 阶段 2（2026-12-14）：decision 判据已切「证券Ⅱ」三源合并视图。

    E1 时（2026-12-01）曾断言 em 源不进主线；阶段 2 用户拍板切 primary 后，
    em_bk_push2his 已成为新 primary 的组成源之一，断言同步更新为「三源全参与、
    同日合并、不含 ths 旧主线硬编码排除」——非弱化，语义随决策前进。
    """
    import re
    gen = _src('scripts/gen_combo_report.py')
    m = re.search(r"_sec_multisrc_rows = \[\](.*?)_sec_state = sec_signal_state", gen, re.S)
    assert m is not None
    code_lines = [ln for ln in m.group(1).splitlines() if not ln.lstrip().startswith('#')]
    block = '\n'.join(code_lines)
    assert 'SEC_PATCH_SOURCES' in block       # 三源（含 em_bk_push2his）全参与
    assert 'SEC_PATCH_NAME' in block          # name='证券Ⅱ'
    assert 'merge_sources_by_day' in block    # 同日合并
    assert "name='证券'" not in block         # 旧 ths 主线不进新判据
