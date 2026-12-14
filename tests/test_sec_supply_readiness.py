#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""E2-a 阶段 1a：证券Ⅱ稳定供给判据回归测试（2026-12-14）。

锁死五条数据纪律：
  ① 稳定供给按「数据日覆盖」判定，不限 source 标签（1a 核心，破解 em_bk 守卫不可达）；
  ② 四项条件（基准日覆盖 / 连续≥window / 同日多源|diff|<阈值 / 窗口内零同日重叠）缺一不可；
  ③ 同日多源差异用 max−min 度量，达到阈值即判不稳定；
  ④ 零同日重叠只看切换点后 window 窗口；全历史重叠（E1 回填既成事实）透明披露、不阻断；
  ⑤ ready=True 仅表「可进入阶段 2 拍板」，判据绝不修改 SOURCE_POLICY / 不解冻 P0-1。
纯函数无 DB 依赖，输入由调用方聚合。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analysis.crossday_signals import (  # noqa: E402
    sec_supply_readiness, SEC_SUPPLY_WINDOW, SEC_SUPPLY_MAX_DIFF_YI, SOURCE_POLICY,
    merge_sources_by_day, sec_switch_note,
    SEC_PRIMARY_SWITCH_DATE, SEC_PRIMARY_LABEL, SEC_PRIMARY_LEGACY, SEC_PRIMARY_MERGE_RULE,
)

TD = ['2026-12-04', '2026-12-07', '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11']


def _days(n, end='2026-12-11'):
    from datetime import date, timedelta
    e = date.fromisoformat(end)
    return [str(e - timedelta(days=i)) for i in reversed(range(n))]


# ---------- ① 按数据日覆盖、不限 source 标签（1a 核心） ----------

def test_coverage_counts_any_source_not_em_bk_label():
    """连续覆盖按证券Ⅱ数据日算：即便 em_bk 源标签 0 行，只要口径每日有值即达标。"""
    days = _days(5)
    # 每天仅一个非 em_bk 源（westock_mcp）的值 ⇒ 口径覆盖达标，与 em_bk 源标签无关
    patch = {d: [1.0] for d in days}
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5)
    assert st['ready'] is True
    assert st['consecutive_days'] == 5
    assert st['window_covered'] == 5
    assert st['asof_covered'] is True


def test_none_value_does_not_count_as_coverage():
    """有行但值 None 不算覆盖 ⇒ 连续链在首个 None 日断裂。"""
    days = _days(5)
    patch = {d: [1.0] for d in days}
    patch[days[2]] = [None]          # 第3日值缺失
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5)
    assert st['asof_covered'] is True
    assert st['consecutive_days'] == 2   # 从 asof 倒推: d4,d3 有值, d2 None 停
    assert st['ready'] is False
    assert any('连续覆盖' in r for r in st['reasons'])


# ---------- ② 四项条件缺一不可 ----------

def test_window_shortfall_blocks_ready():
    """连续覆盖不足 window ⇒ 不达标（即便基准日已覆盖）。"""
    days = _days(6)
    patch = {d: [1.0] for d in days[-3:]}   # 仅最近 3 日覆盖
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5)
    assert st['consecutive_days'] == 3
    assert st['ready'] is False


def test_asof_not_covered_blocks_ready():
    """基准日无数据 ⇒ 不达标（最新日缺席，稳定供给无从谈起）。"""
    days = _days(6)
    patch = {d: [1.0] for d in days[:-1]}   # asof 当天缺
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5)
    assert st['asof_covered'] is False
    assert st['ready'] is False
    assert any('基准日' in r for r in st['reasons'])


# ---------- ③ 同日多源差异门槛 ----------

def test_same_day_diff_below_threshold_ok():
    """同日多源 |diff| < 阈值 ⇒ diff_ok=True，窗口内组数与实测差值回传。"""
    days = _days(5)
    patch = {d: [1.0] for d in days}
    patch[days[-2]] = [2.82, 2.81]          # diff=0.01 亿
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5, max_diff_yi=1.0)
    assert st['diff_ok'] is True
    assert st['same_day_groups'] == 1
    assert st['max_same_day_diff_yi'] == pytest.approx(0.01)
    assert st['ready'] is True


def test_same_day_diff_at_threshold_blocks():
    """同日多源差值达到阈值（>=1 亿）⇒ 口径不稳定，不达标。"""
    days = _days(5)
    patch = {d: [1.0] for d in days}
    patch[days[-2]] = [3.0, 2.0]            # diff=1.0 亿，达到阈值
    st = sec_supply_readiness(patch, set(), days, days[-1], window=5, max_diff_yi=1.0)
    assert st['diff_ok'] is False
    assert st['ready'] is False
    assert any('同日多源' in r for r in st['reasons'])


# ---------- ④ 窗口内零同日重叠 / ⑤ 全历史重叠透明披露不阻断 ----------

def test_window_overlap_with_ths_blocks():
    """窗口内证券Ⅱ与 ths 主线同日重叠 ⇒ 拒（禁跨口径拼 streak）。"""
    days = _days(5)
    patch = {d: [1.0] for d in days}
    st = sec_supply_readiness(patch, {days[-2]}, days, days[-1], window=5)
    assert st['overlap_ths'] == [days[-2]]
    assert st['ready'] is False
    assert any('窗口内与 ths 主线同日重叠' in r for r in st['reasons'])


def test_history_overlap_disclosed_but_not_blocking():
    """切换前历史段与 ths 并存（E1 回填既成事实）⇒ 仅披露，不阻断 ready。"""
    days = _days(5)
    older = '2026-09-29'                   # 窗口外的切换前历史日
    patch = {d: [1.0] for d in days}
    patch[older] = [2.0]
    st = sec_supply_readiness(patch, {older}, days, days[-1], window=5)
    assert st['ready'] is True             # 历史重叠不阻断
    assert st['overlap_ths'] == []          # 窗口内零重叠
    assert st['overlap_ths_all'] == [older]  # 全历史重叠透明回传
    assert '历史段' in st['display'] and '仅披露不阻断' in st['display']


# ---------- ⑥ 判据不自动切源 / 不解冻 ----------

def test_constants_and_no_auto_source_switch():
    """默认阈值锁定；判据为纯函数，不修改 SOURCE_POLICY（不自动切 primary）。"""
    assert SEC_SUPPLY_WINDOW == 5
    assert SEC_SUPPLY_MAX_DIFF_YI == 1.0
    before = {k: dict(v) for k, v in SOURCE_POLICY.items()}
    days = _days(5)
    patch = {d: [1.0] for d in days}
    st = sec_supply_readiness(patch, set(), days, days[-1])
    assert st['ready'] is True
    assert SOURCE_POLICY == before, '判据不得修改 SOURCE_POLICY'
    assert '不自动切 primary' in st['display'] and '不解冻信号' in st['display']


def test_empty_calendar_returns_unjudgeable():
    """交易日历为空 ⇒ 显式无法判定，不静默判 ready，也不编造数字。"""
    st = sec_supply_readiness({'2026-12-11': [1.0]}, set(), [], '2026-12-11')
    assert st['ready'] is False
    assert st['consecutive_days'] == 0
    assert '无法判定' in st['display']
    assert st['reasons']


# ---------- 阶段 2：同日多源合并 / 切换点标注 / 新 SOURCE_POLICY ----------

def test_merge_sources_by_day_averages_same_day():
    """同交易日多源取均值（不逐行、不放大 streak）；返回 DESC。"""
    rows = [
        ('2026-12-09', -4.37, 'westock_mcp'),
        ('2026-12-09', -4.44, 'em_bk_push2his'),
        ('2026-12-10', 6.93, 'westock_mcp'),
        ('2026-12-11', -7.84, 'westock_mcp'),
    ]
    out = merge_sources_by_day(rows, rule=SEC_PRIMARY_MERGE_RULE)
    assert [d for d, _ in out] == ['2026-12-11', '2026-12-10', '2026-12-09']
    assert out[2][1] == pytest.approx((-4.37 + -4.44) / 2)  # 同日合并为单行
    assert len(out) == 3, '同日两条不得变成两条 → 否则 streak 虚增'


def test_merge_sources_by_day_all_none_keeps_placeholder():
    """同日全 None ⇒ merged=None（保留占位），不丢弃日期、不填 0。"""
    rows = [('2026-12-11', None, 'westock_mcp'), ('2026-12-11', None, 'neodata_mcp')]
    out = merge_sources_by_day(rows)
    assert out == [('2026-12-11', None)]


def test_merge_sources_by_day_skips_none_among_values():
    """同日部分源 None ⇒ 仅用有值源均值，None 不充当 0。"""
    rows = [('2026-12-11', -2.0, 'westock_mcp'), ('2026-12-11', None, 'neodata_mcp')]
    out = merge_sources_by_day(rows)
    assert out[0][1] == pytest.approx(-2.0)


def test_switch_note_annotates_point_and_no_splicing():
    """切换点标注须含生效日/旧口径末日/新口径/不拼接声明/数据基准日。"""
    note = sec_switch_note(data_date='2026-12-11')
    assert SEC_PRIMARY_SWITCH_DATE in note
    assert SEC_PRIMARY_LEGACY['last_date'] in note
    assert '证券Ⅱ' in note and '不' in note and '拼 streak' in note
    assert '2026-12-11' in note


def test_source_policy_sec_switched_to_multi_view():
    """阶段 2 后 SOURCE_POLICY['sec'] 指向证券Ⅱ三源合并视图，legacy 留档 ths。"""
    sec = SOURCE_POLICY['sec']
    assert sec['name'] == '证券Ⅱ'
    assert set(sec['include_sources']) == {'neodata_mcp', 'westock_mcp', 'em_bk_push2his'}
    assert sec['primary'] == 'sec_multi_merge'
    assert sec['switch_date'] == SEC_PRIMARY_SWITCH_DATE
    assert SEC_PRIMARY_MERGE_RULE == 'mean_per_trading_day'
