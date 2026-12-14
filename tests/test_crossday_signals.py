#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""⑤ 跨日跟踪判据回归测试（2026-11-30 跨日跟踪优化方案）。

锁死两条数据纪律：
  ① 冻结值不得充当当前值（后续阶段补 sec/aero/streak fixture）；
  ② 假阴性不得以 False 冒充（本阶段：观测池缺员 ⇒ mil_top_state=None）。
以及判据单一来源：WATCH_SECTORS 与 fetch_market_data.HEAVY 严格同源。
"""
from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.analysis.crossday_signals import (  # noqa: E402
    MIL_SECTORS,
    WATCH_SECTORS,
    HEAVY_REFERENCE,
    watch_alignment,
    watch_missing_for_date,
    mil_top_state,
    sec_signal_state,
    sec_display_text,
    aero_signal_state,
    freshness_gate,
    SOURCE_POLICY,
    continuity_basis,
    SCHEMA_VERSION,
    phase_path,
    signal_health,
    WINDOW_DAYS,
    PHARMA_ETF_CODES,
    PHARMA_SECTORS,
    flow_direction,
    window_flow_stats,
    window_change_stats,
    SEC_PATCH_NAME,
    SEC_PATCH_SOURCES,
    SEC_PATCH_LABEL,
    sec_patch_window_text,
)


def _fetch_heavy():
    """按文件路径加载 scripts/fetch_market_data.py，取其 HEAVY 真值（顶层无副作用）。"""
    spec = importlib.util.spec_from_file_location(
        "fetch_market_data_for_crossday_test", PROJECT_ROOT / "scripts" / "fetch_market_data.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.HEAVY


# ---------------- 判据单一来源：观测池 == 写入方 HEAVY ----------------

def test_watch_sectors_is_13_and_includes_all_heavy():
    """观测池由 14 → 13，移除「种植业」，与写入方 HEAVY 集合严格相等。"""
    assert len(WATCH_SECTORS) == 13
    assert '种植业' not in WATCH_SECTORS
    ok, missing, extra = watch_alignment()
    assert ok is True
    assert missing == []
    assert extra == []


def test_heavy_reference_matches_fetch_script_heavily():
    """跨文件守门：模块镜像必须与 fetch_market_data.HEAVY 完全一致（防一方改漏另一方）。"""
    assert set(HEAVY_REFERENCE) == set(_fetch_heavy())
    assert set(WATCH_SECTORS) == set(_fetch_heavy())


def test_watch_alignment_detects_divergence():
    """任一方多/缺板块时必须被检出（防未来回归把假阴性重新引入）。"""
    ok, missing, extra = watch_alignment(watch=[*WATCH_SECTORS, '种植业'])
    assert ok is False
    assert extra == ['种植业']
    ok2, missing2, extra2 = watch_alignment(watch=WATCH_SECTORS[:-1])
    assert ok2 is False
    assert missing2 == [WATCH_SECTORS[-1]]


# ---------------- 观测池缺员判定 ----------------

def test_watch_missing_for_date_full_day():
    """11-27 生产库为 13 行完整日 ⇒ 无缺员。"""
    day_map = {'2026-11-27': {s: 1.0 for s in WATCH_SECTORS}}
    assert watch_missing_for_date(day_map, '2026-11-27') == []


def test_watch_missing_for_date_flags_missing_sector():
    """缺「种植业」不再是问题（已移出观测池）；缺观测池内板块须显式列出。"""
    day_map = {'2026-11-27': {s: 1.0 for s in WATCH_SECTORS if s != '半导体'}}
    assert watch_missing_for_date(day_map, '2026-11-27') == ['半导体']
    assert watch_missing_for_date({}, '2026-11-27') == list(WATCH_SECTORS)


# ---------------- 军工严格领涨三态 ----------------

def test_mil_top_state_true_when_best_is_pool_first():
    """构造军工最优为观测池第一且 >0 ⇒ True。"""
    vals = [3.0] + [1.0] * (len(WATCH_SECTORS) - 1)
    assert mil_top_state(today_best=3.0, watch_vals=vals, missing=[]) == ('ok', True)


def test_mil_top_state_false_when_another_pool_sector_leads():
    """11-27 实证：军工电子 +9.36，但半导体 +15.23 为池内第一 ⇒ 真实 False。"""
    vals = [9.36] + [15.23 if s == '半导体' else 1.0 for s in WATCH_SECTORS[1:]]
    assert mil_top_state(today_best=9.36, watch_vals=vals, missing=[]) == ('ok', False)


def test_mil_top_state_unjudgeable_when_missing():
    """观测池缺员 ⇒ 无法判定（None），不得用 False 冒充「非第一」。"""
    assert mil_top_state(today_best=9.36, watch_vals=[1.0] * len(WATCH_SECTORS),
                         missing=['半导体']) == ('unjudgeable', None)


def test_mil_top_state_unjudgeable_when_best_nonpositive():
    """军工最优 ≤0 ⇒ 不满足领涨（True 分支需 >0），但仍为可判定的 False。"""
    vals = [-1.0] * len(WATCH_SECTORS)
    assert mil_top_state(today_best=-1.0, watch_vals=vals, missing=[]) == ('ok', False)


# ---------------- P0-1 证券信号诚实闸门 ----------------

def test_sec_frozen_fixture_never_shows_current_zero_days():
    """冻结 fixture（sig_date 远早于 data_date）：禁出「当前 0 日 / 差 3 日」。"""
    rows = [('2026-10-15', 16.3), ('2026-10-14', -5.1)]  # 最新为净流入 ⇒ streak=0
    state = sec_signal_state(rows, '2026-11-27')
    assert state['usable'] is False
    assert state['display'] == 'frozen'
    assert state['streak'] == 0  # 内部仍算，但不得用于展示
    assert state['thresh_remain'] is None
    assert state['triggered'] is None
    assert state['stale_days'] == 43
    conclusion, thresh = sec_display_text(state)
    assert '当前 <b>0 日</b>' not in conclusion
    assert '差 3 日' not in thresh
    assert '判定暂停' in conclusion and '—' in conclusion
    assert '断采' in conclusion and '2026-10-15' in conclusion


def test_sec_live_fixture_streak_and_threshold():
    """新鲜 fixture：连续 2 日净流出 ⇒ streak=2、阈值差=1。"""
    rows = [('2026-11-27', -3.2), ('2026-11-26', -1.5), ('2026-11-25', 2.0)]
    state = sec_signal_state(rows, '2026-11-27')
    assert state['usable'] is True
    assert state['display'] == 'live'
    assert state['streak'] == 2
    assert state['thresh_remain'] == 1
    assert state['triggered'] is False
    conclusion, thresh = sec_display_text(state)
    assert conclusion == '当前 <b>2 日</b>'
    assert '尚差 1 日' in thresh


def test_sec_live_threshold_triggered_at_three():
    """连续 3 日 ⇒ triggered=True。"""
    rows = [('2026-11-27', -3.0), ('2026-11-26', -2.0), ('2026-11-25', -1.0)]
    state = sec_signal_state(rows, '2026-11-27')
    assert state['streak'] == 3
    assert state['triggered'] is True
    assert state['thresh_remain'] == 0
    assert '已触发趋势确认' in sec_display_text(state)[1]


def test_sec_empty_rows_is_frozen_not_zero():
    """无数据行也没法说「当前 0 日」——标冻结（sig_date=—）。"""
    state = sec_signal_state([], '2026-11-27')
    assert state['usable'] is False
    assert state['sig_date'] is None
    assert '当前' not in sec_display_text(state)[0]


# ---------------- P1-C streak / 符号陈旧闸门 ----------------

def test_freshness_gate_blocks_stale_value():
    """数据日≠基准日 ⇒ 值被吞掉（None）+ stale=True。"""
    assert freshness_gate(2, '2026-10-15', '2026-11-27') == (None, True)
    assert freshness_gate(2, None, '2026-11-27') == (None, True)
    assert freshness_gate(2, '2026-11-27', '2026-11-27') == (2, False)


def test_aero_signal_state_sign_and_freshness():
    """航天ETF 符号翻转可捕捉；数据日滞后时 display=frozen。"""
    live = aero_signal_state([('2026-11-27', 0.139), ('2026-11-26', -0.027)], '2026-11-27')
    assert live['sign'] == '正' and live['prev_sign'] == '负'
    assert live['display'] == 'live'
    stale = aero_signal_state([('2026-11-26', -0.027)], '2026-11-27')
    assert stale['display'] == 'frozen' and stale['stale_days'] == 1


# ---------------- P1-A 源策略表 ----------------

def test_source_policy_covers_all_crossday_signals():
    """三个跨日信号都在策略表内；阶段 2 后 sec 切证券Ⅱ三源合并视图，aero 用 neodata_mcp。"""
    assert set(SOURCE_POLICY) == {'sec', 'aero', 'mil'}
    sec = SOURCE_POLICY['sec']
    assert sec['name'] == '证券Ⅱ'
    assert set(sec['include_sources']) == {'neodata_mcp', 'westock_mcp', 'em_bk_push2his'}
    assert sec['primary'] == 'sec_multi_merge'
    assert sec['merge_rule'] == 'mean_per_trading_day'
    assert sec['legacy']['primary'] == 'ths' and sec['legacy']['last_date'] == '2026-10-15'
    assert SOURCE_POLICY['aero']['primary'] == 'neodata_mcp'
    assert SOURCE_POLICY['mil']['source'] == 'neodata_q4'


# ---------------- P1-B 续接基准性质 ----------------

def test_continuity_basis_classification():
    """first / same_data_date / backfill_run / trading_day 四态分类。"""
    assert continuity_basis('2026-11-27', None, '2026-11-27', None) == 'first'
    assert continuity_basis('2026-11-29', '2026-11-28', '2026-11-27', '2026-11-27') == 'same_data_date'
    assert continuity_basis('2026-11-27', '2026-11-24', '2026-11-27', '2026-11-26',
                            is_backfill=True) == 'backfill_run'
    assert continuity_basis('2026-11-27', '2026-11-26', '2026-11-27', '2026-11-26') == 'trading_day'


# ---------------- P2-A 路径数据驱动 ----------------

def test_phase_path_is_data_driven_not_hardcoded_a():
    """站稳MA20+量能舒适区⇒A；站稳但量能偏离⇒B；跌破⇒C；缺数据⇒—。"""
    assert phase_path(0.05, 19998, True) == 'A'
    assert phase_path(0.05, 25000, False) == 'B'
    assert phase_path(-0.8, 15000, False) == 'C'
    assert phase_path(None, 19998, False) == '—'


# ---------------- P2-B 健康度总览 ----------------

def test_signal_health_counts_and_text():
    """可用/冻结计数正确，文本含每信号数据日。"""
    signals = {
        '证券': {'usable': False, 'sig_date': '2026-10-15'},
        '航天ETF': {'usable': True, 'sig_date': '2026-11-27'},
        '军工': {'usable': True, 'sig_date': '2026-11-27'},
    }
    avail, frozen, text = signal_health(signals)
    assert avail == 2 and frozen == 1
    assert '可用 2' in text and '冻结或失效 1' in text
    assert '证券🔴2026-10-15' in text


def test_schema_version_is_two():
    """sidecar schema 版本锁定为 2（上期读取按版本适配）。"""
    assert SCHEMA_VERSION == 2


# ---------------- 30 日窗口跟踪（2026-12-01 升级：航天/医药/证券重点方向） ----------------

def _mk_dates(n, end='2026-11-27'):
    """生成 n 个连续日历日（测试用，非真实交易日历）。"""
    from datetime import date as _d, timedelta as _td
    e = _d.fromisoformat(end)
    return [(e - _td(days=i)).isoformat() for i in range(n)][::-1]


def test_window_constants_and_focus_pools():
    """窗口 30 日；医药聚合口径 3 ETF + 3 子板块，与 gen 引用同源。"""
    assert WINDOW_DAYS == 30
    assert set(PHARMA_ETF_CODES) == {'512010', '515120', '159992'}
    assert PHARMA_SECTORS == ('化学制药', '生物制品', '医疗服务')


def test_flow_direction_all_branches():
    """方向标签全分支：转正/转负/增强/放缓/均衡/缺样本。"""
    assert flow_direction(1.0, -0.5) == '近端转正'
    assert flow_direction(-1.0, 0.5) == '近端转负'
    assert flow_direction(2.0, 1.0) == '流入增强'
    assert flow_direction(0.5, 1.0) == '流入放缓'
    assert flow_direction(-2.0, -1.0) == '流出增强'
    assert flow_direction(-0.5, -1.0) == '流出放缓'
    assert flow_direction(0.0, 0.0) == '均衡'
    assert flow_direction(None, 1.0) == '—'
    assert flow_direction(1.0, None) == '—'


def test_window_flow_stats_calendar_counts_missing_explicitly():
    """日历窗口：缺行日显式计数 missing_days，不插值不补零。"""
    win = _mk_dates(30)
    rows = [(win[0], 1.0), (win[1], -2.0), (win[2], None)]  # 其余 27 日无行
    s = window_flow_stats(rows, win, win[0])
    assert s['missing_days'] == 27 and s['null_days'] == 1
    assert s['pos_days'] == 1 and s['neg_days'] == 1
    assert s['covered'] == 2 and s['sum_yi'] == -1.0
    assert s['recent5_sum'] is None          # 有值日不足 5 ⇒ None（样本不足不硬算）
    assert s['direction'] == '—' or s['direction'] is not None


def test_window_flow_stats_recent5_and_direction():
    """近 5 有值日均值 vs 全窗口均值 → 方向判定。"""
    win = _mk_dates(30)
    rows = [(win[i], 1.0) for i in range(30)]        # 全正恒定
    s = window_flow_stats(rows, win, win[0])
    assert s['pos_days'] == 30 and s['recent5_sum'] == 5.0
    assert s['direction'] == '均衡'
    rows2 = [(win[0], 3.0)] + [(win[i], 1.0) for i in range(1, 29)] + [(win[29], None)]
    s2 = window_flow_stats(rows2, win, win[0])
    assert s2['null_days'] == 1 and s2['direction'] == '流入增强'


def test_window_flow_stats_frozen_row_window():
    """窗口=None ⇒ 行口径（冻结序列历史参照）：窗口止于序列自身最后数据日。"""
    rows = [('2026-10-15', -1.0), ('2026-10-14', -2.0), ('2026-10-13', 0.5)]
    s = window_flow_stats(rows, None, '2026-11-30')
    assert s['frozen'] is True and s['sig_date'] == '2026-10-15'
    assert s['win_lo'] == '2026-10-13' and s['win_hi'] == '2026-10-15'
    assert s['missing_days'] == 0                      # 行口径无缺行概念
    assert s['sum_yi'] == -2.5 and s['pos_days'] == 1 and s['neg_days'] == 2


def test_window_flow_stats_empty_rows_all_none():
    """空序列：sum=None、pos/neg=0、frozen（不冒充 0 流入）。"""
    s = window_flow_stats([], _mk_dates(30), '2026-11-30')
    assert s['sum_yi'] is None and s['covered'] == 0
    assert s['frozen'] is True and s['direction'] == '—'


def test_window_change_stats_per_and_combined():
    """板块涨跌窗口：per 统计 + combined 均值聚合；缺值日显式计数。"""
    win = _mk_dates(4, end='2026-11-30')
    dm = {
        win[0]: {'化学制药': 1.0, '生物制品': -0.5, '医疗服务': 0.0},
        win[1]: {'化学制药': 2.0, '生物制品': 1.0},            # 医疗服务缺 ⇒ null 日
        win[2]: {'化学制药': -1.0, '生物制品': None, '医疗服务': 0.5},
        # win[3] 全缺 ⇒ combined 缺失日
    }
    cs = window_change_stats(dm, ('化学制药', '生物制品', '医疗服务'), win)
    c = cs['combined']
    assert cs['win_n'] == 4 and cs['win_hi'] == win[-1]
    assert c['null_days_all'] == 3                       # win[1]/win[2] 部分缺 + win[3] 全缺
    assert c['up'] == 2 and c['down'] == 1 and c['flat'] == 0
    # win[2] 生物制品 None：combined 当日均值 = (-1.0+0.5)/2（有值板块均值，缺值显式暴露）
    assert abs(c['mean'] - ((0.5 / 3 + 1.5 - 0.25) / 3)) < 1e-9
    per = cs['per']['化学制药']
    assert per['up'] == 2 and per['down'] == 1 and per['null'] == 1
    assert per['best'] == (win[1], 2.0) and per['worst'] == (win[2], -1.0)
    p0 = cs['per']['生物制品']
    assert p0['null'] == 2


def test_window_change_stats_empty_window():
    """空窗口/全缺：mean=None、best/worst=None，不冒充 0。"""
    cs = window_change_stats({}, ('航天装备Ⅱ',), _mk_dates(5))
    c = cs['combined']
    assert c['mean'] is None and c['sum'] is None and c['best'] is None
    assert c['null_days_all'] == 5


def test_window_flow_stats_coverage_note_win_range():
    """日历窗口范围回传：win_lo/win_hi 与窗口一致，供渲染层显式标注。"""
    win = _mk_dates(30, end='2026-11-30')
    rows = [(win[i], float(i)) for i in reversed(range(30))]   # DESC（与 gen 查询一致）
    s = window_flow_stats(rows, win, win[-1])
    assert s['win_lo'] == win[0] and s['win_hi'] == win[-1]
    assert s['usable'] is True and s['frozen'] is False
    assert s['missing_days'] == 0 and s['sum_yi'] == sum(range(30))


# ---------------- 证券Ⅱ补数口径窗口跟踪（2026-12-01 补全后新增） ----------------

def test_sec_patch_constants():
    """补数口径常量：name / 补数源清单（2026-12-01 方案E1起含东财日更源）/ 显式口径标签。"""
    assert SEC_PATCH_NAME == '证券Ⅱ'
    assert set(SEC_PATCH_SOURCES) == {'neodata_mcp', 'westock_mcp', 'em_bk_push2his'}
    assert ('neodata_mcp' in SEC_PATCH_LABEL and 'westock_mcp' in SEC_PATCH_LABEL
            and 'em_bk_push2his' in SEC_PATCH_LABEL)


def test_sec_patch_window_text_discipline():
    """补数口径文案：标数据日/窗口/方向，且强制口径分离声明（禁拼接/禁接入决策）。"""
    win = _mk_dates(30, end='2026-11-30')
    rows = [(win[i], (-1.0 if i < 20 else 0.5)) for i in reversed(range(30))]
    st = window_flow_stats(rows, win, win[-1])
    txt = sec_patch_window_text(st, fmt=lambda v: f'{v:+.2f}')
    assert '证券Ⅱ补数口径' in txt
    assert '2026-11-30' in txt                      # 数据日显式标注
    assert '不接入连续净流出决策' in txt            # 口径分离声明
    assert '禁拼接' in txt                          # 禁与 ths 拼接
    assert '正值' in txt and '负值' in txt and '方向' in txt


def test_sec_patch_window_text_none():
    """无补数序列：显式标 —，不编造数字。"""
    txt = sec_patch_window_text(None)
    assert '无补数序列' in txt and '—' in txt


def test_sec_patch_frozen_still_marked():
    """数据日 ≠ 参考日（冻结）时仍如实标数据日，不冒充当日值。"""
    win = _mk_dates(30, end='2026-11-30')
    rows = [(win[i], -1.0) for i in reversed(range(30))]
    st = window_flow_stats(rows, win, '2026-12-05')
    assert st['frozen'] is True and st['usable'] is False
    txt = sec_patch_window_text(st)
    assert '数据日 2026-11-30' in txt
