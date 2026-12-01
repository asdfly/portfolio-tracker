#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""backfill_sector_change_kline.classify 纯函数回归（2026-12-01 缺口回补）。

锁死四条纪律：
  ① 锚点互证：库中已有值与探针值逐位比对，±0.01 舍入抖动容差内通过并计数；
  ② 归属错位：db 值与近邻 ≤3 交易日探针值相等且同日不等 ⇒ 修正候选（非口径冲突）；
  ③ 真冲突 ⇒ 调用方整体拒写；
  ④ 休市日（不在日历内）一律不入待写集合。
"""
from __future__ import annotations

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import importlib.util

_spec = importlib.util.spec_from_file_location(
    "backfill_sector_change_kline",
    PROJECT_ROOT / "scripts" / "backfill" / "backfill_sector_change_kline.py")
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)

classify = _mod.classify

CAL = ['2026-10-20', '2026-10-21', '2026-10-22', '2026-10-23', '2026-10-26']
SEC = '化学制药'


def _probe(pcts):
    """按 CAL 顺序构造单板块探针序列（None=休市不入序列）。"""
    return {SEC: {d: v for d, v in zip(CAL, pcts) if v is not None}}


def test_anchor_match_counts():
    db = {(d, SEC): (v, 'neodata_q4') for d, v in zip(CAL[:3], (1.41, 0.34, -3.08))}
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert res['anchors_ok'] == 3
    assert res['conflicts'] == [] and res['corrections'] == []
    assert (CAL[3], SEC) in res['missing'] and (CAL[4], SEC) in res['missing']


def test_near_tolerance_zero_point_zero_one():
    """±0.01 舍入抖动：容差内通过并计入 near_tol，不判冲突。"""
    db = {(CAL[0], SEC): (1.41, 'neodata_q4')}
    res = classify(_probe([1.40, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert res['anchors_ok'] == 1 and res['near_tol'] == 1
    assert res['conflicts'] == []


def test_shift_next_day_detected_as_correction():
    """归属错位 d+1：db 值 = 次日探针值 ⇒ 修正候选（修正为同日真值）。"""
    # 库 10-20 写了 10-21 的值 0.34；正确值应为 1.41
    db = {(CAL[0], SEC): (0.34, 'neodata_q4')}
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert res['conflicts'] == []
    assert (CAL[0], SEC, 1.41) in res['corrections']


def test_shift_skip_day_detected_as_correction():
    """归属错位 d+2（断采跳日）：db(10-20)=probe(10-22) ⇒ 修正候选。"""
    db = {(CAL[0], SEC): (-3.08, 'neodata_q4')}
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert res['conflicts'] == []
    assert (CAL[0], SEC, 1.41) in res['corrections']


def test_shift_backwards_detected_as_correction():
    """归属错位 d-1：库 10-22 写了前一日值 ⇒ 修正候选。"""
    db = {(CAL[2], SEC): (0.34, 'neodata_q4')}   # 10-22 写了 10-21 的值
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert res['conflicts'] == []
    assert (CAL[2], SEC, -3.08) in res['corrections']


def test_true_conflict_blocks_write():
    """db 值与近邻探针全不相等 ⇒ 真冲突，调用方须拒写。"""
    db = {(CAL[0], SEC): (9.99, 'neodata_q4')}
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert len(res['conflicts']) == 1
    assert res['conflicts'][0][0] == CAL[0] and res['corrections'] == []


def test_holiday_dates_never_written():
    """缺口日不在交易日历内（休市）⇒ 剔除，不入待写集合。"""
    res = classify(_probe([1.41, 0.34, None, 2.12, -0.24]), CAL[:2] + CAL[3:], {})
    # 10-22 从日历剔除后即使探针有缺口判定也不写它
    assert all(d != '2026-10-22' for d, _ in res['missing'])


def test_far_neighbor_not_treated_as_shift():
    """错位窗口限 ≤3 交易日：db 值只与 4 日之外的探针值相等 ⇒ 真冲突。"""
    db = {(CAL[0], SEC): (-0.24, 'neodata_q4')}   # -0.24 是 10-26（offset=4）的值
    res = classify(_probe([1.41, 0.34, -3.08, 2.12, -0.24]), CAL, db)
    assert len(res['conflicts']) == 1 and res['corrections'] == []


def test_real_probe_fixture_self_consistent():
    """真实探针落盘 json 自洽：classify 在空库假设下全部为缺口、无冲突。"""
    import json
    doc = json.loads((PROJECT_ROOT / 'data' / '.neotmp' /
                      'kline_sector_change_20261130.json').read_text(encoding='utf-8'))
    res = classify(doc['series'], doc['calendar_trading_days'], {})
    assert res['conflicts'] == []
    assert len(res['missing']) == 13 * len(doc['calendar_trading_days'])
