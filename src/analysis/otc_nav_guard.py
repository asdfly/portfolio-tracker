# -*- coding: utf-8 -*-
"""场外基金净值跳变守卫（单一判据来源）。

普通场外基金单日净值跳变超过 10% 时，继续沿用旧份额写入会把分红除权/
份额折算误读为真实亏损。检出后必须停止该 code 的后续写入并转人工核对；
报告侧同时把历史聚合跳变显式标为口径断点。
"""
from datetime import date

NAV_JUMP_THRESHOLD = 0.10


def detect_nav_jump(prev_nav, nav, threshold=NAV_JUMP_THRESHOLD):
    """返回跳变详情；未超阈值或输入缺失返回 None。"""
    if prev_nav is None or nav is None or prev_nav <= 0 or nav <= 0:
        return None
    change = float(nav) / float(prev_nav) - 1.0
    if abs(change) <= threshold:
        return None
    return {
        'prev_nav': float(prev_nav),
        'nav': float(nav),
        'change': change,
        'change_pct': change * 100.0,
        'threshold_pct': threshold * 100.0,
    }


def detect_aggregate_break(prev_rows, curr_rows, codes, threshold=NAV_JUMP_THRESHOLD):
    """比较两日 OTC 市值聚合；至少 3 只同向且聚合跳变超阈值时判定断点。

    rows: [(code, market_value), ...]；返回 dict 或 None。仅诊断，不改写历史值。
    """
    prev = {c: mv for c, mv in (prev_rows or []) if c in codes and mv is not None}
    curr = {c: mv for c, mv in (curr_rows or []) if c in codes and mv is not None}
    common = sorted(set(prev) & set(curr))
    if len(common) < 3:
        return None
    prev_total = sum(prev[c] for c in common)
    curr_total = sum(curr[c] for c in common)
    if prev_total <= 0:
        return None
    change = curr_total / prev_total - 1.0
    if abs(change) <= threshold:
        return None
    moved = [c for c in common if prev[c] > 0 and curr[c] / prev[c] - 1.0 < -threshold]
    if len(moved) < 3:
        return None
    return {
        'prev_total': prev_total,
        'curr_total': curr_total,
        'change': change,
        'change_pct': change * 100.0,
        'moved_codes': moved,
        'common_count': len(common),
    }


def calendar_days(prev_date, curr_date):
    """ISO 日期差；非法返回 None。"""
    try:
        return (date.fromisoformat(curr_date) - date.fromisoformat(prev_date)).days
    except (TypeError, ValueError):
        return None
