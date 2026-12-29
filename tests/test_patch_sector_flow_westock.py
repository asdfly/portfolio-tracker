# -*- coding: utf-8 -*-
"""patch_sector_flow_westock 纯函数回归：CLI 锚点解析 + 结构/锚点校验（无网络、无写库）。

2026-11-30 长效机制改造（--anchor-flow/--anchor-chg/--max-noise CLI 化）配套用例；
样例行取自 2026-11-30 westock 实测返回体（万元口径）。
"""
import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_SPEC = importlib.util.spec_from_file_location(
    'psfw', ROOT / 'scripts' / 'backfill' / 'patch_sector_flow_westock.py')
psfw = importlib.util.module_from_spec(_SPEC)
sys.modules['psfw'] = psfw
_SPEC.loader.exec_module(psfw)


_CODE_SEQ = [0]


def _row(name, net, inflow, outflow, chg):
    _CODE_SEQ[0] += 1
    return {'name': name, 'code': f'pt{_CODE_SEQ[0]:08d}', 'mainNetInflow': net,
            'mainInflow': inflow, 'mainOutflow': outflow, 'changePct': chg}


ROWS_OK = [
    _row('半导体', 1252794.28, 19890668.30, 18637874.02, 7.62),
    _row('证券Ⅱ', 21420.95, 1494691.30, 1473270.36, 0.04),
]
ANCHOR_FLOW = [('半导体', 1252794.28)]
ANCHOR_CHG = [('证券Ⅱ', 0.04)]


def test_parse_anchor_arg_basic():
    assert psfw.parse_anchor_arg('半导体=1252794.28;证券Ⅱ=21420.95') == \
        [('半导体', 1252794.28), ('证券Ⅱ', 21420.95)]


def test_parse_anchor_arg_empty_is_none():
    assert psfw.parse_anchor_arg(None) is None
    assert psfw.parse_anchor_arg('') is None


def test_validate_rows_ok():
    ok, msgs = psfw.validate_rows(ROWS_OK, ANCHOR_FLOW, ANCHOR_CHG, 20.0)
    assert ok, msgs


def test_validate_rows_rejects_duplicate_name():
    dup = dict(ROWS_OK[0])
    dup = {**ROWS_OK[0], 'code': 'ptzzzzzzzz'}
    rows = ROWS_OK + [dup]
    ok, msgs = psfw.validate_rows(rows, ANCHOR_FLOW, ANCHOR_CHG, 20.0)
    assert not ok and '板块名重复' in msgs[0]


def test_validate_rows_rejects_anchor_mismatch():
    ok, msgs = psfw.validate_rows(ROWS_OK, [('半导体', 999.0)], ANCHOR_CHG, 20.0)
    assert not ok and any('锚点错位' in m for m in msgs)


def test_validate_rows_rejects_missing_anchor_sector():
    ok, msgs = psfw.validate_rows(ROWS_OK, [('不存在板块', 1.0)], ANCHOR_CHG, 20.0)
    assert not ok and any('缺失' in m for m in msgs)


def test_validate_rows_rejects_excess_noise():
    noisy = [_row('半导体', 1252794.28, 19890668.30, 18637874.02 - 500.0, 7.62),
             ROWS_OK[1]]
    ok, msgs = psfw.validate_rows(noisy, ANCHOR_FLOW, ANCHOR_CHG, 20.0)
    assert not ok and any('偏差超结构兜底' in m for m in msgs)


def test_validate_rows_custom_max_noise():
    # 噪声 500 万元，上限放宽到 600 万元后应通过
    noisy = [_row('半导体', 1252794.28, 19890668.30, 18637874.02 - 500.0, 7.62),
             ROWS_OK[1]]
    ok, msgs = psfw.validate_rows(noisy, ANCHOR_FLOW, ANCHOR_CHG, 600.0)
    assert ok, msgs


def test_module_defaults_are_20261130():
    # 缺省锚点=11-30 值；换数据日必须经 CLI 显式传入，防旧锚点静默放行新数据
    assert psfw.ANCHOR_TOP3[0] == ('半导体', 1252794.28)
    assert psfw.ANCHOR_CHG[0] == ('通信设备', 5.77)
