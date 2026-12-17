# -*- coding: utf-8 -*-
"""sector_flow_guard 转录守卫回归（evolution #2026-12-16 ②，2026-12-17 固化）。

复现事件：步 1.5a 手工转录 westock 124 板块返回体时，首版只写 19 行且若干数值被改写。
守卫必须在 build（拒出）与 patch 写库（阻断）前强制命中：板块数/唯一性/字段完整性/
逐行净额一致/code→name 对照上日/重仓涨跌锚点。
"""
import importlib.util
import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BF = ROOT / 'scripts' / 'backfill'
if str(BF) not in sys.path:
    sys.path.insert(0, str(BF))

from sector_flow_guard import (  # noqa: E402
    EXPECTED_SECTOR_N, REQUIRED_FIELDS, guard_transcription,
)


def _rows(n=124):
    out = []
    for i in range(n):
        inf = 100000.0 + i
        outf = 90000.0 + i
        out.append({'code': f'pt{i:08d}', 'name': f'板块{i}', 'mainInflow': inf,
                    'mainOutflow': outf, 'mainNetInflow': inf - outf, 'changePct': round(0.01 * i, 2)})
    return out


def test_constants():
    assert EXPECTED_SECTOR_N == 124
    assert REQUIRED_FIELDS == ('name', 'code', 'mainInflow', 'mainOutflow', 'mainNetInflow', 'changePct')


def test_valid_rows_pass():
    ok, msgs = guard_transcription(_rows())
    assert ok, msgs
    assert '板块数 124' in msgs[0]


def test_rejects_truncated_19_rows_incident_shape():
    ok, msgs = guard_transcription(_rows(19))
    assert not ok and '板块数 19 != 124' in msgs[0]


def test_rejects_nulled_field():
    rows = _rows()
    rows[3]['mainNetInflow'] = None
    ok, msgs = guard_transcription(rows)
    assert not ok and any('缺字段/None' in m for m in msgs)


def test_rejects_missing_field_key():
    rows = _rows()
    del rows[7]['changePct']
    ok, msgs = guard_transcription(rows)
    assert not ok and any('缺字段/None' in m for m in msgs)


def test_rejects_nan_and_bool_and_str():
    rows = _rows()
    rows[1]['changePct'] = float('nan')
    rows[2]['mainNetInflow'] = True
    rows[3]['mainInflow'] = '123.0'
    ok, msgs = guard_transcription(rows)
    assert not ok and any('非有限数值' in m for m in msgs)


def test_rejects_duplicate_name_and_code():
    rows = _rows()
    rows[1]['name'] = rows[0]['name']
    ok, msgs = guard_transcription(rows)
    assert not ok and '板块名重复' in msgs[0]
    rows2 = _rows()
    rows2[1]['code'] = rows2[0]['code']
    ok2, msgs2 = guard_transcription(rows2)
    assert not ok2 and '板块码重复' in msgs2[0]


def test_rejects_row_identity_violation():
    rows = _rows()
    rows[5]['mainNetInflow'] += 50.0  # 超 max_noise=20 万元
    ok, msgs = guard_transcription(rows)
    assert not ok and any('流入-流出≠净流入' in m for m in msgs)


def test_tolerates_rounding_noise_within_limit():
    rows = _rows()
    rows[5]['mainNetInflow'] += 0.01
    ok, msgs = guard_transcription(rows)
    assert ok, msgs


def test_rejects_prev_code_name_mismatch():
    rows = _rows()
    prev = {r['code']: r['name'] for r in rows}
    prev[rows[99]['code']] = '文娱用品'  # 2026-12-01 实测错位形态
    ok, msgs = guard_transcription(rows, prev_code_name=prev)
    assert not ok and any('code→name 与上一交易日库不一致' in m for m in msgs)


def test_ignores_unknown_codes_for_prev_mapping():
    rows = _rows()
    prev = {r['code']: r['name'] for r in rows[:100]}
    ok, msgs = guard_transcription(rows, prev_code_name=prev)
    assert ok, msgs


def test_rejects_heavy_anchor_mismatch_or_missing():
    rows = _rows()
    heavy = {rows[0]['name']: rows[0]['changePct'], '不存在板块': 1.0}
    ok, msgs = guard_transcription(rows, heavy=heavy)
    assert not ok and any('重仓板块涨跌锚点缺失' in m for m in msgs)
    heavy2 = {rows[0]['name']: rows[0]['changePct'] + 0.01}
    ok2, msgs2 = guard_transcription(rows, heavy=heavy2)
    assert not ok2 and any('重仓板块涨跌锚点不一致' in m for m in msgs2)
    ok3, msgs3 = guard_transcription(rows, heavy={rows[0]['name']: rows[0]['changePct']})
    assert ok3, msgs3


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_build_rejects_19_rows_before_output():
    bspj = _load('bspj_guard', BF / 'build_sector_flow_patch_json.py')
    payload = {'ok': True, 'data': {'rows': [
        {'code': f'pt{i:08d}', 'name': f'板块{i}', 'mainInflow': 100.0 + i,
         'mainOutflow': 90.0 + i, 'mainNetInflow': 10.0 + i / 10, 'changePct': 0.1 * i}
        for i in range(19)]}}
    try:
        bspj.build(payload, '2026-12-17', 'src.json')
        assert False, '转录缺行必须在 build 阶段拒出'
    except SystemExit as e:
        assert '转录守卫拒出' in str(e) and '!= 124' in str(e)


def test_build_valid_124_rows_passes_guard():
    bspj = _load('bspj_guard_ok', BF / 'build_sector_flow_patch_json.py')
    rows = [{'code': f'pt{i:08d}', 'name': f'板块{i}', 'mainInflow': 100.0 + i,
             'mainOutflow': 90.0 + i, 'mainNetInflow': 10.0 + i / 10, 'changePct': 0.1 * i}
            for i in range(124)]
    out = bspj.build({'ok': True, 'data': {'rows': rows}}, '2026-12-17', 'src.json')
    assert len(out['rows']) == 124


def test_patch_main_calls_guard_before_dry_run_and_write():
    src = (BF / 'patch_sector_flow_westock.py').read_text(encoding='utf-8')
    assert 'guard_transcription(rows' in src
    assert '转录守卫拒绝写库' in src
    i_guard = src.index('guard_transcription(rows')
    i_dry = src.index('if args.dry_run:')
    i_write = src.index("INSERT INTO fund_flows")
    assert i_guard < i_dry < i_write, '守卫必须在 dry-run 与写库之前执行'
    assert 'sector_flow_guard import guard_transcription' in (BF / 'build_sector_flow_patch_json.py').read_text(encoding='utf-8')
