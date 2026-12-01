# -*- coding: utf-8 -*-
"""build_sector_flow_patch_json 纯函数回归：机械透传/零改写断言/板块数守卫（无网络）。"""
import importlib.util
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
_SPEC = importlib.util.spec_from_file_location(
    'bspj', ROOT / 'scripts' / 'backfill' / 'build_sector_flow_patch_json.py')
bspj = importlib.util.module_from_spec(_SPEC)
sys.modules['bspj'] = bspj
_SPEC.loader.exec_module(bspj)


def _payload(n=124):
    rows = [{'code': f'pt{i:08d}', 'name': f'板块{i}', 'mainInflow': 100.0 + i,
             'mainOutflow': 90.0 + i, 'mainNetInflow': 10.0 + i / 10,
             'changePct': 0.1 * i, 'turnover': 1.0, 'leader': None}
            for i in range(n)]
    return {'ok': True, 'data': {'rows': rows}}


def test_build_passthrough_and_meta():
    out = bspj.build(_payload(), '2026-11-30', 'src.json')
    assert out['meta']['query']['date'] == '2026-11-30'
    assert out['meta']['origin_file'] == 'src.json'
    assert len(out['rows']) == 124
    r = out['rows'][7]
    assert r == {'code': 'pt00000007', 'name': '板块7', 'mainInflow': 107.0,
                 'mainOutflow': 97.0, 'mainNetInflow': 10.7, 'changePct': 0.7000000000000001}


def test_build_rejects_wrong_count():
    try:
        bspj.build(_payload(n=90), '2026-11-30', 'src.json')
        assert False, '应拒出'
    except SystemExit as e:
        assert '!= 124' in str(e)


def test_build_rejects_duplicate_name():
    p = _payload()
    p['data']['rows'][1]['name'] = p['data']['rows'][0]['name']
    try:
        bspj.build(p, '2026-11-30', 'src.json')
        assert False, '应拒出'
    except SystemExit as e:
        assert '板块名重复' in str(e)


def test_build_rejects_duplicate_code():
    p = _payload()
    p['data']['rows'][1]['code'] = p['data']['rows'][0]['code']
    try:
        bspj.build(p, '2026-11-30', 'src.json')
        assert False, '应拒出'
    except SystemExit as e:
        assert '板块码重复' in str(e)


def test_json_roundtrip():
    out = bspj.build(_payload(), '2026-11-30', 'src.json')
    s = json.dumps(out, ensure_ascii=False)
    back = json.loads(s)
    assert back['rows'][3]['mainNetInflow'] == out['rows'][3]['mainNetInflow']
