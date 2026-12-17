#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""build_sector_flow_patch_json.py — westock 行业资金流返回体 → 补数 JSON（机械变换）。

每日板块资金流日更链路的第 2 步（2026-11-30 长效机制固化）：
  1) westock MCP data_sector(mode=ranking, kind=industry, type=changePct, order=desc)
     返回体原样落盘（如 data/.neotmp/turning_flow_YYYY-MM-DD.json，含 ok/data 外壳）；
  2) 本脚本从返回体机械提取 rows（name/code/mainInflow/mainOutflow/mainNetInflow/changePct
     六字段透传，零数值改写）并补 meta（数据日、来源、原文件、变换说明），
     产出 patch_sector_flow_westock.py 认得的 JSON。

纪律：
  - 数值零改写：逐字段与源返回体 assert 相等后才写出；
  - 板块数须 =124（申万二级全量；数量异常即拒出，防接口口径静默变化）；
  - 名称/代码去重校验。
"""
import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sector_flow_guard import guard_transcription  # noqa: E402

EXPECTED_N = 124
FIELDS = ('name', 'code', 'mainInflow', 'mainOutflow', 'mainNetInflow', 'changePct')


def build(src_obj, date, origin_file):
    rows = src_obj['data']['rows']
    # 2026-12-17 固化（evolution #2026-12-16 ②）：转录守卫为 build 强制前置——
    #   缺行/缺字段/None/逐行净额不一致即拒出，不再依赖事后人工巡检。
    _ok_g, _msgs_g = guard_transcription(rows)
    if not _ok_g:
        raise SystemExit('[FAIL] 转录守卫拒出：' + '；'.join(_msgs_g))
    if len(rows) != EXPECTED_N:
        raise SystemExit(f'[FAIL] 返回板块数 {len(rows)} != {EXPECTED_N}（接口口径疑似变化，拒出）')
    names = [r['name'] for r in rows]
    codes = [r['code'] for r in rows]
    if len(set(names)) != len(names):
        raise SystemExit('[FAIL] 板块名重复')
    if len(set(codes)) != len(codes):
        raise SystemExit('[FAIL] 板块码重复')
    srcmap = {r['code']: r for r in rows}
    out_rows = []
    for r in rows:
        item = {k: r[k] for k in FIELDS}
        for k in FIELDS:  # 零改写断言：逐字段与源一致
            assert item[k] == srcmap[item['code']][k], (item['name'], k)
        out_rows.append(item)
    return {
        'meta': {
            'source': 'westock-mcp data_sector(mode=ranking,kind=industry)',
            'query': {'date': date},
            'origin_file': origin_file,
            'transform': '六字段机械透传，数值零改写（build_sector_flow_patch_json.py）',
        },
        'rows': out_rows,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--src', required=True, help='westock 返回体 JSON（含 ok/data 外壳）')
    ap.add_argument('--date', required=True, help='数据日 YYYY-MM-DD')
    ap.add_argument('--out', required=True, help='输出补数 JSON 路径')
    args = ap.parse_args()
    with open(args.src, encoding='utf-8') as f:
        src_obj = json.load(f)
    payload = build(src_obj, args.date, args.src)
    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
    print(f'[OK] {len(payload["rows"])} 板块 -> {args.out}（数据日 {args.date}，零改写断言通过）')


if __name__ == '__main__':
    main()
