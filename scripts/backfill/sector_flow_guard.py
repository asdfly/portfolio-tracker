# -*- coding: utf-8 -*-
"""sector 资金流返回体转录守卫（evolution #2026-12-16 ②，写库前强制步骤）。

背景：2026-12-16 步 1.5a 手工转录 westock data_sector 124 板块返回体时，首版只写了 19 个
板块（遗漏 105 个）且改动若干数值——靠事后 SQLite 巡检发现才拦截。为防同类转录缺陷再次
进入生产库，把校验固化为 build + write 两步的强制前置（纯函数，可单测）：

  1. 板块数 == 124（申万二级全量；缺行/截断即拒）
  2. name / code 唯一
  3. 六字段齐全且均为有限数值（None/缺字段/NaN = 转录丢值，拒）
  4. 逐行 mainInflow − mainOutflow == mainNetInflow（容差 max_noise 万元）
  5. 可选：code→name 与上一交易日库内映射一致（防 code/名称错位）
  6. 可选：重仓板块 changePct 与 NeoData heavy 独立源逐位一致（防数值改写）
"""
import math

EXPECTED_SECTOR_N = 124
REQUIRED_FIELDS = ('name', 'code', 'mainInflow', 'mainOutflow', 'mainNetInflow', 'changePct')
_NUM_FIELDS = ('mainInflow', 'mainOutflow', 'mainNetInflow', 'changePct')


def _is_num(v):
    return (isinstance(v, (int, float)) and not isinstance(v, bool)
            and math.isfinite(float(v)))


def guard_transcription(rows, expected_n=EXPECTED_SECTOR_N, max_noise=20.0,
                        prev_code_name=None, heavy=None):
    """返回 (ok, msgs)：ok=True 时 msgs 为 INFO 摘要，False 时为拒因列表。"""
    if not isinstance(rows, list):
        return False, ['rows 非 list']
    issues = []
    if len(rows) != expected_n:
        issues.append(f'板块数 {len(rows)} != {expected_n}（疑转录缺行/截断）')

    names, codes = [], []
    bad_missing, bad_type = [], []
    for i, r in enumerate(rows):
        if not isinstance(r, dict):
            bad_missing.append((i, 'not dict'))
            continue
        missing = [k for k in REQUIRED_FIELDS if k not in r or r[k] is None]
        if missing:
            bad_missing.append((r.get('name') or r.get('code') or i, missing))
        for k in _NUM_FIELDS:
            v = r.get(k)
            if v is not None and not _is_num(v):
                bad_type.append((r.get('name') or r.get('code') or i, k, repr(v)))
        if 'name' in r:
            names.append(r.get('name'))
        if 'code' in r:
            codes.append(r.get('code'))
    if len(set(names)) != len(names):
        issues.append('板块名重复')
    if len(set(codes)) != len(codes):
        issues.append('板块码重复')
    if bad_missing:
        issues.append(f'{len(bad_missing)} 行缺字段/None（转录丢值）：{bad_missing[:5]}')
    if bad_type:
        issues.append(f'{len(bad_type)} 处非有限数值：{bad_type[:5]}')

    if not bad_missing and not bad_type:
        bad_ident = []
        for r in rows:
            diff = abs((r['mainInflow'] - r['mainOutflow']) - r['mainNetInflow'])
            if diff > max_noise:
                bad_ident.append((r['name'], round(diff, 2)))
        if bad_ident:
            issues.append(f'{len(bad_ident)} 行 流入-流出≠净流入 超 {max_noise} 万元：{bad_ident[:5]}')

    if prev_code_name:
        mism = [(r.get('code'), r.get('name'), prev_code_name.get(r.get('code')))
                for r in rows
                if isinstance(r, dict) and r.get('code') in prev_code_name
                and prev_code_name.get(r.get('code')) != r.get('name')]
        if mism:
            issues.append(f'code→name 与上一交易日库不一致 {len(mism)} 处：{mism[:5]}')

    if heavy:
        by_name = {r.get('name'): r for r in rows if isinstance(r, dict)}
        hmiss, hdiff = [], []
        for n, pct in heavy.items():
            if n not in by_name:
                hmiss.append(n)
            else:
                got = by_name[n].get('changePct')
                if not _is_num(got) or abs(got - pct) > 1e-9:
                    hdiff.append((n, pct, got))
        if hmiss:
            issues.append(f'重仓板块涨跌锚点缺失 {len(hmiss)}：{hmiss[:5]}')
        if hdiff:
            issues.append(f'重仓板块涨跌锚点不一致 {len(hdiff)}：{hdiff[:5]}')

    if issues:
        return False, issues
    total = sum(r['mainNetInflow'] for r in rows) / 10000.0
    return True, [f'转录守卫通过：板块数 {len(rows)}、code 唯一 {len(set(codes))}、'
                  f'逐行净额一致、Σ净流入 {total:.2f} 亿'
                  + ('、code→name 与上日一致' if prev_code_name else '')
                  + ('、heavy 涨跌逐位一致' if heavy else '')]
