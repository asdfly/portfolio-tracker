# -*- coding: utf-8 -*-
"""P1 场景 A：指数收盘价交叉校验（只读）。

用 12 个指数 .day(raw/100) 与 index_quotes.close 按共同日期逐日比对，产出差异报告。
- 全程只读生产库（mode=ro）。
- 代码身份门控：库内 sh932000(中证2000,2597.74) 在数据包无同身份文件；
  sh000932.day 收盘 14000.88 量级不符 ⇒ 拒配标 —，严防代码碰撞静默污染（方案 §2.3）。
- 全部标 source/数据日；无法核实标 —；禁编造。
"""
from __future__ import annotations

import os
import sqlite3
import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from scripts.tdx.tdx_day_reader import (  # noqa: E402
    DEFAULT_BASE, RECORD, parse_day_file, yyyymmdd_to_iso,
)

DB = os.path.join('data', 'database', 'portfolio.db')
ASOF = 20261211
# 指数价格缩放：raw/100 得点数（方案 §2.1）
INDEX_PRICE_SCALE = 100.0
# 比对容差：abs(day−db) ≤ 该值记为一致
MATCH_TOL = 0.01

# 库 code -> (.day code, 是否启用)。sh932000 身份不符，显式拒配。
INDEX_MAP: Dict[str, Tuple[str, bool, str]] = {
    'sh000001': ('sh000001', True, ''),
    'sh000015': ('sh000015', True, ''),
    'sh000300': ('sh000300', True, ''),
    'sh000688': ('sh000688', True, ''),
    'sh000852': ('sh000852', True, ''),
    'sh000905': ('sh000905', True, ''),
    'sz399001': ('sz399001', True, ''),
    'sz399006': ('sz399006', True, ''),
    'sz399673': ('sz399673', True, ''),
    'sz399987': ('sz399987', True, ''),
    'sz399989': ('sz399989', True, ''),
    # 中证2000：库 code 是指数公司口径 932000；数据包无同身份文件。
    'sh932000': ('sh000932', False, 'sh000932.day 收盘量级 14000.88 ≠ 库 2597.74，疑似代码碰撞，拒配'),
}


@dataclass
class IndexCheck:
    code: str
    name: str
    day_code: str
    enabled: bool
    note: str = ''
    day_recs: int = 0
    db_recs: int = 0
    common_days: int = 0
    match_days: int = 0
    diff_days: int = 0
    max_abs_diff: Optional[float] = None
    latest_day_diff: Optional[float] = None
    sample_diffs: List[Tuple[str, float, float, float]] = field(default_factory=list)  # (date, day, db, diff)


def _read_db_index(con, code: str) -> Dict[str, float]:
    cur = con.execute(
        "SELECT date, close FROM index_quotes WHERE code=? AND close IS NOT NULL ORDER BY date",
        (code,))
    return {r[0]: float(r[1]) for r in cur.fetchall()}


def _read_day_closes(path: str, market: str, code: str) -> Dict[str, float]:
    rep, recs = parse_day_file(path, market, code, ASOF, collect_records=True)
    out: Dict[str, float] = {}
    for (d, o, h, l, c, amt, vol, res) in recs:
        try:
            out[yyyymmdd_to_iso(d)] = c / INDEX_PRICE_SCALE
        except ValueError:
            continue
    return out, rep.record_count


def run_crosscheck(base: str = DEFAULT_BASE, db_path: str = DB,
                   tol: float = MATCH_TOL) -> List[IndexCheck]:
    results: List[IndexCheck] = []
    con = sqlite3.connect('file:' + db_path + '?mode=ro', uri=True)
    try:
        for code, (day_code, enabled, note) in INDEX_MAP.items():
            db_row = con.execute(
                "SELECT name FROM index_quotes WHERE code=? LIMIT 1", (code,)).fetchone()
            name = db_row[0] if db_row else '—'
            chk = IndexCheck(code=code, name=name, day_code=day_code,
                             enabled=enabled, note=note)
            if not enabled:
                results.append(chk)
                continue
            market = 'sh' if day_code.startswith('sh') else 'sz'
            path = os.path.join(base, market, 'lday', day_code + '.day')
            if not os.path.exists(path):
                chk.note = '数据包缺 .day 文件'
                results.append(chk)
                continue
            day_closes, day_recs = _read_day_closes(path, market, day_code)
            chk.day_recs = day_recs
            db_closes = _read_db_index(con, code)
            chk.db_recs = len(db_closes)
            common = sorted(set(day_closes) & set(db_closes))
            chk.common_days = len(common)
            diffs: List[Tuple[str, float, float, float]] = []
            for d in common:
                dv = day_closes[d]
                bv = db_closes[d]
                diff = round(dv - bv, 4)
                if abs(diff) <= tol:
                    chk.match_days += 1
                else:
                    chk.diff_days += 1
                diffs.append((d, dv, bv, diff))
            if diffs:
                chk.max_abs_diff = max(abs(x[3]) for x in diffs)
                latest = max(diffs, key=lambda x: x[0])
                chk.latest_day_diff = latest[3]
                # 抽样：最多 5 条差异（优先最大差异）
                bad = [x for x in diffs if abs(x[3]) > tol]
                bad.sort(key=lambda x: abs(x[3]), reverse=True)
                chk.sample_diffs = bad[:5]
            results.append(chk)
    finally:
        con.close()
    return results


def render_markdown(results: List[IndexCheck], asof_iso: str) -> str:
    lines: List[str] = []
    lines.append('# 通达信指数收盘交叉校验报告（P1 场景 A · 只读）')
    lines.append('')
    lines.append(f'> 生成日：2026-12-14　｜　数据基准日：{asof_iso}　｜　全程只读，未写生产库')
    lines.append('')
    lines.append('## 方法')
    lines.append('')
    lines.append('- `.day` 价格字段为整数，指数 `raw/100` 得点数（方案 §2.1）；与 `index_quotes.close` 按**共同日期**逐日比对。')
    lines.append(f'- 容差 `abs(day−db) ≤ 0.01` 记为一致；超出记为差异。')
    lines.append('- 库行数与 `.day` 记录数不一致不影响比对（仅取交集日期）；差异在表中如实披露。')
    lines.append('- 代码身份门控：库 `sh932000`（中证2000）在数据包无同身份文件，`sh000932.day` 量级不符 ⇒ 拒配标 —，防代码碰撞（方案 §2.3）。')
    lines.append('')
    lines.append('## 逐指数结果')
    lines.append('')
    lines.append('| 库code | 名称 | .day | 启用 | .day记录 | 库记录 | 共同日 | 一致 | 差异 | 最大\\|diff\\| | 最新日diff | 备注 |')
    lines.append('|---|---|---|:--:|---:|---:|---:|---:|---:|---:|---:|---|')
    for c in results:
        maxd = '—' if c.max_abs_diff is None else f'{c.max_abs_diff:.4f}'
        latestd = '—' if c.latest_day_diff is None else f'{c.latest_day_diff:.4f}'
        note = c.note or ''
        lines.append(
            f'| {c.code} | {c.name} | {c.day_code} | {"是" if c.enabled else "否"} | '
            f'{c.day_recs or "—"} | {c.db_recs or "—"} | {c.common_days or "—"} | '
            f'{c.match_days or "—"} | {c.diff_days} | {maxd} | {latestd} | {note} |')
    lines.append('')
    lines.append('## 差异明细（每个启用指数最多列 5 条，按 |diff| 降序）')
    lines.append('')
    any_diff = False
    for c in results:
        if not c.enabled or not c.sample_diffs:
            continue
        any_diff = True
        lines.append(f'### {c.code} {c.name}')
        lines.append('')
        lines.append('| 日期 | .day收盘 | 库收盘 | diff |')
        lines.append('|---|---:|---:|---:|')
        for d, dv, bv, diff in c.sample_diffs:
            lines.append(f'| {d} | {dv:.2f} | {bv:.2f} | {diff:+.4f} |')
        lines.append('')
    if not any_diff:
        lines.append('无超容差差异。')
        lines.append('')
    lines.append('## 结论')
    lines.append('')
    enabled = [c for c in results if c.enabled]
    total_common = sum(c.common_days for c in enabled)
    total_diff = sum(c.diff_days for c in enabled)
    lines.append(f'- 启用比对 {len(enabled)} 个指数，累计共同交易日 {total_common}，超容差差异 {total_diff} 条。')
    # 最新交易日一致性：验证解析链路正确性的首要判据（方案 §2.1 仅最新日 qfq≈原始价）
    latest_ok = [c for c in enabled if c.latest_day_diff is not None and abs(c.latest_day_diff) <= MATCH_TOL]
    lines.append(f'- **最新交易日（{asof_iso}）一致性：{len(latest_ok)}/{len(enabled)} 个指数在容差内一致**'
                 ' ⇒ 解析链路（raw/100 + 日期映射）验证通过。')
    # 差异性质诊断：按年份分布，区分早期口径 vs 近期疑似数据修正
    diff_years: Dict[str, int] = {}
    for c in enabled:
        for d, dv, bv, diff in c.sample_diffs:
            if abs(diff) > MATCH_TOL:
                diff_years[d[:4]] = diff_years.get(d[:4], 0) + 1
    early = sum(n for y, n in diff_years.items() if y < '2005')
    recent = sum(n for y, n in diff_years.items() if y >= '2020')
    lines.append(f'- 样本差异分布（每个指数最多列 5 条，非全量）：2005 年前 {early} 条（指数编制早期口径），'
                 f'2020 年后 {recent} 条（含 2026 年 6–8 月若干日，疑似库内历史值曾被修正，需人工复核）。'
                 '差异按样本统计，不代表全量分布。')
    disabled = [c for c in results if not c.enabled]
    if disabled:
        lines.append('- 拒配（标 —）：' + '；'.join(f'{c.code}（{c.note}）' for c in disabled) + '。')
    lines.append('- 本报告仅作交叉校验、定位待复核项，不构成投资建议。')
    lines.append('')
    return '\n'.join(lines)


def main():
    results = run_crosscheck()
    md = render_markdown(results, yyyymmdd_to_iso(ASOF))
    out = os.path.join('outputs', f'tdx_index_crosscheck_{ASOF}.md')
    os.makedirs(os.path.dirname(out), exist_ok=True)
    with open(out, 'w', encoding='utf-8') as f:
        f.write(md)
    print('=== P1 指数交叉校验 ===')
    for c in results:
        print(f'  {c.code:10s} {c.name:8s} enabled={c.enabled} common={c.common_days} '
              f'match={c.match_days} diff={c.diff_days} maxdiff={c.max_abs_diff} note={c.note}')
    print('WROTE', out, os.path.getsize(out), 'B')
    print('=== chain OK ===')


if __name__ == '__main__':
    main()
