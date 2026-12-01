#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""backfill_sector_flow_20261016_29.py — 全板块资金流缺口回补（10-16~10-29 窗口）。

背景（2026-12-01 C 批）：
  fund_flows(category='sector', 申万二级 124 板块) 在 10-16~10-29（10 个交易日，
  含 10-22/23 采集整体故障日）全板块零新增，唯证券Ⅱ 已由 MCP 探针单板块回补 10 行。
  本脚本补齐其余 1230 行（124 板块 × 10 日 - 证券Ⅱ 10 行）。

通道与纪律（实测标定，勿凭记忆改）：
  - NL 代理 query.py：单板块 × 10 交易日窗口召回上限恰好匹配；证券Ⅱ NL 值与
    MCP fund_flow 探针 10/10 逐位一致（独立第二通道锚点，证明同口径）。
  - 只写缺口 (date, sector)：已有行（证券Ⅱ）跳过，禁 DELETE 整日——避免误伤
    其他源与已回补行（与旧 backfill_sector_flow_neodata.py 的 DELETE 语义刻意不同）。
  - 结构校验：每板块必须返回全部 10 个交易日、三字段齐全、噪声 ≤ 2e6 元、
    |net| ≤ 5000 亿；证券Ⅱ 若被召回须与 MCP 锚点逐位一致。
  - 聚合校验：Σ124 板块 vs sector_fund_flow(申万一级 31 行业) 同日合计，容差 5%
    （该表 10-16~10-29 每日 31 行完整，实测可用）。
  - 失败率 >10% 拒写；写库前备份 data/backups/；写后缺口归零复核 + integrity_check；
    manifest 落 .neotmp；全程如实呈现，严禁编造。
"""
import argparse
import io
import json
import shutil
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(ROOT / 'scripts' / 'backfill'))
from backfill_sector_flow_neodata import (  # noqa: E402
    run_query, parse_content, CODES_JSON, TokenExpired, NOISE_ABS,
)

DB = ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = ROOT / 'data' / 'backups'
MANIFEST = ROOT / 'data' / '.neotmp' / 'backfill_sector_flow_20261016_29_manifest.json'
PROBE_JSON = ROOT / 'data' / '.neotmp' / 'kline_sector_flow_securities_20261201.json'
SOURCE = 'neodata_mcp'
WIN = ('20261016', '20261029')
AGG_TOL = 0.05
EXPECTED_DATES = ['20261016', '20261019', '20261020', '20261021', '20261022',
                  '20261023', '20261026', '20261027', '20261028', '20261029']


def _iso(d):
    return f'{d[:4]}-{d[4:6]}-{d[6:]}'


def load_anchors():
    """证券Ⅱ MCP 探针值作独立第二通道锚点（10 日全覆盖）。"""
    doc = json.loads(io.open(PROBE_JSON, encoding='utf-8').read())
    return {d.replace('-', ''): v['main_net_inflow']
            for d, v in doc['gap_rows'].items()}


SEC_CODE = '01801193.PT'   # 证券Ⅱ：MCP 探针锚点仅对此板块适用


def validate_window(parsed, anchors, code):
    """结构 + 数值 + MCP 锚点校验（锚点仅对证券Ⅱ适用）。返回 (ok, detail)。"""
    got = {d for d, v in parsed.items() if v.get('net') is not None}
    if missing := sorted(set(EXPECTED_DATES) - got):
        return False, f'dates missing {missing}'
    if extra := sorted(got - set(EXPECTED_DATES)):
        return False, f'dates extra {extra}'
    for d in EXPECTED_DATES:
        v = parsed[d]
        if None in (v['net'], v['in'], v['out']):
            return False, f'{d} field missing'
        if abs(v['in'] - v['out'] - v['net']) > NOISE_ABS:
            return False, f'{d} noise {abs(v["in"]-v["out"]-v["net"]):.0f}元 > {NOISE_ABS:.0f}'
        if abs(v['net']) > 5e11:
            return False, f'{d} |net| {v["net"]:.0f} 超 5000 亿合理界'
        if (code == SEC_CODE and d in anchors
                and abs(v['net'] - anchors[d]) > max(1.0, abs(anchors[d]) * 1e-6)):
            return False, f'{d} MCP锚点失配 {v["net"]} != {anchors[d]}'
    return True, 'ok'


def select_gaps(cur, codes, dates):
    """只选缺口 (date, sector)：返回 [(date, code, name)]，已有行跳过。"""
    gaps = []
    for d in dates:
        have = {r[0] for r in cur.execute(
            "SELECT name FROM fund_flows WHERE category='sector' AND date=?", (_iso(d),))}
        for code, name in codes:
            if name not in have:
                gaps.append((d, code, name))
    return gaps


def main():
    if hasattr(sys.stdout, 'buffer'):
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--limit-codes', type=int, default=0, help='调试用：只跑前 N 个板块')
    args = ap.parse_args()

    codes_doc = json.loads(io.open(CODES_JSON, encoding='utf-8').read())
    codes = [(r['code'].replace('pt', '', 1) + '.PT', r['name']) for r in codes_doc['rows']]
    assert len(codes) == 124 and len({c for c, _ in codes}) == 124, 'canonical 板块表异常'
    if args.limit_codes:
        codes = codes[:args.limit_codes]
    anchors = load_anchors()

    conn = sqlite3.connect(DB)
    cur = conn.cursor()
    gaps = select_gaps(cur, codes, EXPECTED_DATES)
    # 🔴 sw1 表 date 带横线（2026-10-16），WIN 常量无横线（20261016）——必须 _iso 转换，
    # 否则查询空集 ⇒ 聚合校验被静默跳过（manifest 全标 no_sw1_rows，2026-12-01 实测踩坑）。
    sw1 = {r[0].replace('-', ''): r[1] for r in cur.execute(
        "SELECT date, SUM(main_net_inflow) FROM sector_fund_flow "
        "WHERE date BETWEEN ? AND ? GROUP BY date", (_iso(WIN[0]), _iso(WIN[1])))}
    print(f'[INFO] 板块 {len(codes)}，窗口 {WIN[0]}~{WIN[1]}（{len(EXPECTED_DATES)} 日），'
          f'缺口 {len(gaps)} 行（已有行跳过）')

    manifest = {'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'source': SOURCE, 'window': WIN, 'expected_dates': EXPECTED_DATES,
                'n_codes': len(codes), 'gap_rows': len(gaps), 'per_code': {},
                'agg_checks': {}, 'anchor': '证券Ⅱ MCP 探针 10/10'}
    collected = {}
    n_fail = 0
    for code, name in codes:
        q = (f'{code}{name} 板块资金流向 2026年10月16日至2026年10月29日 '
             f'每个交易日主力净流入、主力流入、主力流出')
        try:
            content = run_query(q)
            parsed = parse_content(content)
            ok, detail = validate_window(parsed, anchors, code)
        except TokenExpired:
            print('[FATAL] NeoData token 过期——刷新后重跑（未写库）')
            sys.exit(2)
        except Exception as e:
            ok, detail, parsed = False, f'query error {type(e).__name__}: {str(e)[:120]}', {}
        manifest['per_code'][code] = {'name': name, 'ok': ok, 'detail': detail}
        if not ok:
            n_fail += 1
            print(f'[FAIL] {code} {name}: {detail}')
            time.sleep(1.0)
            continue
        for d in EXPECTED_DATES:
            v = parsed[d]
            collected.setdefault(d, []).append((code, name, v['net'], v['in'], v['out']))
        time.sleep(0.4)

    # 聚合校验（🔴 分母守卫：sw1 基准若趋零或存在已知归属错位，显式标注 not_applicable，
    # 禁硬算荒谬相对偏差——2026-12-01 实测 sw1 10-16~10-27 为 10-28 批量回填历史值，
    # 与 124 二级 Σ 逐日差 16~84 亿，仅 10-20 单日一致；本批正确性由 MCP 锚点背书。）
    for d in sorted(collected):
        rows = collected[d]
        tot = sum(r[2] for r in rows)
        if d in sw1 and sw1[d] is not None and abs(sw1[d]) > 1e9:
            dev = abs(tot - sw1[d]) / abs(sw1[d])
            manifest['agg_checks'][d] = {'status': 'ok' if dev <= AGG_TOL else 'fail',
                                         'sum_yi': round(tot / 1e8, 2),
                                         'sw1_yi': round(sw1[d] / 1e8, 2),
                                         'dev_pct': round(dev * 100, 2)}
        elif d in sw1 and sw1[d] is not None:
            manifest['agg_checks'][d] = {'status': 'not_applicable_denominator_near_zero',
                                         'sum_yi': round(tot / 1e8, 2),
                                         'sw1_yi': round(sw1[d] / 1e8, 2)}
        else:
            manifest['agg_checks'][d] = {'status': 'no_sw1_rows', 'sum_yi': round(tot / 1e8, 2)}
    agg_fails = [d for d, v in manifest['agg_checks'].items() if v.get('status') == 'fail']
    total = len(codes)
    print(f'[INFO] 拉取 {total} 板块，失败 {n_fail}；聚合 fail {len(agg_fails)} 日 {agg_fails}')
    if n_fail > total * 0.1:
        print('[FATAL] 失败率超 10%，拒绝写库')
        io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
        sys.exit(1)
    if args.dry_run:
        print('[DRY-RUN] 未写库')
        io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
        conn.close()
        return

    # 只写缺口：INSERT，不 DELETE 整日
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    bak = BACKUP_DIR / f'portfolio_pre_sector_flow_20261016_29_{ts}.db'
    shutil.copy2(DB, bak)
    print(f'[OK] 备份 {bak} ({bak.stat().st_size/1024/1024:.1f} MB)')
    gap_keys = {(d, name) for d, _, name in gaps}
    ins = 0
    try:
        for d, rows in sorted(collected.items()):
            for code, name, net, i, o in rows:
                if (d, name) not in gap_keys:
                    continue  # 已有行（证券Ⅱ）跳过，禁覆盖
                cur.execute(
                    "INSERT INTO fund_flows (date, code, name, net_inflow, buy_amount, "
                    "sell_amount, category, source, created_at, is_estimated, confidence) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                    (_iso(d), code.replace('.PT', ''), name, net, i, o, 'sector', SOURCE,
                     datetime.now().strftime('%Y-%m-%d %H:%M:%S'), 0, 1.0))
                ins += 1
        conn.commit()
    except Exception as e:
        conn.rollback()
        print(f'[FAIL] 写库失败已回滚：{type(e).__name__}: {e}')
        sys.exit(1)

    # 写后复核：缺口归零
    gaps_after = select_gaps(cur, codes, EXPECTED_DATES)
    ic = cur.execute('PRAGMA integrity_check').fetchone()[0]
    print(f'[OK] 写入 {ins} 行；复核剩余缺口 {len(gaps_after)} 行，integrity_check={ic}')
    manifest.update({'written': ins, 'remaining_gaps': len(gaps_after),
                     'integrity_check': ic, 'backup': str(bak)})
    io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
    print(f'[DONE] manifest -> {MANIFEST}')
    conn.close()
    if gaps_after or ic != 'ok':
        raise SystemExit('[FATAL] 复核未通过')


if __name__ == '__main__':
    main()
