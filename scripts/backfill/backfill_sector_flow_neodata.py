#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""backfill_sector_flow_neodata.py — fund_flows sector 类历史缺口回填（NeoData NL 代理通道）。

背景（2026-11-30 诊断）：
  同花顺行业资金流接口 2026-10-15 断采，10-30 westock 一次性人工补数后无每日自动写入
  ⇒ fund_flows(category='sector', 申万二级) 10-31~11-29 共 20 个交易日零新增。
  westock data_sector ranking 的 date 参数被静默忽略（实测请求 11-27 返回今日值，逐位
  相同——静默错误，禁止用于历史回填）；NeoData fund_flow 支持板块+历史日期区间，
  且 2026-11-30 值与 westock 逐位互证一致（半导体 12,527,942,771 元 = 1,252,794.2771 万）。

通道（实测标定，勿凭记忆改参数）：
  - 走 neodata-financial-search 的 query.py NL 代理（token 缓存 12h，过期 exit 1 打印
    TOKEN_EXPIRED/TOKEN_MISSING，交由调用方刷新凭证）。
  - 召回硬上限：**每板块每次最多 10 个交易日**，多板块批量召回不完整（5 板块实测仅
    返回 2 个）⇒ 架构固定为「1 板块 × 1 个 10 交易日窗口 = 1 次查询」，
    124 板块 × 2 窗口 = 248 次，话术抬高 limit 无效（实测 2 种表述均仍 10 日）。

纪律：
  1. source='neodata_mcp' 显式标源（gen _SRC_PRIORITY 已内置，展示标签「NeoData 口径·人工补数」；
     同日多源并存时展示优先级 ths/NULL > westock_mcp > neodata_mcp，本脚本只写缺口日，
     不与 11-30 的 westock 行冲突）；
  2. 锚点互证：半导体(01801081.PT) 在两窗口各抽锚点日与 2026-11-30 19:47 MCP fund_flow
     探针返回值逐位互证（探针为独立通道，值已固化在 SEMI_ANCHORS）；
  3. 逐日聚合校验：Σ124 板块净流入 vs sector_fund_flow(申万一级) 同日合计，容差 5%
     （11-30 实测偏差 1.79% 属一级/二级覆盖差）；一级表缺行的日期跳过聚合校验并在
     manifest 标注 aggregate_check='no_sw1_rows'；
  4. 期望交易日集合从本地库现算（index_quotes 日历），休市日不补；
  5. 结构校验：每板块每窗口必须恰好返回全部期望日期，缺失/多出即该窗口整体拒写；
  6. 写库前备份 data/backups/；幂等（先删同日同源旧行再插）；写后核验 + integrity_check；
  7. manifest 落盘 data/.neotmp/backfill_sector_flow_manifest.json（逐板块逐窗口状态），
     任何校验失败不阻断其余板块，最终汇总必须如实呈现，严禁编造已回填。
"""
import argparse
import io
import json
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

# 注意：不在模块级包装 sys.stdout——本模块会被 tests 导入，模块级 TextIOWrapper
# 会与 pytest 捕获机制冲突（2026-11-30 实测 collected=0 崩溃），改在 main() 内处理。

ROOT = Path(__file__).resolve().parent.parent.parent
DB = ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = ROOT / 'data' / 'backups'
MANIFEST = ROOT / 'data' / '.neotmp' / 'backfill_sector_flow_manifest.json'
CODES_JSON = ROOT / 'data' / '.neotmp' / 'westock_sector_flow_20261130.json'
QS = os.path.join(os.path.expanduser('~'), '.workbuddy', 'skills',
                  'neodata-financial-search', 'scripts', 'query.py')

SOURCE = 'neodata_mcp'
WIN_A = ('20261102', '20261113')   # 缺口窗口 A：10 个交易日
WIN_B = ('20261116', '20261127')   # 缺口窗口 B：10 个交易日
AGG_TOL = 0.05          # Σ124 vs 申万一级合计 相对容差
NOISE_ABS = 2.0e6       # 主力流入-流出 vs 净流入 绝对噪声上限（元；westock 实测 15万=1.5e6）

# 锚点（元）：半导体(01801081.PT) 主力净流入，取自 2026-11-30 19:47 MCP fund_flow 探针
# （独立于 NL 代理的第二通道），两窗口各覆盖首/中/尾。若 NL 召回值与此不符即整窗拒写。
SEMI_CODE = '01801081.PT'
SEMI_ANCHORS = {
    '20261102': 4451261308.8406,
    '20261106': -4904233712.3911,
    '20261113': -7643913146.0188,
    '20261116': -12793375651.7524,
    '20261120': -10915090329.3201,
    '20261127': 23298528084.7199,
}


class TokenExpired(Exception):
    pass


def run_query(q, tries=3, delay=3.0):
    """调用 query.py NL 代理，返回 apiRecall 拼接 content。TokenExpired 立即上抛。"""
    last = None
    for i in range(tries):
        try:
            r = subprocess.run([sys.executable, QS, '--query', q],
                               capture_output=True, text=True, timeout=180)
        except subprocess.TimeoutExpired:
            last = RuntimeError('query timeout'); time.sleep(delay); continue
        out, err = r.stdout, r.stderr
        blob = out + err
        if 'TOKEN_EXPIRED' in blob or 'TOKEN_MISSING' in blob:
            raise TokenExpired(blob[:160])
        if r.returncode != 0:
            last = RuntimeError(f'rc={r.returncode}: {err[:120]}'); time.sleep(delay); continue
        try:
            obj = json.loads(out)
        except Exception:
            s = out.find('{'); e = out.rfind('}')
            if s == -1 or e == -1:
                last = RuntimeError(f'non-json: {out[:120]}'); time.sleep(delay); continue
            obj = json.loads(out[s:e + 1])
        rec = obj.get('data', {}).get('apiData', {}).get('apiRecall', [])
        if not rec:
            last = RuntimeError('empty apiRecall'); time.sleep(delay); continue
        return ' || '.join(x.get('content', '') for x in rec)
    raise last


def parse_content(content):
    """解析单板块召回 markdown → {yyyymmdd: {'net','in','out'}}（元，float）。

    结构（实测）：以「交易日期：YYYYMMDD」分段，段内表格行「| 主力净流入(元) | 数值 |」。
    个别日期缺字段时对应键为 None，由校验层拒收。"""
    res = {}
    for seg in content.split('交易日期：')[1:]:
        m = re.match(r'(\d{8})', seg)
        if not m:
            continue
        date = m.group(1)

        def grab(label):
            mm = re.search(re.escape(label) + r'\(元\)\s*\|\s*(-?[\d.]+)', seg)
            return float(mm.group(1)) if mm else None
        res[date] = {'net': grab('主力净流入'), 'in': grab('主力流入'), 'out': grab('主力流出')}
    return res


def validate_window(parsed, expected_dates, code):
    """结构+数值校验。返回 (ok, detail)；ok=False 时 detail 说明拒因。"""
    got = {d for d, v in parsed.items() if v.get('net') is not None}
    missing = sorted(set(expected_dates) - got)
    extra = sorted(got - set(expected_dates))
    if missing:
        return False, f'dates missing {missing}'
    if extra:
        return False, f'dates extra {extra}'
    for d in expected_dates:
        v = parsed[d]
        if None in (v['net'], v['in'], v['out']):
            return False, f'{d} field missing'
        noise = abs(v['in'] - v['out'] - v['net'])
        if noise > NOISE_ABS:
            return False, f'{d} noise {noise:.0f}元 > {NOISE_ABS:.0f}'
        if abs(v['net']) > 5e11:
            return False, f'{d} |net| {v["net"]:.0f} 超 5000 亿合理界'
    if code == SEMI_CODE:
        for d, want in SEMI_ANCHORS.items():
            if d in expected_dates:
                got_v = parsed[d]['net']
                if abs(got_v - want) > max(1.0, abs(want) * 1e-6):
                    return False, f'anchor mismatch {d}: {got_v} != {want}'
    return True, 'ok'


def load_expected_dates(cur, win):
    """从本地库现算窗口内交易日（index_quotes 日历，休市日天然排除）。"""
    rows = cur.execute(
        "SELECT DISTINCT date FROM index_quotes WHERE date BETWEEN ? AND ? ORDER BY date",
        (f'{win[0][:4]}-{win[0][4:6]}-{win[0][6:]}', f'{win[1][:4]}-{win[1][4:6]}-{win[1][6:]}')
    ).fetchall()
    return [r[0].replace('-', '') for r in rows]


def load_sw1_sums(cur):
    """申万一级(sector_fund_flow) 各日合计，用于聚合校验。"""
    return {r[0]: r[1] for r in cur.execute(
        "SELECT date, SUM(main_net_inflow) FROM sector_fund_flow GROUP BY date")}


def main():
    if hasattr(sys.stdout, 'buffer'):
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true')
    ap.add_argument('--only-window', choices=['A', 'B'], default=None,
                    help='只跑一个窗口（断点续跑用）')
    args = ap.parse_args()

    codes_doc = json.loads(io.open(CODES_JSON, encoding='utf-8').read())
    codes = [(r['code'].replace('pt', '', 1) + '.PT', r['name']) for r in codes_doc['rows']]
    assert len(codes) == 124, f'canonical 板块数 {len(codes)} != 124'
    assert len({c for c, _ in codes}) == 124, 'code 重复'

    conn = sqlite3.connect(DB)
    cur = conn.cursor()
    dates_a = load_expected_dates(cur, WIN_A)
    dates_b = load_expected_dates(cur, WIN_B)
    assert len(dates_a) == 10 and len(dates_b) == 10, \
        f'窗口交易日数异常 A={len(dates_a)} B={len(dates_b)}（日历变更须人工复核）'
    sw1 = load_sw1_sums(cur)
    windows = ([('A', WIN_A, dates_a)] if args.only_window in (None, 'A') else []) + \
              ([('B', WIN_B, dates_b)] if args.only_window in (None, 'B') else [])
    print(f'[INFO] 板块 {len(codes)} 个，窗口 {[(w[0], w[1], len(w[2])) for w in windows]}')

    manifest = {'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                'source': SOURCE, 'windows': {}, 'per_code': {}, 'agg_checks': {},
                'anchor_code': SEMI_CODE}
    collected = {}   # date -> list[(code,name,net,in,out)]
    n_fail = 0
    for wname, win, exp_dates in windows:
        manifest['windows'][wname] = {'range': win, 'expected_dates': exp_dates}
        wkey = f'{wname}:{win[0]}~{win[1]}'
        for code, name in codes:
            q = (f'{code}{name} 板块资金流向 {win[0][:4]}年{win[0][4:6]}月{win[0][6:]}日'
                 f'至{win[1][:4]}年{win[1][4:6]}月{win[1][6:]}日 '
                 f'每个交易日主力净流入、主力流入、主力流出')
            try:
                content = run_query(q)
                parsed = parse_content(content)
                ok, detail = validate_window(parsed, exp_dates, code)
            except TokenExpired:
                print('[FATAL] NeoData token 过期/缺失——请刷新凭证后重跑（未写库）')
                sys.exit(2)
            except Exception as e:
                ok, detail = False, f'query error {type(e).__name__}: {str(e)[:120]}'
                parsed = {}
            manifest['per_code'].setdefault(wkey, {})[code] = \
                {'ok': ok, 'detail': detail, 'dates': sorted(parsed) if parsed else []}
            if not ok:
                n_fail += 1
                print(f'[FAIL] {wname} {code} {name}: {detail}')
                time.sleep(1.0)
                continue
            for d in exp_dates:
                v = parsed[d]
                collected.setdefault(d, []).append((code, name, v['net'], v['in'], v['out']))
            time.sleep(1.0)
        print(f'[INFO] 窗口 {wname} 拉取完成，失败 {n_fail} 累计')

    # 聚合校验（对已收集日期做；一级表缺行日期标注不判）
    for d in sorted(collected):
        rows = collected[d]
        if len(rows) != 124:
            manifest['agg_checks'][d] = {'status': 'incomplete', 'n_rows': len(rows)}
            continue
        tot = sum(r[2] for r in rows)
        if d in sw1 and sw1[d] is not None:
            dev = abs(tot - sw1[d]) / abs(sw1[d]) if sw1[d] else 0
            manifest['agg_checks'][d] = {'status': 'ok' if dev <= AGG_TOL else 'fail',
                                         'sum124_yi': round(tot / 1e8, 2),
                                         'sw1_yi': round(sw1[d] / 1e8, 2),
                                         'dev_pct': round(dev * 100, 2)}
        else:
            manifest['agg_checks'][d] = {'status': 'no_sw1_rows', 'sum124_yi': round(tot / 1e8, 2)}
    agg_fails = [d for d, v in manifest['agg_checks'].items() if v.get('status') == 'fail']

    n_windows_total = len(codes) * len(windows)
    print(f'[INFO] 拉取统计：板块窗口 {n_windows_total}，失败 {n_fail}；聚合校验 fail {len(agg_fails)} 日 {agg_fails}')
    if n_fail > n_windows_total * 0.1:
        print('[FATAL] 失败率超 10%，拒绝写库（查 token/网络后重跑）')
        io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
        sys.exit(1)
    if not args.dry_run and n_fail == 0 and not agg_fails:
        ts = datetime.now().strftime('%Y%m%d_%H%M%S')
        bak = BACKUP_DIR / f'portfolio_pre_sector_hist_backfill_{ts}.db'
        BACKUP_DIR.mkdir(parents=True, exist_ok=True)
        shutil.copy2(DB, bak)
        print(f'[OK] 备份 {bak} ({bak.stat().st_size/1024/1024:.1f} MB)')
        ins = 0
        try:
            for d, rows in sorted(collected.items()):
                cur.execute("DELETE FROM fund_flows WHERE date=? AND category='sector' AND source=?",
                            (f'{d[:4]}-{d[4:6]}-{d[6:]}', SOURCE))
                cur.executemany(
                    "INSERT INTO fund_flows (date, code, name, net_inflow, buy_amount, sell_amount, "
                    "category, source, is_estimated, confidence) VALUES (?,?,?,?,?,?,?,?,?,?)",
                    [(f'{d[:4]}-{d[4:6]}-{d[6:]}', c.replace('.PT', ''), n, net, i, o,
                      'sector', SOURCE, 0, 1.0) for c, n, net, i, o in rows])
                ins += len(rows)
            conn.commit()
        except Exception as e:
            conn.rollback()
            print(f'[FAIL] 写库失败已回滚：{type(e).__name__}: {e}')
            io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
            sys.exit(1)
        # 写后核验
        chk = cur.execute("SELECT COUNT(*), COUNT(DISTINCT date) FROM fund_flows "
                          "WHERE category='sector' AND source=? AND date<'2026-11-30'", (SOURCE,)).fetchone()
        print(f'[OK] 写入 {ins} 行；库内 {SOURCE} 缺口日行数 {chk[0]}、覆盖日数 {chk[1]}（期望 {20}）')
        ic = cur.execute('PRAGMA integrity_check').fetchone()[0]
        print(f'[OK] integrity_check={ic}')
        assert ic == 'ok'
    elif args.dry_run:
        print('[DRY-RUN] 未写库')
    io.open(MANIFEST, 'w', encoding='utf-8').write(json.dumps(manifest, ensure_ascii=False, indent=1))
    print(f'[DONE] manifest -> {MANIFEST}')
    conn.close()


if __name__ == '__main__':
    main()
