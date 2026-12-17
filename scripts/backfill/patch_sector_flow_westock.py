#!/usr/bin/env python3
"""sector 板块资金流补数（westock MCP 通道）——参数化复用脚本。

背景：同花顺行业资金流接口自 2026-10-15 起网络层断采（直连 ConnectionResetError(10054) /
走代理 akshare AttributeError，见 src/data_sources/fund_flow.py:fetch_sector_fund_flow），
fund_flows sector 类停滞于 10-15 ⇒ 日报 1.4 板块资金流全景空表。

历史使用：2026-10-30 首次交互会话补数；2026-11-30 复用（锚点换为当日 NeoData heavy 板块
行情逐位互证值 + 124 板块合计 vs 数据宝申万一级 f 合计 +476.27 亿，偏差 1.79% 口径差）。
数据日与锚点须随每次使用更新——本脚本不自动适配新日期。

本脚本把交互会话经 westock-mcp data_sector(mode=ranking, type=mainNetInflow) 取得的
申万二级板块主力资金流写入 fund_flows，并满足以下纪律：
  1. source='westock_mcp' 显式标源（既有先例：etf 类 neodata_mcp），is_estimated=0/confidence=1.0；
  2. 名称保留申万官方写法（「白酒Ⅱ」「证券Ⅱ」带 Ⅱ 后缀）——**不做归一化**，避免与历史
     同花顺 90 行业行（「白酒」「证券」）同名混同一源，也避免 name='证券' 等精确匹配的
     信号序列被静默污染；
  3. 写库前按项目铁律备份 data/backups/；
  4. 幂等：先删同日同源旧行再插（fund_flows 无唯一索引，禁依赖 INSERT OR REPLACE）；
  5. 单位换算：westock 万元 → 库内元（×10000），与既有行（电池 10-15 = 2.86e9 元）同尺度。

同日多源显示规则由消费端负责（gen_combo_report.py _sector_rows_by_src：ths/NULL 优先，
westock_mcp 次之）；ths 若恢复回填，本脚本留下的 westock 行不会霸占展示，也不会被
重复合计（fetch local_main_fund_proxy 已按同源优先汇总）。

用法：
    python scripts/backfill/patch_sector_flow_westock.py \
        --json data/.neotmp/westock_sector_flow_20261030.json [--dry-run]
"""
import argparse
import io
import json
import shutil
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

# 注意：不在模块级包装 sys.stdout——本模块会被 tests 导入，TextIOWrapper 与 pytest
# 捕获机制冲突（2026-11-30 backfill 脚本同款教训），改在 main() 内处理。

ROOT = Path(__file__).resolve().parent.parent.parent
DB = ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = ROOT / 'data' / 'backups'

sys.path.insert(0, str(Path(__file__).resolve().parent))
from sector_flow_guard import guard_transcription  # noqa: E402

SRC = 'westock_mcp'
# 2026-11-30 锚点：TOP3 净流入（万元）取当日 westock 返回体原值；涨跌幅锚点与
# NeoData heavy 板块行情（fetch_market_data.py 当日产出）逐位互证（8/8 一致）。
# 每次换数据日必须重新取证并更新此处——锚点错位即拒写。
ANCHOR_TOP3 = [('半导体', 1252794.28), ('通用设备', 401112.46), ('消费电子', 279855.83)]
ANCHOR_CHG = [('通信设备', 5.77), ('航天装备Ⅱ', 6.15), ('军工电子Ⅱ', 5.69),
              ('地面兵装Ⅱ', 3.04), ('航空装备Ⅱ', 3.60)]


def parse_anchor_arg(s):
    """解析 CLI 锚点参数「名称=值;名称=值」→ [(名称, float)]。空串/None → None。"""
    if not s:
        return None
    out = []
    for part in s.split(';'):
        part = part.strip()
        if not part:
            continue
        n, _, v = part.partition('=')
        out.append((n.strip(), float(v)))
    return out


def validate_rows(rows, anchor_flow, anchor_chg, max_noise):
    """结构+锚点校验（纯函数，供 CLI 与 tests 复用）。

    返回 (ok, msgs)：ok=False 时 msgs 含拒因；ok=True 时 msgs 为 INFO 摘要。"""
    msgs = []
    names = [r['name'] for r in rows]
    codes = [r['code'] for r in rows]
    if len(set(names)) != len(names):
        return False, ['板块名重复']
    if len(set(codes)) != len(codes):
        return False, ['板块码重复']
    _diffs = [(abs(r['mainInflow'] - r['mainOutflow'] - r['mainNetInflow']), r['name']) for r in rows]
    _max_diff = max(_diffs)
    msgs.append(f"流入-流出≠净流入 最大偏差 {_max_diff[0]:.2f} 万元（{_max_diff[1]}）"
                f"——源数据四舍五入噪声，净流入字段为准（锚点互证）")
    if _max_diff[0] >= max_noise:
        return False, [f'偏差超结构兜底 {max_noise} 万元：{_max_diff}']
    by_name = {r['name']: r for r in rows}
    for n, v in anchor_flow:
        if n not in by_name:
            return False, [f'锚点板块缺失 {n}']
        got = by_name[n]['mainNetInflow']
        if abs(got - v) >= 0.01:
            return False, [f'锚点错位 {n}: {got} != {v}']
    for n, v in anchor_chg:
        if n not in by_name:
            return False, [f'涨跌幅锚点板块缺失 {n}']
        got = by_name[n]['changePct']
        if abs(got - v) >= 0.001:
            return False, [f'涨跌幅锚点错位 {n}: {got} != {v}']
    msgs.append('结构校验通过（无重名/重码，偏差在源数据噪声范围内）')
    msgs.append('锚点互证通过')
    return True, msgs


def main():
    if hasattr(sys.stdout, 'buffer'):
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
    ap = argparse.ArgumentParser()
    ap.add_argument('--json', required=True, help='westock 排名数据 JSON（含 meta/rows）')
    ap.add_argument('--dry-run', action='store_true', help='只校验不写库')
    ap.add_argument('--anchor-flow', default=None,
                    help='净流入锚点「名称=万元;…」，缺省用模块 ANCHOR_TOP3（换数据日必传）')
    ap.add_argument('--anchor-chg', default=None,
                    help='涨跌幅锚点「名称=%;…」，缺省用模块 ANCHOR_CHG（换数据日必传）')
    ap.add_argument('--max-noise', type=float, default=20.0,
                    help='流入-流出 vs 净流入 结构噪声上限（万元，默认 20）')
    ap.add_argument('--market-json', default=None,
                    help='可选：data/.neotmp/neodata_market.json，取其 heavy_sector_pct 做转录守卫逐位核对')
    args = ap.parse_args()

    with io.open(args.json, encoding='utf-8') as f:
        payload = json.load(f)
    rows = payload['rows']
    date = payload['meta']['query']['date']
    print(f'[INFO] 数据日 {date}，板块数 {len(rows)}，来源 {SRC}')

    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    # ---------- 校验 0（2026-12-17 固化）：转录守卫（写库前强制，不可跳过） ----------
    prev_code_name = None
    cur.execute("SELECT MAX(date) FROM fund_flows WHERE category='sector' AND source=? AND date<?",
                (SRC, date))
    _pd = cur.fetchone()[0]
    if _pd:
        prev_code_name = {c_: n_ for c_, n_ in cur.execute(
            "SELECT code, name FROM fund_flows WHERE category='sector' AND source=? AND date=?",
            (SRC, _pd))}
        print(f'[INFO] 转录守卫对照上一交易日 {_pd}（{len(prev_code_name)} 个 code→name）')
    heavy = None
    if args.market_json:
        with io.open(args.market_json, encoding='utf-8') as f:
            heavy = (json.load(f) or {}).get('heavy_sector_pct') or None
    _ok_g, _msgs_g = guard_transcription(rows, prev_code_name=prev_code_name, heavy=heavy,
                                         max_noise=args.max_noise)
    for _m in _msgs_g:
        print(('[OK] ' if _ok_g else '[FAIL] ') + _m)
    if not _ok_g:
        conn.close()
        print('[FAIL] 转录守卫拒绝写库（写库前强制步骤，修源 JSON 后重跑）')
        sys.exit(1)

    ok, msgs = validate_rows(rows, parse_anchor_arg(args.anchor_flow) or ANCHOR_TOP3,
                             parse_anchor_arg(args.anchor_chg) or ANCHOR_CHG,
                             args.max_noise)
    for m in msgs:
        print(('[OK] ' if ok else '[FAIL] ') + m)
    if not ok:
        conn.close()
        sys.exit(1)

    # ---------- 校验 3：既有行冲突检查 ----------
    cur.execute("SELECT source, COUNT(*) FROM fund_flows WHERE date=? AND category='sector' "
                "GROUP BY source", (date,))
    exist = cur.fetchall()
    if exist:
        print(f'[WARN] {date} 已存在 sector 行：{exist}——将按「先删本源旧行再插」处理；'
              f'其他源行保留（展示端按 ths/NULL 优先，不会混算）')
    else:
        print(f'[OK] {date} 当前无 sector 行，干净插入')

    if args.dry_run:
        conn.close()
        _preview(rows)
        print('[DRY-RUN] 未写库')
        return

    # ---------- 备份（项目铁律：写库前备份） ----------
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    bak = BACKUP_DIR / f'portfolio_pre_westock_patch_{date}_{ts}.db'
    shutil.copy2(DB, bak)
    size = bak.stat().st_size
    print(f'[OK] 备份 {bak} ({size/1024/1024:.1f} MB)')

    # ---------- 写库（事务 + 幂等） ----------
    try:
        cur.execute("DELETE FROM fund_flows WHERE date=? AND category='sector' AND source=?",
                    (date, SRC))
        deleted = cur.rowcount
        recs = [(date, r['code'], r['name'], r['mainNetInflow'] * 10000,
                 r['mainInflow'] * 10000, r['mainOutflow'] * 10000,
                 'sector', SRC, 0, 1.0) for r in rows]
        cur.executemany(
            "INSERT INTO fund_flows (date, code, name, net_inflow, buy_amount, sell_amount, "
            "category, source, is_estimated, confidence) VALUES (?,?,?,?,?,?,?,?,?,?)", recs)
        conn.commit()
    except Exception as e:
        conn.rollback()
        conn.close()
        print(f'[FAIL] 写库失败已回滚：{type(e).__name__}: {e}')
        sys.exit(1)

    # ---------- 写后核验 ----------
    cur.execute("SELECT COUNT(*), ROUND(SUM(net_inflow),2), ROUND(MIN(net_inflow),2), "
                "ROUND(MAX(net_inflow),2) FROM fund_flows WHERE date=? AND category='sector' "
                "AND source=?", (date, SRC))
    n, s, mn, mx = cur.fetchone()
    expect_sum = round(sum(r['mainNetInflow'] for r in rows) * 10000, 2)
    print(f'[OK] 删除旧行 {deleted} 条，插入 {n} 条')
    print(f'[OK] 合计 {s:,.0f} 元（期望 {expect_sum:,.0f}，差 {abs(s - expect_sum):,.2f}）')
    assert n == len(rows), '插入数不符'
    assert abs(s - expect_sum) < 1.0, '合计不符'
    cur.execute("SELECT MAX(date) FROM fund_flows WHERE category='sector'")
    print(f'[OK] sector 类最新日已推进为 {cur.fetchone()[0]}')
    conn.close()
    _preview(rows)
    print('[DONE] 补数完成')


def _preview(rows):
    srt = sorted(rows, key=lambda r: -r['mainNetInflow'])
    print('')
    print('净流入 TOP5（万元）:')
    for r in srt[:5]:
        print(f"  {r['name']:<12} {r['mainNetInflow']:>12,.2f}  ({r['changePct']:+.2f}%)")
    print('净流出 TOP5（万元）:')
    for r in srt[-5:]:
        print(f"  {r['name']:<12} {r['mainNetInflow']:>12,.2f}  ({r['changePct']:+.2f}%)")


if __name__ == '__main__':
    main()
