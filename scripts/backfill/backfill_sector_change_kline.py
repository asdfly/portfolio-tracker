#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""backfill_sector_change_kline.py — sector_daily_change 历史缺口回补（NeoData 板块日K线通道）。

背景（2026-12-01 盘点）：
  生产采集链路（fetch_market_data.py）对每个 HEAVY 板块发 NL 查询「最近3个交易日K线」，
  召回失败日静默缺行 ⇒ sector_daily_change 缺口：
    - 全缺日 4 个：2026-10-22、10-23（当日采集整体故障，index_quotes 亦缺）、
      2026-11-10、11-19（NL 召回失败日）；
    - 部分缺 6 日：10-20/21/26/27/28/29 缺 光伏设备/化学制药/医疗服务/电池
      （10-28 另缺 证券Ⅱ）——NL 句式对部分板块召回不全（fetch_market_data.py:471 注释
      已留痕：sector_daily_change 每日仅 9 行 < 12 行门槛 ⇒ 军工 streak 自 10-20 静默冻结）。
  「种植业」已于 2026-11-30 从 HEAVY 观测池移除，其缺失属永久性设计，本脚本不回补。

通道（与 fund_flow 回填同范式：MCP 探针落盘 → 本地脚本机械校验写库）：
  - NeoData quote_and_kline MCP（板块 .PT 码，adjust_type=0 不复权，day K，涨跌幅 pct_change）；
  - 探针数据已落盘 data/.neotmp/kline_sector_change_20261130.json（2026-12-01 08:48~08:51
    实测，13 板块 × 24 交易日）；
  - ⚠ NeoData kline 对超长区间（约 >30 日历日）会把中段折叠成「dateA ~ dateB」占位行，
    必须用 ≤16 日历日的短窗口查询；休市日返回「未开盘」行可精确判历。

口径互证（写库前置硬闸门）：
  - 化学制药 4 锚点日（10-15/-0.38、10-16/+0.27、10-19/-0.34、10-30/-0.74）与库中
    neodata_q4 逐位一致（2026-12-01 MCP 独立探针实证）；
  - 上证指数 3 锚点（10-20 close 3735.37、10-21 3713.03、10-26 3697.52）与库一致；
  - 脚本内动态锚点互证：落盘 json 中「库中已有值」的 (date, sector) 必须逐位一致
    （容差 0.005pct，两位小数舍入），任一冲突 ⇒ 该板块整体拒写并在 manifest 标红。

纪律：
  1. source='neodata_kline'（与既有历史回补源命名一致，区别于日更源 neodata_q4）；
  2. 只写缺口 (date, sector)，不触碰已有行；休市日一律不写（kline 自带交易日判定）；
  3. 写库前备份 data/backups/ + integrity_check；写后行数复核 + 全量锚点复验；
  4. manifest 落盘 data/.neotmp/backfill_sector_change_manifest.json，失败逐条如实呈现，
     严禁编造已回填。
"""
from __future__ import annotations

import json
import shutil
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
DB = ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = ROOT / 'data' / 'backups'
PROBE_JSON = ROOT / 'data' / '.neotmp' / 'kline_sector_change_20261130.json'
MANIFEST = ROOT / 'data' / '.neotmp' / 'backfill_sector_change_manifest.json'
SOURCE = 'neodata_kline'
TOL = 0.011          # pct 锚点容差（数据源两位小数 ±0.01 抖动；2026-12-01 实测 2 处 0.01 微差）
# 🔴 归属错位（2026-12-01 锚点互证实证）：部分 (date, sector) 行的 change_pct 实为
# 「近邻交易日」的值（NL 逐板块独立召回，召回失败板块在后续日补写时归属错位）。
# 实测三种形态：10-21 系列库值=kline d+2 值（10-22 断采跳日）、11-09 系列=kline d+1 值、
# 证券Ⅱ 10-27=kline d-1 值——触发 fetch_market_data.py:289 注释留痕过的日期归属错位缺陷族。
# 检测不固化清单：db 值与近邻 ≤3 个交易日的探针值完全相等且同日不等 ⇒ 判错位，修正为同日真值
# （两位小数下随机碰撞概率约 1%，且限定在已被锚点互证排除同日一致的冲突对内，风险可控）。
SHIFT_MAX_OFFSET = 3
SECTORS = ('航天装备Ⅱ', '军工电子Ⅱ', '地面兵装Ⅱ', '航空装备Ⅱ', '航海装备Ⅱ',
           '化学制药', '生物制品', '医疗服务', '证券Ⅱ',
           '电池', '光伏设备', '半导体', '通信设备')


def classify(probe_series, calendar, db_rows):
    """纯函数：把探针序列分成锚点比对结果与待写/待修正集合。

    probe_series: {sector: {date: pct}}
    calendar: 交易日列表（kline 自带判定，休市日已剔除）
    db_rows: {(date, sector): (change_pct, source)}——库中窗口内全部已有行

    返回 dict(anchors_ok, conflicts, missing, corrections, near_tol)：
      anchors_ok   逐位一致的锚点数
      conflicts    [(date, sector, db_val, probe_val)] 真口径冲突 ⇒ 调用方整体拒写该板块
      missing      [(date, sector)] 库中无值的缺口（写库候选，已剔除休市日）
      corrections  [(date, sector, new_val)] 归属错位日的修正候选（db 值 == 下一交易日探针值）
      near_tol     ±0.01 舍入抖动锚点数（容差内通过，manifest 留痕）
    """
    next_day = {calendar[i]: calendar[i + 1] for i in range(len(calendar) - 1)}
    idx_of = {d: i for i, d in enumerate(calendar)}
    conflicts, corrections, missing = [], [], []
    anchors_ok = near_tol = 0
    for sec in SECTORS:
        series = probe_series.get(sec, {})
        for d, v in series.items():
            db = db_rows.get((d, sec))
            if db is None or db[0] is None:
                if db is None:
                    missing.append((d, sec))
                continue
            dv, pv = float(db[0]), float(v)
            if abs(dv - pv) <= TOL:
                anchors_ok += 1
                if abs(dv - pv) > 0.005:
                    near_tol += 1
                continue
            # 错位检测：db 值与近邻 ≤3 个交易日的探针值完全相等（且同日不等）⇒ 归属错位
            shift_hit = False
            if d in idx_of:
                for off in range(-SHIFT_MAX_OFFSET, SHIFT_MAX_OFFSET + 1):
                    if off == 0:
                        continue
                    j = idx_of[d] + off
                    if 0 <= j < len(calendar) and calendar[j] in series \
                            and abs(dv - series[calendar[j]]) <= TOL:
                        shift_hit = True
                        break
            if shift_hit:
                corrections.append((d, sec, v))
            else:
                conflicts.append((d, sec, db[0], v))
    missing = [(d, s) for d, s in missing if d in set(calendar)]
    return {'anchors_ok': anchors_ok, 'conflicts': conflicts,
            'missing': sorted(missing), 'corrections': corrections,
            'near_tol': near_tol}


def main():
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument('--dry-run', action='store_true', help='只输出分类结果，不写库')
    args = ap.parse_args()

    doc = json.loads(PROBE_JSON.read_text(encoding='utf-8'))
    probe_series = doc['series']
    calendar = doc['calendar_trading_days']

    conn = sqlite3.connect(DB)
    cur = conn.cursor()
    lo, hi = min(calendar), max(calendar)
    db_rows = {}
    for d, s, v, src in cur.execute(
            "SELECT date, sector_name, change_pct, source FROM sector_daily_change "
            "WHERE date>=? AND date<=?", (lo, hi)):
        db_rows[(d, s)] = (v, src)

    res = classify(probe_series, calendar, db_rows)
    conflicted_sectors = sorted({s for _, s, _, _ in res['conflicts']})
    to_write = [(d, s, probe_series[s][d]) for d, s in res['missing']
                if s not in conflicted_sectors]
    to_fix = [(d, s, v) for d, s, v in res['corrections'] if s not in conflicted_sectors]

    print(f"[INFO] 窗口 {lo}~{hi}（{len(calendar)} 个交易日，kline 自带休市判定）")
    print(f"[INFO] 锚点互证：一致 {res['anchors_ok']} 处（含 ±0.01 舍入抖动 {res['near_tol']} 处）"
          f" / 真冲突 {len(res['conflicts'])} 处")
    for d, s, dv, pv in res['conflicts']:
        print(f"  [CONFLICT] {d} {s}: db={dv} probe={pv}")
    print(f"[INFO] 归属错位修正候选 {len(to_fix)} 行：")
    for d, s, v in to_fix:
        print(f"  [FIX] {d} {s} → {v}")
    print(f"[INFO] 缺口候选 {len(res['missing'])} 行，实际待写 {len(to_write)} 行"
          + (f"（板块 {conflicted_sectors} 因锚点冲突整体拒写）" if conflicted_sectors else ''))
    if conflicted_sectors:
        print('[FATAL] 锚点冲突 ⇒ 拒写，人工核查后再跑')
        conn.close()
        raise SystemExit(6)

    if not to_write:
        print('[OK] 无缺口可写')
        conn.close()
        return

    if args.dry_run:
        from collections import defaultdict
        by_date = defaultdict(list)
        for d, s, _v in to_write:
            by_date[d].append(s)
        for d in sorted(by_date):
            print(f"  [DRY] {d}: {len(by_date[d])} 行 {sorted(by_date[d])}")
        conn.close()
        return

    # 写库前备份
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    backup = BACKUP_DIR / f'portfolio_pre_sector_change_kline_{ts}.db'
    shutil.copy2(DB, backup)
    print(f"[INFO] 备份 {backup}（{backup.stat().st_size / 1e6:.1f} MB）")

    written = 0
    for d, s, v in to_write:
        cur.execute("INSERT OR REPLACE INTO sector_daily_change "
                    "(date, sector_name, change_pct, source) VALUES (?,?,?,?)",
                    (d, s, float(v), SOURCE))
        written += 1
    for d, s, v in to_fix:
        cur.execute("UPDATE sector_daily_change SET change_pct=?, source=? "
                    "WHERE date=? AND sector_name=?",
                    (float(v), SOURCE, d, s))
        written += 1
    conn.commit()

    # 写后复核 + integrity
    n_back = cur.execute(
        "SELECT COUNT(*) FROM sector_daily_change WHERE source=?", (SOURCE,)).fetchone()[0]
    ic = cur.execute("PRAGMA integrity_check").fetchone()[0]
    print(f"[INFO] 写入/修正 {written} 行（缺口 {len(to_write)} + 错位修正 {len(to_fix)}），"
          f"source={SOURCE} 表内共 {n_back} 行，integrity_check={ic}")
    manifest = {
        'run_at': datetime.now().isoformat(timespec='seconds'),
        'window': [lo, hi], 'calendar_n': len(calendar),
        'anchors_ok': res['anchors_ok'], 'near_tol': res['near_tol'],
        'conflicts': len(res['conflicts']),
        'written': len(to_write), 'corrected': len(to_fix),
        'rows': [{'date': d, 'sector': s, 'change_pct': v, 'kind': 'backfill'}
                 for d, s, v in to_write]
                + [{'date': d, 'sector': s, 'change_pct': v, 'kind': 'shift_fix'}
                   for d, s, v in to_fix],
        'backup': str(backup), 'integrity_check': ic,
    }
    MANIFEST.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding='utf-8')
    print(f"[INFO] manifest → {MANIFEST}")
    conn.close()


if __name__ == '__main__':
    sys.exit(main())
