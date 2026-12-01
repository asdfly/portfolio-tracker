#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""patch_sector_flow_securities_gap_20261016_29.py — 证券Ⅱ(01801193) 资金流缺口回补。

背景（2026-12-01 可行性检查实证）：
  ⑤ 证券信号序列 name='证券'（ths 同花顺 90 行业口径）自 2026-10-15 断采，⑤ 闸门
  （P0-1，crossday_signals.sec_signal_state + gen 显式排除 westock_mcp/neodata_mcp）
  按设计冻结——冻结是闸门行为，非缺数 bug。
  申万二级「证券Ⅱ」序列现状：10-30 westock 单日 + 11-02~11-27 neodata_mcp（11-30
  批量回填）+ 11-30 westock，唯一缺口 = 10-16~10-29 共 10 个交易日。

通道互证（三证齐全后才允许本脚本写库）：
  1. MCP 探针（mcp__neodata__fund_flow, 01801193.PT）vs 库内 neodata_mcp 行
     （11-02/11-05/06/09/10/11/12 七日）逐位一致；
  2. 缺口右边缘 10-30：探针 -1314161887.25 元 vs westock 库值 -1314161900 元
     （westock 万元精度舍入，差 12.75 元属精度内一致）；
  3. 缺口窗口 10-16~10-29 探针返回完整 10 个交易日（含 10-22/23 两个采集故障日）。

纪律：
  1. source='neodata_mcp' 显式标源；**⑤ 信号闸门仍排除本源，本回补不解冻信号**
     ——解冻属 primary 切换决策，须丹哥拍板（在册待办）；
  2. 只写缺口日：目标 (date,'证券Ⅱ') 已有行 ⇒ 跳过（westock 10-30 行不碰）；
  3. 写库前备份 data/backups/；写后逐行复核 + integrity_check；manifest 落 .neotmp；
  4. ths「证券」与 NeoData「证券Ⅱ」口径实证不同（重叠期符号一致 11/12 但量级偏差大，
     且 ths 序列含节假日冻结填充行与疑似陈值行 10-12）⇒ 两序列禁拼接 streak。
"""
import json
import os
import shutil
import sqlite3
from datetime import datetime

BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB = os.path.join(BASE, 'data', 'database', 'portfolio.db')
PROBE_JSON = os.path.join(BASE, 'data', '.neotmp', 'kline_sector_flow_securities_20261201.json')
SOURCE = 'neodata_mcp'
CODE = '01801193'
NAME = '证券Ⅱ'
ANCHOR_TOL = 0.01   # 元级容差（探针/库均两位小数）


def main():
    probe = json.load(open(PROBE_JSON, encoding='utf-8'))
    gap_rows = probe['gap_rows']
    anchors = probe['anchors_neodata_vs_db']

    # 备份
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    backup = os.path.join(BASE, 'data', 'backups', f'portfolio_pre_securities_gap_{ts}.db')
    shutil.copy2(DB, backup)
    print(f"[INFO] 备份完成: {backup} ({os.path.getsize(backup)/1e6:.1f} MB)")

    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    # 锚点互证：探针 vs 库内 neodata_mcp 行，任一失配即拒写
    anchor_fail = []
    for d, pv in anchors.items():
        row = cur.execute(
            "SELECT net_inflow FROM fund_flows WHERE category='sector' AND name=? "
            "AND date=? AND source=?", (NAME, d, SOURCE)).fetchone()
        if row is None or abs(row[0] - pv) > ANCHOR_TOL:
            anchor_fail.append((d, row[0] if row else None, pv))
    if anchor_fail:
        conn.close()
        raise SystemExit(f"[FATAL] 锚点互证失败 {len(anchor_fail)} 处: {anchor_fail}——拒写")
    print(f"[INFO] 锚点互证：{len(anchors)}/{len(anchors)} 逐位一致（vs 库内 {SOURCE} 行）")

    # 只写缺口日
    to_write, skipped = [], []
    for d in sorted(gap_rows):
        exists = cur.execute(
            "SELECT 1 FROM fund_flows WHERE category='sector' AND name=? AND date=?",
            (NAME, d)).fetchone()
        (skipped if exists else to_write).append(d)
    print(f"[INFO] 待写 {len(to_write)} 日，已有行跳过 {skipped or '无'}")

    now = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    written = 0
    for d in to_write:
        r = gap_rows[d]
        cur.execute(
            "INSERT INTO fund_flows (date, code, name, net_inflow, buy_amount, "
            "sell_amount, category, created_at, source, is_estimated, confidence) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            (d, CODE, NAME, r['main_net_inflow'], r['main_inflow'], r['main_outflow'],
             'sector', now, SOURCE, 0, 1.0))
        written += 1
    conn.commit()

    # 写后复核 + integrity
    back_rows = list(cur.execute(
        "SELECT date, net_inflow FROM fund_flows WHERE category='sector' AND name=? "
        "AND date>=? AND date<=? ORDER BY date", (NAME, '2026-10-16', '2026-10-29')))
    mismatch = [(d, v, gap_rows[d]['main_net_inflow'])
                for d, v in back_rows if abs(v - gap_rows[d]['main_net_inflow']) > ANCHOR_TOL]
    ic = cur.execute("PRAGMA integrity_check").fetchone()[0]
    full = cur.execute(
        "SELECT COUNT(*), MIN(date), MAX(date) FROM fund_flows WHERE category='sector' "
        "AND name=? AND date>='2026-09-04'", (NAME,)).fetchone()
    conn.close()
    print(f"[INFO] 写入 {written} 行；写后复核 {len(back_rows)} 行，失配 {mismatch or 0} 处")
    print(f"[INFO] 证券Ⅱ 09-04 以来 {full[0]} 行（{full[1]}~{full[2]}），integrity_check={ic}")

    manifest = {
        'run_at': now, 'sector': NAME, 'code': CODE,
        'written': written, 'skipped_existing': skipped,
        'anchors_ok': len(anchors), 'backup': backup,
        'integrity_check': ic, 'post_rows': full[0],
        'note': '⑤ 信号闸门未动；解冻须 primary 切换决策（丹哥拍板）',
    }
    mf = os.path.join(BASE, 'data', '.neotmp', 'securities_gap_backfill_manifest.json')
    with open(mf, 'w', encoding='utf-8') as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    print(f"[INFO] manifest: {mf}")
    if mismatch or ic != 'ok':
        raise SystemExit("[FATAL] 写后复核/integrity 未通过")


if __name__ == '__main__':
    main()
