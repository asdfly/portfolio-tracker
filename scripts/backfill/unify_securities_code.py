#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""unify_securities_code.py — 统一证券Ⅱ资金流的双 code 变体。

背景（2026-12-01）：
  fund_flows 中 category='sector' 的证券Ⅱ（name='证券Ⅱ'）有 32 行：
  30 行 neodata_mcp（code='01801193'）+ 2 行 westock_mcp（code='pt01801193'，
  日期 10-30 / 11-30）。同一板块两个 code 变体 ⇒ 任何按 code 聚合的查询都会
  把该板块拆成两组。

  实证：`pt` 前缀是全板块现象（124 板块的 westock 行 10-30/11-30 均为
  pt01801xxx），但本脚本**只处理证券Ⅱ**（本次授权范围）。其余板块的 pt 前缀
  保留；如需彻底统一另行拍板。

隔离机制不受影响（关键）：
  下游资金流隔离（src/data_sources/fund_flow.py 的 backfill_sector_fund_flow /
  _sector_market_trend_scaling）靠 `source IN ('westock_mcp','neodata_mcp')`
  判定，不靠 code 前缀。本脚本只改 code、不改 source，故隔离照旧。
  ⑤ 信号闸门（P0-1）读 name='证券' 且排除补数源，本脚本不解冻任何信号。

纪律：
  1. 写库前备份 data/backups/；
  2. 精确 WHERE：category='sector' AND name='证券Ⅱ' AND code='pt01801193'；
  3. 只改 code 字段，source/net_inflow/created_at 等元数据一律不碰；
  4. 守卫：若目标日期已存在 code='01801193' 行 ⇒ 拒写（防 UPDATE 后同日重复）；
  5. 写后 integrity_check + 逐行复核 + manifest 落 .neotmp；
  6. 幂等：重跑时无 pt 行 ⇒ 0 更新，安全退出。
"""
import json
import os
import shutil
import sqlite3
from datetime import datetime

BASE = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DB = os.path.join(BASE, 'data', 'database', 'portfolio.db')
NAME = '证券Ⅱ'
OLD_CODE = 'pt01801193'
NEW_CODE = '01801193'
CATEGORY = 'sector'
EXPECTED_ROWS = 32


def pick_target_ids(rows):
    """纯函数：从 [(id, category, name, code), ...] 选出需改 code 的 id。

    纪律：只选 sector 类 + 证券Ⅱ + 旧 code；其余一律不选（含其他 pt 板块、
    已统一的 01801193 行、非 sector 类、名字不含后缀的「证券」）。便于 CI
    单测防误伤。
    """
    return [rid for rid, cat, name, code in rows
            if cat == CATEGORY and name == NAME and code == OLD_CODE]


def overlap_dates(cur, target_ids):
    """返回目标行日期中已存在 NEW_CODE 行的日期（防 UPDATE 后同日重复）。"""
    if not target_ids:
        return []
    placeholders = ','.join('?' for _ in target_ids)
    rows = cur.execute(
        f"SELECT id, date FROM fund_flows WHERE id IN ({placeholders})",
        target_ids).fetchall()
    hits = []
    for _rid, d in rows:
        exists = cur.execute(
            "SELECT 1 FROM fund_flows WHERE category=? AND name=? AND code=? "
            "AND date=? LIMIT 1", (CATEGORY, NAME, NEW_CODE, d)).fetchone()
        if exists:
            hits.append(d)
    return sorted(set(hits))


def main():
    conn = sqlite3.connect(DB)
    cur = conn.cursor()

    all_rows = cur.execute(
        "SELECT id, category, name, code FROM fund_flows "
        "WHERE category=? AND (name=? OR code=?)",
        (CATEGORY, NAME, OLD_CODE)).fetchall()
    target_ids = pick_target_ids(all_rows)

    if not target_ids:
        print("[INFO] 无 pt01801193 证券Ⅱ行（已统一或幂等重跑）⇒ 0 更新，安全退出")
        conn.close()
        return

    overlaps = overlap_dates(cur, target_ids)
    if overlaps:
        conn.close()
        raise SystemExit(
            f"[FATAL] 目标日期已存在 code={NEW_CODE} 行 {overlaps}——拒写（防同日重复）")

    print(f"[INFO] 待统一 {len(target_ids)} 行:")
    for rid in target_ids:
        r = cur.execute(
            "SELECT date, code, source, net_inflow FROM fund_flows WHERE id=?",
            (rid,)).fetchone()
        print(f"        id={rid} date={r[0]} code={r[1]} source={r[2]} net={r[3]}")

    # 备份
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    backup = os.path.join(
        BASE, 'data', 'backups', f'portfolio_pre_unify_sec_code_{ts}.db')
    shutil.copy2(DB, backup)
    print(f"[INFO] 备份完成: {backup} ({os.path.getsize(backup)/1e6:.1f} MB)")

    # 精确 UPDATE：只改 code（元数据一律不碰）
    ph = ','.join('?' for _ in target_ids)
    cur.execute(
        f"UPDATE fund_flows SET code=? WHERE id IN ({ph})",
        [NEW_CODE] + target_ids)
    conn.commit()

    # 写后复核
    ic = cur.execute("PRAGMA integrity_check").fetchone()[0]
    sec_rows = cur.execute(
        "SELECT date, code, source FROM fund_flows WHERE category=? AND name=? "
        "ORDER BY date", (CATEGORY, NAME)).fetchall()
    codes = sorted({c for _d, c, _s in sec_rows})
    dup_dates = sorted(
        d for d in {d for d, _c, _s in sec_rows}
        if sum(1 for dd, _c, _s in sec_rows if dd == d) > 1)
    ok = (ic == 'ok' and len(sec_rows) == EXPECTED_ROWS
          and codes == [NEW_CODE] and not dup_dates)
    print(f"[INFO] 复核: integrity={ic}, 证券Ⅱ行数={len(sec_rows)}, "
          f"codes={codes}, 同日重复={dup_dates}, verdict={'PASS' if ok else 'FAIL'}")

    manifest = {
        'run_at': datetime.now().isoformat(timespec='seconds'),
        'scope': '证券Ⅱ only (本次授权范围；其余 123 板块 pt 前缀保留)',
        'updated_ids': target_ids,
        'old_code': OLD_CODE, 'new_code': NEW_CODE,
        'backup': os.path.basename(backup),
        'integrity_check': ic,
        'sec_row_count_after': len(sec_rows),
        'codes_after': codes,
        'duplicate_dates': dup_dates,
        'verdict': 'PASS' if ok else 'FAIL',
    }
    mdir = os.path.join(BASE, 'data', '.neotmp')
    os.makedirs(mdir, exist_ok=True)
    mpath = os.path.join(mdir, 'unify_securities_code_manifest.json')
    with open(mpath, 'w', encoding='utf-8') as f:
        json.dump(manifest, f, ensure_ascii=False, indent=2)
    print(f"[INFO] manifest: {mpath}")

    conn.close()
    if not ok:
        raise SystemExit("[FATAL] 复核未通过——见 manifest，必要时从备份恢复")


if __name__ == '__main__':
    main()
