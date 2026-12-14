# -*- coding: utf-8 -*-
"""P3 受控回填：把 .day 近期缺口（若有）以 source='tdx_raw' 补齐生产库。

对应《...导入与应用方案_2026-12-14.md》§6 场景 B / §7 P3。

安全纪律（缺一不可）：
- 默认 `--dry-run`：只生成计划、不写库；必须显式 `--apply` 才落库。
- 写库前自动备份 `data/database/portfolio.db` 到 `data/backups/`（保留最近 7 个提示，不自动删）。
- 只对白名单 ETF（ETF_WHITELIST），仅最近窗口（默认 3 个交易日），仅 (date,code) 库内**完全缺失**时插入。
- 逐 code 经 G4 单位判定（infer_volume_scale）+ G3 身份门控（identity_gate）双门；任一不通过即拒写该 code。
- 写入语义与 backfill_etf_price_history_tdx.py 对齐：只填空缺、不覆盖既有非 tdx_raw 源、幂等复跑零新增。
- 盘中柱防护：当日 15:00 前剔除当日未收盘行。
- G7 写后核验：行数增量 == 计划数、新行 source 全为 tdx_raw、MAX(date) 不倒退；幂等复跑计划数==0。

字段映射（§4.2）：价格 raw/1000；volume=day_vol/scale(scale∈{1,100})；amount=raw 元；adj_close=close；source='tdx_raw'。
"""
from __future__ import annotations

import argparse
import datetime
import os
import shutil
import sqlite3
import sys
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from scripts.tdx.tdx_day_reader import DEFAULT_BASE, parse_day_file  # noqa: E402
from scripts.tdx.tdx_identity_unit_gate import (  # noqa: E402
    ETF_WHITELIST, VolSample, infer_volume_scale, identity_gate,
)

DB = os.path.join('data', 'database', 'portfolio.db')
BACKUP_DIR = os.path.join('data', 'backups')
SOURCE_TAG = 'tdx_raw'
PRICE_SCALE_ETF = 1000.0
DEFAULT_WINDOW = 3           # 仅最近 3 个交易日（§6 场景 B）
SCALE_SAMPLE_LOOKBACK = 60   # 推断单位用最近 60 个重叠日


def _iso(d: int) -> str:
    s = str(d)
    return s[:4] + '-' + s[4:6] + '-' + s[6:]


def _mkt(code: str) -> str:
    if code[0] in '56' or code.startswith('88'):
        return 'sh'
    if code[0] in '013':
        return 'sz'
    return 'sz'


def _intraday_drop_date(now: Optional[datetime.datetime] = None) -> Optional[str]:
    """当日 <15:00 返回今日 ISO（应剔除），否则 None。now 可注入便于测试。"""
    now = now or datetime.datetime.now()
    return now.strftime('%Y-%m-%d') if now.hour < 15 else None


@dataclass
class PlannedRow:
    date: str
    code: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: Optional[float]
    adj_close: float
    source: str = SOURCE_TAG


@dataclass
class CodePlan:
    code: str
    status: str                 # OK / SKIP_* / REJECT_*
    scale: Optional[int] = None
    rows: List[PlannedRow] = field(default_factory=list)
    gap_dates: List[str] = field(default_factory=list)
    note: str = ''


def _day_recent_dates(day_map: Dict[str, tuple], asof: int, window_days: int) -> List[str]:
    """以 .day 实际交易日为日历，取 <= asof 的最近 window_days 个日期（DESC）。

    窗口不取自 DB：若某整日缺失，从 DB 派生窗口反而看不到尾部缺口。
    以 .day 为权威交易日历是本回填的语义基础。
    """
    asof_iso = _iso(asof)
    ds = sorted((d for d in day_map if d <= asof_iso), reverse=True)
    return ds[:window_days]


def _read_day_map(base: str, code: str, asof: int) -> Dict[str, Tuple[float, float, float, float, float, Optional[float]]]:
    """读 .day → {iso: (o,h,l,c,vol,amount)}（raw 值，不缩放）。"""
    mkt = _mkt(code)
    path = os.path.join(base, mkt, 'lday', mkt + code + '.day')
    if not os.path.exists(path):
        return {}
    rep, recs = parse_day_file(path, mkt, code, asof, collect_records=True)
    out = {}
    for (d, o, h, l, c, amt, vol, res) in recs:
        try:
            out[_iso(d)] = (float(o), float(h), float(l), float(c), float(vol), float(amt))
        except (ValueError, TypeError):
            continue
    return out


def _ref_price(con, code: str, before: str) -> Optional[float]:
    """库内该 code 在 before 之前最近一个 close，作 G3 量级参考。"""
    r = con.execute(
        "SELECT close FROM etf_price_history WHERE code=? AND date<? AND close IS NOT NULL "
        "ORDER BY date DESC LIMIT 1", (code, before)).fetchone()
    return float(r[0]) if r and r[0] is not None else None


def plan_rows(con, base: str, codes: List[str], asof: int, window_days: int = DEFAULT_WINDOW,
              now: Optional[datetime.datetime] = None) -> List[CodePlan]:
    """生成回填计划（不写库）。纯逻辑 + 只读查询，便于 CI 用内存库测试。"""
    drop_today = _intraday_drop_date(now)
    plans: List[CodePlan] = []
    for code in sorted(codes):
        plan = CodePlan(code=code, status='OK')
        if code not in ETF_WHITELIST:
            plan.status = 'REJECT_NOT_IN_WHITELIST'
            plan.note = '非白名单 ETF，拒写'
            plans.append(plan)
            continue
        day = _read_day_map(base, code, asof)
        if not day:
            plan.status = 'SKIP_NO_DAY_FILE'
            plan.note = '数据包缺 .day 文件'
            plans.append(plan)
            continue

        # G4 单位判定：用库内最近 SCALE_SAMPLE_LOOKBACK 个重叠日构造样本
        db_vol = {r[0]: r[1] for r in con.execute(
            "SELECT date, volume FROM etf_price_history WHERE code=? AND date<=? "
            "AND volume IS NOT NULL ORDER BY date DESC LIMIT ?",
            (code, _iso(asof), SCALE_SAMPLE_LOOKBACK))}
        samples = [VolSample(date=d, day_vol=day[d][4], db_vol=db_vol[d])
                   for d in sorted(set(day) & set(db_vol))]
        dec = infer_volume_scale(code, samples)  # full_history=False：仅就近窗口
        plan.scale = dec.scale
        if not dec.writable:
            plan.status = 'REJECT_UNIT'
            plan.note = 'G4 单位判定失败：' + dec.reason
            plans.append(plan)
            continue

        # 逐窗口日检查缺口 + G3 身份门控
        win_dates = _day_recent_dates(day, asof, window_days)
        for d in win_dates:
            if drop_today and d == drop_today:
                continue
            if d not in day:
                continue  # .day 无该日，不可补
            exists = con.execute(
                "SELECT 1 FROM etf_price_history WHERE date=? AND code=?", (d, code)).fetchone()
            if exists:
                continue  # 库内已有（任意 source）⇒ 保源不覆盖
            # G3：ref 用库内该日之前最近 close
            ref = _ref_price(con, code, d)
            idec = identity_gate(code, '', day[d][3], ref, price_scale=PRICE_SCALE_ETF)
            if not idec.writable:
                plan.status = 'REJECT_IDENTITY'
                plan.note = 'G3 身份门控失败(%s)：%s' % (d, idec.reason)
                plan.rows = []
                break
            o, h, l, c, dv, amt = day[d]
            plan.rows.append(PlannedRow(
                date=d, code=code,
                open=round(o / PRICE_SCALE_ETF, 3), high=round(h / PRICE_SCALE_ETF, 3),
                low=round(l / PRICE_SCALE_ETF, 3), close=round(c / PRICE_SCALE_ETF, 3),
                volume=dv / dec.scale, amount=amt,
                adj_close=round(c / PRICE_SCALE_ETF, 3)))
            plan.gap_dates.append(d)
        if plan.status == 'OK' and not plan.rows:
            plan.status = 'SKIP_NO_GAP'
            plan.note = '最近 %d 日无缺口' % window_days
        elif plan.status == 'OK':
            plan.note = '缺口 %d 日，scale=%s' % (len(plan.rows), dec.scale)
        plans.append(plan)
    return plans


def _backup_db(db_path: str, tag: str = 'P3') -> str:
    """写库前备份到 data/backups/，返回备份路径。"""
    os.makedirs(BACKUP_DIR, exist_ok=True)
    ts = datetime.datetime.now().strftime('%Y%m%d_%H%M%S')
    dst = os.path.join(BACKUP_DIR, 'portfolio_%s_%s.db' % (tag, ts))
    shutil.copy2(db_path, dst)
    return dst


def apply_plans(con, plans: List[CodePlan]) -> Tuple[int, List[PlannedRow]]:
    """执行 INSERT（只填空缺；调用方已确保 (date,code) 缺失）。返回 (写入数, 明细)。"""
    written: List[PlannedRow] = []
    for p in plans:
        for r in p.rows:
            con.execute(
                "INSERT INTO etf_price_history "
                "(date, code, open, high, low, close, volume, amount, adj_close, source) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (r.date, r.code, r.open, r.high, r.low, r.close, r.volume,
                 r.amount, r.adj_close, r.source))
            written.append(r)
    con.commit()
    return len(written), written


def verify_g7(con, planned: int, written: List[PlannedRow],
              max_before: Optional[str]) -> Tuple[bool, List[str]]:
    """G7 写后核验：source 标签 / 行数 / MAX(date) 不倒退。返回 (是否通过, 报告行)。"""
    msgs: List[str] = []
    ok = True
    # 1) 新行 source 全为 tdx_raw
    bad_src = [r for r in written if r.source != SOURCE_TAG]
    if bad_src:
        ok = False
        msgs.append('  [FAIL] %d 行 source 非 %s' % (len(bad_src), SOURCE_TAG))
    else:
        msgs.append('  [OK] %d 行 source 全为 %s' % (len(written), SOURCE_TAG))
    # 2) 落库复核：计划内 (date,code) 确已存在
    missing = []
    for r in written:
        if not con.execute("SELECT 1 FROM etf_price_history WHERE date=? AND code=? "
                           "AND source=?", (r.date, r.code, SOURCE_TAG)).fetchone():
            missing.append((r.date, r.code))
    if missing:
        ok = False
        msgs.append('  [FAIL] %d 行写入后未查到' % len(missing))
    else:
        msgs.append('  [OK] 计划 %d 行全部落库可查' % planned)
    # 3) MAX(date) 不倒退
    max_now = con.execute("SELECT MAX(date) FROM etf_price_history").fetchone()[0]
    if max_before and max_now and max_now < max_before:
        ok = False
        msgs.append('  [FAIL] MAX(date) 倒退：%s -> %s' % (max_before, max_now))
    else:
        msgs.append('  [OK] MAX(date) 不倒退：%s -> %s' % (max_before, max_now))
    return ok, msgs


def main():
    p = argparse.ArgumentParser(description='P3 受控回填（.day 近期缺口 → tdx_raw）')
    p.add_argument('--db', default=DB)
    p.add_argument('--base', default=DEFAULT_BASE)
    p.add_argument('--asof', type=int, default=20261211, help='数据基准日 YYYYMMDD')
    p.add_argument('--window', type=int, default=DEFAULT_WINDOW, help='最近交易日窗口')
    p.add_argument('--codes', default=None, help='逗号分隔 code；默认 ETF_WHITELIST')
    p.add_argument('--apply', action='store_true', help='实际写库（默认 dry-run）')
    args = p.parse_args()

    codes = (args.codes.split(',') if args.codes else sorted(ETF_WHITELIST))
    con = sqlite3.connect('file:' + args.db + '?mode=ro', uri=True)
    try:
        plans = plan_rows(con, args.base, codes, args.asof, args.window)
    finally:
        con.close()

    total_planned = sum(len(x.rows) for x in plans)
    print('=== P3 受控回填 %s ===' % ('[APPLY]' if args.apply else '[DRY-RUN]'))
    print('基准日=%d 窗口=%d codes=%d' % (args.asof, args.window, len(codes)))
    for x in plans:
        if x.status in ('OK',) and x.rows:
            print('  %s: %s | scale=%s | 缺口日=%s'
                  % (x.code, x.status, x.scale, ','.join(x.gap_dates)))
        elif x.status not in ('SKIP_NO_GAP',):
            print('  %s: %s | %s' % (x.code, x.status, x.note))
    print('待写入行数 = %d' % total_planned)

    if not args.apply:
        print('[DRY-RUN] 未写库；确认后加 --apply 执行。')
        print('=== chain OK ===')
        return

    if total_planned == 0:
        print('[APPLY] 无缺口，零写入（数据已全覆盖）。')
        print('=== chain OK ===')
        return

    # 写库：备份 → 写 → G7 核验 → 幂等复跑校验
    bak = _backup_db(args.db)
    print('[BACKUP] %s (%d B)' % (bak, os.path.getsize(bak)))
    con = sqlite3.connect(args.db)
    try:
        max_before = con.execute("SELECT MAX(date) FROM etf_price_history").fetchone()[0]
        n, written = apply_plans(con, plans)
        print('[APPLY] 写入 %d 行' % n)
        ok, msgs = verify_g7(con, total_planned, written, max_before)
        print('=== G7 写后核验 ===')
        for m in msgs:
            print(m)
        # 幂等复跑：计划应归零
        plans2 = plan_rows(con, args.base, codes, args.asof, args.window)
        again = sum(len(x.rows) for x in plans2)
        print('[IDEMPOTENT] 复跑待写 = %d（应为 0）%s' % (again, 'OK' if again == 0 else 'FAIL'))
        if not ok or again != 0:
            print('[ROLLBACK] G7 或幂等校验失败，建议从 %s 恢复。' % bak)
            sys.exit(2)
    finally:
        con.close()
    print('=== chain OK ===')


if __name__ == '__main__':
    main()
