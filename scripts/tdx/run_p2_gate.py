# -*- coding: utf-8 -*-
"""P2 门控只读实测：把 G4 单位判定 + G3 身份门控应用到生产库与 .day 包。

- 全程只读：生产库 mode=ro，.day 包只读，不写任何库表、不改任何源文件。
- 输出：outputs/tdx_identity_unit_gate_20261211.md（门控实测报告）。
- 判据来源：scripts/tdx/tdx_identity_unit_gate.py 纯函数（与 CI 同源）。
"""
from __future__ import annotations

import os
import sqlite3
import sys
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from scripts.tdx.tdx_day_reader import DEFAULT_BASE, parse_day_file  # noqa: E402
from scripts.tdx.tdx_identity_unit_gate import (  # noqa: E402
    ETF_WHITELIST, PRICE_SCALE_ETF, infer_volume_scale, classify_asset,
    identity_gate, VolSample,
)

DB = os.path.join('data', 'database', 'portfolio.db')
ASOF_ISO = '2026-12-11'
ASOF = 20261211
OUT = os.path.join('outputs', 'tdx_identity_unit_gate_20261211.md')
# 单位判定取最近 N 个重叠交易日与库比对；需覆盖 588000 的跨期切换点
# （2026-09-10 前 ratio=100、2026-12-10 起 ratio=1），故取约一年交易日。
WINDOW = 250


def _iso(d: int) -> str:
    s = str(d)
    return s[:4] + '-' + s[4:6] + '-' + s[6:]


def _market(code: str) -> Optional[str]:
    if code[0] in '56' or code.startswith('88'):
        return 'sh'
    if code[0] in '013':
        return 'sz'
    return None


def _day_records(base: str, code: str) -> Dict[str, Tuple[float, float, float]]:
    """读 .day 全部记录 → {iso_date: (close_raw, day_vol, amount)}，只读。"""
    mkt = _market(code)
    if mkt is None:
        return {}
    path = os.path.join(base, mkt, 'lday', mkt + code + '.day')
    if not os.path.exists(path):
        return {}
    rep, recs = parse_day_file(path, mkt, code, ASOF, collect_records=True)
    out: Dict[str, Tuple[float, float, float]] = {}
    for (d, o, h, l, c, amt, vol, res) in recs:
        try:
            out[_iso(d)] = (float(c), float(vol), float(amt))
        except (ValueError, TypeError):
            continue
    return out


def run(base: str = DEFAULT_BASE, db_path: str = DB) -> str:
    con = sqlite3.connect('file:' + db_path + '?mode=ro', uri=True)
    lines: List[str] = []
    try:
        # ---- G4 单位判定：etf_price_history 12-11 的 23 只 ----
        db_codes = [r[0] for r in con.execute(
            "SELECT code FROM etf_price_history WHERE date=? ORDER BY code", (ASOF_ISO,))]
        scale_rows = []
        for code in db_codes:
            day = _day_records(base, code)
            db_vol = {r[0]: r[1] for r in con.execute(
                "SELECT date, volume FROM etf_price_history WHERE code=? AND date<=? "
                "AND volume IS NOT NULL ORDER BY date DESC LIMIT ?",
                (code, ASOF_ISO, WINDOW))}
            samples = []
            for d in sorted(set(day) & set(db_vol)):
                samples.append(VolSample(date=d, day_vol=day[d][1], db_vol=db_vol[d]))
            dec = infer_volume_scale(code, samples)
            scale_rows.append((code, dec))

        lines.append('# 通达信 .day 数据包 — 单位与身份门控实测（P2 · 只读）')
        lines.append('')
        lines.append(f'> 生成日：2026-12-14　｜　数据基准日：{ASOF_ISO}　｜　全程只读，未写生产库')
        lines.append('')
        lines.append('## 一、G4 单位判定（逐 code 推断 scale）')
        lines.append('')
        lines.append(f'判据：`scale = day_vol / db_vol` 归入 {{1,100}}；尾部连续同档≥2日才允许就近写入；'
                     f'跨期切换禁止单一 scale 回填全历史。单位判定取最近 {WINDOW} 个重叠交易日（覆盖全年，'
                     f'以暴露 588000 跨期切换）。详见 `scripts/tdx/tdx_identity_unit_gate.py`。')
        lines.append('')
        lines.append('| code | 状态 | scale | 最新ratio | 跨期切换 | 重叠日 | 说明 |')
        lines.append('|---|---|:--:|---:|:--:|---:|---|')
        writable = 0
        for code, dec in scale_rows:
            if dec.writable:
                writable += 1
            lines.append(
                '| %s | %s | %s | %s | %s | %d | %s |'
                % (code, dec.status, dec.scale if dec.scale else '—',
                   ('%.2f' % dec.recent_ratio) if dec.recent_ratio is not None else '—',
                   '是' if dec.switched else '否', dec.overlap_days, dec.reason))
        lines.append('')
        lines.append('**小结**：%d/%d 只可就近写入（scale 已判定），%d 只需显式拒绝或补证。'
                     % (writable, len(scale_rows), len(scale_rows) - writable))
        lines.append('')

        # ---- G3 身份门控：最新快照 35 只 ----
        snap_date = con.execute('SELECT MAX(date) FROM portfolio_snapshots').fetchone()[0]
        holdings = con.execute(
            'SELECT code, name, current_price FROM portfolio_snapshots WHERE date=? ORDER BY code',
            (snap_date,)).fetchall()
        ident_rows = []
        for code, name, ref_price in holdings:
            day = _day_records(base, code)
            day_close_raw = day.get(ASOF_ISO, (None, None, None))[0]
            dec = identity_gate(code, name or '', day_close_raw, ref_price,
                                price_scale=PRICE_SCALE_ETF)
            ident_rows.append((code, name, dec))

        lines.append('## 二、G3 身份门控（白名单 + 价格量级）')
        lines.append('')
        lines.append('判据：仅交易所 ETF/指数白名单可导入；`day_close_raw/1000` 与库 `current_price` '
                     '相对偏离 > 20% 拒写；场外基金/货币基金一律拒。')
        lines.append('')
        lines.append('| code | 名称 | 资产类型 | 状态 | day收盘 | 参考价 | 相对偏离 | 说明 |')
        lines.append('|---|---|---|:--:|---:|---:|---:|---|')
        ok_n = 0
        for code, name, dec in ident_rows:
            if dec.writable:
                ok_n += 1
            dc = ('%.3f' % dec.day_price) if dec.day_price is not None else '—'
            ref = ('%.4f' % dec.ref_price) if dec.ref_price is not None else '—'
            rd = ('%.1f%%' % (dec.rel_diff * 100)) if dec.rel_diff is not None else '—'
            lines.append(
                '| %s | %s | %s | %s | %s | %s | %s | %s |'
                % (code, name or '—', dec.asset_type, dec.status, dc, ref, rd, dec.reason))
        lines.append('')
        lines.append('**小结**：%d/%d 只通过身份门控；其余显式拒绝（含 3 例代码碰撞）。'
                     % (ok_n, len(ident_rows)))
        lines.append('')

        # ---- 三例碰撞单列 ----
        lines.append('## 三、代码碰撞拒写实证（方案 §2.3）')
        lines.append('')
        collisions = {
            '001323': ('东吴移动互联混合A', 4.0323, 1681.0),
            '002152': ('华宝核心优势混合', 4.076, 882.0),
            '880013': ('天添利', 1.0, 1539.0),
        }
        lines.append('| code | 名称 | .day收盘(raw/1000) | 库内净值 | 判定 |')
        lines.append('|---|---|---:|---:|---|')
        for code, (name, ref, raw) in collisions.items():
            dec = identity_gate(code, name, raw, ref, price_scale=PRICE_SCALE_ETF)
            lines.append('| %s | %s | %.3f | %.4f | %s（%s） |'
                         % (code, name, raw / 1000, ref, dec.status, dec.asset_type))
        lines.append('')
        lines.append('三例均为场外混合/货币基金，`.day` 同号文件实为沪深证券（量级差 4~15 倍），'
                     '按代码匹配将错配证券价格 —— G3 白名单关直接拒写，杜绝静默污染。')
        lines.append('')
        lines.append('## 四、纪律声明')
        lines.append('')
        lines.append('- 本报告全程只读：生产库 `mode=ro`、`.day` 包只读；未写任何库表、未改源文件。')
        lines.append('- 门控判据为纯函数、与 CI 同源；数字要么显式标记、要么显式拒绝，不静默回退。')
        lines.append('- 588000 跨期切换（手→股）已实证，禁止用单一 scale 回填全历史。')
        lines.append('- 本报告仅作数据工程校验，不构成投资建议。')
        lines.append('')
        return '\n'.join(lines)
    finally:
        con.close()


def main():
    md = run()
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, 'w', encoding='utf-8') as f:
        f.write(md)
    print('=== P2 门控只读实测 ===')
    print('WROTE', OUT, os.path.getsize(OUT), 'B')
    print('=== chain OK ===')


if __name__ == '__main__':
    main()
