#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""patch_index_quotes_20261022_23.py — index_quotes 10-22/23 缺口回补（一次性补丁）。

背景：2026-10-22/23 采集整体故障 ⇒ index_quotes 仅中证2000 有行，其余 11 指数缺 2 日。
后果：gen 窗口日历（上证 close 游程去重）与 MA20/箱体序列静默漏掉这两天。
数据源：NeoData quote_and_kline MCP 探针（2026-12-01 08:57，anchor 见 INDEX_ROWS）。
锚点互证：上证 3 锚点（10-20/3735.37、10-21/3713.03、10-26/3697.52）与库值逐位一致。
口径纪律：只回补 close/change_pct/amount（量纲与库一致，元）；volume 各指数库/kline
口径不齐（上证 =kline/100，深证/创业板比值不同）⇒ 置 NULL 不回补，禁编造。
"""
import shutil
import sqlite3
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
DB = ROOT / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = ROOT / 'data' / 'backups'

# (name, code, {date: (close, change_pct, amount)})——值取自 2026-12-01 08:57 MCP kline 探针
INDEX_ROWS = {
    ('上证指数', 'sh000001'): {'2026-10-22': (3658.03, -1.48, 706095648847.8),
                                '2026-10-23': (3690.48, 0.89, 898666874902.3)},
    ('深证成指', 'sz399001'): {'2026-10-22': (11357.32, -2.96, 411537490965.5),
                                '2026-10-23': (11673.83, 2.79, 544625366559.74)},
    ('沪深300', 'sh000300'): {'2026-10-22': (4036.3, -1.84, 435084135835.0),
                               '2026-10-23': (4105.33, 1.71, 558204983057.3)},
    ('中证500', 'sh000905'): {'2026-10-22': (6655.25, -2.71, 253792966128.2),
                               '2026-10-23': (6814.44, 2.39, 336940932897.9)},
    ('中证1000', 'sh000852'): {'2026-10-22': (6578.27, -2.98, 291337337566.7),
                                '2026-10-23': (6734.55, 2.38, 377688701856.0)},
    ('创业板指', 'sz399006'): {'2026-10-22': (2576.9, -4.37, 173893527142.89),
                                '2026-10-23': (2684.1, 4.16, 230122196334.16)},
    ('科创50', 'sh000688'): {'2026-10-22': (1305.87, -2.78, 72810415054.0),
                              '2026-10-23': (1345.51, 3.04, 96902723393.7)},
    ('创业板50', 'sz399673'): {'2026-10-22': (2614.37, -4.86, 141211697862.44),
                                '2026-10-23': (2727.71, 4.34, 185314210168.61)},
    ('中证酒', 'sz399987'): {'2026-10-22': (3645.73, -1.32, 13105617612.54),
                              '2026-10-23': (3741.25, 2.62, 18912034767.73)},
    ('红利指数', 'sh000015'): {'2026-10-22': (3228.76, -1.77, 39131097297.4),
                                '2026-10-23': (3209.4, -0.6, 48909058567.2)},
    ('中证医疗', 'sz399989'): {'2026-10-22': (6433.89, -1.74, 27509815345.48),
                                '2026-10-23': (6600.14, 2.58, 31553336186.41)},
}
# 锚点：库中已有值日与 kline 逐位一致（tol 0.5 元 / 0.01 亿）——任一不符立即中止
ANCHORS = {
    ('上证指数', '2026-10-20'): 3735.3704, ('上证指数', '2026-10-21'): 3713.0277,
    ('上证指数', '2026-10-26'): 3697.5199,
    ('深证成指', '2026-10-20'): 11801.29, ('沪深300', '2026-10-20'): 4152.1076,
}


def main():
    conn = sqlite3.connect(DB)
    cur = conn.cursor()
    for (name, d), expect in ANCHORS.items():
        row = cur.execute("SELECT close FROM index_quotes WHERE name=? AND date=?",
                          (name, d)).fetchone()
        assert row and abs(row[0] - expect) < 0.5, f'锚点失败 {name} {d}: {row} vs {expect}'
    print(f'[INFO] 锚点互证 {len(ANCHORS)} 处全部通过')

    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime('%Y%m%d_%H%M%S')
    backup = BACKUP_DIR / f'portfolio_pre_index_quotes_patch_{ts}.db'
    shutil.copy2(DB, backup)
    print(f'[INFO] 备份 {backup}（{backup.stat().st_size / 1e6:.1f} MB）')

    n = 0
    for (name, code), days in INDEX_ROWS.items():
        for d, (close, chg, amount) in days.items():
            cur.execute("INSERT OR REPLACE INTO index_quotes "
                        "(date, code, name, close, change_pct, volume, amount) "
                        "VALUES (?,?,?,?,?,NULL,?)", (d, code, name, close, chg, amount))
            n += 1
    conn.commit()
    after = cur.execute("SELECT COUNT(*) FROM index_quotes WHERE date IN ('2026-10-22','2026-10-23')").fetchone()[0]
    ic = cur.execute("PRAGMA integrity_check").fetchone()[0]
    print(f'[INFO] 写入 {n} 行，10-22/23 表内共 {after} 行（含中证2000），integrity_check={ic}')
    conn.close()


if __name__ == '__main__':
    main()
