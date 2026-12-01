# -*- coding: utf-8 -*-
"""collect_sector_fund_flow_em.py — 东财板块资金流（BK 码）采集 + 缺口回填（方案 E1）。

用法:
    python scripts/backfill/collect_sector_fund_flow_em.py [--dry-run] [--lmt 40]

职责（docs/证券资金流数据解决方案_东财primary调研_2026-12-01.md 落地清单步骤 1/3）:
  1. fetch_sector_fund_flow_em(): push2his fflow daykline 按 BK 码取证券Ⅱ主力资金流
  2. collect_sector_fund_flow_em(): 缺口回填——只写 (sector, name) 无任何 source 行的日期,
     不 DELETE、不覆盖既有行（ths/neodata/westock 历史行原样保留）
  3. 写库前备份生产库到 data/backups/；写后 integrity_check + 覆盖复核

边界（E1）: 只补数据、不切主线信号。P0-1 主线读 name='证券'（排除补数源），
本脚本写 name='证券Ⅱ' source='em_bk_push2his'，不落入主线判据。
切 primary（E2）待连续 ≥5 交易日稳定供给后用户拍板。
"""

import argparse
import logging
import shutil
import sqlite3
import sys
import time
from datetime import datetime
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(PROJECT_DIR))

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
logger = logging.getLogger('collect_em_bk')

DB_PATH = PROJECT_DIR / 'data' / 'database' / 'portfolio.db'
BACKUP_DIR = PROJECT_DIR / 'data' / 'backups'


def backup_db():
    """写库前备份（项目铁律）。返回备份路径。"""
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    dst = BACKUP_DIR / ('portfolio_before_em_bk_%s.db' % stamp)
    shutil.copy2(DB_PATH, dst)
    logger.info('backup: %s', dst.name)
    return dst


def main():
    ap = argparse.ArgumentParser(description='East money BK sector fund flow gap-fill (plan E1)')
    ap.add_argument('--dry-run', action='store_true', help='fetch and report gaps only, no write')
    ap.add_argument('--lmt', type=int, default=40, help='trading days to fetch per sector')
    args = ap.parse_args()

    from src.data_sources.fund_flow import (
        EM_SECTOR_BK_MAP, fetch_sector_fund_flow_em, collect_sector_fund_flow_em)

    logger.info('sector map: %s', EM_SECTOR_BK_MAP)

    # 只读探查：先看缺口
    df = fetch_sector_fund_flow_em(lmt=args.lmt)
    if df.empty:
        logger.error('no rows fetched (network exhausted or all rows dropped) -- abort, no write')
        return 2
    conn = sqlite3.connect(DB_PATH)
    try:
        cur = conn.cursor()
        gaps = {}
        for name, grp in df.groupby('name'):
            existing = {r[0] for r in cur.execute(
                "SELECT date FROM fund_flows WHERE category='sector' AND name=?", (name,))}
            miss = sorted(set(grp['date']) - existing)
            gaps[name] = miss
            logger.info('%s: fetched=%d existing=%d missing=%d %s',
                        name, len(grp), len(existing),
                        len(miss), miss[:8])
        if args.dry_run:
            logger.info('dry-run: no write performed')
            return 0

        # 写库（备份 → 写 → integrity → 复核）
        backup_db()
        n = collect_sector_fund_flow_em(conn, lmt=args.lmt)
        conn.commit()
        ic = conn.execute('PRAGMA integrity_check').fetchone()[0]
        logger.info('written=%d integrity=%s', n, ic)
        if ic != 'ok':
            logger.error('integrity_check failed -- investigate before proceeding')
            return 3
        # 复核：逐名逐日唯一（任何 source 下同日不得多行）
        for name in EM_SECTOR_BK_MAP:
            dup = cur.execute(
                "SELECT date, COUNT(*) c FROM fund_flows WHERE category='sector' AND name=? "
                "GROUP BY date HAVING c>1", (name,)).fetchall()
            if dup:
                logger.error('%s same-date duplicates after write: %s', name, dup)
                return 4
            latest = cur.execute(
                "SELECT MAX(date) FROM fund_flows WHERE category='sector' AND name=?",
                (name,)).fetchone()[0]
            logger.info('%s coverage: latest=%s', name, latest)
        logger.info('DONE rc=0')
        return 0
    finally:
        conn.close()


if __name__ == '__main__':
    time.sleep(0)  # keep import-time side effects explicit
    sys.exit(main())
