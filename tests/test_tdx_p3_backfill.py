# -*- coding: utf-8 -*-
"""P3 受控回填 CI 测试（内存库 + 合成 .day，不依赖生产库/C 盘大包）。

覆盖：
- plan_rows：零缺口 → SKIP_NO_GAP；尾部缺口 → 正确缩放的行（raw/1000、vol/scale）；
  已有任意 source → 保源不覆盖；非白名单 → REJECT_NOT_IN_WHITELIST；
  单位不可判定 → REJECT_UNIT；身份量级不符 → REJECT_IDENTITY；盘中柱剔除。
- apply_plans + verify_g7：写入行 source=tdx_raw；G7 通过；幂等复跑零新增。

夹具口径：510300 约 4.0 元 ⇒ .day raw 约 4000（/1000=4.0）；day_vol/db_vol=100。
"""
import sqlite3
import sys
from datetime import datetime
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.tdx.run_p3_backfill import (  # noqa: E402
    plan_rows, apply_plans, verify_g7, _intraday_drop_date, SOURCE_TAG,
    PRICE_SCALE_ETF, PlannedRow,
)
from scripts.tdx.tdx_day_reader import RECORD  # noqa: E402


SCHEMA = """
CREATE TABLE etf_price_history (
    date TEXT, code TEXT, open REAL, high REAL, low REAL, close REAL,
    volume REAL, amount REAL, adj_close REAL, source TEXT,
    PRIMARY KEY (date, code)
)
"""

ASOF = 20261211
D1, D2, D3 = '2026-12-11', '2026-12-10', '2026-12-09'  # D1=最新, D3=最早
NOW_CLOSED = datetime(2026, 12, 14, 16, 0)

# 标准 .day 三行：close≈4.0 元 → raw≈4000；day_vol=1,000,000 股，db=10,000 手 ⇒ ratio=100
DAY_ROWS = [
    (20261209, 4000, 4100, 3900, 4000, 1e8, 1000000),
    (20261210, 4000, 4100, 3900, 4000, 1e8, 1000000),
    (20261211, 4067, 4100, 3900, 4067, 1e8, 1000000),
]


def _make_db():
    con = sqlite3.connect(':memory:')
    con.execute(SCHEMA)
    return con


def _write_day(base, code, rows):
    """rows: [(date_int,o,h,l,c,amt,vol)]，市场按 code 首字判定。"""
    mkt = 'sh' if code[0] in '56' else 'sz'
    d = Path(base) / mkt / 'lday'
    d.mkdir(parents=True, exist_ok=True)
    recs = [RECORD.pack(dt, o, h, l, c, amt, vol, 0) for (dt, o, h, l, c, amt, vol) in rows]
    (d / (mkt + code + '.day')).write_bytes(b''.join(recs))
    return str(base)


def _seed_db(con, code, date, close, volume, source='akshare_sina'):
    con.execute(
        "INSERT INTO etf_price_history (date,code,open,high,low,close,volume,amount,adj_close,source)"
        " VALUES (?,?,?,?,?,?,?,?,?,?)",
        (date, code, close, close, close, close, volume, None, close, source))
    con.commit()


class TestPlanRows:
    def test_no_gap_skips(self, tmp_path):
        con = _make_db()
        for d in (D1, D2, D3):
            _seed_db(con, '510300', d, 4.0, 10000.0)
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        assert plans[0].status == 'SKIP_NO_GAP'
        assert plans[0].rows == []
        con.close()

    def test_tail_gap_plans_correct_scaled_row(self, tmp_path):
        con = _make_db()
        # 尾部缺口：缺最新日 D1；D2/D3 在库作 ref + 单位样本
        _seed_db(con, '510300', D2, 4.0, 10000.0)
        _seed_db(con, '510300', D3, 4.0, 10000.0)
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        p = plans[0]
        assert p.status == 'OK'
        assert p.scale == 100
        assert p.gap_dates == [D1]
        assert len(p.rows) == 1
        row = p.rows[0]
        assert row.date == D1
        assert row.close == pytest.approx(4067 / PRICE_SCALE_ETF)   # raw/1000 = 4.067
        assert row.volume == pytest.approx(1000000 / 100)            # day_vol/scale = 10000 手
        assert row.source == SOURCE_TAG
        con.close()

    def test_existing_any_source_preserved(self, tmp_path):
        con = _make_db()
        for d in (D1, D2, D3):
            _seed_db(con, '510300', d, 4.0, 10000.0, source='westock_mcp')
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        assert plans[0].status == 'SKIP_NO_GAP'
        assert plans[0].rows == []
        con.close()

    def test_non_whitelist_rejected(self, tmp_path):
        con = _make_db()
        plans = plan_rows(con, str(tmp_path), ['001323'], ASOF, window_days=3)
        assert plans[0].status == 'REJECT_NOT_IN_WHITELIST'
        assert plans[0].rows == []
        con.close()

    def test_unit_indeterminable_rejected(self, tmp_path):
        con = _make_db()
        # 库内 volume 全 NULL ⇒ 无重叠样本 ⇒ G4 拒（在缺口循环前即返回）
        con.execute(
            "INSERT INTO etf_price_history (date,code,open,high,low,close,volume,amount,adj_close,source)"
            " VALUES (?,?,?,?,?,?,?,?,?,?)",
            (D2, '510300', 4.0, 4.0, 4.0, 4.0, None, None, 4.0, 'akshare_sina'))
        con.commit()
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        assert plans[0].status == 'REJECT_UNIT'
        con.close()

    def test_identity_mismatch_rejected(self, tmp_path):
        con = _make_db()
        # 库价 4.0；缺口日 D1 raw=16810 ⇒ /1000=16.81 偏离 >20% ⇒ G3 拒
        _seed_db(con, '510300', D2, 4.0, 10000.0)
        _seed_db(con, '510300', D3, 4.0, 10000.0)
        _write_day(str(tmp_path), '510300', [
            (20261209, 4000, 4100, 3900, 4000, 1e8, 1000000),
            (20261210, 4000, 4100, 3900, 4000, 1e8, 1000000),
            (20261211, 16810, 17000, 16000, 16810, 1e8, 1000000),  # 量级不符
        ])
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        assert plans[0].status == 'REJECT_IDENTITY'
        con.close()

    def test_intraday_drop(self):
        assert _intraday_drop_date(datetime(2026, 12, 14, 10, 0)) == '2026-12-14'
        assert _intraday_drop_date(datetime(2026, 12, 14, 15, 0)) is None
        assert _intraday_drop_date(datetime(2026, 12, 14, 16, 30)) is None

    def test_intraday_today_skipped_in_plan(self, tmp_path):
        con = _make_db()
        # D2/D3 在库、D1 缺；today=12-11 且 <15:00 ⇒ D1 盘中柱被剔除 ⇒ 无缺口
        _seed_db(con, '510300', D2, 4.0, 10000.0)
        _seed_db(con, '510300', D3, 4.0, 10000.0)
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3,
                          now=datetime(2026, 12, 11, 10, 0))
        assert plans[0].gap_dates == []
        assert plans[0].status == 'SKIP_NO_GAP'
        con.close()


class TestApplyAndVerify:
    def test_apply_writes_and_idempotent(self, tmp_path):
        con = _make_db()
        _seed_db(con, '510300', D2, 4.0, 10000.0)
        _seed_db(con, '510300', D3, 4.0, 10000.0)
        _write_day(str(tmp_path), '510300', DAY_ROWS)
        plans = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        max_before = con.execute("SELECT MAX(date) FROM etf_price_history").fetchone()[0]
        n, written = apply_plans(con, plans)
        assert n == 1
        ok, _ = verify_g7(con, n, written, max_before)
        assert ok is True
        row = con.execute(
            "SELECT source, close, volume FROM etf_price_history WHERE date=? AND code=?",
            (D1, '510300')).fetchone()
        assert row[0] == SOURCE_TAG
        assert row[1] == pytest.approx(4.067)
        assert row[2] == pytest.approx(10000.0)
        # 幂等复跑
        plans2 = plan_rows(con, str(tmp_path), ['510300'], ASOF, window_days=3, now=NOW_CLOSED)
        assert sum(len(x.rows) for x in plans2) == 0
        con.close()

    def test_verify_detects_wrong_source(self):
        con = _make_db()
        _seed_db(con, '510300', D1, 4.0, 10000.0, source='akshare_sina')
        fake = [PlannedRow(date=D1, code='510300', open=4.0, high=4.0, low=4.0,
                           close=4.0, volume=1.0, amount=None, adj_close=4.0,
                           source='wrong_src')]
        ok, _ = verify_g7(con, 1, fake, D1)
        assert ok is False
        con.close()
