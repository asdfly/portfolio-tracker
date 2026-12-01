# -*- coding: utf-8 -*-
"""证券Ⅱ code 统一脚本的纯函数 CI 用例。

只测纯判据（pick_target_ids / overlap_dates），不碰生产库。
防误伤：必须只选证券Ⅱ + pt01801193，其他 pt 板块 / 已统一行 / 非 sector 一律不动。
"""
import importlib.util
import os
import sqlite3

import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, 'scripts', 'backfill', 'unify_securities_code.py')
_spec = importlib.util.spec_from_file_location('unify_securities_code', SCRIPT)
mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(mod)


def test_pick_only_securities_pt_code():
    rows = [
        (1, 'sector', '证券Ⅱ', 'pt01801193'),   # 目标
        (2, 'sector', '证券Ⅱ', 'pt01801193'),   # 目标
        (3, 'sector', '证券Ⅱ', '01801193'),     # 已统一
        (4, 'sector', '白酒Ⅱ', 'pt01801125'),   # 其他 pt 板块
        (5, 'etf', '证券Ⅱ', 'pt01801193'),      # 非 sector
        (6, 'sector', '证券', 'pt01801193'),    # 无 Ⅱ 后缀
    ]
    assert mod.pick_target_ids(rows) == [1, 2]


def test_pick_empty_when_already_unified():
    rows = [(3, 'sector', '证券Ⅱ', '01801193')]
    assert mod.pick_target_ids(rows) == []


def test_pick_empty_rows():
    assert mod.pick_target_ids([]) == []


def _mkconn(rows):
    conn = sqlite3.connect(':memory:')
    conn.execute(
        "CREATE TABLE fund_flows (id INTEGER PRIMARY KEY, date TEXT, "
        "category TEXT, name TEXT, code TEXT)")
    conn.executemany(
        "INSERT INTO fund_flows (id,date,category,name,code) VALUES (?,?,?,?,?)",
        rows)
    return conn


def test_overlap_dates_detects_conflict():
    conn = _mkconn([
        (1, '2026-10-30', 'sector', '证券Ⅱ', 'pt01801193'),
        (2, '2026-10-30', 'sector', '证券Ⅱ', '01801193'),  # 同日已有新码
        (3, '2026-11-30', 'sector', '证券Ⅱ', 'pt01801193'),
    ])
    assert mod.overlap_dates(conn.cursor(), [1, 3]) == ['2026-10-30']


def test_overlap_dates_none_when_clean():
    conn = _mkconn([
        (1, '2026-10-30', 'sector', '证券Ⅱ', 'pt01801193'),
        (2, '2026-11-30', 'sector', '证券Ⅱ', 'pt01801193'),
    ])
    assert mod.overlap_dates(conn.cursor(), [1, 2]) == []


def test_overlap_dates_empty_targets():
    conn = _mkconn([])
    assert mod.overlap_dates(conn.cursor(), []) == []


def test_constants():
    assert mod.NAME == '证券Ⅱ'
    assert mod.OLD_CODE == 'pt01801193'
    assert mod.NEW_CODE == '01801193'
    assert mod.CATEGORY == 'sector'
    assert mod.EXPECTED_ROWS == 32
