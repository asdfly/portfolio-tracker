#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""回归：akshare 双源归一化到 etf_fundamental 的「股」口径（em 手 -> 股，sina 股不变）。"""
from __future__ import annotations

import importlib.util
import os
import sys
import types

import pandas as pd
import pytest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(ROOT, "scripts", "backfill", "backfill_etf_fundamental_akshare.py")


def _load_module():
    spec = importlib.util.spec_from_file_location("backfill_etf_fundamental_akshare", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_em_volume_lots_converted_to_shares(monkeypatch):
    mod = _load_module()
    ak = types.SimpleNamespace(
        fund_etf_hist_em=lambda **kwargs: pd.DataFrame([
            {"日期": "2026-12-23", "收盘": 4.293, "成交量": 93585.0,
             "成交额": 40316768.1, "换手率": 1.57},
        ]),
        fund_etf_hist_sina=lambda **kwargs: pytest.fail("em 成功时不应调用 sina"),
    )
    monkeypatch.setitem(sys.modules, "akshare", ak)

    rows = mod.fetch_one_akshare("159300", days=2)
    assert len(rows) == 1
    assert rows[0]["src"] == mod.SOURCE_EM
    assert rows[0]["volume"] == 9358500.0
    assert abs(rows[0]["amount"] / rows[0]["price"] / rows[0]["volume"] - 1.0) < 0.05
    assert rows[0]["turnover_rate"] == 1.57


def test_sina_volume_kept_as_shares(monkeypatch):
    mod = _load_module()
    ak = types.SimpleNamespace(
        fund_etf_hist_em=lambda **kwargs: (_ for _ in ()).throw(RuntimeError("em RST")),
        fund_etf_hist_sina=lambda **kwargs: pd.DataFrame([
            {"date": "2026-12-23", "close": 4.293, "volume": 9358500.0,
             "amount": 40316768.1},
        ]),
    )
    monkeypatch.setitem(sys.modules, "akshare", ak)

    rows = mod.fetch_one_akshare("159300", days=2)
    assert len(rows) == 1
    assert rows[0]["src"] == mod.SOURCE_SINA
    assert rows[0]["volume"] == 9358500.0
    assert rows[0]["turnover_rate"] is None
