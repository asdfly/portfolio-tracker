# -*- coding: utf-8 -*-
"""回归测试：fetch_etf_fund_flow 市场前缀判定（_etf_market）。

历史教训（2026-11-30 定位）：旧实现 `"sh" if code.startswith('5') or
code.startswith('15') ...` 把深市 159 系误判为沪市（secid 1.159xxx 不存在）
⇒ 东财恒返空 ⇒ 深市 10 只持仓 ETF 资金流全历史无 em_push2his 行，
长期依赖 neodata_mcp 人工补数。本测试锁死修复后的映射规则。
"""
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src.data_sources.fund_flow import _etf_market, fetch_etf_fund_flow  # noqa: E402


@pytest.mark.parametrize("code,expected", [
    # 沪市 ETF（'5' 开头全为 sh）
    ("510300", "sh"),   # 沪深300ETF华泰柏瑞
    ("511380", "sh"),   # 可转债ETF博时
    ("515010", "sh"),   # 证券ETF华夏
    ("561910", "sh"),   # 电池ETF招商
    ("588000", "sh"),   # 科创50ETF华夏
    # 深市 ETF（'159' 开头，曾被 '15' 误判为 sh —— 修复核心）
    ("159220", "sz"),   # 港股通红利低波ETF华宝
    ("159267", "sz"),   # 航天ETF华安
    ("159949", "sz"),   # 创业板50ETF华安
    ("159992", "sz"),   # 创新药ETF银华
])
def test_etf_market_mapping(code, expected):
    assert _etf_market(code) == expected


def test_fetch_etf_fund_flow_passes_correct_market(monkeypatch):
    """端到端：159 系必须以 market='sz' 调 akshare（修复前恒为 'sh'）。"""
    captured = {}

    def _fake_fetch(stock, market):
        captured["stock"] = stock
        captured["market"] = market
        import pandas as pd
        return pd.DataFrame()  # 空表即可，重点是被捕获的 market 参数

    import akshare
    monkeypatch.setattr(akshare, "stock_individual_fund_flow", _fake_fetch)
    fetch_etf_fund_flow("159949", "创业板50ETF华安", retries=1)
    assert captured["stock"] == "159949"
    assert captured["market"] == "sz"


def test_fetch_etf_fund_flow_otc_not_called(monkeypatch):
    """场外基金不得进入 ETF 资金流通道（治本闸门仍在）。"""
    called = {"n": 0}

    def _fake_fetch(stock, market):
        called["n"] += 1
        import pandas as pd
        return None

    import akshare
    monkeypatch.setattr(akshare, "stock_individual_fund_flow", _fake_fetch)
    fetch_etf_fund_flow("001323", "某场外混合基金", retries=1)
    assert called["n"] == 0
