#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""ETF 认沽期权定价与下跌对冲方案 CI 回归用例

覆盖：B-S 定价/IV 反解/到期日、期权链解析与盘前零价降级、持仓直接/代理/排除映射、
全局预算约束、张数计算、情景损益恒等式、空数据边界与 Tab 渲染冒烟。
"""
from __future__ import annotations

import math
import sqlite3
import sys
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.analysis import etf_option_hedge as H
from src.analysis import etf_option_pricing as P


# ---------------------------------------------------------------------------
# 定价层
# ---------------------------------------------------------------------------
def test_bs_put_bounds_and_monotonicity():
    S, K, T, r = 4.0, 3.8, 0.1, 0.025
    p = P.bs_put_price(S, K, T, r, 0.25)
    lo, hi = P.put_no_arbitrage_bounds(S, K, T, r)
    assert lo <= p <= hi
    assert P.bs_put_price(S, K, T, r, 0.40) > p  # 波动率越高，认沽越贵
    assert P.bs_put_price(S, K, 0.3, r, 0.25) > p  # 期限越长，欧式认沽通常越贵
    assert P.bs_put_price(10.0, 3.8, T, r, 0.25) < 1e-9  # 深度虚值趋零
    lo_deep, _ = P.put_no_arbitrage_bounds(1.0, 3.8, T, r)
    assert P.bs_put_price(1.0, 3.8, T, r, 0.01) == pytest.approx(lo_deep, abs=1e-4)
    assert lo_deep > 2.7


def test_bs_put_greeks_signs():
    g = P.bs_put_greeks(4.0, 3.8, 0.2, 0.025, 0.25)
    assert -1.0 <= g["delta"] < 0
    assert g["gamma"] > 0
    assert g["theta"] < 0  # 买方每日时间损耗为负
    assert g["vega"] > 0


def test_implied_vol_roundtrip_and_no_arbitrage_rejection():
    S, K, T, r, sigma = 4.0, 3.6, 30 / 365.0, 0.025, 0.2831
    price = P.bs_put_price(S, K, T, r, sigma)
    iv = P.implied_vol_put(price, S, K, T, r)
    assert iv is not None and abs(iv - sigma) < 1e-5
    lo, hi = P.put_no_arbitrage_bounds(S, K, T, r)
    assert P.implied_vol_put(lo - 0.01, S, K, T, r) is None
    assert P.implied_vol_put(hi + 0.01, S, K, T, r) is None
    assert P.implied_vol_put(0.0, S, K, T, r) is None


def test_option_expiry_fourth_wednesday():
    assert P.option_expiry_date(2026, 1) == date(2026, 1, 28)
    assert P.option_expiry_date(2026, 12) == date(2026, 12, 23)
    assert P.expiry_from_ym("2701") is not None


def test_annualized_volatility():
    rng = np.random.default_rng(42)
    r = rng.normal(0, 0.02, 100)
    assert P.annualized_volatility(r) == pytest.approx(0.02 * math.sqrt(252), rel=0.25)
    assert P.annualized_volatility(r[:10]) is None  # 样本不足返回 None，不填 0


# ---------------------------------------------------------------------------
# 期权链解析与盘前降级
# ---------------------------------------------------------------------------
def test_parse_contract_code():
    d = H.parse_contract_code("510300P2701M03800")
    assert d == {"contract": "510300P2701M03800", "underlying": "510300",
                 "cp": "P", "expiry_ym": "2701", "strike": 3.8}
    assert H.parse_contract_code("BAD") is None


def test_normalize_chain_premarket_zero_price_fallback():
    raw = pd.DataFrame({
        "日期": ["2026122984824", "2026122984824"],
        "合约交易代码": ["510300P2701M03800", "510300C2701M03800"],
        "当前价": [0.0, 0.0],
        "涨跌幅": [0.0, 0.0],
        "前结价": [0.0250, 0.1815],
        "行权价": [3.8, 3.8],
        "数量": [22, 22],
    })
    df = H.normalize_chain(raw, "510300")
    assert len(df) == 2
    assert (df["price"] > 0).all()
    assert (df["price_basis"] == "前结算价(盘前无成交价)").all()
    assert (df["quote_date"] == "2026-12-29").all()


def test_normalize_chain_drops_all_zero_prices():
    raw = pd.DataFrame({
        "日期": ["20261228162904"],
        "合约交易代码": ["510300P2701M03800"],
        "当前价": [0.0], "前结价": [0.0], "行权价": [3.8],
    })
    assert H.normalize_chain(raw, "510300").empty


def test_available_expiry_months():
    ms = H.available_expiry_months(date(2026, 12, 29))
    assert ms[:2] == ["2612", "2701"]
    assert len(ms) == 4


# ---------------------------------------------------------------------------
# 端到端方案生成（内存库，绝不触碰生产库）
# ---------------------------------------------------------------------------
@pytest.fixture
def mem_conn():
    conn = sqlite3.connect(":memory:")
    conn.execute("""CREATE TABLE portfolio_snapshots (
        date TEXT, code TEXT, name TEXT, quantity REAL, current_price REAL, market_value REAL)""")
    conn.execute("""CREATE TABLE etf_price_history (
        date TEXT, code TEXT, close REAL)""")
    conn.execute("""CREATE TABLE fund_nav_history (
        date TEXT, code TEXT, nav REAL)""")

    dates = pd.bdate_range("2026-07-01", periods=120).strftime("%Y-%m-%d").tolist()
    rng = np.random.default_rng(7)
    base = rng.normal(0, 0.012, 120)
    # 510300/510500/588000 为期权标的；159992 与 510300 高相关代理；512810 低相关排除；511520 债券排除
    series = {
        "510300": 4.0 * np.exp(np.cumsum(base)),
        "510500": 6.0 * np.exp(np.cumsum(base * 0.95 + rng.normal(0, 0.002, 120))),
        "588000": 1.3 * np.exp(np.cumsum(base * 0.90 + rng.normal(0, 0.004, 120))),
        "159992": 1.0 * np.exp(np.cumsum(base * 0.98 + rng.normal(0, 0.001, 120))),
        "512810": 0.6 * np.exp(np.cumsum(rng.normal(0, 0.02, 120))),
        "511520": 120.0 * np.exp(np.cumsum(rng.normal(0, 0.0002, 120))),
    }
    # 将标的末价归一到 fake_chains 的定价基准，保持日收益序列不变
    for c, target in {"510300": 4.0, "510500": 6.0, "588000": 1.3}.items():
        series[c] = series[c] * (target / series[c][-1])
    rows = [(d, c, float(series[c][i])) for i, d in enumerate(dates) for c in series]
    conn.executemany("INSERT INTO etf_price_history VALUES(?,?,?)", rows)

    last = dates[-1]
    px = {c: float(series[c][-1]) for c in series}
    holdings = [
        (last, "510300", "沪深300ETF", 30000, px["510300"], 30000 * px["510300"]),
        (last, "510500", "中证500ETF", 10000, px["510500"], 10000 * px["510500"]),
        (last, "588000", "科创50ETF", 5000, px["588000"], 5000 * px["588000"]),
        (last, "159992", "创新药ETF", 20000, px["159992"], 20000 * px["159992"]),
        (last, "512810", "军工ETF", 10000, px["512810"], 10000 * px["512810"]),
        (last, "511520", "政金债ETF", 100, px["511520"], 100 * px["511520"]),
    ]
    conn.executemany("INSERT INTO portfolio_snapshots VALUES(?,?,?,?,?,?)", holdings)
    conn.commit()
    yield conn
    conn.close()


@pytest.fixture
def fake_chains():
    """为三个标的构造真实形态的认沽链（价格由 B-S 生成，保证 IV 可反解）"""
    chains, S_map = {}, {"510300": 4.0, "510500": 6.0, "588000": 1.3}
    T = 30 / 365.0
    for u, S in S_map.items():
        strikes = [round(S * k, 2) for k in (0.85, 0.90, 0.95, 1.00, 1.05)]
        recs = []
        for idx, K in enumerate(strikes):
            p = P.bs_put_price(S, K, T, 0.025, 0.25)
            code = f"{u}P2701M{int(round(K * 1000)):05d}"
            recs.append({
                "日期": "20261228162904",
                "合约交易代码": code, "当前价": round(p, 4), "涨跌幅": 0.0,
                "前结价": round(p, 4), "行权价": K, "数量": 22,
            })
        chains[u] = H.normalize_chain(pd.DataFrame(recs), u)
    return chains


def test_generate_plan_direct_proxy_exclusion_and_accounting(mem_conn, fake_chains):
    plan = H.generate_hedge_plan(
        mem_conn, "2701", protection_pct=5.0, target_delta_ratio=80.0,
        budget_pct=2.0, min_corr=0.60,
        chain_by_underlying=fake_chains, as_of=date(2026, 12, 28),
    )
    assert plan["totals"]["n_generated"] == 3
    codes = [m["code"] for m in plan["mappings"]]
    assert "159992" in codes  # 高相关 -> PROXY
    assert "512810" not in codes  # 低相关 -> 排除
    assert "511520" not in codes  # 债券 -> 排除
    proxy = next(m for m in plan["mappings"] if m["code"] == "159992")
    assert proxy["link"] == "PROXY" and proxy["corr"] > 0.8

    # 全局预算硬约束
    assert plan["totals"]["total_premium"] <= plan["budget_cap"] + 1e-6
    assert plan["totals"]["premium_pct_of_portfolio"] <= 2.0 + 1e-6

    # 情景恒等式：对冲后 = 现货 + 认沽赔付 - 权利金
    for r, sc in zip(plan["rows"], plan["scenarios"]):
        assert sc["hedged_pnl"] == pytest.approx(
            sc["spot_pnl"] + sc["put_payoff"] - sc["premium"], abs=0.02)
        assert r["iv"] is not None and abs(r["iv"] - 0.25) < 0.01
        assert r["contracts"] >= 0
        assert r["actual_delta_pct"] is not None


def test_generate_plan_empty_holdings_and_no_chain(mem_conn):
    mem_conn.execute("DELETE FROM portfolio_snapshots")
    mem_conn.commit()
    plan = H.generate_hedge_plan(mem_conn, "2701", chain_by_underlying={},
                                 as_of=date(2026, 12, 28))
    assert plan["totals"]["n_generated"] == 0
    assert plan["totals"]["total_premium"] == 0
    assert plan["scenarios"]


def test_generate_plan_budget_scaling_flag(mem_conn, fake_chains):
    plan = H.generate_hedge_plan(
        mem_conn, "2701", protection_pct=5.0, target_delta_ratio=100.0,
        budget_pct=0.1, chain_by_underlying=fake_chains, as_of=date(2026, 12, 28),
    )
    assert plan["budget_scaled"] is True
    assert plan["totals"]["total_premium"] <= plan["budget_cap"] + 1e-6
    assert all("全局预算受限" in r["tags"] for r in plan["rows"] if r["status"] == "已生成")


# ---------------------------------------------------------------------------
# Tab 渲染冒烟（独立 mock，避免污染其他测试模块）
# ---------------------------------------------------------------------------
def test_tab19_render_smoke(monkeypatch):
    mock_st = MagicMock()
    mock_st.session_state = {}
    mock_st.columns = lambda n: [MagicMock() for _ in range(n if isinstance(n, int) else len(n))]
    mock_st.container = MagicMock(return_value=MagicMock())
    mock_st.selectbox = lambda label, options, index=0, **kw: options[index]
    mock_st.slider = lambda label, mn, mx, val, step=1, **kw: val
    mock_st.checkbox = lambda label, value=False, **kw: value
    mock_st.expander = MagicMock(return_value=MagicMock())
    mock_st.cache_data = lambda *a, **kw: (lambda f: f)
    mock_st.success = MagicMock(); mock_st.warning = MagicMock(); mock_st.info = MagicMock()
    monkeypatch.setitem(sys.modules, "streamlit", mock_st)

    for k in [k for k in sys.modules if k.startswith("tabs.tab19")]:
        del sys.modules[k]
    from tabs import tab19_etf_option_hedge as tab

    conn = sqlite3.connect(":memory:")
    conn.execute("CREATE TABLE portfolio_snapshots (date TEXT, code TEXT, name TEXT, quantity REAL, current_price REAL, market_value REAL)")
    conn.execute("CREATE TABLE etf_price_history (date TEXT, code TEXT, close REAL)")
    conn.execute("CREATE TABLE fund_nav_history (date TEXT, code TEXT, nav REAL)")
    monkeypatch.setattr(tab, "get_db_connection", lambda: conn)
    monkeypatch.setattr(tab, "_fetch_all_chains", lambda ym: ({}, {"510300": "测试不可用"}))
    tab.render_tab19()  # 无行情分支不崩
    assert mock_st.error.called

    # 再测有行情时渲染不崩（构造最小合法 plan）
    plan = {
        "snapshot_date": "2026-12-28", "price_date": "2026-12-28",
        "quote_dates": ["2026-12-28"], "price_quote_aligned": True,
        "quote_date_missing": False, "price_basis": "当前价(实时/收盘)",
        "calendar_degraded": False, "budget_scaled": False,
        "quote_source": "SSE官方T型报价(akshare.option_finance_board)",
        "rows": [{"underlying": "510300", "underlying_name": "沪深300ETF",
                  "n_linked": 1, "direct_count": 1, "proxy_count": 0, "effective_exposure": 100000.0,
                  "avg_corr": 1.0, "spot_price": 4.0, "contract": "510300P2701M03800",
                  "strike": 3.8, "put_price": 0.0191, "price_basis": "当前价(实时/收盘)",
                  "quote_date": "2026-12-28", "expiry_date": "2027-01-27", "days_left": 29,
                  "iv": 0.18, "hv60": 0.16, "delta": -0.17, "contracts": 10,
                  "premium": 1910.0, "actual_delta_pct": 68.0, "deep_payoff_ratio": 3.0,
                  "grade": "参考可行", "tags": []}],
        "mappings": [{"code": "510300", "name": "沪深300ETF", "market_value": 100000.0,
                      "link": "DIRECT", "underlying": "510300", "beta": 1.0, "corr": 1.0,
                      "n_obs": None, "price_source": "场内收盘价"}],
        "excluded": [], "scenarios": [{"shock_pct": s, "spot_pnl": s * -1000.0,
                                       "put_payoff": max(0.0, (-s) * 1000.0 - 500.0),
                                       "premium": 1910.0, "option_net": 0.0, "hedged_pnl": s * -1000.0}
                                      for s in (-30, -20, -15, -10, -5, 0, 5, 10)],
        "totals": {"n_generated": 1, "n_contracts": 10, "total_premium": 1910.0,
                   "premium_pct_of_portfolio": 0.19, "hedged_exposure": 100000.0,
                   "hedged_pct_of_portfolio": 10.0, "weighted_delta_pct": 68.0, "excluded_mv": 0.0},
        "limits": ["仅参考"],
    }
    monkeypatch.setattr(tab, "_fetch_all_chains", lambda ym: ({"510300": pd.DataFrame()}, {}))
    fake_chart = MagicMock()
    monkeypatch.setattr(tab, "render_chart", fake_chart)
    with patch.object(tab, "generate_hedge_plan", return_value=plan):
        tab.render_tab19()
    assert fake_chart.called
    assert mock_st.dataframe.called
    assert mock_st.download_button.called
    conn.close()
