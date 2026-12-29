# -*- coding: utf-8 -*-
"""Tier A 期权 IV/合约日线缓存 CI：解析、归一化、幂等写入、失败显式化、选样。"""
import sqlite3
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = str(Path(__file__).resolve().parents[1])
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from scripts.backfill import backfill_option_tier_a as mod  # noqa: E402


class TestContractIdParsing:
    def test_standard_and_adjusted(self):
        std = mod.parse_contract_id("510300P2410M02900")
        assert std == {"underlying": "510300", "cp": "P", "expiry_ym": "2410",
                       "contract_flag": "M", "strike": 2.9}
        adj = mod.parse_contract_id("510050C2701A02650")
        assert adj["contract_flag"] == "A" and adj["strike"] == 2.65
        assert adj["cp"] == "C" and adj["expiry_ym"] == "2701"

    @pytest.mark.parametrize("bad", ["", None, "510300P24102900", "510300X2410M02900", "10007832"])
    def test_invalid_returns_none(self, bad):
        assert mod.parse_contract_id(bad) is None


class TestNormalization:
    def test_iv_frame_preserves_missing_as_none(self):
        raw = pd.DataFrame([{
            "TRADE_DATE": "2024-09-30", "SECURITY_ID": "10007832",
            "CONTRACT_ID": "510300P2410M02900", "CONTRACT_SYMBOL": "300ETF沽10月2900",
            "DELTA_VALUE": -0.35, "THETA_VALUE": "", "GAMMA_VALUE": 0.5,
            "VEGA_VALUE": 0.12, "RHO_VALUE": None, "IMPLC_VOLATLTY": 0.0,
        }])
        norm, unparsed = mod.normalize_iv_frame(raw)
        assert unparsed == 0 and len(norm) == 1
        row = norm.iloc[0]
        assert row["date"] == "2024-09-30" and row["strike"] == 2.9
        assert row["theta"] is None and row["rho"] is None
        assert row["iv"] == 0.0  # 原始 0 值保留，由分析侧显式过滤，不静默改 None/填充
        assert row["source"] == mod.SOURCE_IV

    def test_iv_frame_counts_unparsed_and_keeps_row(self):
        raw = pd.DataFrame([{
            "TRADE_DATE": "20240930", "SECURITY_ID": "999", "CONTRACT_ID": "BAD",
            "CONTRACT_SYMBOL": "?", "DELTA_VALUE": 0.1, "THETA_VALUE": 0.0,
            "GAMMA_VALUE": 0.0, "VEGA_VALUE": 0.0, "RHO_VALUE": 0.0, "IMPLC_VOLATLTY": 0.2,
        }])
        norm, unparsed = mod.normalize_iv_frame(raw)
        assert unparsed == 1 and len(norm) == 1
        assert norm.iloc[0]["date"] == "2024-09-30" and norm.iloc[0]["underlying"] is None

    def test_iv_frame_schema_mismatch(self):
        norm, unparsed = mod.normalize_iv_frame(pd.DataFrame({"a": [1]}))
        assert norm.empty and unparsed == -1

    def test_contract_frame(self):
        raw = pd.DataFrame([{
            "日期": "2024-09-30", "开盘": 0.01, "最高": 0.02,
            "最低": 0.009, "收盘": 0.015, "成交量": 1200,
        }])
        df = mod.normalize_contract_frame(raw, "10007832", "510300P2410M02900")
        assert len(df) == 1
        r = df.iloc[0]
        assert r["date"] == "2024-09-30" and r["close"] == 0.015 and r["volume"] == 1200.0
        assert r["contract_id"] == "510300P2410M02900"


class TestCachePersistence:
    @pytest.fixture()
    def conn(self):
        c = sqlite3.connect(":memory:")
        yield c
        c.close()

    def test_idempotent_insert_and_verify(self, conn):
        mod.create_tables(conn)
        norm, _ = mod.normalize_iv_frame(pd.DataFrame([{
            "TRADE_DATE": "2024-09-30", "SECURITY_ID": "10007832",
            "CONTRACT_ID": "510300P2410M02900", "CONTRACT_SYMBOL": "300ETF沽10月2900",
            "DELTA_VALUE": -0.35, "THETA_VALUE": None, "GAMMA_VALUE": 0.5,
            "VEGA_VALUE": 0.12, "RHO_VALUE": 0.0, "IMPLC_VOLATLTY": 0.24,
        }]))
        assert mod.insert_frame(conn, norm, mod.IV_TABLE) == 1
        assert mod.insert_frame(conn, norm, mod.IV_TABLE) == 0
        cf = mod.normalize_contract_frame(pd.DataFrame([{
            "日期": "2024-09-30", "开盘": 0.01, "最高": 0.02,
            "最低": 0.009, "收盘": 0.015, "成交量": 1200,
        }]), "10007832", "510300P2410M02900")
        assert mod.insert_frame(conn, cf, mod.CONTRACT_TABLE) == 1
        assert mod.insert_frame(conn, cf, mod.CONTRACT_TABLE) == 0
        v = mod.verify_cache(conn)
        assert v["iv_rows"] == 1 and v["iv_dates"] == 1 and v["iv_valid_ratio"] == 1.0
        assert v["contract_rows"] == 1 and v["contract_securities"] == 1
        assert "510300" in v["iv_by_underlying"]
        assert v["iv_by_underlying"]["510300"]["min_date"] == "2024-09-30"

    def test_run_iv_backfill_reports_failures_explicitly(self, conn, monkeypatch):
        calls = []

        def fake_fetch(day, retries=3):
            calls.append(day)
            if day == "2026-01-07":
                raise RuntimeError("network reset")
            norm, _ = mod.normalize_iv_frame(pd.DataFrame([{
                "TRADE_DATE": day, "SECURITY_ID": "10007832",
                "CONTRACT_ID": "510300P2410M02900", "CONTRACT_SYMBOL": "X",
                "DELTA_VALUE": -0.3, "THETA_VALUE": 0, "GAMMA_VALUE": 0,
                "VEGA_VALUE": 0, "RHO_VALUE": 0, "IMPLC_VOLATLTY": 0.25,
            }]))
            return norm

        monkeypatch.setattr(mod, "fetch_iv_day", fake_fetch)
        stat = mod.run_iv_backfill(conn, "2026-01-01", "2026-01-10", log=lambda _: None)
        assert stat["days_ok"] == len(calls) - 1
        assert stat["days_failed"] == 1
        assert len(stat["failed_dates"]) == 1
        assert stat["rows_inserted"] == stat["days_ok"]
        assert not any(d.endswith("-03") for d in calls)

    def test_uncovered_year_refuses_degrade(self):
        with pytest.raises(ValueError, match="交易日历未覆盖"):
            mod._iv_date_list("2017-01-01", "2017-12-31")


class TestTierASelection:
    def test_selects_nearest_put_by_strike(self):
        conn = sqlite3.connect(":memory:")
        try:
            mod.create_tables(conn)
            conn.execute("CREATE TABLE etf_price_history(date TEXT, code TEXT, close REAL)")
            conn.executemany("INSERT INTO etf_price_history VALUES(?,?,?)", [
                ("2024-09-30", "510300", 4.0), ("2024-09-30", "510500", 6.0),
            ])
            rows = [
                ("2024-09-30", "10000001", "510300P2410M03800", "510300", "P", "2410", 0.22, 3.8),
                ("2024-09-30", "10000002", "510300P2410M04000", "510300", "P", "2410", 0.18, 4.0),
                ("2024-09-30", "10000003", "510300C2410M03800", "510300", "C", "2410", 0.20, 3.8),
                ("2024-09-30", "10000004", "510500P2410M05700", "510500", "P", "2410", 0.25, 5.7),
            ]
            conn.executemany(
                f"INSERT INTO {mod.IV_TABLE} (date,security_id,contract_id,underlying,cp,expiry_ym,iv,strike) "
                "VALUES(?,?,?,?,?,?,?,?)", rows)
            picks = mod.select_tier_a_contracts(conn, protection_pcts=(5.0,))
            # 510300 5% OTM -> 3.8；510500 5% OTM -> 5.7；call 被排除
            assert set(picks["contract_id"]) == {"510300P2410M03800", "510500P2410M05700"}
        finally:
            conn.close()
