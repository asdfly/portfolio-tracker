# -*- coding: utf-8 -*-
"""C 阶段 CI 回归：邻域口径判定、只补空值、provenance 与留白纪律（全部隔离）。"""
import importlib.util
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/research/backfill_external_vars.py"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


C = _load("backfill_external_vars", SCRIPT)
M = _load("ext_manage_c", ROOT / "outputs/_external_manage.py")


def test_close_enough_tolerance():
    # 严格相对容差 1e-6：历史粗糙舍入（1.6 vs 1.6039）判为存量差异，不覆盖
    assert not C.close_enough(1.6038999557495117, 1.6)
    assert not C.close_enough(107800.0, 105820.0)
    assert C.close_enough(6.7141, 6.7141)
    assert C.close_enough(95200.0, 95200.0)


def test_neighborhood_provable_and_unprovable():
    dates = ["2026-11-09", "2026-11-10", "2026-11-11", "2026-11-12"]
    db = {"vars": {"copper_cn": {"data": {
        "2026-11-09": 105500.0, "2026-11-10": 105820.0, "2026-11-12": 105820.0}}}}
    # 源值两侧均匹配 -> 可证
    smap = {"2026-11-09": 105500.0, "2026-11-10": 105820.0,
            "2026-11-11": 105400.0, "2026-11-12": 105820.0}
    payload, skipped, _, _ = C.build_payload(db, dates, {"copper_cn": ("CU.SHF 连一", smap)})
    assert "2026-11-11" in payload["copper_cn"]
    assert not skipped
    # 源值两侧均不匹配 -> 留白
    smap2 = {"2026-11-09": 99999.0, "2026-11-10": 107800.0,
             "2026-11-11": 105820.0, "2026-11-12": 107870.0}
    payload2, skipped2, _, _ = C.build_payload(db, dates, {"copper_cn": ("CU.SHF 连一", smap2)})
    assert not payload2.get("copper_cn")
    assert len(skipped2) == 1 and skipped2[0]["date"] == "2026-11-11"


def test_ingest_only_fills_empty_and_records_provenance():
    db = {"vars": {"gold_cn": {"data": {"2026-12-29": 779.14}, "provenance": {}}}, "meta": {}}
    raw = C.prov("gold_cn", "2026-12-30", 767.62, "neodata futures_quote_and_kline",
                 "AU2702.SHF", "close", "test")
    added, updated, rejected, conflicts = M.ingest_into(db, {"gold_cn": {"2026-12-30": raw}})
    assert (added, updated, len(rejected), len(conflicts)) == (1, 0, 0, 0)
    assert db["vars"]["gold_cn"]["data"]["2026-12-30"] == 767.62
    assert db["vars"]["gold_cn"]["provenance"]["2026-12-30"]["trade_date"] == "2026-12-30"
    # 同日冲突默认拒绝
    raw_conflict = C.prov("gold_cn", "2026-12-30", 700.0, "neodata futures_quote_and_kline",
                          "AU2702.SHF", "close", "test")
    added2, updated2, rejected2, conflicts2 = M.ingest_into(db, {"gold_cn": {"2026-12-30": raw_conflict}})
    assert (added2, updated2, len(rejected2), len(conflicts2)) == (0, 0, 1, 1)
    assert db["vars"]["gold_cn"]["data"]["2026-12-30"] == 767.62


def test_gold_caliber_rejects_spot():
    try:
        M.normalize_prov("gold_cn", "2026-12-30", {
            "value": 767.62, "source": "neodata", "tool": "metal_spot_quote",
            "instrument": "spAU9999", "field": "close", "trade_date": "2026-12-30"})
    except ValueError as exc:
        assert "SHF main contract" in str(exc)
    else:
        raise AssertionError("spot gold must be rejected for gold_cn")


def test_guard_covers_ingested_historical_dates():
    db = {"vars": {"cn10y": {"data": {"2026-08-03": 1.62}, "provenance": {}}}, "meta": {}}
    res = M.check_provenance_guard(db, ["2026-08-03"])
    assert res["status"] == "PASS"  # 历史存量不追溯
    db["meta"]["ingested_dates"] = ["cn10y|2026-08-03"]
    res2 = M.check_provenance_guard(db, ["2026-08-03"])
    assert res2["status"] == "FAIL" and "cn10y 2026-08-03" in " ".join(res2["fail"])
    db["vars"]["cn10y"]["provenance"]["2026-08-03"] = M.normalize_prov(
        "cn10y", "2026-08-03", {"value": 1.62, "source": "neodata",
                               "tool": "neodata interest_rate", "instrument": "中债国债到期收益率:10年:日",
                               "field": "data_value", "trade_date": "2026-08-03"})
    assert M.check_provenance_guard(db, ["2026-08-03"])["status"] == "PASS"


def test_c_entry_wires_conflict_gate():
    src = SCRIPT.read_text(encoding="utf-8")
    assert "manage.cmd_ingest" in src
    assert "neodata_futures_CU_SHF_lianyi" in src
    assert "prev_ok or next_ok" in src
