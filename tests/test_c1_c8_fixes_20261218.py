# -*- coding: utf-8 -*-
"""C1~C8 修复回归（2026-12-18）。

覆盖：跨日资金混排、REGIME 符号派生、主力口径背离、CSIndex 单位、
DATA_LAG 断点、OTC 净值跳变、周末冗余、COS 代理绕过。
"""
import importlib.util
import json
from pathlib import Path

import pytest

from src.analysis.narrative_tone import derive_index_phrase, main_fund_divergence_note
from src.analysis.otc_nav_guard import detect_aggregate_break, detect_nav_jump

ROOT = Path(__file__).resolve().parent.parent
GEN = ROOT / "scripts" / "gen_combo_report.py"
SRC = GEN.read_text(encoding="utf-8")


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_c2_index_phrase_derived_from_signs():
    assert derive_index_phrase([0.1, 0.6, 0.25, 0.21]) == "宽基普涨"
    assert derive_index_phrase([-0.1, -0.6, -0.25, -0.21]) == "宽基普跌"
    assert derive_index_phrase([-0.14, 0.21, 0.28, -0.17]) == "涨跌互现"
    assert derive_index_phrase([0, 0, 0]) == "宽基本平"
    assert derive_index_phrase([None, float("nan")]) == "指数数据不足"


def test_c3_main_fund_divergence_only_on_opposite_signs():
    note = main_fund_divergence_note(-91.0, 79.9, "2026-10-13", "2026-10-13")
    assert "方向相反" in note and "+79.9" in note and "-91.0" in note
    assert main_fund_divergence_note(91.0, 79.9) == ""
    assert main_fund_divergence_note(-91.0, -79.9) == ""
    assert main_fund_divergence_note(None, 79.9) == ""


def test_c4_csindex_amount_unit_and_missing_preserved(tmp_path):
    refresh = _load("refresh_sh932000_c4", ROOT / "scripts/backfill/refresh_sh932000.py")
    assert refresh.csindex_amount_to_yuan(2755.85) == pytest.approx(275585000000.0)
    assert refresh.csindex_amount_to_yuan(None) is None

    backfill = _load("backfill_index_quotes_c4", ROOT / "scripts/backfill/backfill_index_quotes_westock.py")
    tmp = tmp_path / "test_c4_raw.json"
    tmp.write_text(json.dumps({"ok": True, "data": {"nodes": [
        {"date": "2026-12-17", "last": 2613.16, "amount": 275585000000.0},
        {"date": "2026-12-18", "last": None, "amount": None},
    ]}}), encoding="utf-8")
    try:
        rows = backfill.parse_raw(str(tmp))
        assert rows[0][6] == 275585000000.0
        assert rows[1][2] is None and rows[1][6] is None
    finally:
        tmp.unlink(missing_ok=True)


def test_c6_nav_jump_blocks_and_aggregate_break_detected():
    jump = detect_nav_jump(4.5374, 3.7954)
    assert jump is not None and jump["change_pct"] < -10
    assert detect_nav_jump(4.5374, 4.55) is None
    assert detect_nav_jump(None, 4.0) is None

    codes = {"a", "b", "c", "d"}
    prev = [("a", 100), ("b", 100), ("c", 100), ("d", 100)]
    curr = [("a", 70), ("b", 75), ("c", 80), ("d", 95)]
    br = detect_aggregate_break(prev, curr, codes)
    assert br is not None and len(br["moved_codes"]) == 3
    assert detect_aggregate_break(prev, [("a", 101), ("b", 99), ("c", 100), ("d", 100)], codes) is None


def test_c1_c3_c5_c6_c7_generator_integration_anchors():
    # C1：合计与明细日期分列 + 不一致警示
    assert "_SECTOR_DETAIL_DATE_TXT" in SRC and "_SECTOR_DETAIL_WARN" in SRC
    assert "板块明细{_SECTOR_DETAIL_DATE_TXT}" in SRC
    # C3：代理/真值背离同时进 HTML 与 TLDR
    assert "main_fund_divergence_note(" in SRC
    assert "_tldr_lines.append(_MAIN_FUND_DIVERGENCE)" in SRC
    # C5：sidecar 记录交易日间隔并输出缺口提示
    assert "signal_state['data_gap_trading_days']" in SRC
    assert "连续性仅两端对比" in SRC
    # C6：历史 OTC 断点进入 HTML 与 TLDR
    assert "detect_aggregate_break(" in SRC and "_OTC_BREAK_TXT" in SRC
    assert "_tldr_lines.append(_OTC_BREAK_TXT)" in SRC
    # C7：休市日同数据日直接跳过，不写完整三件套
    assert "if (not RUN_DATE_IS_TRADING) and _prev_data_date and DATA_DATE == _prev_data_date:" in SRC
    assert "[SKIP_REDUNDANT]" in SRC


def test_c6_fetch_otc_stops_after_jump():
    fetch = _load("fetch_otc_nav_c6", ROOT / "scripts/fetch_otc_fund_nav.py")
    baseline = {"date": "2026-11-02", "quantity": 100.0, "cost_price": 4.0,
                "name": "test", "ytd_return": None, "beta": None, "current_price": 4.0}
    rows, meta = fetch.build_rows(
        "test", [("2026-11-03", 3.0), ("2026-11-04", 3.1)], baseline, set(), "2026-11-03")
    assert rows == [] and meta["blocked_jump"] is not None


def test_c8_cos_put_clears_dead_proxy(monkeypatch):
    for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
        monkeypatch.setenv(key, "http://127.0.0.1:10808")
    module = _load("ima_cos_put_c8", ROOT / "scripts/ima_cos_put.py")
    import os
    assert os.environ.get("NO_PROXY") == "*"
    assert all(key not in os.environ for key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"))


def test_c8_legacy_wrapper_delegates_to_production():
    wrapper = ROOT / "data/.neotmp/ima_cos_put_20261216.py"
    if wrapper.exists():
        text = wrapper.read_text(encoding="utf-8")
        assert "scripts" in text and "ima_cos_put.py" in text
