# -*- coding: utf-8 -*-
"""研究缺口 A+B 闭环门禁与结算分层口径的隔离回归测试。

只读加载脚本模块，全部断言在内存数据结构上完成，不触碰生产库与生产 JSON。
"""
import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "outputs"


def _load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


EXT_MAN = _load("rg_ext_manage", OUT / "_external_manage.py")
SETTLE = _load("rg_settle_calls", OUT / "_settle_calls.py")
AUDIT = _load("rg_audit_research_gaps", ROOT / "scripts" / "research" / "audit_research_gaps.py")


def _base_result():
    return {
        "snapshot_count": 2,
        "sectors": {
            "f": {"missing": 0}, "p": {"missing": 0}, "pt": {"missing": 10},
        },
        "northbound": {"missing": []},
        "external_conflicts": 0,
        "layers": {
            "html_snaps": 2,
            "html_sector_mismatch": 0,
            "html_field_diff": {},
            "sqlite": {"sector_fund_flow": 62},
        },
    }


def _base_ext():
    return {"vars": {}, "meta": {"conflicts": []}}


def test_provenance_guard_ignores_historical_stock():
    ext = {"vars": {"cn10y": {"data": {"2026-12-30": 1.53}, "provenance": {}}}, "meta": {"conflicts": []}}
    res = EXT_MAN.check_provenance_guard(ext, ["2026-12-29", "2026-12-30"],
                                         effective_date="2026-12-31")
    assert res["status"] == "PASS"
    assert res["checked_dates"] == []


def test_provenance_guard_rejects_missing_and_misdated():
    ext = {
        "vars": {
            "cn10y": {"data": {"2026-12-31": 1.53}, "provenance": {}},
            "gold_cn": {"data": {"2026-12-31": 779.14},
                        "provenance": {"2026-12-31": {"trade_date": "2026-12-30", "instrument": "AU2702.SHF"}}},
        },
        "meta": {"conflicts": []},
    }
    res = EXT_MAN.check_provenance_guard(ext, ["2026-12-30", "2026-12-31"],
                                         effective_date="2026-12-31")
    assert res["status"] == "FAIL"
    assert any("cn10y 2026-12-31" in x and "provenance" in x for x in res["fail"])
    assert any("gold_cn 2026-12-31" in x and "错位" in x for x in res["fail"])


def test_provenance_guard_rejects_spot_in_gold_cn_and_warns_conflicts():
    ext = {
        "vars": {"gold_cn": {"data": {"2026-12-31": 980.0},
                             "provenance": {"2026-12-31": {"trade_date": "2026-12-31", "instrument": "AU9999"}}}},
        "meta": {"conflicts": [{"resolution": "rejected"}]},
    }
    res = EXT_MAN.check_provenance_guard(ext, ["2026-12-31"], effective_date="2026-12-31")
    assert res["status"] == "FAIL"
    assert any("现货" in x for x in res["fail"])
    assert any("未裁决冲突" in x for x in res["warn"])


def test_gate_passes_clean_state():
    result = _base_result()
    gate = AUDIT.compute_gate(result, _base_ext(), ["2026-12-30", "2026-12-31"])
    assert gate["status"] == "PASS"
    assert gate["fail"] == [] and gate["warn"] == []


def test_gate_fails_core_field_diff_and_warns_noncore_diff():
    result = _base_result()
    result["layers"]["html_field_diff"] = {
        "2026-11-06": [{"sector": "环保", "field": "core", "json": 1, "html": 0}]
    }
    gate = AUDIT.compute_gate(result, _base_ext(), ["2026-12-30"])
    assert gate["status"] == "WARN"
    assert any("非核心字段差异" in x for x in gate["warn"])
    result["layers"]["html_field_diff"]["2026-11-06"].append(
        {"sector": "环保", "field": "f", "json": 1.0, "html": 2.0}
    )
    gate = AUDIT.compute_gate(result, _base_ext(), ["2026-12-30"])
    assert gate["status"] == "FAIL"
    assert any("核心行业字段差异" in x for x in gate["fail"])


def test_gate_fails_missing_core_sector_field():
    result = _base_result()
    result["sectors"]["f"]["missing"] = 3
    gate = AUDIT.compute_gate(result, _base_ext(), ["2026-12-30"])
    assert gate["status"] == "FAIL"
    assert any("行业 f 缺失 3 格" in x for x in gate["fail"])


def test_layered_stats_denominators_without_mutating_verdicts():
    settlements = ([{"verdict": "证实"}] * 2 + [{"verdict": "证伪"}] * 3
                   + [{"verdict": "矛盾"}] * 1 + [{"verdict": "待观察"}] * 4
                   + [{"verdict": "pending"}] * 2 + [{"verdict": "needs_review"}] * 5)
    st = SETTLE.compute_layered_stats(settlements)
    assert st["terminal_total"] == 6
    assert st["matured_total"] == 10
    assert st["frozen_total"] == 12
    assert st["due_rate"] == 83.33
    assert st["terminal_rate"] == 60.0
    assert st["unfalsified_rate"] == 40.0
    assert "未证伪≠证实" in st["denominator_note"]
    assert len(settlements) == 17
    assert SETTLE.compute_layered_stats([])["due_rate"] is None


def test_daily_settlement_entry_wires_gate_steps():
    src = (OUT / "_run_settlement.py").read_text(encoding="utf-8")
    assert "audit_research_gaps.py" in src
    assert "--fail-on-gate" in src
    assert "_external_manage.py" in src
    assert "--guard" in src


def test_guard_cli_fails_on_unprovenanced_write(tmp_path):
    import json
    import shutil
    import subprocess
    import sys
    shutil.copy(OUT / "_external_manage.py", tmp_path / "_external_manage.py")
    (tmp_path / "history.json").write_text(
        json.dumps({"snapshots": [{"date": "2026-12-31"}]}), encoding="utf-8")
    (tmp_path / "external_history.json").write_text(
        json.dumps({"vars": {"cn10y": {"data": {"2026-12-31": 1.53}, "provenance": {}}},
                    "meta": {"conflicts": []}}), encoding="utf-8")
    run = subprocess.run([sys.executable, str(tmp_path / "_external_manage.py"), "--guard"],
                         capture_output=True, text=True, encoding="utf-8")
    assert run.returncode == 1
    assert "[FAIL]" in run.stdout and "缺 provenance" in run.stdout
    assert json.loads((tmp_path / "external_history.json").read_text(encoding="utf-8"))["meta"]["conflicts"] == []


def test_ingest_dry_run_does_not_write_disk(tmp_path):
    import json
    import shutil
    import subprocess
    import sys
    shutil.copy(OUT / "_external_manage.py", tmp_path / "_external_manage.py")
    payload = {"vars": {"cn10y": {"data": {}, "provenance": {}}}, "meta": {"conflicts": []}}
    ext = tmp_path / "external_history.json"
    ext.write_text(json.dumps(payload), encoding="utf-8")
    (tmp_path / "history.json").write_text(json.dumps({"snapshots": []}), encoding="utf-8")
    item = {"cn10y": {"2026-12-31": {"value": 1.53, "source": "neodata", "tool": "interest_rate",
                                     "instrument": "10Y", "field": "value", "trade_date": "2026-12-31"}}}
    run = subprocess.run([sys.executable, str(tmp_path / "_external_manage.py"),
                          "--ingest", json.dumps(item, ensure_ascii=False), "--dry-run"],
                         capture_output=True, text=True, encoding="utf-8")
    assert run.returncode == 0
    assert "[DRY-RUN]" in run.stdout
    assert json.loads(ext.read_text(encoding="utf-8")) == payload
