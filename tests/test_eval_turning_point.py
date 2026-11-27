"""拐点跟踪判据回归用例（限时专项 2026-11-30 ~ 2026-12-04）。"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.eval_turning_point import (  # noqa: E402
    ANCHOR,
    ANCHOR_DEFENSE_KC,
    ANCHOR_DEFENSE_SH,
    FINAL_DATE,
    VERDICT_CANDIDATE,
    VERDICT_INVALID,
    VERDICT_WATCH,
    anchor_view,
    day_index,
    evaluate,
    extract_breadth,
    extract_flow,
    extract_indices,
    main,
)

RUN_DATE = "2026-11-30"


def make_indices(
    sh_close: float = 3560.0,
    kc_close: float = 1300.0,
    run_date: str = RUN_DATE,
    amount_yi: float = 8000.0,
) -> dict:
    return {
        "date": run_date,
        "source": "test",
        "amount_yi": amount_yi,
        "values": {
            "sh": {
                "close": sh_close,
                "low": ANCHOR["sh_low"],
                "prev_close": ANCHOR["sh_prev_close"],
            },
            "kc": {
                "close": kc_close,
                "low": ANCHOR["kc_low"],
                "prev_close": ANCHOR["kc_prev_close"],
            },
        },
    }


def make_breadth(up: float = 55.0, source_date: str = RUN_DATE) -> dict:
    return {"up_ratio": up, "source_date": source_date, "status": "OK", "source": "test"}


def make_diffusion(herding: bool = False, hard_count: int = 2) -> dict:
    return {
        "top_sectors": [["半导体", 10.0], ["元件", 8.0]],
        "hard_tech_count": hard_count,
        "herding_flag": herding,
    }


def make_flow(d20: float = 100.0) -> dict:
    return {
        "source": "test",
        "sectors": {name: {"d5_yi": 10.0, "d20_yi": d20} for name in
                    ("半导体", "电池", "证券Ⅱ", "化学制药")},
    }


def run_eval(**kwargs):
    base = dict(
        run_date=RUN_DATE,
        anchor=ANCHOR,
        indices=make_indices(),
        breadth=make_breadth(),
        diffusion=make_diffusion(),
        flow=make_flow(),
        prev_verdict=VERDICT_WATCH,
        prev_amount_yi=10000.0,
    )
    base.update(kwargs)
    return evaluate(**base)


def test_anchor_defense_is_half_of_11_27_gain():
    av = anchor_view(ANCHOR)
    assert av["sh_defense"] == pytest.approx(3541.68, abs=0.01)
    assert av["kc_defense"] == pytest.approx(1258.12, abs=0.01)
    assert ANCHOR_DEFENSE_SH == av["sh_defense"]
    assert ANCHOR_DEFENSE_KC == av["kc_defense"]


def test_breach_of_11_27_low_invalidates():
    result = run_eval(indices=make_indices(sh_close=3400.0))
    assert result["verdict"] == VERDICT_INVALID
    assert result["retrace"]["breached_low"] is True
    assert any("跌破" in e for e in result["evidence"])


def test_giving_back_half_invalidates():
    result = run_eval(indices=make_indices(sh_close=3500.0, kc_close=1300.0))
    assert result["verdict"] == VERDICT_INVALID
    assert result["retrace"]["gave_back_half"] is True


def test_exact_defense_counts_as_held():
    result = run_eval(indices=make_indices(
        sh_close=ANCHOR_DEFENSE_SH, kc_close=ANCHOR_DEFENSE_KC,
    ))
    assert result["retrace"]["held"] is True
    assert result["verdict"] != VERDICT_INVALID


def test_held_with_breadth_and_shrink_becomes_candidate():
    result = run_eval()
    assert result["verdict"] == VERDICT_CANDIDATE
    assert result["volume"]["ratio"] == pytest.approx(0.8)
    assert "缩量" not in " ".join(result["evidence"])


def test_held_without_continuation_stays_watch():
    result = run_eval(breadth=make_breadth(up=35.0), flow=make_flow(d20=-50.0))
    assert result["verdict"] == VERDICT_WATCH
    assert any("续接" in e for e in result["evidence"])


def test_herding_blocks_candidate():
    result = run_eval(diffusion=make_diffusion(herding=True, hard_count=6))
    assert result["verdict"] == VERDICT_WATCH


def test_stale_index_snapshot_stays_watch_and_marks_missing():
    result = run_eval(indices=make_indices(run_date="2026-11-27"))
    assert result["verdict"] == VERDICT_WATCH
    assert "indices.current_day" in result["missing"]
    assert result["retrace"]["data_stale"] is True
    assert result["retrace"]["held"] is False
    assert not any("守住防线" in e for e in result["evidence"])
    assert any("不一致" in e for e in result["evidence"])


def test_missing_index_stays_watch_without_zeroing():
    empty = {"date": None, "source": "test", "amount_yi": None, "values": {}}
    result = run_eval(indices=empty)
    assert result["verdict"] == VERDICT_WATCH
    assert result["retrace"]["sh_close"] is None
    assert result["retrace"]["kc_close"] is None
    assert "indices.sh" in result["missing"]
    assert "indices.kc" in result["missing"]


def test_notify_on_verdict_change_and_on_final_date():
    changed = run_eval(prev_verdict=VERDICT_WATCH)
    assert changed["notify"] is True
    same = run_eval(prev_verdict=VERDICT_CANDIDATE)
    assert same["notify"] is False
    final = run_eval(run_date=FINAL_DATE, prev_verdict=VERDICT_CANDIDATE)
    assert final["notify"] is True
    assert final["is_final"] is True


def test_day_index_within_window():
    assert day_index("2026-11-30") == 0
    assert day_index("2026-12-04") == 4


def test_extract_flow_converts_wan_to_yi():
    payload = {"ok": True, "data": {"rows": [
        {"name": "半导体", "mainNetInflow5d": 934334.85, "mainNetInflow20d": 1563259.04},
        {"name": "电池", "mainNetInflow5d": -295241.78, "mainNetInflow20d": -1229403.76},
    ]}}
    flow, missing = extract_flow(payload)
    assert flow["sectors"]["半导体"]["d20_yi"] == pytest.approx(156.3, abs=0.1)
    assert flow["sectors"]["电池"]["d20_yi"] == pytest.approx(-122.9, abs=0.1)
    assert "flow.证券Ⅱ" in missing


def test_extract_breadth_normalizes_date():
    market = {
        "breadth": {"up_pct": 55.0},
        "breadth_local": {"date": "20261130"},
        "source": "test",
    }
    breadth, missing = extract_breadth(market)
    assert breadth["source_date"] == "2026-11-30"
    assert missing == []


def test_extract_indices_unwraps_ok_data_envelope():
    payload = {"ok": True, "data": {"sh000001": {
        "price": 3606.49, "open": 3482.38, "high": 3610.72, "low": 3467.41,
        "prev_close": 3476.88, "change_percent": 3.73, "amount": 929777242144.0,
        "time": "2026-11-27",
    }, "sh000688": {
        "price": 1346.25, "open": 1177.48, "high": 1347.62, "low": 1174.13,
        "prev_close": 1169.99, "change_percent": 15.07, "amount": 131589966252.0,
        "time": "2026-11-27",
    }, "sz399001": {"amount": 1070017207175.0, "time": "2026-11-27"}}}
    indices, missing = extract_indices(payload)
    assert indices["date"] == "2026-11-27"
    assert indices["amount_yi"] == pytest.approx(19997.9, abs=0.2)
    assert missing == []


def test_cli_writes_sidecar_and_brief(tmp_path, monkeypatch, capsys):
    market = tmp_path / "market.json"
    market.write_text(json.dumps({
        "breadth": {"up_pct": 55.0},
        "breadth_local": {"date": "20261126"},
        "sector_gainers": [["半导体", 10.0], ["元件", 8.0]],
        "source": "test",
    }), encoding="utf-8")
    idx = tmp_path / "idx.json"
    idx.write_text(json.dumps({
        "ok": True,
        "data": {
            "sh000001": {"price": 3560.0, "low": 3467.41, "prev_close": 3476.88,
                         "amount": 800000000000.0, "time": RUN_DATE},
            "sh000688": {"price": 1300.0, "low": 1174.13, "prev_close": 1169.99,
                         "amount": 120000000000.0, "time": RUN_DATE},
            "sz399001": {"amount": 800000000000.0, "time": RUN_DATE},
        },
    }), encoding="utf-8")
    out = tmp_path / "reports"
    monkeypatch.setattr(sys, "argv", [
        "eval_turning_point.py", "--date", RUN_DATE,
        "--market-json", str(market), "--indices-json", str(idx),
        "--out-dir", str(out),
    ])
    assert main() == 0
    sidecar = out / f"拐点跟踪_{RUN_DATE}.json"
    brief = out / f"拐点跟踪_{RUN_DATE}.md"
    assert sidecar.exists() and brief.exists()
    obj = json.loads(sidecar.read_text(encoding="utf-8"))
    assert obj["verdict"] == VERDICT_WATCH
    assert "flow.半导体" in obj["missing"]
    assert "breadth.current_day" in obj["missing"]
    assert "不构成投资建议" in brief.read_text(encoding="utf-8")
    captured = capsys.readouterr().out
    assert "VERDICT=" in captured and "NOTIFY=" in captured
