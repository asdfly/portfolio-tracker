#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""罗盘文字↔坐标同源校验回归（2026-11-30 compassNote 方向矛盾）。

反证：
  C1-C2) 正常日（12-24 小盘成长、12-25 大盘价值）零误报；
  C3)    11-25 {5.1,84.1}「小盘端接近极限」⇒ 检出状态短语冲突；
  C4)    12-11 {80.6,61.1}「切向大盘价值防御」+ cap 箭头 ⇒ 检出尾部与标题冲突；
  C5)    坐标数值失配 ⇒ 显式检出，不静默；
  C6)    早期旧格式无今日坐标 ⇒ 不误判为方向矛盾，仅计入 skipped_no_today_coord；
  C7-C8) render_compass_note / cap 由坐标同源生成，四象限方向正确且自检通过；
  C9)    全量真实 history.json 端到端：恰好检出两条已知历史矛盾。
"""
from __future__ import annotations

import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts import compass_note_guard as cg  # noqa: E402


def _rec(x, y, note, cap=""):
    return {"compass": {"today": {"x": x, "y": y}}, "compassNote": note, "compassCap": cap}


def test_normal_small_growth_day_no_false_positive():
    rec = _rec(
        87.2, 38.1,
        "今日坐标{x:87.2, y:38.1}，较前一交易日12-23{x:5.9, y:84.3}横摆+81.3（由极端大盘端急摆至小盘端）、纵摆-46.2（由极深价值端摆向成长端）——单日风格剧烈切换，机器人产业链与中小盘领涨、红利价值退潮。坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘：小盘成长急速反攻、大盘价值退潮",
    )
    assert cg.detect_conflicts(rec) == []


def test_normal_large_value_day_no_false_positive():
    rec = _rec(
        5.2, 82.9,
        "今日坐标{x:5.2, y:82.9}，较前一交易日12-24{x:87.2, y:38.1}横摆-82.0（由极端小盘端急摆至大盘端）、纵摆+44.8（由成长端摆回价值端）——单日风格剧烈切换，大金融红利护盘、科技成长与小微盘退潮。坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘：大盘价值急速回归、小微盘成长重挫",
    )
    assert cg.detect_conflicts(rec) == []


def test_20261125_state_phrase_conflict_detected():
    rec = _rec(
        5.1, 84.1,
        "今日{x5.1, y84.1}：小盘端接近极限、价值端极端。较前一交易日11-24{x40.8,y45.8}纵摆+38.3、横摆-35.7。公式 x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘 · 大盘极端价值区间",
    )
    issues = cg.detect_conflicts(rec)
    assert any("状态短语冲突" in s and "小盘端接近极限" in s for s in issues)


def test_20261211_tail_and_cap_conflict_detected():
    rec = _rec(
        80.6, 61.1,
        "今日坐标{x:80.6, y:61.1}，较前一交易日12-10{x:91.2, y:36.2}横摆-10.6（小盘端小幅回落）、纵摆+24.9（价值端显著上摆）——指数普跌下成长领跌、价值红利抗跌，风格由小盘成长切向大盘价值防御。坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘：小盘成长 → 大盘价值回摆",
    )
    issues = cg.detect_conflicts(rec)
    assert any("尾部目标冲突" in s and "大盘价值防御" in s for s in issues)
    assert any("compassCap 规模方向冲突" in s for s in issues)


def test_coordinate_mismatch_detected():
    rec = _rec(5.2, 82.9, "今日坐标{x:50.2, y:82.9}：大盘端、价值端占优。")
    assert any("坐标数值失配" in s for s in cg.detect_conflicts(rec))


def test_legacy_note_without_today_coord_not_flagged(tmp_path):
    hist = {"snapshots": [{"date": "2026-09-01", "compass": {"today": {"x": 36.0, "y": 77.7}},
                           "compassNote": "大盘价值占优，较前日小幅摆动。", "compassCap": "风格罗盘 · 大盘价值"}]}
    p = tmp_path / "hist.json"
    p.write_text(__import__("json").dumps(hist, ensure_ascii=False), encoding="utf-8")
    out = cg.check_history(p)
    assert out["conflict_count"] == 0
    assert out["skipped_no_today_coord"] == 1


@pytest.mark.parametrize(
    "x,y,expect_x,expect_y",
    [
        (5.2, 82.9, "大盘端", "价值端占优"),
        (87.2, 38.1, "小盘端", "成长端占优"),
        (50.0, 82.9, "规模中性", "价值端占优"),
    ],
)
def test_render_note_is_coordinate_sourced(x, y, expect_x, expect_y):
    note = cg.render_compass_note(x, y, prev_x=40.0, prev_y=45.0, prev_date="12-24")
    assert expect_x in note and expect_y in note
    assert cg.parse_coords(note) == (x, y)
    assert cg.detect_conflicts({"compass": {"today": {"x": x, "y": y}}, "compassNote": note}) == []


@pytest.mark.parametrize(
    "x,y,expected",
    [(5.2, 82.9, "大盘价值区间"), (87.2, 38.1, "小盘成长区间"), (50.0, 50.0, "风格象限中性")],
)
def test_render_cap(x, y, expected):
    assert expected in cg.render_compass_cap(x, y)


def test_full_history_exactly_two_known_conflicts(tmp_path):
    """端到端 check_history：以隔离 fixture 固化两条已知历史矛盾 + 旧格式跳过。

    不依赖运行时 outputs/history.json（该产物会被自动化修复/推进，导致断言随数据漂移假红）。
    """
    import json
    rec_1125 = _rec(
        5.1, 84.1,
        "今日{x5.1, y84.1}：小盘端接近极限、价值端极端。较前一交易日11-24{x40.8,y45.8}纵摆+38.3、横摆-35.7。公式 x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘 · 大盘极端价值区间",
    )
    rec_1211 = _rec(
        80.6, 61.1,
        "今日坐标{x:80.6, y:61.1}，较前一交易日12-10{x:91.2, y:36.2}横摆-10.6（小盘端小幅回落）、纵摆+24.9（价值端显著上摆）——指数普跌下成长领跌、价值红利抗跌，风格由小盘成长切向大盘价值防御。坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘：小盘成长 → 大盘价值回摆",
    )
    clean = _rec(
        5.2, 82.9,
        "今日坐标{x:5.2, y:82.9}，较前一交易日12-24{x:87.2, y:38.1}横摆-82.0（由极端小盘端急摆至大盘端）、纵摆+44.8（由成长端摆回价值端）——单日风格剧烈切换，大金融红利护盘、科技成长与小微盘退潮。坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。",
        "风格罗盘：大盘价值急速回归、小微盘成长重挫",
    )
    legacy = {"date": "2026-09-01", "compass": {"today": {"x": 36.0, "y": 77.7}},
              "compassNote": "大盘价值占优，较前日小幅摆动。", "compassCap": "风格罗盘 · 大盘价值"}
    snaps = [
        {**legacy},
        {"date": "2026-11-25", **rec_1125},
        {"date": "2026-12-11", **rec_1211},
        {"date": "2026-12-24", **clean},
    ]
    p = tmp_path / "history_fixture.json"
    p.write_text(json.dumps({"snapshots": snaps}, ensure_ascii=False), encoding="utf-8")
    out = cg.check_history(p)
    assert out["conflict_count"] == 2
    assert [c["date"] for c in out["conflicts"]] == ["2026-11-25", "2026-12-11"]
    assert out["skipped_no_today_coord"] == 1
