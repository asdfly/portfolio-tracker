#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""周度复盘机制闸门回归：窗口推导与触发日解耦 + 交付幂等账本。

反证 2026-11-10 两条待办：
  W1-W6) 窗口仅由本机日期推导，触发日漂移（周二/周末/跨年）不错窗；
  W7-W13) 报告 sha256 + 交付账本三态：首次 RUN、已发且同值 SKIP、
         内容变更/强制修订 REVISION、邮件失败 RESEND、历史遗留 MANUAL_CHECK；
         仅 mail_rc=0 才写 mail_sent=True，不编造已发送。

全程只在 tmp_path 构造报告与账本，不触碰真实 outputs/。
"""
from __future__ import annotations

import datetime as dt
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts import weekly_review_guard as wg  # noqa: E402


@pytest.mark.parametrize(
    "today,expected_start,expected_end",
    [
        ("2026-12-28", "2026-12-21", "2026-12-25"),  # 周一：上一完整周
        ("2026-12-29", "2026-12-21", "2026-12-25"),  # 周二漂移：旧公式会错成 12-22~12-26
        ("2026-12-25", "2026-12-14", "2026-12-18"),  # 周五：本周未结束
        ("2026-12-26", "2026-12-21", "2026-12-25"),  # 周六：刚结束的一周
        ("2026-12-27", "2026-12-21", "2026-12-25"),  # 周日：刚结束的一周
        ("2027-01-04", "2026-12-28", "2027-01-01"),  # 跨年周一
    ],
)
def test_window_decoupled_from_trigger_weekday(today, expected_start, expected_end):
    win = wg.derive_last_complete_week(dt.date.fromisoformat(today))
    assert (win.start_iso, win.end_iso) == (expected_start, expected_end)
    assert win.friday_compact == expected_end.replace("-", "")
    assert win.report_name == f"review_weekly_{expected_end.replace('-', '')}.md"


def _setup(tmp_path, content="report v1"):
    today = dt.date(2026, 12, 28)
    out_dir = tmp_path / "outputs"
    out_dir.mkdir()
    ledger = out_dir / ".weekly_delivery_ledger.json"
    report = out_dir / "review_weekly_20261225.md"
    return today, out_dir, ledger, report, content


def test_gate_run_when_report_absent(tmp_path):
    today, out_dir, ledger, _, _ = _setup(tmp_path)
    d = wg.decide_gate(today, out_dir, ledger)
    assert d.action == "RUN"
    assert d.report_sha256 is None
    assert d.window["start"] == "2026-12-21"


def test_gate_skip_after_successful_delivery(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    rec = wg.record_sent(today, out_dir, ledger, subject="【A股轮动周度复盘】20261225", mail_rc=0)
    assert rec["mail_sent"] is True
    d = wg.decide_gate(today, out_dir, ledger)
    assert d.action == "SKIP"
    assert d.report_sha256 == rec["report_sha256"]


def test_gate_revision_when_content_changed_or_forced(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    wg.record_sent(today, out_dir, ledger, mail_rc=0)
    assert wg.decide_gate(today, out_dir, ledger, force_revision=True).action == "REVISION"
    report.write_text(content + "\n修订补充", encoding="utf-8")
    assert wg.decide_gate(today, out_dir, ledger).action == "REVISION"


def test_gate_resend_when_mail_failed(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    rec = wg.record_sent(today, out_dir, ledger, mail_rc=1)
    assert rec["mail_sent"] is False
    assert wg.decide_gate(today, out_dir, ledger).action == "RESEND"


def test_gate_manual_check_for_legacy_report_without_ledger(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    d = wg.decide_gate(today, out_dir, ledger)
    assert d.action == "MANUAL_CHECK"
    assert d.ledger_mail_sent is None


def test_corrupt_ledger_treated_as_empty(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    ledger.write_text("{broken json", encoding="utf-8")
    assert wg.decide_gate(today, out_dir, ledger).action == "MANUAL_CHECK"


def test_record_sent_failure_does_not_claim_delivery(tmp_path):
    today, out_dir, ledger, report, content = _setup(tmp_path)
    report.write_text(content, encoding="utf-8")
    rec = wg.record_sent(today, out_dir, ledger, mail_rc=2)
    assert rec["mail_rc"] == 2 and rec["mail_sent"] is False
