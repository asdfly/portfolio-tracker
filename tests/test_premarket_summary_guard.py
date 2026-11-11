#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""盘前补发（D-1）日报：档位显式下传 + 摘要校验 + 三正信号 回归测试。

背景（2026-11-11 审查裁定 B）：
  上一轮为迁就 ``tests/test_refusal_alert_channel.py`` 的单参数 monkeypatch 桩，
  在 ``validate_summary_md`` 里改用「正文生成日 > 数据日」自动推断盘前档。
  该推断有两个方向的错判：
    - 正常收盘档的稿若生成日被写成次日（跨零点/改稿/时区）⇒ 被误判盘前，
      跳过 15:00 收盘时段校验，**安全阀被放宽**；
    - 真盘前稿若生成日恰等于数据日 ⇒ 被误判正常档，按盘中稿拒附，
      「只发空洞兜底说明」的老毛病复发。
  且整块 D-1 逻辑只在 ``data/.neotmp/`` 自验脚本里跑过，``pytest.ini`` 的
  ``testpaths = tests`` 使其**不进 CI**。

本文件锁死三条硬约束：
  (1) 档位由 ``resolve_report_date`` 的三正信号显式产生，经 ``main`` →
      ``_resolve_report`` → ``validate_summary_md`` 逐层下传，不从文本猜测；
  (2) 正常档绝不因文本形态被放宽（反向用例，删掉显式传参必红）；
  (3) 盘前档摘要有效时必须「口径说明 + 全文」附带，绝不静默降级。

全程 tmp_path 现造 SQLite / 报告文件 + mock SMTP：不触碰生产库、不真发邮件。
"""
from __future__ import annotations

import importlib.util
import json
import sqlite3
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# 固定日期：2026-11-11 是周三，前一交易日 = 2026-11-10（周二）。
# 固定值而非 date.today()，避免周末/节假日让「前一交易日」口径漂移。
DATA_DAY = "2026-11-10"
RUN_DAY = "2026-11-11"

_EMAIL_CFG = {
    "email": {
        "enabled": True,
        "username": "sender@example.com",
        "password": "not-a-real-password",
        "recipients": ["asdfl@qq.com"],
        "smtp_server": "smtp.example.invalid",
        "smtp_port": 587,
    }
}


def _load_email_module():
    """按文件路径加载 scripts/send_report_email.py（scripts 不是包）。"""
    spec = importlib.util.spec_from_file_location(
        "sre_premarket_guard", PROJECT_ROOT / "scripts" / "send_report_email.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture
def sre():
    return _load_email_module()


def _write_md(root: Path, data_day: str = DATA_DAY, *, gen_date: str | None = None,
              gen_time: str = "08:24", period: bool = True,
              period_value: str | None = None, gen_line: bool = True) -> Path:
    """写一份 smart_report_<data_day>.md，可分别控制「生成时间」与「报告周期」。"""
    reports = root / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    path = reports / ("smart_report_" + data_day.replace("-", "") + ".md")
    lines = ["# 投资组合智能分析报告\n"]
    if gen_line:
        lines.append(f"**生成时间**: {gen_date or data_day} {gen_time}\n")
    if period:
        lines.append(f"**报告周期**: {period_value or data_day}\n")
    lines.append("\n### 1. [中] 盘前补发摘要正文\n")
    lines.append("这是完整摘要正文，用于验证不会被空洞说明替代。\n")
    path.write_text("".join(lines), encoding="utf-8")
    return path


def _write_html(root: Path, data_day: str = DATA_DAY) -> Path:
    reports = root / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    path = reports / ("enhanced_report_" + data_day.replace("-", "") + ".html")
    path.write_text("<html>ok</html>", encoding="utf-8")
    return path


def _make_db(root: Path, summary_date: str | None) -> Path:
    db = root / "data" / "database" / "portfolio.db"
    db.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db))
    conn.execute("CREATE TABLE IF NOT EXISTS portfolio_summary "
                 "(date TEXT PRIMARY KEY, total_value REAL)")
    conn.execute("DELETE FROM portfolio_summary")
    if summary_date:
        conn.execute("INSERT INTO portfolio_summary (date, total_value) VALUES (?,?)",
                     (summary_date, 1000000.0))
    conn.commit()
    conn.close()
    return db


def _write_run_report(root: Path, d: str, generated_at: str,
                      status: str = "ok") -> Path:
    reports = root / "data" / "reports"
    reports.mkdir(parents=True, exist_ok=True)
    path = reports / f"run_report_{d}.json"
    path.write_text(json.dumps({"date": d, "generated_at": generated_at,
                                "run_status": status}, ensure_ascii=False),
                    encoding="utf-8")
    return path


# ============================================================================
# 1. validate_summary_md：档位只认显式参数
# ============================================================================

def test_premarket_accepts_summary_generated_next_morning(sre, tmp_path):
    """盘前档：数据日 D-1、生成于 D 早上 08:24（早于收盘属正常）⇒ 放行。"""
    md = _write_md(tmp_path, gen_date=RUN_DAY, gen_time="08:24")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is True, reason


def test_normal_mode_refuses_summary_generated_next_day(sre, tmp_path):
    """反向锁死：同一份稿在正常档必须拒，不得因「生成日 > 数据日」被自动放宽。

    旧版文本推断在这里会把 premarket 猜成 True 并跳过 15:00 时段校验 ⇒ 盘中稿
    被当成盘前补发稿放行。删掉显式下传本条必红。
    """
    md = _write_md(tmp_path, gen_date=RUN_DAY, gen_time="08:24")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=False)
    assert ok is False
    assert "不一致" in reason


def test_default_flag_is_normal_mode(sre, tmp_path):
    """不传 premarket = 正常收盘档严格校验（缺省 False，不再是 None 推断）。"""
    md = _write_md(tmp_path, gen_date=RUN_DAY, gen_time="08:24")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY)
    assert ok is False
    assert "不一致" in reason


def test_explicit_flag_overrides_text_shape(sre, tmp_path):
    """正常收盘稿若被显式标为盘前档，也必须按盘前档规则判，不被文本形态改回。"""
    md = _write_md(tmp_path, gen_date=DATA_DAY, gen_time="15:34")
    assert sre.validate_summary_md(str(md), DATA_DAY, premarket=False)[0] is True
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is False
    assert "疑似旧稿" in reason


def test_premarket_refuses_stale_draft_generated_on_data_day(sre, tmp_path):
    """盘前档要求生成日晚于数据日；生成日=数据日视为旧稿，显式拒绝。"""
    md = _write_md(tmp_path, gen_date=DATA_DAY, gen_time="08:24")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is False
    assert "疑似旧稿" in reason


def test_premarket_refuses_missing_period_field(sre, tmp_path):
    """盘前档缺「报告周期」⇒ 无法确认数据日期，显式拒绝而非静默放行。"""
    md = _write_md(tmp_path, gen_date=RUN_DAY, period=False)
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is False
    assert "报告周期" in reason


def test_premarket_refuses_wrong_period(sre, tmp_path):
    """「报告周期」写成运行日（老 bug 形态）⇒ 拒，正文与文件名必须同为数据日。"""
    md = _write_md(tmp_path, gen_date=RUN_DAY, period_value=RUN_DAY)
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is False
    assert "不一致" in reason


def test_premarket_accepts_unparsable_generated_time(sre, tmp_path):
    """生成时刻不可解析时，盘前档靠「文件名 + 报告周期」双证放行，不据此拒稿。"""
    md = _write_md(tmp_path, gen_line=False)
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=True)
    assert ok is True, reason
    assert "不可解析" in reason


def test_normal_mode_still_rejects_intraday_draft(sre, tmp_path):
    """正常档回归：09:18 盘中稿仍必须拒（防「放宽」矫枉过正）。"""
    md = _write_md(tmp_path, gen_date=DATA_DAY, gen_time="09:18")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=False)
    assert ok is False
    assert "盘中稿" in reason


def test_normal_mode_still_accepts_closing_draft(sre, tmp_path):
    """正常档回归：15:34 收盘稿正常放行（今日 15:30 主分析走的就是这条）。"""
    md = _write_md(tmp_path, gen_date=DATA_DAY, gen_time="15:34")
    ok, reason = sre.validate_summary_md(str(md), DATA_DAY, premarket=False)
    assert ok is True, reason


# ============================================================================
# 2. 调用链：main → _resolve_report → validate_summary_md 显式下传
# ============================================================================

def test_resolve_report_forwards_explicit_flag(sre, tmp_path, monkeypatch):
    """_resolve_report 把 premarket 原样下传给 validate_summary_md。"""
    html = _write_html(tmp_path)
    md = _write_md(tmp_path, gen_date=RUN_DAY)
    seen = []

    def _fake_validate(md_path, report_date, premarket=False):
        seen.append((report_date, premarket))
        return True, "stub"

    monkeypatch.setattr(sre, "validate_summary_md", _fake_validate)
    monkeypatch.setattr(
        sre, "find_latest",
        lambda pattern: str(html) if "enhanced" in pattern else str(md))

    out = sre._resolve_report(DATA_DAY, True)
    assert out["md_path"] == str(md)
    assert seen[-1] == (DATA_DAY, True)

    sre._resolve_report(DATA_DAY)
    assert seen[-1] == (DATA_DAY, False)


class _FakeSMTP:
    instances: list = []

    def __init__(self, *a, **k):
        self.sent = []
        _FakeSMTP.instances.append(self)

    def starttls(self):
        return None

    def login(self, *a):
        return None

    def sendmail(self, sender, recipients, body):
        self.sent.append((sender, recipients, body))

    def quit(self):
        return None


def test_main_forwards_premarket_and_attaches_full_summary(sre, tmp_path, monkeypatch):
    """端到端：三正信号判定盘前 ⇒ main 传 True，主题标盘前补发，纯文本含全文。

    锁死「用空洞说明替代摘要」不得回归：正文必须真的出现摘要里的那句话。
    """
    _FakeSMTP.instances = []
    html = _write_html(tmp_path)
    md = _write_md(tmp_path, gen_date=RUN_DAY)

    monkeypatch.setattr(sre, "ROOT", str(tmp_path))
    monkeypatch.setattr(sre, "NOTIFICATION_CONFIG", _EMAIL_CFG)
    monkeypatch.setattr(sre, "smtplib",
                        SimpleNamespace(SMTP=_FakeSMTP, SMTP_SSL=_FakeSMTP))
    monkeypatch.setattr(sys, "argv", ["send_report_email.py"])
    monkeypatch.setattr(sre, "resolve_report_date",
                        lambda *a, **k: (DATA_DAY, True, "三正信号测试桩"))
    monkeypatch.setattr(sre, "data_readiness_gate",
                        lambda *a, **k: (True, "闸门测试桩", DATA_DAY))

    seen = []

    def _fake_resolve(today_str, premarket=False):
        seen.append((today_str, premarket))
        return {"html_path": str(html), "md_path": str(md),
                "report_date": today_str}

    monkeypatch.setattr(sre, "_resolve_report", _fake_resolve)

    from src.utils import enhanced_report as er
    monkeypatch.setattr(er.EnhancedReportBuilder, "build_full_report",
                        lambda self, *a, **k: "<html><body>干净正文</body></html>")

    rc = sre.main()

    assert rc == 0
    assert seen == [(DATA_DAY, True)]
    assert len(_FakeSMTP.instances) == 1
    _sender, recipients, raw = _FakeSMTP.instances[0].sent[0]
    assert recipients == ["asdfl@qq.com"]

    import email as _email
    from email.header import decode_header, make_header
    parsed = _email.message_from_string(raw)
    subject = str(make_header(decode_header(parsed["Subject"])))
    assert DATA_DAY in subject and "盘前补发" in subject

    decoded = b"".join(
        (p.get_payload(decode=True) or b"")
        for p in parsed.walk() if p.get_content_maintype() == "text"
    ).decode("utf-8", "replace")
    assert "【D-1 盘前补发日报】" in decoded
    assert "这是完整摘要正文" in decoded          # 全文确实附上，不是空洞说明
    assert "（无文字摘要）" not in decoded
    assert md.name in raw                          # md 仍作为附件


# ============================================================================
# 3. resolve_report_date：三正信号 + 保守回退
# ============================================================================

def test_resolve_report_date_returns_d_minus_1_when_three_signals_hold(sre, tmp_path):
    """generated_at<09:30 + run_status=ok + summary=前一交易日 ⇒ (D-1, True)。"""
    db = _make_db(tmp_path, DATA_DAY)
    reports = _write_run_report(tmp_path, RUN_DAY, "2026-11-11 08:24:39").parent

    d, flag, reason = sre.resolve_report_date(RUN_DAY, str(db), str(reports))
    assert (d, flag) == (DATA_DAY, True)
    assert "盘前补跑" in reason


@pytest.mark.parametrize("generated_at,status,summary", [
    ("2026-11-11 15:34:00", "ok", DATA_DAY),        # 不是盘前时刻
    ("2026-11-11 08:24:39", "failed", DATA_DAY),    # 运行不完整
    ("2026-11-11 08:24:39", "ok", RUN_DAY),         # summary 不是前一交易日
    ("", "ok", DATA_DAY),                            # 缺 generated_at
])
def test_resolve_report_date_falls_back_to_today(sre, tmp_path, generated_at,
                                                 status, summary):
    """任一正信号缺失即退回今日闸门，绝不臆造 D-1。"""
    db = _make_db(tmp_path, summary)
    reports = _write_run_report(tmp_path, RUN_DAY, generated_at, status).parent

    d, flag, _reason = sre.resolve_report_date(RUN_DAY, str(db), str(reports))
    assert (d, flag) == (RUN_DAY, False)


def test_monday_maps_to_previous_friday(sre, tmp_path):
    """周一补跑 ⇒ 前一交易日是上周五（与采集侧同口径）。"""
    db = _make_db(tmp_path, "2026-11-06")
    reports = _write_run_report(tmp_path, "2026-11-09", "2026-11-09 08:10:00").parent

    d, flag, _reason = sre.resolve_report_date("2026-11-09", str(db), str(reports))
    assert (d, flag) == ("2026-11-06", True)


# ============================================================================
# 4. data_readiness_gate：run_status 必须复核运行日 D，不是目标日 D-1
# ============================================================================

def test_gate_checks_run_day_status_not_target_day(sre, tmp_path):
    """D-1 残留 ok 的旧运行报告不得掩盖 D 当次补跑 failed。"""
    db = _make_db(tmp_path, DATA_DAY)
    reports = tmp_path / "data" / "reports"
    _write_run_report(tmp_path, DATA_DAY, "2026-11-10 15:34:00", "ok")
    _write_run_report(tmp_path, RUN_DAY, "2026-11-11 08:24:39", "failed")

    ok, reason, _d = sre.data_readiness_gate(
        str(db), DATA_DAY, str(reports), run_status_date=RUN_DAY)
    assert ok is False
    assert "run_report_2026-11-11.json" in reason

    _write_run_report(tmp_path, RUN_DAY, "2026-11-11 08:24:39", "ok")
    ok, reason, _d = sre.data_readiness_gate(
        str(db), DATA_DAY, str(reports), run_status_date=RUN_DAY)
    assert ok is True, reason
