#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""周度复盘机制闸门：触发日解耦的窗口推导 + 生成/推送幂等账本。

对应进化台账待办：
  - 2026-11-10【计算口径·窗口推导鲁棒性】
  - 2026-11-10【自动化·重复推送防护】

设计要点：
  1. 窗口仅由本机当前日期决定，与触发日星期几解耦：取最近一个已完整结束的
     周一~周五（周一~周五触发取上一周；周六/周日触发取刚结束的一周）。
  2. 幂等判定以「报告文件 sha256 + 交付账本」为准，不只凭文件是否存在：
        RUN         目标报告不存在 ⇒ 正常生成并发信
        SKIP        报告 sha256 与账本一致且已发 ⇒ 跳过重生成/重发
        REVISION    报告内容变更或 --force-revision ⇒ 允许修订版，主题须明示
        RESEND      账本记录 mail_sent=False ⇒ 允许补发
        MANUAL_CHECK 报告存在但账本无记录（历史遗留）⇒ 不自动对外发信
  3. 仅当邮件脚本退出码为 0 时 record-sent 才写 mail_sent=True，禁止编造已发送。
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import sys
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_REPORT_DIR = PROJECT_ROOT / "outputs"
DEFAULT_LEDGER = DEFAULT_REPORT_DIR / ".weekly_delivery_ledger.json"


@dataclass(frozen=True)
class Window:
    start: dt.date
    end: dt.date

    @property
    def start_iso(self) -> str:
        return self.start.isoformat()

    @property
    def end_iso(self) -> str:
        return self.end.isoformat()

    @property
    def friday_compact(self) -> str:
        return self.end.strftime("%Y%m%d")

    @property
    def report_name(self) -> str:
        return f"review_weekly_{self.friday_compact}.md"

    def to_dict(self) -> dict[str, str]:
        return {
            "start": self.start_iso,
            "end": self.end_iso,
            "friday_compact": self.friday_compact,
            "report_name": f"review_weekly_{self.friday_compact}.md",
        }


@dataclass(frozen=True)
class GateDecision:
    action: str
    reason: str
    window: dict[str, str]
    report_path: str
    report_sha256: str | None
    ledger_mail_sent: bool | None


def derive_last_complete_week(today: dt.date) -> Window:
    """返回相对 today 最近一个已完整结束的周一~周五（与触发日解耦）。"""
    wd = today.weekday()  # 0=Mon ... 6=Sun
    if wd >= 5:  # 周末：本周周五已过，上一完整周即刚结束的一周
        friday = today - dt.timedelta(days=wd - 4)
    else:  # 工作日：本周尚未结束，上一完整周为上周一~上周五
        friday = today - dt.timedelta(days=wd + 3)
    return Window(start=friday - dt.timedelta(days=4), end=friday)


def sha256_file(path: Path) -> str | None:
    if not path.is_file():
        return None
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def load_ledger(ledger_path: Path) -> dict[str, Any]:
    if not ledger_path.is_file():
        return {}
    try:
        data = json.loads(ledger_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}
    return data if isinstance(data, dict) else {}


def save_ledger(ledger_path: Path, data: dict[str, Any]) -> None:
    ledger_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = ledger_path.with_suffix(ledger_path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, ledger_path)


def decide_gate(
    today: dt.date,
    report_dir: Path = DEFAULT_REPORT_DIR,
    ledger_path: Path = DEFAULT_LEDGER,
    force_revision: bool = False,
) -> GateDecision:
    """给出本轮周度任务的唯一动作，杜绝凭「目标文件不存在」临时判断。"""
    win = derive_last_complete_week(today)
    report_path = Path(report_dir) / win.report_name
    digest = sha256_file(report_path)
    entries = load_ledger(Path(ledger_path))
    entry = entries.get(win.end_iso)
    sent = bool(entry.get("mail_sent")) if isinstance(entry, dict) else None

    if digest is None:
        reason = "目标报告不存在 ⇒ 首次生成；窗口由本机日期推导"
        if sent:
            reason += "（警示：账本显示该窗口上轮已发送，请核实是否重发）"
        action = "RUN"
    elif entry is None or not isinstance(entry, dict):
        action, reason = "MANUAL_CHECK", "报告已存在但交付账本无该窗口记录 ⇒ 不自动对外发信，需人工核实"
    elif not sent:
        action, reason = "RESEND", "账本记录上轮邮件未成功（mail_sent=False）⇒ 允许补发"
    elif force_revision or digest != entry.get("report_sha256"):
        action, reason = "REVISION", "报告内容与已发版本不同或显式要求修订 ⇒ 允许修订版（主题须明示）"
    else:
        action, reason = "SKIP", "报告 sha256 与账本一致且邮件已成功发送 ⇒ 跳过重生成/重发"

    return GateDecision(
        action=action,
        reason=reason,
        window=win.to_dict(),
        report_path=str(report_path),
        report_sha256=digest,
        ledger_mail_sent=sent,
    )


def record_sent(
    today: dt.date,
    report_dir: Path = DEFAULT_REPORT_DIR,
    ledger_path: Path = DEFAULT_LEDGER,
    subject: str = "",
    mail_rc: int = 1,
    sent_at: dt.datetime | None = None,
) -> dict[str, Any]:
    """邮件脚本退出码为 0 时登记交付账本；非 0 仅登记未发送，不编造成功。"""
    win = derive_last_complete_week(today)
    report_path = Path(report_dir) / win.report_name
    digest = sha256_file(report_path)
    entries = load_ledger(Path(ledger_path))
    now = sent_at or dt.datetime.now().astimezone()
    rec = {
        "window_start": win.start_iso,
        "window_end": win.end_iso,
        "report_name": win.report_name,
        "report_path": str(report_path),
        "report_sha256": digest,
        "subject": subject,
        "recorded_at": now.isoformat(timespec="seconds"),
        "mail_rc": mail_rc,
        "mail_sent": mail_rc == 0 and digest is not None,
    }
    entries[win.end_iso] = rec
    save_ledger(Path(ledger_path), entries)
    return rec


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="周度复盘窗口推导与幂等闸门")
    sub = p.add_subparsers(dest="cmd", required=True)

    pw = sub.add_parser("derive-window", help="推导上一完整交易周")
    pw.add_argument("--today", help="覆盖本机当前日期 YYYY-MM-DD（仅测试用）")
    pw.add_argument("--json", action="store_true")

    pg = sub.add_parser("gate", help="给出 RUN/SKIP/REVISION/RESEND/MANUAL_CHECK 决策")
    pg.add_argument("--today", help="覆盖本机当前日期 YYYY-MM-DD（仅测试用）")
    pg.add_argument("--report-dir", default=str(DEFAULT_REPORT_DIR))
    pg.add_argument("--ledger", default=str(DEFAULT_LEDGER))
    pg.add_argument("--force-revision", action="store_true")
    pg.add_argument("--json", action="store_true")

    pr = sub.add_parser("record-sent", help="邮件成功后写入交付账本")
    pr.add_argument("--today", help="覆盖本机当前日期 YYYY-MM-DD（仅测试用）")
    pr.add_argument("--report-dir", default=str(DEFAULT_REPORT_DIR))
    pr.add_argument("--ledger", default=str(DEFAULT_LEDGER))
    pr.add_argument("--subject", default="")
    pr.add_argument("--mail-rc", type=int, default=1)
    pr.add_argument("--json", action="store_true")

    a = p.parse_args(argv)
    today = dt.date.fromisoformat(a.today) if a.today else dt.date.today()

    if a.cmd == "derive-window":
        out = derive_last_complete_week(today).to_dict()
    elif a.cmd == "gate":
        out = asdict(decide_gate(today, Path(a.report_dir), Path(a.ledger), a.force_revision))
    else:
        out = record_sent(today, Path(a.report_dir), Path(a.ledger), a.subject, a.mail_rc)

    if a.json:
        print(json.dumps(out, ensure_ascii=False, indent=2))
    elif a.cmd == "derive-window":
        print(f"WINDOW {out['start']} ~ {out['end']} | FRIDAY {out['friday_compact']} | REPORT {out['report_name']}")
    elif a.cmd == "gate":
        print(f"ACTION {out['action']} | {out['reason']}")
        print(f"WINDOW {out['window']['start']} ~ {out['window']['end']} | REPORT {out['report_path']}")
    else:
        print(f"RECORDED {out['window_end']} mail_sent={out['mail_sent']} mail_rc={out['mail_rc']} sha256={out['report_sha256']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
