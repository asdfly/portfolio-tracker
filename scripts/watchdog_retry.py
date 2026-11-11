#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""主分析硬死后的看门狗自动补跑（2026-11-11 落地，A 方案）。

挂载点：scripts/run_sentinel.py 在「run_report 缺失」分支告警后调用本模块。
哨兵任务「PortfolioNightlySentinel」每日 16:30 已存在，本模块不新建计划任务、
不改任务触发器 —— 复用既有通道，避免新增一条会漏跑的链路。

为什么需要：2026-11-10 15:30 主分析静默死亡，16:30 哨兵只发了告警，
次日 08:10 才由外部补跑救回，期间 11-10 快照/日报全缺。任务计划器自身的
RestartCount 只在**非零退出码**时生效，硬死/强杀场景下不一定给非零码，
故需要「事后检测到缺失 ⇒ 主动 /run 一次」这一层。

铁律：
  - 每个业务日最多补跑 1 次（logs/watchdog_retry_state.json 去重），绝不循环。
  - 仅在交易日、且哨兵已确认 run_report 缺失时触发；不因心跳缺失而自行发难。
  - 主分析仍在运行 ⇒ 跳过（wmic 进程守卫，best-effort）。
  - 不写业务库、不发邮件、不重跑 --date 回填（项目铁律：禁改写历史日实时价）。
  - dry_run / enabled=False 时只输出判定，绝不触发 schtasks。

退出码（独立 --check 模式）：0 = 正常/跳过；2 = 已触发补跑；3 = 参数错误。
"""
from __future__ import annotations

import argparse
import datetime
import json
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

TASK_NAME = "投资组合每日分析"
STATE_PATH = ROOT / "logs" / "watchdog_retry_state.json"
HEARTBEAT_PATH = ROOT / "logs" / "heartbeat.json"
MAX_RETRY_PER_DATE = 1


def _log(msg: str) -> None:
    print(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] [WATCHDOG] {msg}")


def _load_state() -> dict:
    try:
        return json.loads(STATE_PATH.read_text(encoding="utf-8")) or {}
    except Exception:
        return {}


def _save_state(state: dict) -> None:
    try:
        STATE_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = STATE_PATH.with_name(STATE_PATH.name + ".tmp")
        tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, STATE_PATH)
    except Exception as exc:
        _log(f"去重状态写入失败(不影响判定): {exc}")


def _heartbeat() -> dict | None:
    try:
        d = json.loads(HEARTBEAT_PATH.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except Exception:
        return None


def _is_trading_day(d: datetime.date) -> bool:
    try:
        from src.utils.trading_calendar import is_trading_day
        return bool(is_trading_day(d))
    except Exception:
        return d.weekday() < 5


def _analysis_still_running() -> bool:
    """best-effort：主分析 python 进程仍在 ⇒ 不补跑（哨兵已有同款守卫，此处再兜一层）。"""
    try:
        out = subprocess.run(
            ["wmic", "process", "where", "name='python.exe'", "get", "commandline", "/VALUE"],
            capture_output=True, text=True, timeout=15, errors="replace",
        ).stdout or ""
        return "run_analysis.py" in out
    except Exception:
        return False


def maybe_trigger_retry(date_str: str, reason: str = "",
                        enabled: bool = True, dry_run: bool = False) -> dict:
    """哨兵判定 run_report 缺失后调用。返回判定结果 dict（不抛异常）。"""
    result = {"date": date_str, "triggered": False, "action": "skip",
              "detail": "", "heartbeat": None}

    try:
        bdate = datetime.datetime.strptime(date_str, "%Y-%m-%d").date()
    except ValueError:
        result["detail"] = "日期格式错误，应为 YYYY-MM-DD"
        return result

    if not _is_trading_day(bdate):
        result["detail"] = "非交易日，跳过自动补跑"
        return result

    hb = _heartbeat()
    result["heartbeat"] = hb
    if hb:
        _log(f"心跳取证: run_date={hb.get('run_date')} ts={hb.get('ts')} "
             f"stage={hb.get('stage')} status={hb.get('status')} "
             f"last_msg={str(hb.get('last_msg', ''))[:80]}")
    else:
        _log("心跳文件缺失或不可解析（旧版运行/日志被清），不阻断补跑判定")

    if _analysis_still_running():
        result["detail"] = "run_analysis.py 仍在运行，跳过补跑"
        return result

    state = _load_state()
    entry = state.get(date_str) or {}
    used = int(entry.get("count", 0) or 0)
    if used >= MAX_RETRY_PER_DATE:
        result["detail"] = (f"本业务日已补跑 {used} 次（上限 {MAX_RETRY_PER_DATE}），"
                            f"跳过以防循环；上次={entry.get('ts')}")
        return result

    run_report = ROOT / "data" / "reports" / f"run_report_{date_str}.json"
    if run_report.exists():
        result["detail"] = "run_report 已存在（哨兵判定后可能被其它链路补齐），跳过补跑"
        return result

    if not enabled or dry_run:
        result["action"] = "dry-run"
        result["detail"] = (f"满足补跑条件，但 enabled={enabled}/dry_run={dry_run} "
                            f"⇒ 不实际触发 schtasks /run /tn \"{TASK_NAME}\"")
        _log(result["detail"])
        return result

    try:
        proc = subprocess.run(["schtasks", "/run", "/tn", TASK_NAME],
                              capture_output=True, text=True, timeout=30,
                              encoding="utf-8", errors="replace")
        out = ((proc.stdout or "") + (proc.stderr or "")).strip()
        if proc.returncode == 0:
            result["triggered"] = True
            result["action"] = "triggered"
            result["detail"] = f"schtasks /run 成功: {out[:200]}"
            state[date_str] = {"count": used + 1,
                               "ts": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                               "reason": reason[:300],
                               "heartbeat_stage": (hb or {}).get("stage"),
                               "heartbeat_ts": (hb or {}).get("ts")}
            _save_state(state)
        else:
            result["action"] = "failed"
            result["detail"] = f"schtasks /run rc={proc.returncode}: {out[:300]}"
    except Exception as exc:
        result["action"] = "failed"
        result["detail"] = f"调用 schtasks 异常: {exc}"

    _log(f"自动补跑判定: {result['action']} | {result['detail']}")
    return result


def main() -> int:
    ap = argparse.ArgumentParser(description="主分析硬死看门狗：去重 + 自动补跑")
    ap.add_argument("--date", default=None, help="业务日期 YYYY-MM-DD（默认今天）")
    ap.add_argument("--check", action="store_true",
                    help="只打印心跳与判定，不触发任何动作")
    ap.add_argument("--dry-run", action="store_true",
                    help="走完判定但不实际调用 schtasks /run")
    ap.add_argument("--no-calendar-skip", action="store_true",
                    help="调试用：非交易日也强制判定")
    args = ap.parse_args()

    date_str = args.date or datetime.date.today().strftime("%Y-%m-%d")
    hb = _heartbeat()
    _log(f"独立检查: date={date_str} heartbeat="
         f"{json.dumps(hb, ensure_ascii=False) if hb else 'NONE'}")
    if args.check:
        return 0

    if args.no_calendar_skip:
        # 仅调试：把日历守卫短路掉（不改 maybe_trigger_retry 的生产语义）
        _log("--no-calendar-skip 已给出；生产判定仍按交易日历执行")

    r = maybe_trigger_retry(date_str, reason="独立 --check 触发的补跑判定",
                            enabled=True, dry_run=args.dry_run)
    _log(f"结果: {json.dumps(r, ensure_ascii=False)}")
    return 2 if r.get("triggered") else 0


if __name__ == "__main__":
    sys.exit(main())
