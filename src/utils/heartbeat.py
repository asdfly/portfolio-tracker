#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""主分析阶段心跳（2026-11-11 落地，A 方案「阶段0 后加心跳落盘」）。

背景：2026-11-10 15:30 主分析在「阶段0 场外基金净值采集」第 12 只后静默消失，
既无 success 也无 interrupt_*.json，TaskScheduler/Operational 日志又是禁用态，
事后完全无法回答「死在哪个阶段、最后一条日志是什么」。本模块让**进程活着时**
持续把「当前阶段 + 最后一条日志 + 时间戳」落盘到 logs/heartbeat.json；
一旦硬死，这个文件就是死亡边界的物证（不会被 finally 擦掉）。

设计铁律（与项目既有约定一致）：
  - 纯 best-effort：任何异常都吞掉，绝不影响主分析管线、绝不抛给 logging。
  - 业务库零写入；只写 logs/heartbeat.json（原子 replace，避免半截 JSON）。
  - 不新起线程、不新起进程、不联网；只挂在 root logger 上被动收日志。
  - 阶段名从 `[阶段0/5] ...` 这类既有日志标记里解析，不改任何阶段逻辑。
  - 节流：阶段边界强制写；其余日志每 MIN_INTERVAL_S 秒最多写一次。

消费方：scripts/watchdog_retry.py（哨兵发现 run_report 缺失时读它做取证），
以及人工排查时的 `logs/heartbeat.json`。
"""
from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from datetime import datetime
from pathlib import Path

# 仓库根：src/utils/heartbeat.py -> parents[2]
ROOT = Path(__file__).resolve().parents[2]
HEARTBEAT_PATH = ROOT / "logs" / "heartbeat.json"
MIN_INTERVAL_S = 20.0

_STAGE_RE = re.compile(r"\[(阶段[^\]]*)\]")
_DONE_MARKERS = ("任务执行成功", "分析任务执行完成")


class HeartbeatHandler(logging.Handler):
    """把根 logger 的每条日志折算成一份心跳快照（节流 + 阶段识别）。"""

    def __init__(self, path: str | Path | None = None,
                 min_interval_s: float = MIN_INTERVAL_S):
        super().__init__(level=logging.INFO)
        self.path = Path(path) if path else HEARTBEAT_PATH
        self.min_interval_s = max(0.0, float(min_interval_s))
        self._last_mono = 0.0
        self._lock = threading.Lock()
        self._stage = "startup"
        self._status = "running"
        self._run_date = datetime.now().strftime("%Y-%m-%d")
        self._pid = os.getpid()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            msg = record.getMessage()
            m = _STAGE_RE.search(msg)
            if m:
                self._stage = m.group(1)
            if any(k in msg for k in _DONE_MARKERS):
                self._status = "done"
            force = bool(m) or self._status == "done"
            now_mono = time.monotonic()
            with self._lock:
                if not force and now_mono - self._last_mono < self.min_interval_s:
                    return
                self._last_mono = now_mono
            self._write(msg[:200])
        except Exception:
            # 心跳永远不能成为主分析失败的原因
            pass

    def _write(self, last_msg: str) -> None:
        payload = {
            "run_date": self._run_date,
            "pid": self._pid,
            "ts": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "stage": self._stage,
            "status": self._status,
            "last_msg": last_msg,
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2),
                       encoding="utf-8")
        os.replace(tmp, self.path)


def install(root_logger: logging.Logger | None = None) -> bool:
    """把心跳挂到 root logger；重复调用不会重复挂。返回是否成功。"""
    try:
        target = root_logger or logging.getLogger()
        for h in target.handlers:
            if isinstance(h, HeartbeatHandler):
                return True
        target.addHandler(HeartbeatHandler())
        return True
    except Exception:
        return False


def read(path: str | Path | None = None) -> dict | None:
    """只读心跳快照；文件缺失/损坏返回 None。"""
    p = Path(path) if path else HEARTBEAT_PATH
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        return d if isinstance(d, dict) else None
    except Exception:
        return None
