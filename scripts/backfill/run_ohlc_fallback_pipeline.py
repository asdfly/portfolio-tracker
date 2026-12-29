#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""ETF OHLCV 兜底巡检韧性执行器（P2，2026-11-12）。

封装 check →（按需）fetch → backfill → recheck 全流程，附加：
  - 前置盘健康探测（touch + 读回 + 剩余空间），D: 盘瞬断早暴露；
  - 各步骤有限重试（默认 3 次 × 退避），吸收 D: 盘瞬断 / 网络抖动；
  - 复用仓库既有三脚本（check_etf_price_gaps.py / _akshare_fetch_westock.py /
    backfill_etf_price_history_westock.py），不改变其语义，只加壳。

缺口判定、窗口计算、邮件、LAST_SKIP 仍由自动化 prompt 负责；本脚本只承担
「数据管线 + 韧性」，可被自动化命令直接调用：

  venv313/Scripts/python.exe scripts/backfill/run_ohlc_fallback_pipeline.py \
      --start <start> --end <end> [--codes ...] [--no-fetch-if-no-gap]

退出码：0=全流程完成（无论是否真有缺口）；2=盘健康探测失败；其他=流程中断。
"""
import argparse
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from config.settings import DATABASE_PATH  # noqa: E402

_SCRIPTS = os.path.join(ROOT, "scripts", "backfill")
_CHECK = os.path.join(_SCRIPTS, "check_etf_price_gaps.py")
_FETCH = os.path.join(_SCRIPTS, "_akshare_fetch_westock.py")
_BACKFILL = os.path.join(_SCRIPTS, "backfill_etf_price_history_westock.py")
_PY = os.path.join(ROOT, "venv313", "Scripts", "python.exe")

CANONICAL = [
    "159220", "159267", "159300", "159650", "159732", "159770", "159796",
    "159819", "159949", "159992", "510300", "510500", "511380", "511520",
    "512010", "512100", "512810", "515010", "515120", "516160", "561910",
    "563020", "588000",
]


def disk_healthy(min_free_mb=200):
    """盘健康探测：在 DATABASE_PATH 同级目录 touch+读回，并检查剩余空间。

    返回 (ok, detail)。任何异常（瞬断、权限、空间不足）⇒ ok=False，使流程早失败而非
    在 etf_price_history 写一半时炸。
    """
    probe_dir = os.path.dirname(str(DATABASE_PATH))
    probe = os.path.join(probe_dir, ".disk_health_probe")
    try:
        with open(probe, "w", encoding="utf-8") as fh:
            fh.write("ok")
        with open(probe, "r", encoding="utf-8") as fh:
            if fh.read() != "ok":
                return False, "读回内容不一致（疑似盘损坏）"
        os.remove(probe)
        total, used, free = shutil.disk_usage(probe_dir)
        free_mb = free // (1024 * 1024)
        if free_mb < min_free_mb:
            return False, f"剩余空间不足：{free_mb}MB < {min_free_mb}MB"
        return True, f"ok (free={free_mb}MB)"
    except Exception as e:  # noqa: BLE001
        return False, f"{type(e).__name__}: {e}"


def _run(cmd, retries=3, backoff=5):
    """运行子命令，瞬断/非零退出有限重试；返回 (rc, stdout, stderr)。

    重试针对「瞬态」失败：返回码非 0 或 subprocess 启动异常（如 D: 盘瞬断
    FileNotFoundError/PermissionError）。最后一次失败如实返回。
    """
    last = (None, "", "")
    for attempt in range(1, retries + 1):
        try:
            p = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
            last = (p.returncode, p.stdout, p.stderr)
            if p.returncode == 0:
                return last
            sys.stderr.write(
                f"[RETRY][{attempt}/{retries}] 非零退出 rc={p.returncode} "
                f"cmd={os.path.basename(cmd[1]) if len(cmd) > 1 else cmd}\n"
            )
        except (OSError, subprocess.SubprocessError) as e:
            last = (None, "", f"{type(e).__name__}: {e}")
            sys.stderr.write(f"[RETRY][{attempt}/{retries}] 启动异常 {last[2]}\n")
        if attempt < retries:
            time.sleep(backoff)
    return last


def run_check(codes):
    """运行 check 脚本（只读），解析关键字段返回 dict；exit 由调用方据 gap 决策。"""
    rc, out, err = _run([_PY, _CHECK, "--codes", ",".join(codes)])
    res = {"rc": rc, "raw": out, "err": err}
    for line in out.splitlines():
        if "=" not in line:
            continue
        k, v = line.split("=", 1)
        res[k.strip()] = v.strip()
    return res


def run_fetch(codes, start, end, sleep=2):
    """全量 akshare-Sina 拉取；返回 (rc, stdout)。"""
    return _run([
        _PY, _FETCH, "--codes", ",".join(codes),
        "--start", start, "--end", end, "--sleep", str(sleep),
    ])


def run_backfill(verify=True, safe=True, source="akshare_sina"):
    """入库校验；返回 rc。"""
    cmd = [_PY, _BACKFILL, "--dir", os.path.join(_SCRIPTS, "data"),
           "--pattern", "etf_westock_[0-9][0-9][0-9][0-9][0-9][0-9].json",
           "--source", source]
    if verify:
        cmd.append("--verify")
    if safe:
        cmd.append("--safe")
    return _run(cmd)[0]


def pipeline(start, end, codes=None, auto_fetch=True):
    """编排：check →（按需）fetch → backfill → recheck。返回结果 dict。"""
    codes = codes or CANONICAL
    res = {"disk_ok": None, "disk_detail": "", "stages": {}}

    ok, detail = disk_healthy()
    res["disk_ok"], res["disk_detail"] = ok, detail
    if not ok:
        res["fatal"] = f"盘健康探测失败：{detail}"
        return res

    before = run_check(codes)
    res["stages"]["check_before"] = before
    rc = before.get("rc")
    # 退出码语义：0=无缺口；1=有缺口；2=库/表异常
    if rc == 2:
        res["fatal"] = "check 报库/表异常（exit 2），不执行兜底"
        return res
    gap = bool(before.get("TAIL_GAPS") not in (None, "NONE", "")
               or before.get("MID_HOLES") not in (None, "NONE", "")
               or before.get("FULL_STOP_GAPS") not in (None, "NONE", ""))

    fetched_rc = None
    if gap and auto_fetch:
        fetched_rc, fout, ferr = run_fetch(codes, start, end)
        res["stages"]["fetch"] = {"rc": fetched_rc, "out": fout, "err": ferr}
        back_rc = run_backfill()
        res["stages"]["backfill"] = {"rc": back_rc}
    elif gap and not auto_fetch:
        res["stages"]["fetch"] = {"rc": None, "note": "auto_fetch=False，跳过取数"}
    else:
        res["stages"]["fetch"] = {"note": "无缺口，跳过取数"}

    after = run_check(codes)
    res["stages"]["check_after"] = after
    after_gap = bool(after.get("TAIL_GAPS") not in (None, "NONE", "")
                     or after.get("MID_HOLES") not in (None, "NONE", "")
                     or after.get("FULL_STOP_GAPS") not in (None, "NONE", ""))
    res["gaps_cleared"] = gap and not after_gap
    res["residual_gap"] = after_gap
    return res


def main():
    ap = argparse.ArgumentParser(description="ETF OHLCV 兜底巡检韧性执行器")
    ap.add_argument("--start", required=True, help="fetch 窗口起点 YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="fetch 窗口终点 YYYY-MM-DD")
    ap.add_argument("--codes", default=",".join(CANONICAL), help="逗号分隔 6 位码")
    ap.add_argument("--no-fetch-if-no-gap", action="store_true",
                   help="无缺口时连取数都不跑（默认有缺口才取）")
    args = ap.parse_args()

    codes = [s.strip() for s in args.codes.split(",") if s.strip()]
    # --no-fetch-if-no-gap 映射到 auto_fetch：有缺口才取，无缺口恒不取，故 auto_fetch 恒 True
    res = pipeline(args.start, args.end, codes, auto_fetch=True)

    print("=== 韧性执行器结果 ===")
    print(f"disk_healthy: {res['disk_ok']} ({res['disk_detail']})")
    if res.get("fatal"):
        print(f"FATAL: {res['fatal']}")
        sys.exit(2)
    print(f"gaps_cleared: {res.get('gaps_cleared')}  residual_gap: {res.get('residual_gap')}")
    sys.exit(0 if not res.get("residual_gap") else 1)


if __name__ == "__main__":
    main()
