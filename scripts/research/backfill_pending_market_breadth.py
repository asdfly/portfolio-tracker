#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Fill the one verified pending market-breadth value for 2026-10-19."""
import argparse
import datetime as dt
import json
import os
import re
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HIST = ROOT / "outputs/history.json"
RESEARCH_HIST = ROOT / "research/sector_rotation/history.json"
HTML = ROOT / "outputs/A股行业轮动与资金流向监控仪表盘.html"
SOURCE = ROOT / "data/.neotmp/research_gap_20261230/westock_market_20261019_updown.json"
DATE = "2026-10-19"
MARKER = "P1涨跌停回填：腾讯自选股市场总览"


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, obj):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def now_iso():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    payload = load(SOURCE)
    row = payload["data"]["row"]
    if payload["data"]["date"] != DATE or row["CNT_REACH_UPLIMIT"] != 46 or row["CNT_REACH_DNLIMIT"] != 3:
        raise RuntimeError("source payload validation failed")
    value = f"{row['CNT_REACH_UPLIMIT']} / {row['CNT_REACH_DNLIMIT']}"
    detail = "涨停46/跌停3（腾讯自选股市场总览，2026-10-19收盘）"

    history = load(HIST)
    snapshot = next(s for s in history["snapshots"] if s["date"] == DATE)
    item = next(x for x in snapshot["strip"] if x.get("k") == "涨停 / 跌停")
    print("current", item["v"], "target", value)
    if item.get("v") == value and MARKER in snapshot.get("note", ""):
        print("already applied")
        return
    if item.get("v") not in (None, "", "— / —", "待披露"):
        raise RuntimeError(f"refusing to overwrite existing value: {item.get('v')!r}")
    if not args.apply:
        print("dry-run only")
        return

    stamp = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y%m%d_%H%M%S")
    backup = ROOT / "data/backups" / f"research_gap_p1_pending_{stamp}"
    backup.mkdir(parents=True, exist_ok=False)
    for path in (HIST, RESEARCH_HIST, HTML):
        shutil.copy2(path, backup / path.name)

    item["v"] = value
    item["x"] = detail
    item["c"] = "down"
    note = snapshot.setdefault("note", "")
    if MARKER not in note:
        snapshot["note"] = note + ("｜" if note else "") + MARKER + "：46 / 3，替换原“— / —”。"
    source_text = "腾讯自选股 data_market_overview 2026-10-19 updown，涨停46/跌停3"
    sources = snapshot.get("sources")
    if isinstance(sources, dict):
        sources["市场广度"] = source_text
    elif isinstance(sources, list):
        if source_text not in sources:
            sources.append(source_text)
    else:
        snapshot["sources"] = [source_text]
    snapshot["revision"] = int(snapshot.get("revision", 0)) + 1
    snapshot["fetchedAt"] = now_iso()
    save(HIST, history)
    save(RESEARCH_HIST, history)

    text = HTML.read_text(encoding="utf-8")
    match = re.search(r"const\s+SNAPS\s*=\s*", text)
    snaps, end = json.JSONDecoder().raw_decode(text[match.end():])
    target = snaps[DATE]
    strip_key = "STRIP" if "STRIP" in target else "strip"
    html_item = next(x for x in target[strip_key] if x.get("k") == "涨停 / 跌停")
    html_item.update({"v": value, "x": detail, "c": "down"})
    replacement = json.dumps(snaps, ensure_ascii=False, indent=2)
    HTML.write_text(text[:match.end()] + replacement + text[match.end() + end:], encoding="utf-8")
    print("backup", backup)
    print("applied", DATE, value, "revision", snapshot["revision"])


if __name__ == "__main__":
    main()
