#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1 idempotent sector f/p/pt backfill from a validated NeoData seed.

Only null cells are filled. Existing DataBao truths are never overwritten.
"""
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
SEED = ROOT / "data/.neotmp/research_gap_20261230/seed_sector_history.json"
BACKUP_ROOT = ROOT / "data/backups"


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def save(path, obj):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(tmp, path)


def now_iso():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")


def add_source(snapshot, key, text):
    sources = snapshot.get("sources")
    if isinstance(sources, dict):
        sources[key] = text
    elif isinstance(sources, list):
        if text not in sources:
            sources.append(text)
    else:
        snapshot["sources"] = [text]


def append_note(snapshot, marker):
    note = snapshot.setdefault("note", "")
    if marker not in note:
        snapshot["note"] = note + ("｜" if note else "") + marker


def update_html_snaps(history):
    text = HTML.read_text(encoding="utf-8")
    match = re.search(r"const\s+SNAPS\s*=\s*", text)
    if not match:
        raise RuntimeError("SNAPS anchor missing")
    snaps, end = json.JSONDecoder().raw_decode(text[match.end():])
    by_date = {s["date"]: s for s in history["snapshots"]}
    changed = 0
    for date, source in by_date.items():
        target = snaps.get(date)
        if target is None:
            continue
        key = "SECTORS" if "SECTORS" in target else "sectors" if "sectors" in target else None
        if key is None:
            continue
        target_rows = {row.get("n"): row for row in target[key]}
        for row in source.get("sectors", []):
            html_row = target_rows.get(row.get("n"))
            if html_row is None:
                continue
            for field in ("f", "p", "pt"):
                if field in row:
                    html_row[field] = row[field]
        changed += 1
    replacement = json.dumps(snaps, ensure_ascii=False, indent=2)
    text = text[:match.end()] + replacement + text[match.end() + end:]
    HTML.write_text(text, encoding="utf-8")
    return changed


def backup_files():
    stamp = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).strftime("%Y%m%d_%H%M%S")
    dest = BACKUP_ROOT / f"research_gap_p1_sector_{stamp}"
    dest.mkdir(parents=True, exist_ok=False)
    for path in (HIST, RESEARCH_HIST, HTML):
        if path.exists():
            shutil.copy2(path, dest / path.name)
    return dest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    history = load(HIST)
    seed = load(SEED)
    if seed.get("source") != "neodata_mcp":
        raise RuntimeError("unexpected seed source")
    flows = {d.replace("-", ""): v for d, v in seed["flows"].items()}
    quotes = {d.replace("-", ""): v for d, v in seed["quotes"].items()}
    by_date = {s["date"]: s for s in history["snapshots"]}
    totals = {"f": 0, "p": 0, "pt": 0}
    plans = []

    for snapshot in history["snapshots"]:
        date = snapshot["date"]
        compact = date.replace("-", "")
        flow_rows = flows.get(compact, {})
        quote_rows = quotes.get(compact, {})
        if not flow_rows and not quote_rows:
            continue
        sector_rows = {row.get("n"): row for row in snapshot.get("sectors", [])}
        if len(sector_rows) != 31:
            raise RuntimeError(f"{date}: expected 31 sectors, got {len(sector_rows)}")
        missing_seed = (set(flow_rows) | set(quote_rows)) - set(sector_rows)
        if missing_seed:
            raise RuntimeError(f"{date}: seed sectors absent in history: {sorted(missing_seed)}")
        counts = {"f": 0, "p": 0, "pt": 0}
        for name, row in sector_rows.items():
            if name in flow_rows and row.get("f") is None:
                row["f"] = round(float(flow_rows[name]), 4)
                counts["f"] += 1
            if name in quote_rows:
                quote = quote_rows[name]
                if row.get("p") is None:
                    row["p"] = float(quote["p"])
                    counts["p"] += 1
                if row.get("pt") is None:
                    row["pt"] = float(quote["pt"])
                    counts["pt"] += 1
        if any(counts.values()):
            plans.append((date, counts))
            for key in totals:
                totals[key] += counts[key]

    print("planned", plans)
    print("totals", totals)
    if not args.apply:
        print("dry-run only")
        return
    if not plans:
        print("no changes")
        return

    backup = backup_files()
    print("backup", backup)
    applied = []
    for date, counts in plans:
        snapshot = by_date[date]
        markers = []
        if counts["f"]:
            markers.append(f"P1行业资金回填：NeoData capital_flow补空{counts['f']}格，既有数据宝真值未覆盖")
            add_source(snapshot, "行业资金", "NeoData capital_flow历史回填（neodata_mcp），仅补空值")
        if counts["p"] or counts["pt"]:
            markers.append(
                f"P1行业行情回填：NeoData quote_and_kline补空p {counts['p']}格、pt {counts['pt']}格"
            )
            add_source(snapshot, "行业涨跌幅", "NeoData quote_and_kline历史回填（neodata_mcp），仅补空值")
        for marker in markers:
            append_note(snapshot, marker)
        snapshot["revision"] = int(snapshot.get("revision", 0)) + 1
        snapshot["fetchedAt"] = now_iso()
        applied.append((date, counts, snapshot["revision"]))

    save(HIST, history)
    save(RESEARCH_HIST, history)
    html_dates = update_html_snaps(history)
    print("applied", applied)
    print("html snapshots synced", html_dates)


if __name__ == "__main__":
    main()
