# -*- coding: utf-8 -*-
"""
外部变量历史库维护工具（provenance + 冲突闸门，幂等）
----------------------------------------------------
用法：
  1) 查缺口：python _external_manage.py --gap
  2) 入库（推荐结构化 JSON，每个值必须带 provenance）：
     python _external_manage.py --ingest '{"cn10y":{"2026-10-20":{"value":1.65,"source":"neodata","tool":"interest_rate","instrument":"10Y","field":"value","trade_date":"2026-10-20","note":"收盘值"}}}'
  3) 从文件入库：python _external_manage.py --ingest-file <path.json>
  4) 显式允许覆盖冲突值：追加 --allow-overwrite（仍要求 provenance 与 note）
  5) 查看概况：python _external_manage.py --stat
  6) 每日写入守卫：python _external_manage.py --guard [--days 1]
  7) 预演入库：--ingest-file <path.json> --dry-run（不写盘）

红线：只写实测值；缺失留空，不插值、不向前沿用、不编造；默认拒绝静默覆盖。
闸门自 GATE_EFFECTIVE_DATE 起对全部新写入强制 provenance，不论写入路径；
历史存量不追溯伪造 provenance，仅对启用日及之后的值执行守卫。
"""
import argparse
import datetime as dt
import json
import math
import os
import sys

ROOT = os.path.dirname(os.path.abspath(__file__))
HIST = os.path.join(ROOT, "history.json")
EXT = os.path.join(ROOT, "external_history.json")
GATE_EFFECTIVE_DATE = "2026-12-31"
KNOWN_VARS = ("cn10y", "gold_cn", "gold_spot_cn", "copper_cn", "usdcny_fix")
VAR_DEFAULTS = {
    "gold_spot_cn": {
        "name": "上海黄金交易所Au9999现货收盘价",
        "unit": "元/克",
        "freq": "日",
        "source": "上海黄金交易所 via neodata metal_spot_quote",
        "backfill": True,
        "covers": "黄金现货价格类判据；不得与沪金主力合约混用",
    }
}
REQUIRED_PROV = ("source", "tool", "instrument", "field", "trade_date")


def load_json(path, default=None):
    if not os.path.exists(path):
        return default
    with open(path, encoding="utf-8") as handle:
        return json.load(handle)


def trade_dates():
    history = load_json(HIST, {"snapshots": []})
    return [s["date"] for s in history.get("snapshots", [])]


def now_iso():
    return dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")


def cmd_stat(db):
    print(f"变量 {len(db.get('vars', {}))} 个 | updated={db.get('meta', {}).get('updated')}")
    for key, var in db.get("vars", {}).items():
        data = var.get("data", {})
        rng = f"{min(data)}~{max(data)}" if data else "空"
        latest = data[max(data)] if data else None
        print(f"  {key:11s} {len(data):3d} 天 | {rng} | 最新 {latest} {var.get('unit','')}")


def cmd_gap(db):
    dates = trade_dates()
    print(f"交易日 {len(dates)} 天（{dates[0] if dates else '-'} ~ {dates[-1] if dates else '-'}）")
    for key, var in db.get("vars", {}).items():
        missing = [date for date in dates if date not in var.get("data", {})]
        tag = "✓齐" if not missing else f"缺 {len(missing)} 天"
        print(f"  {key:11s} {tag}" + (f" → 最近缺口 {missing[-5:]}" if missing else ""))
    return 0


def normalize_prov(var, date, raw):
    if not isinstance(raw, dict):
        raise ValueError("must be an object with value and provenance")
    missing = [key for key in REQUIRED_PROV if not raw.get(key)]
    if missing:
        raise ValueError(f"provenance missing fields: {missing}")
    value = raw.get("value")
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise ValueError(f"value must be a finite number, got {value!r}")
    if str(raw["trade_date"]) != date:
        raise ValueError(f"trade_date mismatch: key={date}, provenance={raw['trade_date']}")
    instrument = str(raw["instrument"])
    if var == "gold_cn" and ("AU9999" in instrument.upper() or "现货" in instrument):
        raise ValueError("gold_cn only accepts SHF main contract; spot gold must use gold_spot_cn")
    if var == "gold_spot_cn" and not ("AU9999" in instrument.upper() or "现货" in instrument or "SPOT" in instrument.upper()):
        raise ValueError("gold_spot_cn only accepts spot gold instruments")
    return {
        "value": float(value),
        "source": str(raw["source"]),
        "tool": str(raw["tool"]),
        "instrument": instrument,
        "field": str(raw["field"]),
        "trade_date": date,
        "fetched_at": str(raw.get("fetched_at") or now_iso()),
        "note": str(raw.get("note") or ""),
    }


def check_provenance_guard(db, dates, effective_date=GATE_EFFECTIVE_DATE, lookback_days=1):
    """检查闸门启用日及其后的外部变量写入是否全部带合规 provenance。

    无论每日构建脚本走哪条写入路径，只要新值缺 provenance / 日期归属错位 /
    跨口径污染，本守卫即判 FAIL；未裁决冲突判 WARN。历史存量不追溯伪造。
    """
    written_dates = {d for item in (db.get("vars") or {}).values()
                     for d in (item.get("data", {}) or {})}
    all_dates = sorted(set(dates) | written_dates)
    ingested_pairs = set()
    for entry in (db.get("meta") or {}).get("ingested_dates", []) or []:
        if "|" in str(entry):
            v, d = str(entry).split("|", 1)
            ingested_pairs.add((v, d))
    recent = [d for d in all_dates[-max(1, lookback_days):] if d >= effective_date]
    checked = sorted(set(recent) | {d for _, d in ingested_pairs})
    fail = []
    warn = []

    def check_pair(var, date, data, prov):
        if date not in data:
            fail.append(f"{var} {date}: 闸门入库记录缺数据")
            return
        p = prov.get(date)
        if not isinstance(p, dict):
            fail.append(f"{var} {date}: 缺 provenance")
        elif str(p.get("trade_date")) != date:
            fail.append(f"{var} {date}: provenance.trade_date 错位({p.get('trade_date')})")
        elif var == "gold_cn" and ("AU9999" in str(p.get("instrument", "")).upper()
                                   or "现货" in str(p.get("instrument", ""))):
            fail.append(f"{var} {date}: 现货混入沪金主力口径")

    for var, item in (db.get("vars") or {}).items():
        data = item.get("data", {}) or {}
        prov = item.get("provenance", {}) or {}
        # 1) 生效日及之后的新写入：按变量全量检查
        for date in recent:
            if date in data:
                check_pair(var, date, data, prov)
        # 2) 经闸门入库的历史日期：按 (var, date) 精确检查，不扩散到历史存量
        for v, d in sorted(ingested_pairs):
            if v == var:
                check_pair(var, d, data, prov)
        if var == "gold_cn":
            for date, p in prov.items():
                if "AU9999" in str(p.get("instrument", "")).upper() or "现货" in str(p.get("instrument", "")):
                    fail.append(f"{var} {date}: 历史 provenance 含现货口径")
    unresolved = [c for c in (db.get("meta") or {}).get("conflicts", [])
                  if c.get("resolution") == "rejected"]
    if unresolved:
        warn.append(f"未裁决冲突 {len(unresolved)} 条（默认拒绝静默覆盖）")
    status = "FAIL" if fail else "WARN" if warn else "PASS"
    return {
        "status": status,
        "effective_date": effective_date,
        "checked_dates": checked,
        "fail": fail,
        "warn": warn,
    }


def ingest_into(db, payload, allow_overwrite=False):
    """将结构化外部变量写入内存 db，返回 (added, updated, rejected, conflicts)。"""
    added = 0
    updated = 0
    rejected = []
    conflicts = []
    for var, mapping in payload.items():
        if var not in KNOWN_VARS:
            print(f"  [SKIP] 未知变量 {var}（已知：{', '.join(KNOWN_VARS)}）")
            continue
        if var not in db.setdefault("vars", {}):
            db["vars"][var] = dict(VAR_DEFAULTS.get(var, {"name": var, "unit": "", "freq": "日"}))
            db["vars"][var].setdefault("data", {})
            db["vars"][var].setdefault("provenance", {})
        data = db["vars"][var].setdefault("data", {})
        provenance = db["vars"][var].setdefault("provenance", {})
        if not isinstance(mapping, dict):
            rejected.append((var, "*", "mapping must be an object"))
            continue
        for date, raw in mapping.items():
            try:
                prov = normalize_prov(var, date, raw)
            except ValueError as exc:
                rejected.append((var, date, str(exc)))
                continue
            value = prov["value"]
            old = data.get(date)
            if old == value:
                if date not in provenance:
                    provenance[date] = prov
                    updated += 1
                ingested = db.setdefault("meta", {}).setdefault("ingested_dates", [])
                key = f"{var}|{date}"
                if key not in ingested:
                    ingested.append(key)
                print(f"  = {var} {date}: 值相同，保留")
                continue
            if old is not None and not allow_overwrite:
                conflict = {
                    "var": var,
                    "date": date,
                    "old_value": old,
                    "new_value": value,
                    "provenance": prov,
                    "created_at": now_iso(),
                    "resolution": "rejected",
                }
                conflicts.append(conflict)
                rejected.append((var, date, f"conflict old={old} new={value}; use --allow-overwrite"))
                continue
            if old is not None and not prov.get("note"):
                rejected.append((var, date, "overwrite requires provenance.note"))
                continue
            data[date] = value
            provenance[date] = prov
            ingested = db.setdefault("meta", {}).setdefault("ingested_dates", [])
            key = f"{var}|{date}"
            if key not in ingested:
                ingested.append(key)
            if old is None:
                added += 1
            else:
                updated += 1
            print(f"  + {var} {date}: {value}")
    return added, updated, rejected, conflicts


def cmd_ingest(db, payload, allow_overwrite=False, dry_run=False):
    added, updated, rejected, conflicts = ingest_into(db, payload, allow_overwrite)
    if conflicts:
        db.setdefault("meta", {}).setdefault("conflicts", []).extend(conflicts)
    if not dry_run and (added or updated or conflicts):
        db.setdefault("meta", {})["updated"] = dt.date.today().isoformat()
        tmp = EXT + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            json.dump(db, handle, ensure_ascii=False, indent=1)
        os.replace(tmp, EXT)
    tag = "[DRY-RUN]" if dry_run else "[OK]"
    print(f"{tag} 新增 {added}，更新 {updated}，拒绝 {len(rejected)}")
    for var, date, reason in rejected:
        print(f"  [REJECT] {var} {date}: {reason}")
    return 2 if rejected else 0


def cmd_guard(db, lookback_days=1):
    res = check_provenance_guard(db, trade_dates(), lookback_days=lookback_days)
    print(f"[GUARD] {res['status']} | 启用日 {res['effective_date']} | 检查日 {res['checked_dates']}")
    for item in res["fail"]:
        print(f"  [FAIL] {item}")
    for item in res["warn"]:
        print(f"  [WARN] {item}")
    return 1 if res["fail"] else 0


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--gap", action="store_true", help="列出缺口日期")
    parser.add_argument("--stat", action="store_true", help="查看概况")
    parser.add_argument("--guard", action="store_true", help="校验闸门启用日后的写入 provenance")
    parser.add_argument("--days", type=int, default=1, help="--guard 回溯交易日数")
    parser.add_argument("--ingest", type=str, help="入库结构化 JSON 字符串")
    parser.add_argument("--ingest-file", type=str, help="入库 JSON 文件路径")
    parser.add_argument("--allow-overwrite", action="store_true", help="显式允许覆盖冲突值")
    parser.add_argument("--dry-run", action="store_true", help="预演入库，不写盘")
    args = parser.parse_args()

    db = load_json(EXT, None)
    if db is None:
        print(f"[ERROR] 未找到 {EXT}，请先运行 _seed_external.py 建库")
        return 1
    if args.stat:
        cmd_stat(db)
        return 0
    if args.gap:
        return cmd_gap(db)
    if args.guard:
        return cmd_guard(db, args.days)
    if args.ingest:
        return cmd_ingest(db, json.loads(args.ingest), args.allow_overwrite, args.dry_run)
    if args.ingest_file:
        with open(args.ingest_file, encoding="utf-8") as handle:
            return cmd_ingest(db, json.load(handle), args.allow_overwrite, args.dry_run)
    cmd_stat(db)
    print("\n提示：--gap 查缺口 | --ingest '<json>' 入库 | --guard 写入守卫 | --stat 概况")
    return 0


if __name__ == "__main__":
    sys.exit(main())
