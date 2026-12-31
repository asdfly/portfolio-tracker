# -*- coding: utf-8 -*-
"""C：外部变量逐日回源补采（只补空值、邻域口径可证、provenance 与冲突闸门）。

证据目录：data/.neotmp/research_gap_20261230/（九份 NeoData 原始返回）。
写入路径：outputs/_external_manage.py 的 cmd_ingest，不绕过闸门。

口径判定（由同日/邻域与库内真值核对得出，不臆造）：
  cn10y      -> interest_rate 中债国债到期收益率:10年:日（date==publish_date）
  gold_cn    -> futures_quote_and_kline AU.SHF 主力（沪金主力连续）
  copper_cn  -> futures_quote_and_kline CU.SHF 连一（与库内历史同口径）
  usdcny_fix -> cny_central_rate USDCNY.FX（中国外汇交易中心中间价）

邻域口径可证：缺口日的前/后最近邻库内真值，至少一侧与本口径源值一致。
不可证者一律留白并记录原因；库内已有真值一律不覆盖。

用法：
  python scripts/research/backfill_external_vars.py           # dry-run
  python scripts/research/backfill_external_vars.py --apply   # 写盘
"""
import argparse
import importlib.util
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / "outputs"
EVID = ROOT / "data/.neotmp/research_gap_20261230"
EXT = OUT / "external_history.json"
HIST = OUT / "history.json"
DIAG = ROOT / "deliverables/外部变量回源诊断_20261231.json"
APPLIED = ROOT / "deliverables/外部变量补采清单_20261231.json"
NOW = "2026-12-31T10:30:00+08:00"


def load_manage():
    spec = importlib.util.spec_from_file_location("ext_manage", OUT / "_external_manage.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def norm_date(value):
    s = str(value)
    return s if "-" in s else f"{s[:4]}-{s[4:6]}-{s[6:8]}"


def close_enough(a, b):
    return abs(a - b) <= max(1e-6, 1e-6 * abs(a))


def klines(name):
    rows = read_json(EVID / name)["result"][0]["kline_list"]
    return {norm_date(r["trade_date"]): r for r in rows}


def prov(var, date, value, tool, instrument, field, note):
    return {
        "value": float(value),
        "source": "neodata",
        "tool": tool,
        "instrument": instrument,
        "field": field,
        "trade_date": date,
        "fetched_at": NOW,
        "note": note,
    }


def extract_sources():
    """返回 {var: (口径名, {date: value, ...})}，仅取原始实测值。"""
    rate = read_json(EVID / "neodata_interest_rate_中债国债到期利率_20261101_20261230.json")
    assert rate["status"] == "success"
    cn10y = {}
    for row in rate["result"]:
        if row.get("name") == "中债国债到期收益率:10年:日" and row.get("date") == row.get("publish_date") and row.get("unit") == "%":
            cn10y[norm_date(row["date"])] = float(row["data_value"])

    au_main = klines("neodata_futures_AU_SHF_20261110_20261230.json")
    gold = {d: float(r["close"]) for d, r in au_main.items()}

    cu_ly = {}
    for name in ("neodata_futures_CU_SHF_lianyi_20261101_20261205.json",
                 "neodata_futures_CU_SHF_lianyi_20260801_20260810.json"):
        for d, r in klines(name).items():
            cu_ly[d] = float(r["close"])

    cny = {norm_date(x["fdate"]): float(x["price"]) for x in
           read_json(EVID / "neodata_cny_central_rate_USDCNY_20261110_20261125.json")["result"]}

    return {
        "cn10y": ("中债国债到期收益率:10年:日", cn10y),
        "gold_cn": ("AU.SHF 主力", gold),
        "copper_cn": ("CU.SHF 连一", cu_ly),
        "usdcny_fix": ("USDCNY.FX 中间价", cny),
    }


def build_payload(db, dates, sources):
    payload = {}
    skipped = []
    stock_diffs = []
    checks = {}
    for var, (kind, smap) in sources.items():
        data = db["vars"][var]["data"]
        common = sorted(set(smap) & set(data))
        matched = sum(1 for d in common if close_enough(data[d], float(smap[d])))
        checks[var] = {"caliber": kind, "same_day_checked": len(common),
                       "same_day_matched": matched, "same_day_diff": len(common) - matched}
        for d in common:
            if not close_enough(data[d], float(smap[d])):
                stock_diffs.append({"var": var, "date": d, "db_value": data[d],
                                    "source_value": float(smap[d]), "caliber": kind})

        for d in dates:
            if d in data:
                continue
            if d not in smap:
                skipped.append({"var": var, "date": d, "reason": "源无实测值"})
                continue
            prev = [x for x in dates if x < d and x in data]
            nxt = [x for x in dates if x > d and x in data]
            prev_ok = bool(prev) and prev[-1] in smap and close_enough(data[prev[-1]], float(smap[prev[-1]]))
            next_ok = bool(nxt) and nxt[0] in smap and close_enough(data[nxt[0]], float(smap[nxt[0]]))
            if not (prev_ok or next_ok):
                skipped.append({"var": var, "date": d,
                                "reason": "邻域口径不可证（前/后最近邻库值均与本口径源不符）",
                                "source_value": float(smap[d]), "prev_ok": prev_ok, "next_ok": next_ok})
                continue
            note = f"C逐日回源补采；{kind}；邻域口径可证(prev={prev_ok},next={next_ok})"
            if var == "cn10y":
                payload.setdefault(var, {})[d] = prov(
                    var, d, smap[d], "neodata interest_rate", "中债国债到期收益率:10年:日", "data_value", note)
            elif var == "gold_cn":
                payload.setdefault(var, {})[d] = prov(
                    var, d, smap[d], "neodata futures_quote_and_kline", "AU.SHF 主力", "close", note)
            elif var == "copper_cn":
                payload.setdefault(var, {})[d] = prov(
                    var, d, smap[d], "neodata futures_quote_and_kline", "CU.SHF 连一", "close", note)
            else:
                payload.setdefault(var, {})[d] = prov(
                    var, d, smap[d], "neodata cny_central_rate", "USDCNY.FX", "price", note)
    return payload, skipped, stock_diffs, checks


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true", help="写盘；默认只读预演")
    args = parser.parse_args()

    manage = load_manage()
    db = read_json(EXT)
    dates = [s["date"] for s in read_json(HIST)["snapshots"]]
    sources = extract_sources()
    payload, skipped, stock_diffs, checks = build_payload(db, dates, sources)

    total_gap = sum(1 for v in sources for d in dates if d not in db["vars"][v]["data"])
    got = sum(len(m) for m in payload.values())
    for var, info in checks.items():
        print(f"[CHECK] {var:11s} {info['caliber']:22s} 同日 {info['same_day_matched']}/{info['same_day_checked']} | 补采 {len(payload.get(var, {}))}")
    print(f"[SUMMARY] 目标缺口 {total_gap} | 补采 {got} | 留白 {len(skipped)} | 存量口径差异 {len(stock_diffs)}")
    for item in skipped:
        print(f"  [SKIP] {item['var']} {item['date']}: {item['reason']}")

    diag = {
        "generated_at": NOW,
        "mode": "apply" if args.apply else "dry_run",
        "caliber_checks": checks,
        "gap_total": total_gap,
        "backfill_count": got,
        "backfill_by_var": {k: sorted(v) for k, v in payload.items()},
        "skipped": skipped,
        "stock_differences_not_overwritten": stock_diffs,
        "methodology": [
            "只补空值，不覆盖库内已有真值；所有写入经 _external_manage.py 冲突闸门与 provenance 校验。",
            "邻域口径可证：缺口日前/后最近邻库内真值至少一侧与本口径源值一致，方允许补采。",
            "库内历史存量口径差异（含 T-1 错位、舍入差）只登记不修改，须独立授权后另行纠错。",
        ],
    }
    DIAG.write_text(json.dumps(diag, ensure_ascii=False, indent=1), encoding="utf-8")
    print("  诊断产物", DIAG)

    rc = manage.cmd_ingest(db, payload, dry_run=not args.apply)
    if args.apply and rc == 0:
        applied = dict(diag, mode="applied", backfill_count=got)
        APPLIED.write_text(json.dumps(applied, ensure_ascii=False, indent=1), encoding="utf-8")
        print("  补采清单", APPLIED)
    return rc


if __name__ == "__main__":
    sys.exit(main())
