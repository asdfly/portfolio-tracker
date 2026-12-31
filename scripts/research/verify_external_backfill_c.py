# -*- coding: utf-8 -*-
"""C 阶段隔离验收：零覆盖、provenance 合规、留白纪律、四层一致与结算零变化。"""
import collections
import importlib.util
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / "outputs"
EXT = OUT / "external_history.json"
HIST = OUT / "history.json"
LEDGER = OUT / "calls_ledger.json"
DIAG = ROOT / "deliverables/外部变量补采清单_20261231.json"
BACKUP = ROOT / "data/backups/research_gap_c_20261231_1025/external_history.json"
SETTLE_BACKUP = ROOT / "data/backups/research_gap_c_settle_20261231_1032/calls_ledger.json"


def load_manage():
    spec = importlib.util.spec_from_file_location("ext_manage", OUT / "_external_manage.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    manage = load_manage()
    cur = read_json(EXT)
    old = read_json(BACKUP)
    diag = read_json(DIAG)
    checks = []

    # 1) 已有真值零覆盖
    changed = []
    for var, item in old["vars"].items():
        for d, v in item["data"].items():
            if cur["vars"][var]["data"].get(d) != v:
                changed.append((var, d, v, cur["vars"][var]["data"].get(d)))
    checks.append(("已有真值零覆盖", not changed, f"变化 {len(changed)} 处"))

    # 2) 本轮补采日期全部带合规 provenance
    added = diag["backfill_by_var"]
    bad_prov = []
    for var, dates in added.items():
        prov = cur["vars"][var].get("provenance", {})
        for d in dates:
            p = prov.get(d)
            if not isinstance(p, dict):
                bad_prov.append((var, d, "缺 provenance"))
                continue
            try:
                norm = manage.normalize_prov(var, d, p)
                if norm["value"] != cur["vars"][var]["data"][d]:
                    bad_prov.append((var, d, "provenance 与 data 不一致"))
            except ValueError as exc:
                bad_prov.append((var, d, str(exc)))
    checks.append(("补采 provenance 合规", not bad_prov,
                   f"{sum(len(v) for v in added.values())} 日，异常 {len(bad_prov)}"))

    # 3) 留白纪律
    skipped = diag["skipped"]
    wrong_skip = [x for x in skipped if x["date"] in cur["vars"][x["var"]]["data"]]
    checks.append(("邻域不可证留白", not wrong_skip, f"留白 {len(skipped)} 日"))

    # 4) 无未裁决冲突
    conflicts = cur.get("meta", {}).get("conflicts", [])
    checks.append(("冲突闸门无静默覆盖", not conflicts, f"冲突 {len(conflicts)} 条"))

    # 5) 结算 verdict 分布零变化
    before = collections.Counter(x["verdict"] for x in read_json(SETTLE_BACKUP)["settlements"])
    after = collections.Counter(x["verdict"] for x in read_json(LEDGER)["settlements"])
    checks.append(("结算 verdict 零变化", before == after, dict(after)))

    # 6) 四层一致性
    html = OUT / "A股行业轮动与资金流向监控仪表盘.html"
    text = html.read_text(encoding="utf-8")
    import re
    m = re.search(r"const\s+SNAPS\s*=\s*", text)
    snaps = json.JSONDecoder().raw_decode(text[m.end():])[0]
    hist = read_json(HIST)["snapshots"]
    checks.append(("JSON/HTML 快照数一致", len(snaps) == len(hist) == 101,
                   f"HTML={len(snaps)} JSON={len(hist)}"))
    checks.append(("LEDGER 已注入", "const LEDGER = " in text, "存在"))

    for name, ok, detail in checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}: {detail}")
    if bad_prov:
        for item in bad_prov[:10]:
            print("  ", item)
    return 0 if all(ok for _, ok, _ in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
