#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P2 工程验证：隔离环境测试外部变量冲突闸门 + 备份可恢复性 + 四层只读一致性。

不修改任何生产数据；临时目录随进程退出自动清理。
"""
import hashlib
import importlib.util
import json
import pathlib
import shutil
import sqlite3
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / "outputs"
BACKUP = ROOT / "data/backups/research_gap_20261230_192039"
FAILED = []


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"  [{status}] {name}" + (f" :: {detail}" if detail else ""))
    if not cond:
        FAILED.append(name)


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def test_external_gate():
    print("== 外部变量冲突闸门（隔离副本）==")
    spec = importlib.util.spec_from_file_location("extman", OUT / "_external_manage.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    with tempfile.TemporaryDirectory() as td:
        tmp = pathlib.Path(td)
        shutil.copy2(OUT / "external_history.json", tmp / "external_history.json")
        shutil.copy2(OUT / "history.json", tmp / "history.json")
        mod.EXT = str(tmp / "external_history.json")
        mod.HIST = str(tmp / "history.json")
        db = mod.load_json(mod.EXT)
        # 夹具适配：C 阶段已补采 2026-12-30，隔离副本腾空该日以维持「空位写入被拒」断言语义
        for _v in ("cn10y", "gold_cn", "gold_spot_cn"):
            db["vars"].get(_v, {}).get("data", {}).pop("2026-12-30", None)
        # A: provenance 缺失
        rc = mod.cmd_ingest(db, {"cn10y": {"2026-12-30": {"value": 1.55, "source": "neodata"}}})
        check("A 缺 provenance 拒绝", rc == 2 and "2026-12-30" not in db["vars"]["cn10y"]["data"])
        # B: trade_date 与 key 不一致（日期归属错位）
        rc = mod.cmd_ingest(db, {"gold_cn": {"2026-12-30": {
            "value": 780.0, "source": "neodata", "tool": "futures_quote_and_kline",
            "instrument": "AU2702.SHF", "field": "close", "trade_date": "2026-12-29", "note": "错位"}}})
        check("B 日期归属错位拒绝", rc == 2 and "2026-12-30" not in db["vars"]["gold_cn"]["data"])
        # C: 同日冲突默认拒绝，并记入 meta.conflicts
        before = len((db.get("meta") or {}).get("conflicts", []))
        rc = mod.cmd_ingest(db, {"gold_cn": {"2026-12-28": {
            "value": 999.0, "source": "neodata", "tool": "futures_quote_and_kline",
            "instrument": "AU2702.SHF", "field": "close", "trade_date": "2026-12-28", "note": "冲突测试"}}})
        after = len((db.get("meta") or {}).get("conflicts", []))
        check("C 同日冲突拒绝并留痕", rc == 2 and db["vars"]["gold_cn"]["data"]["2026-12-28"] == 777.54 and after == before + 1)
        # D: gold_cn 混入现货口径拒绝
        rc = mod.cmd_ingest(db, {"gold_cn": {"2026-12-30": {
            "value": 780.0, "source": "neodata", "tool": "metal_spot_quote",
            "instrument": "AU9999.SGE", "field": "close", "trade_date": "2026-12-30"}}})
        check("D gold_cn 现货口径拒绝", rc == 2 and "2026-12-30" not in db["vars"]["gold_cn"]["data"])
        # E: 显式 --allow-overwrite + note 允许覆盖
        rc = mod.cmd_ingest(db, {"gold_cn": {"2026-12-28": {
            "value": 999.0, "source": "neodata", "tool": "futures_quote_and_kline",
            "instrument": "AU2702.SHF", "field": "close", "trade_date": "2026-12-28",
            "note": "显式覆盖测试"}}}, allow_overwrite=True)
        check("E 显式覆盖放行", rc == 0 and db["vars"]["gold_cn"]["data"]["2026-12-28"] == 999.0)
        # F: gold_spot_cn 现货正常入库
        rc = mod.cmd_ingest(db, {"gold_spot_cn": {"2026-12-28": {
            "value": 620.0, "source": "neodata", "tool": "metal_spot_quote",
            "instrument": "AU9999.SGE", "field": "close", "trade_date": "2026-12-28"}}})
        check("F gold_spot_cn 现货独立入库", rc == 0 and db["vars"]["gold_spot_cn"]["data"]["2026-12-28"] == 620.0)


def test_backup_restore():
    print("== 实施前备份可恢复性（隔离副本）==")
    names = ["history.json", "A股行业轮动与资金流向监控仪表盘.html", "external_history.json", "calls_ledger.json"]
    for name in names:
        src = BACKUP / name
        check(f"备份存在 {name}", src.exists())
        if not src.exists():
            continue
        with tempfile.TemporaryDirectory() as td:
            dst = pathlib.Path(td) / name
            shutil.copy2(src, dst)
            check(f"副本 sha256 一致 {name}", sha256(src) == sha256(dst))
            if name.endswith(".json"):
                json.loads(dst.read_text(encoding="utf-8"))
                check(f"副本 JSON 可解析 {name}", True)
    for name in ("history.json", "external_history.json"):
        check(f"生产与备份确有差异 {name}", sha256(OUT / name) != sha256(BACKUP / name))


def test_four_layers():
    print("== 四层只读一致性 ==")
    import re
    h = json.loads((OUT / "history.json").read_text(encoding="utf-8"))["snapshots"]
    text = (OUT / "A股行业轮动与资金流向监控仪表盘.html").read_text(encoding="utf-8")
    m = re.search(r"const\s+SNAPS\s*=\s*", text)
    snaps = json.JSONDecoder().raw_decode(text[m.end():])[0]
    ledger = json.loads((OUT / "calls_ledger.json").read_text(encoding="utf-8"))
    check("JSON/HTML 快照数一致", len(h) == len(snaps), f"{len(h)} vs {len(snaps)}")
    check("行业 f/p 全量非空", all(x.get("f") is not None and x.get("p") is not None for s in h for x in s.get("sectors", [])))
    check("P0 销账文案在 HTML 可见", "P0销账：NeoData申万一级31行业全量复核确认8正23负" in text)
    check("P0 销账在 history note", "P0销账" in next(s for s in h if s["date"] == "2026-12-24").get("note", ""))
    check("LEDGER JS 已注入 HTML", "const LEDGER" in text and len(ledger.get("settlements", [])) == 294)
    db = ROOT / "data/database/portfolio.db"
    conn = sqlite3.connect(f"file:{db.as_posix()}?mode=ro", uri=True)
    sf = conn.execute("SELECT COUNT(*) FROM sector_fund_flow").fetchone()[0]
    conn.close()
    cells = sum(len(s.get("sectors", [])) for s in h)
    check("SQLite sector_fund_flow 与 JSON 行业格一致", sf == cells, f"{sf} vs {cells}")
    check("两条真实 pending 已终结",
          all(next(x for x in ledger["settlements"] if x["call_id"] == cid)["verdict"] != "pending"
              for cid in ("2026-08-28#2", "2026-10-16#3")))


if __name__ == "__main__":
    test_external_gate()
    test_backup_restore()
    test_four_layers()
    print("\n[VERIFY]", "全部通过" if not FAILED else f"失败 {len(FAILED)}: {FAILED}")
    raise SystemExit(1 if FAILED else 0)
