#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""每日研究缺口只读审计（P2 加固）。

只读 outputs/history.json、HTML SNAPS、external_history.json、calls_ledger.json、
SQLite data/database/portfolio.db；不修改任何生产数据。
输出：deliverables/研究缺口审计_YYYYMMDD.json 与 .md。

源健康分层：正常 / 真休市 / 未发布 / 接口失败 / 口径冲突 / 结构不可得 / 待修订。
分类结论均由当轮实测派生，不写死日期与计数。
"""
import argparse
import collections
import datetime as dt
import importlib.util
import json
import pathlib
import re
import sqlite3

ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = ROOT / "outputs"
DELIV = ROOT / "deliverables"
DB = ROOT / "data/database/portfolio.db"
HTML = OUT / "A股行业轮动与资金流向监控仪表盘.html"
EXT = OUT / "external_history.json"
TODAY = dt.date.today().isoformat()
NOW = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec="seconds")

# 港股真休市日（北向无成交披露）；仅用于解释空值，不据此填数
HK_HOLIDAYS = {
    "2026-10-19": "香港重阳节",
    "2026-12-25": "香港圣诞节",
}


def load_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def html_snaps():
    text = HTML.read_text(encoding="utf-8")
    m = re.search(r"const\s+SNAPS\s*=\s*", text)
    if not m:
        return {}
    return json.JSONDecoder().raw_decode(text[m.end():])[0]


def sqlite_counts():
    out = {}
    if not DB.exists():
        return {"error": "生产库不存在"}
    try:
        conn = sqlite3.connect(f"file:{DB.as_posix()}?mode=ro", uri=True)
        for table in ("sector_fund_flow", "northbound_daily", "style_ladder", "style_growth_value"):
            try:
                out[table] = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            except sqlite3.Error as exc:
                out[table] = f"ERROR: {exc}"
        conn.close()
    except sqlite3.Error as exc:
        out["error"] = str(exc)
    return out


def load_ext_manager():
    path = OUT / "_external_manage.py"
    spec = importlib.util.spec_from_file_location("ext_manage_gate", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def html_sector_diff_details(dates, snaps, hs):
    """逐日逐字段比对 HTML/JSON 行业字段，区分核心字段与非核心字段差异。"""
    by_date = {}
    snap_map = {s["date"]: s for s in snaps}
    for d in dates:
        if d not in hs:
            continue
        left = snap_map[d].get("sectors", [])
        right = hs[d].get("SECTORS", hs[d].get("sectors", []))
        for idx, (a, b) in enumerate(zip(left, right)):
            for field in sorted(set(a) | set(b)):
                if a.get(field) != b.get(field):
                    by_date.setdefault(d, []).append({
                        "sector": a.get("n"), "field": field,
                        "json": a.get(field), "html": b.get(field),
                    })
    return by_date


def compute_gate(result, ext, dates):
    """由当轮实测结果派生日终门禁状态，不写死日期与计数。"""
    fail = []
    warn = []
    passed = []
    layers = result["layers"]
    sectors = result["sectors"]
    if layers["html_snaps"] != result["snapshot_count"]:
        fail.append(f"HTML SNAPS {layers['html_snaps']} != JSON 快照 {result['snapshot_count']}")
    core_fields = {"f", "p", "pt"}
    diffs = layers.get("html_field_diff", {})
    core_diffs = [x for rows in diffs.values() for x in rows if x["field"] in core_fields]
    other_diffs = [x for rows in diffs.values() for x in rows if x["field"] not in core_fields]
    if core_diffs:
        fail.append(f"HTML/JSON 核心行业字段差异 {len(core_diffs)} 处")
    if other_diffs:
        warn.append(f"HTML/JSON 非核心字段差异 {len(other_diffs)} 处（历史遗留，不阻断日终链路）")
    for field in ("f", "p"):
        if sectors[field]["missing"]:
            fail.append(f"行业 {field} 缺失 {sectors[field]['missing']} 格")
    for key, val in layers["sqlite"].items():
        if key == "error" or (isinstance(val, str) and val.startswith("ERROR:")):
            fail.append(f"SQLite {key}: {val}")
    unexplained_nb = [x for x in result["northbound"]["missing"] if x["status"] != "真休市"]
    if unexplained_nb:
        warn.append(f"北向未解释缺口 {len(unexplained_nb)} 日：" + ",".join(x["date"] for x in unexplained_nb))
    if result["external_conflicts"]:
        warn.append(f"外部变量未裁决冲突 {result['external_conflicts']} 条")
    guard = load_ext_manager().check_provenance_guard(ext, dates)
    fail.extend(guard["fail"])
    warn.extend(guard["warn"])
    if not fail and not warn:
        passed.append("四层一致、f/p 全量非空、外部变量写入 provenance 合规")
    return {
        "status": "FAIL" if fail else "WARN" if warn else "PASS",
        "fail": fail,
        "warn": warn,
        "pass": passed,
        "provenance_guard": guard,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fail-on-gate", action="store_true",
                        help="门禁 FAIL 时返回非零退出码（供日终链路强制执行）")
    args = parser.parse_args()
    hist = load_json(OUT / "history.json")
    snaps = hist["snapshots"]
    ext = load_json(OUT / "external_history.json")
    ledger = load_json(OUT / "calls_ledger.json")
    hs = html_snaps()
    dates = [s["date"] for s in snaps]

    # 1) 行业字段覆盖
    sector_cells = [x for s in snaps for x in s.get("sectors", [])]
    sector_stats = {}
    for field in ("f", "p", "pt"):
        missing_by_date = collections.OrderedDict()
        for s in snaps:
            n = sum(1 for x in s.get("sectors", []) if x.get(field) is None)
            if n:
                missing_by_date[s["date"]] = n
        sector_stats[field] = {
            "cells": len(sector_cells),
            "missing": sum(x.get(field) is None for x in sector_cells),
            "coverage_pct": round(100.0 * sum(x.get(field) is not None for x in sector_cells) / max(1, len(sector_cells)), 2),
            "missing_dates": missing_by_date,
        }

    # 2) 北向覆盖与归因
    nb_missing = []
    for s in snaps:
        if s.get("northbound_today") is None:
            d = s["date"]
            nb_missing.append({"date": d, "status": "真休市" if d in HK_HOLIDAYS else "缺口待核",
                               "reason": HK_HOLIDAYS.get(d, "未回填/源失败")})
    nbtop_stats = collections.Counter(len(s.get("nbTop") or []) for s in snaps)
    nbtop_empty = [s["date"] for s in snaps if not (s.get("nbTop") or [])]

    # 3) 市场宽度（strip 涨停 / 跌停）
    width_missing = [s["date"] for s in snaps
                     if not any(x.get("k") == "涨停 / 跌停" for x in s.get("strip", []))]

    # 4) 外部变量
    ext_vars = {}
    for name, item in (ext.get("vars") or {}).items():
        data = item.get("data", {})
        prov = item.get("provenance", {})
        missing = [d for d in dates if d not in data]
        ext_vars[name] = {
            "days": len(data),
            "provenance_days": len(prov),
            "missing_days": len(missing),
            "recent_missing": missing[-8:],
            "latest_date": max(data) if data else None,
            "latest_value": data[max(data)] if data else None,
        }
    conflicts = (ext.get("meta") or {}).get("conflicts", [])

    # 5) CALLS 与结算
    settlements = ledger.get("settlements", [])
    verdict_count = collections.Counter(x.get("verdict") for x in settlements)
    pending = [{"call_id": x["call_id"], "reason": x.get("reason")} for x in settlements if x.get("verdict") == "pending"]
    pending_class = collections.Counter("未到期" if (p["reason"] or "").startswith("未到期") else "数据缺口/其他" for p in pending)
    needs = [r for r in ledger["rules"] if r.get("status") == "needs_review"]
    drop_reasons = collections.Counter()
    for r in needs:
        for cl in r.get("clauses", []):
            for d in cl.get("dropped", []):
                if any(k in d for k in ("国债", "净息差", "医保", "20日线", "换榜", "龙虎榜", "商品", "金价", "汇率", "铜价")):
                    drop_reasons["外部/事件源未接入"] += 1
                elif any(k in d for k in ("涨停", "跌停", "上涨家数", "成交额")):
                    drop_reasons["宽度/成交额语义未解析"] += 1
                else:
                    drop_reasons["其他语义条件"] += 1
    result = {
        "generated_at": NOW,
        "date": TODAY,
        "snapshot_count": len(snaps),
        "date_range": [dates[0], dates[-1]] if dates else [],
        "sectors": sector_stats,
        "northbound": {"missing": nb_missing, "nbtop_count_dist": dict(nbtop_stats), "nbtop_empty": nbtop_empty},
        "market_breadth": {"strip_missing_days": len(width_missing), "recent_missing": width_missing[-8:]},
        "external_vars": ext_vars,
        "external_conflicts": len(conflicts),
        "calls": {
            "parser_version": ledger.get("parser_version"),
            "stats": ledger.get("stats"),
            "verdict_count": dict(verdict_count),
            "settle_stats": ledger.get("settle_stats"),
            "pending": pending,
            "pending_class": dict(pending_class),
            "needs_review_reasons": dict(drop_reasons),
        },
        "layers": {
            "html_snaps": len(hs),
            "html_sector_mismatch": sum(
                1 for d in dates if d in hs and
                (hs[d].get("SECTORS", hs[d].get("sectors", [])) != next(s for s in snaps if s["date"] == d).get("sectors", []))
            ),
            "html_field_diff": html_sector_diff_details(dates, snaps, hs),
            "sqlite": sqlite_counts(),
        },
    }
    result["gate"] = compute_gate(result, ext, dates)
    DELIV.mkdir(parents=True, exist_ok=True)
    jp = DELIV / f"研究缺口审计_{dt.date.today().strftime('%Y%m%d')}.json"
    mp = DELIV / f"研究缺口审计_{dt.date.today().strftime('%Y%m%d')}.md"
    jp.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    lines = [
        f"# 研究缺口审计报告（{TODAY}）",
        "",
        f"- 生成时间：{NOW}；只读审计，不修改生产数据。",
        f"- 快照 {len(snaps)} 日（{dates[0]} ~ {dates[-1]}）；HTML SNAPS {len(hs)} 日。",
        "",
        "## 一、覆盖与缺口总览",
        "",
        "| 维度 | 单元格/天数 | 缺失 | 覆盖率 | 状态分层 |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for field, label in (("f", "行业主力净流入 f"), ("p", "行业涨跌幅 p"), ("pt", "行业收盘点位 pt")):
        st = sector_stats[field]
        tier = "正常" if st["missing"] == 0 else "历史结构缺口（非本轮目标）" if field == "pt" else "待回填"
        lines.append(f"| {label} | {st['cells']} | {st['missing']} | {st['coverage_pct']}% | {tier} |")
    lines += [
        f"| 北向成交额 | {len(snaps)} | {len(nb_missing)} | {round(100*(1-len(nb_missing)/len(snaps)),2)}% | "
        + "、".join(f"{x['date']} {x['status']}({x['reason']})" for x in nb_missing) + " |",
        f"| 北向十大非空日 | {len(snaps)} | {len(nbtop_empty)} | {round(100*(1-len(nbtop_empty)/len(snaps)),2)}% | "
        + ("、".join(nbtop_empty) if nbtop_empty else "正常") + " |",
        f"| 宽度 strip 涨停/跌停 | {len(snaps)} | {len(width_missing)} | {round(100*(1-len(width_missing)/len(snaps)),2)}% | 历史结构缺口（非本轮目标） |",
        "",
        "## 二、外部变量",
        "",
        "| 变量 | 入库天数 | provenance 天数 | 缺失天数 | 最近缺口 |",
        "| --- | ---: | ---: | ---: | --- |",
    ]
    for name, v in ext_vars.items():
        lines.append(f"| {name} | {v['days']} | {v['provenance_days']} | {v['missing_days']} | "
                     + (", ".join(v["recent_missing"]) if v["recent_missing"] else "无") + " |")
    lines += ["", f"外部变量冲突记录：{len(conflicts)} 条（默认拒绝静默覆盖）。", "",
              "## 三、CALLS 与结算", "",
              f"- 解析器版本：{ledger.get('parser_version')}；{ledger.get('stats')}。",
              f"- 结算分布：{dict(verdict_count)}。",
              f"- pending 分类：{dict(pending_class)}；明细：{pending}。",
              f"- needs_review 成因：{dict(drop_reasons)}。不应追求清零，含不可机器验证条件者保持冻结。",
              "",
              "## 四、四层一致性（只读）", "",
              f"- JSON 快照 {len(snaps)} / HTML SNAPS {len(hs)} / 行业字段差异 {result['layers']['html_sector_mismatch']}。",
              f"- SQLite 表计数：{result['layers']['sqlite']}。",
              "",
              "## 五、日终门禁（由当轮实测派生）", "",
              f"- 状态：**{result['gate']['status']}**；外部变量 provenance 守卫："
              f"{result['gate']['provenance_guard']['status']}"
              f"（启用日 {result['gate']['provenance_guard']['effective_date']}，"
              f"检查日 {result['gate']['provenance_guard']['checked_dates']}）。",
              f"- FAIL：{result['gate']['fail'] or '无'}。",
              f"- WARN：{result['gate']['warn'] or '无'}。",
              "",
              "## 六、方法论自省", "",
              "1. 北向成交空值不等于接口失败：10-19 与 12-25 属港股真休市，不得填数。",
              "2. `pt` 与宽度 `strip` 的历史空值属结构性缺口，与本次 P1 目标（f/p/北向）不同类，禁止混算覆盖率。",
              "3. 外部变量 `gold_cn` 是沪金主力期货，`gold_spot_cn` 是现货，二者口径分离、不可互填。",
              "4. `needs_review` 是保守护栏而非待办清单：AND 链混入不可验证条件时整条判据不得结算。",
              "5. 本审计只读；所有状态、日期与计数均由当前落盘数据现算，不沿用历史结论。",
              ""]
    mp.write_text("\n".join(lines), encoding="utf-8")
    print(f"[AUDIT] JSON -> {jp}")
    print(f"[AUDIT] MD   -> {mp}")
    print("  f/p missing", sector_stats["f"]["missing"], sector_stats["p"]["missing"],
          "pt missing", sector_stats["pt"]["missing"])
    print("  nb missing", len(nb_missing), "nbtop empty", len(nbtop_empty),
          "pending", len(pending), "needs_review", len(needs))
    print("  html sector mismatch", result["layers"]["html_sector_mismatch"], "sqlite", result["layers"]["sqlite"])
    gate = result["gate"]
    print(f"[GATE] {gate['status']} | FAIL={gate['fail']} | WARN={gate['warn']}")
    return 1 if (args.fail_on_gate and gate["status"] == "FAIL") else 0


if __name__ == "__main__":
    raise SystemExit(main())
