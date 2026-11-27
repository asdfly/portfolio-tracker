"""拐点跟踪判据评估（2026-11-30 ~ 2026-12-04 限时专项）。

纯计算脚本：不联网、不写数据库、不改持仓。输入为同轮已落盘的 JSON：
  - --market-json  fetch_market_data.py 产出的 neodata_market.json
  - --indices-json 腾讯自选股 data_quote 返回体（原样落盘，禁止手工改写数值）
  - --flow-json    腾讯自选股 data_sector 返回体（可选，原样落盘）
  - --anchor-json  覆盖 11-27 锚点（仅供测试）
输出：
  - data/reports/拐点跟踪_<date>.json
  - data/reports/拐点跟踪_<date>.md

缺字段一律写 null 并列入 missing，禁止置 0、禁止推断。
不构成投资建议。
"""

from __future__ import annotations

import argparse
import glob
import json
from datetime import date as _date
from pathlib import Path
from typing import Any

# 2026-11-27 收盘锚点；来源：腾讯自选股 data_quote，查询时点 2026-11-27 15:07 GMT+8。
# defense = (prev_close + close) / 2，即 11-27 涨幅回吐一半的价位。
ANCHOR: dict[str, Any] = {
    "anchor_date": "2026-11-27",
    "source": "腾讯自选股 data_quote 收盘（2026-11-27 15:07 GMT+8）",
    "sh_close": 3606.49,
    "sh_prev_close": 3476.88,
    "sh_open": 3482.38,
    "sh_high": 3610.72,
    "sh_low": 3467.41,
    "kc_close": 1346.25,
    "kc_prev_close": 1169.99,
    "kc_open": 1177.48,
    "kc_high": 1347.62,
    "kc_low": 1174.13,
}

ANCHOR_DEFENSE_SH = round((ANCHOR["sh_prev_close"] + ANCHOR["sh_close"]) / 2, 2)
ANCHOR_DEFENSE_KC = round((ANCHOR["kc_prev_close"] + ANCHOR["kc_close"]) / 2, 2)

WINDOW_START = "2026-11-30"
WINDOW_END = "2026-12-04"
FINAL_DATE = "2026-12-04"

HARD_TECH_SECTORS = {
    "半导体", "电子化学品Ⅱ", "通信设备", "元件", "IT服务Ⅱ", "软件开发",
    "计算机设备", "消费电子", "光学光电子", "自动化设备", "其他电子Ⅱ",
    "通信服务", "游戏Ⅱ", "数字媒体",
}
WATCH_FLOW_SECTORS = ("半导体", "电池", "证券Ⅱ", "化学制药")

VERDICT_CANDIDATE = "拐点候选"
VERDICT_WATCH = "观察中"
VERDICT_INVALID = "反弹证伪"


def load_json(path: str | Path | None) -> dict[str, Any] | None:
    if not path:
        return None
    p = Path(path)
    if not p.exists():
        return None
    with p.open("r", encoding="utf-8") as fh:
        obj = json.load(fh)
    return obj if isinstance(obj, dict) else None


def unwrap_data(obj: dict[str, Any] | None) -> dict[str, Any] | None:
    """data_quote / data_sector 返回体含 ok/data 外壳；原样 dict 也接受。"""
    if not obj:
        return None
    data = obj.get("data")
    return data if isinstance(data, dict) else obj


def prev_sidecar(out_dir: Path, run_date: str) -> Path | None:
    """按文件名倒序取最近一期非本期 sidecar；ISO 文件名保证字典序=时间序。"""
    pat = str(out_dir / "拐点跟踪_*.json")
    for cand in sorted(glob.glob(pat), reverse=True):
        if f"拐点跟踪_{run_date}.json" not in cand:
            return Path(cand)
    return None


def anchor_view(anchor: dict[str, Any]) -> dict[str, Any]:
    return {
        "anchor_date": anchor.get("anchor_date"),
        "source": anchor.get("source"),
        "sh_close": anchor.get("sh_close"),
        "sh_high": anchor.get("sh_high"),
        "sh_low": anchor.get("sh_low"),
        "sh_defense": round((anchor["sh_prev_close"] + anchor["sh_close"]) / 2, 2),
        "kc_close": anchor.get("kc_close"),
        "kc_high": anchor.get("kc_high"),
        "kc_low": anchor.get("kc_low"),
        "kc_defense": round((anchor["kc_prev_close"] + anchor["kc_close"]) / 2, 2),
    }


def _index_row(indices: dict[str, Any] | None, code: str) -> dict[str, Any] | None:
    if not indices:
        return None
    row = indices.get(code)
    return row if isinstance(row, dict) else None


def extract_indices(payload: dict[str, Any] | None) -> tuple[dict[str, Any], list[str]]:
    data = unwrap_data(payload)
    missing: list[str] = []
    out: dict[str, Any] = {
        "source": "腾讯自选股 data_quote（同轮原样落盘）",
        "date": None,
        "values": {},
    }
    sh = _index_row(data, "sh000001")
    kc = _index_row(data, "sh000688")
    sz = _index_row(data, "sz399001")
    for label, row in (("sh", sh), ("kc", kc)):
        if not row:
            missing.append(f"indices.{label}")
            continue
        out["values"][label] = {
            "close": row.get("price"),
            "open": row.get("open"),
            "high": row.get("high"),
            "low": row.get("low"),
            "prev_close": row.get("prev_close"),
            "change_pct": row.get("change_percent"),
            "amount": row.get("amount"),
        }
        normalized = out["values"][label]
        for key in ("close", "low", "prev_close"):
            if normalized.get(key) is None:
                missing.append(f"indices.{label}.{key}")
        if not out["date"] and row.get("time"):
            out["date"] = row["time"]
    amt = None
    if sh and sz and sh.get("amount") is not None and sz.get("amount") is not None:
        amt = round((float(sh["amount"]) + float(sz["amount"])) / 1e8, 1)
    else:
        missing.append("volume.amount_yi")
    out["amount_yi"] = amt
    if out["date"] is None:
        missing.append("indices.date")
    return out, missing


def extract_breadth(market: dict[str, Any] | None) -> tuple[dict[str, Any], list[str]]:
    missing: list[str] = []
    out: dict[str, Any] = {"up_ratio": None, "source_date": None, "status": "MISSING"}
    if not market:
        missing.append("breadth")
        return out, missing
    br = market.get("breadth") or {}
    bl = market.get("breadth_local") or {}
    up = br.get("up_pct")
    raw_date = bl.get("date")
    src = None
    if isinstance(raw_date, str) and len(raw_date) == 8 and raw_date.isdigit():
        src = f"{raw_date[:4]}-{raw_date[4:6]}-{raw_date[6:]}"
    out["up_ratio"] = up
    out["source_date"] = src
    out["source"] = market.get("source") or "NeoData（fetch_market_data.py）"
    if up is None:
        missing.append("breadth.up_ratio")
    if src is None:
        missing.append("breadth.source_date")
    return out, missing


def extract_diffusion(market: dict[str, Any] | None) -> tuple[dict[str, Any], list[str]]:
    missing: list[str] = []
    out: dict[str, Any] = {"top_sectors": [], "hard_tech_count": 0, "herding_flag": None}
    if not market or not market.get("sector_gainers"):
        missing.append("diffusion.sector_gainers")
        return out, missing
    top = [(str(x[0]), x[1]) for x in market["sector_gainers"][:6] if isinstance(x, (list, tuple)) and len(x) >= 2]
    out["top_sectors"] = top
    out["source_date"] = (market.get("breadth_local") or {}).get("date")
    out["hard_tech_count"] = sum(1 for name, _ in top if name in HARD_TECH_SECTORS)
    out["herding_flag"] = len(top) > 0 and out["hard_tech_count"] >= 5
    return out, missing


def extract_flow(payload: dict[str, Any] | None) -> tuple[dict[str, Any], list[str]]:
    data = unwrap_data(payload)
    missing: list[str] = []
    out: dict[str, Any] = {"source": "腾讯自选股 data_sector（同轮原样落盘）", "sectors": {}}
    rows = data.get("rows") if data else None
    if not isinstance(rows, list):
        for sec in WATCH_FLOW_SECTORS:
            out["sectors"][sec] = {"d5_yi": None, "d20_yi": None}
            missing.append(f"flow.{sec}")
        return out, missing
    for sec in WATCH_FLOW_SECTORS:
        row = next((r for r in rows if isinstance(r, dict) and r.get("name") == sec), None)
        if not row:
            out["sectors"][sec] = {"d5_yi": None, "d20_yi": None}
            missing.append(f"flow.{sec}")
            continue
        d5 = row.get("mainNetInflow5d")
        d20 = row.get("mainNetInflow20d")
        out["sectors"][sec] = {
            "d5_yi": round(d5 / 1e4, 1) if d5 is not None else None,
            "d20_yi": round(d20 / 1e4, 1) if d20 is not None else None,
        }
        if d20 is None:
            missing.append(f"flow.{sec}.d20_yi")
    return out, missing


def day_index(run_date: str) -> int:
    start = _date.fromisoformat(WINDOW_START)
    cur = _date.fromisoformat(run_date)
    return (cur - start).days


def evaluate(
    run_date: str,
    anchor: dict[str, Any],
    indices: dict[str, Any],
    breadth: dict[str, Any],
    diffusion: dict[str, Any],
    flow: dict[str, Any],
    prev_verdict: str | None = None,
    prev_amount_yi: float | None = None,
) -> dict[str, Any]:
    """纯函数判定三态。任何输入字段为 None 时不推断、不置 0。"""
    missing: list[str] = []
    evidence: list[str] = []
    av = anchor_view(anchor)
    vals = indices.get("values") or {}
    sh = vals.get("sh") or {}
    kc = vals.get("kc") or {}

    for key in ("indices.sh", "indices.kc"):
        if key.split(".")[-1] not in vals:
            missing.append(key)

    idx_date = indices.get("date")
    data_stale = bool(idx_date) and idx_date != run_date
    if data_stale:
        missing.append("indices.current_day")
        evidence.append(f"指数快照日期 {idx_date} 与运行日 {run_date} 不一致，当期不参与判定")

    def close_of(row: dict[str, Any]) -> float | None:
        v = row.get("close")
        return float(v) if v is not None else None

    sh_close, kc_close = close_of(sh), close_of(kc)
    sh_low, kc_low = sh.get("low"), kc.get("low")

    breached_low = False
    for label, close, low in (("上证", sh_close, sh_low), ("科创50", kc_close, kc_low)):
        if close is not None and low is not None and close < float(low):
            breached_low = True
            evidence.append(f"{label}收盘 {close} 跌破 11-27 低点 {low}")

    gave_back_half = False
    for label, close, defense in (("上证", sh_close, av["sh_defense"]), ("科创50", kc_close, av["kc_defense"])):
        if close is not None and defense is not None and close < float(defense):
            gave_back_half = True
            evidence.append(f"{label}收盘 {close} 低于涨幅半分位 {defense}")

    held = (
        sh_close is not None and kc_close is not None
        and not breached_low and not gave_back_half and not data_stale
    )
    if held:
        evidence.append(
            f"首次回踩守住防线：上证 {sh_close} >= {av['sh_defense']}，科创50 {kc_close} >= {av['kc_defense']}"
        )

    amt = indices.get("amount_yi")
    ratio = None
    if amt is not None and prev_amount_yi not in (None, 0):
        ratio = round(float(amt) / float(prev_amount_yi), 3)
        evidence.append(f"两市成交额 {amt} 亿元，较上一期 {prev_amount_yi} 亿元比值 {ratio}")
    elif amt is not None:
        evidence.append(f"两市成交额 {amt} 亿元；上一期缺失，无法同口径比较")
        missing.append("volume.prev_amount_yi")

    breadth_ok = False
    if breadth.get("up_ratio") is not None and breadth.get("source_date") == run_date:
        up = float(breadth["up_ratio"])
        breadth_ok = up >= 50
        evidence.append(f"广度 {up}%（source_date={breadth['source_date']}）")
    else:
        missing.append("breadth.current_day")
        evidence.append(
            f"广度缺失或滞后（source_date={breadth.get('source_date')}），当期不参与判定"
        )

    herding = diffusion.get("herding_flag")
    if herding is None:
        missing.append("diffusion.herding_flag")
    else:
        evidence.append(
            f"领涨前6中硬科技 {diffusion.get('hard_tech_count')} 个，抱团={'是' if herding else '否'}"
        )

    flow_positive = False
    flow_rows = flow.get("sectors") or {}
    if flow_rows and all((v or {}).get("d20_yi") is not None for v in flow_rows.values()):
        flow_positive = all(float((v or {})["d20_yi"]) > 0 for v in flow_rows.values())
        evidence.append(
            "20日主力净流入：" + "、".join(
                f"{k} {v['d20_yi']}亿" for k, v in flow_rows.items()
            )
        )
    else:
        missing.append("flow.d20_complete")

    if data_stale:
        verdict = VERDICT_WATCH
    elif breached_low or gave_back_half:
        verdict = VERDICT_INVALID
    elif held:
        continuation = (breadth_ok or flow_positive) and herding is False
        shrink = ratio is not None and ratio < 0.85
        if continuation and (shrink or ratio is None):
            verdict = VERDICT_CANDIDATE
        else:
            verdict = VERDICT_WATCH
            if not continuation:
                evidence.append("未满足广度/资金续接或非抱团条件，暂列观察中")
            if ratio is not None and not shrink:
                evidence.append(f"回踩未缩量（比值 {ratio}），不确认拐点")
    else:
        verdict = VERDICT_WATCH
        evidence.append("指数数据缺失，无法判定回踩")

    notify = verdict != prev_verdict or run_date == FINAL_DATE
    if run_date < WINDOW_START or run_date > WINDOW_END:
        notify = False

    return {
        "date": run_date,
        "anchor_date": anchor.get("anchor_date"),
        "day_index": day_index(run_date),
        "window": [WINDOW_START, WINDOW_END],
        "anchor": av,
        "retrace": {
            "sh_close": sh_close,
            "kc_close": kc_close,
            "sh_low": sh_low,
            "kc_low": kc_low,
            "sh_defense": av["sh_defense"],
            "kc_defense": av["kc_defense"],
            "breached_low": breached_low,
            "gave_back_half": gave_back_half,
            "held": held,
            "data_stale": data_stale,
        },
        "volume": {"amount_yi": amt, "prev_amount_yi": prev_amount_yi, "ratio": ratio},
        "breadth": breadth,
        "diffusion": diffusion,
        "flow": flow,
        "verdict": verdict,
        "prev_verdict": prev_verdict,
        "notify": bool(notify),
        "is_final": run_date == FINAL_DATE,
        "evidence": evidence,
        "missing": sorted(set(missing)),
        "sources": {
            "indices": indices.get("source"),
            "breadth": breadth.get("source"),
            "flow": flow.get("source"),
        },
        "generated_at": _date.today().isoformat(),
        "disclaimer": "不构成投资建议。",
    }


def render_md(result: dict[str, Any]) -> str:
    r = result["retrace"]
    v = result["verdict"]
    lines = [
        f"# 拐点跟踪 · {result['date']}",
        "",
        f"- 判定：**{v}**（第 {result['day_index'] + 1}/5 个观察日）",
        f"- 锚点：{result['anchor_date']} 收盘；防线 上证 {r['sh_defense']} / 科创50 {r['kc_defense']}",
        "",
        "## 证据",
        "",
    ]
    lines.extend(f"- {e}" for e in result["evidence"]) or lines.append("- 无")
    if result["missing"]:
        lines.extend(["", "## 缺失字段（显式标注，未推断）", ""])
        lines.extend(f"- {m}" for m in result["missing"])
    lines.extend([
        "",
        "## 数据源",
        "",
    ])
    for k, val in result["sources"].items():
        lines.append(f"- {k}: {val or '—'}")
    lines.extend(["", "不构成投资建议。", ""])
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="拐点跟踪判据评估（限时专项）")
    ap.add_argument("--date", required=True, help="运行日 YYYY-MM-DD")
    ap.add_argument("--market-json", default="data/.neotmp/neodata_market.json")
    ap.add_argument("--indices-json", default=None)
    ap.add_argument("--flow-json", default=None)
    ap.add_argument("--anchor-json", default=None)
    ap.add_argument("--out-dir", default="data/reports")
    return ap


def main() -> int:
    args = build_parser().parse_args()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    anchor = dict(ANCHOR)
    override = load_json(args.anchor_json)
    if override:
        anchor.update(override)

    market = load_json(args.market_json)
    indices, miss_idx = extract_indices(load_json(args.indices_json))
    breadth, miss_br = extract_breadth(market)
    diffusion, miss_df = extract_diffusion(market)
    flow, miss_fl = extract_flow(load_json(args.flow_json))

    prev = prev_sidecar(out_dir, args.date)
    prev_obj = load_json(prev) if prev else None
    prev_verdict = prev_obj.get("verdict") if prev_obj else None
    prev_amount = None
    if prev_obj and isinstance(prev_obj.get("volume"), dict):
        prev_amount = prev_obj["volume"].get("amount_yi")

    result = evaluate(
        args.date, anchor, indices, breadth, diffusion, flow,
        prev_verdict=prev_verdict, prev_amount_yi=prev_amount,
    )
    for name in (miss_idx + miss_br + miss_df + miss_fl):
        if name not in result["missing"]:
            result["missing"].append(name)
    result["missing"].sort()
    result["notify"] = bool(result["notify"])

    sidecar = out_dir / f"拐点跟踪_{args.date}.json"
    brief = out_dir / f"拐点跟踪_{args.date}.md"
    sidecar.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    brief.write_text(render_md(result), encoding="utf-8")

    print(f"VERDICT={result['verdict']}")
    print(f"NOTIFY={1 if result['notify'] else 0}")
    print(f"MISSING={len(result['missing'])}")
    print(f"SIDECAR={sidecar.as_posix()}")
    print(f"BRIEF={brief.as_posix()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
