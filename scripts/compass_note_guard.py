#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""风格罗盘文本↔坐标同源校验（只读闸门）。

对应进化台账待办：2026-11-30【数据质量·罗盘 compassNote 方向矛盾】。

根因：坐标 x/y 由公式计算，compassNote/compassCap 却在每日构建脚本中手写，
导致 11-25（{5.1,84.1} 却写「小盘端接近极限」）、12-11（{80.6,61.1} 却写
「切向大盘价值防御」）两次文字与坐标方向矛盾。本脚本提供：
  - check：只读扫描 history.json，检出坐标数值失配与高置信方向矛盾；
  - build-note / cap：由坐标同源生成标准文本与标题，供每日构建脚本直接引用，
    从源头消除手写方向词偏差。

判据刻意保守（只报高置信矛盾，不把「由A摆向B」的位移描述误判为当日状态），
宁可少报不误报；本脚本不改写 history.json 或 HTML。
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_HISTORY = PROJECT_ROOT / "outputs" / "history.json"

COORD_RE = re.compile(
    r"今日(?:坐标)?\s*\{\s*x\s*[:：]?\s*([-\d.]+)\s*[,，]\s*y\s*[:：]?\s*([-\d.]+)\s*\}"
)
PREV_RE = re.compile(
    r"较前(?:一)?交易日\s*(\d{2}-\d{2})\s*\{\s*x\s*[:：]?\s*([-\d.]+)\s*[,，]\s*y\s*[:：]?\s*([-\d.]+)\s*\}"
)
TARGET_RE = re.compile(r"(?:切向|转向|摆向|回归至|收于|切换至)\s*([^，。；、]+)")

# 当日状态段（「今日...：」至「较前一交易日」或「——」之前）中的禁用短语，按坐标象限
STATE_BANNED: dict[str, tuple[str, ...]] = {
    "large": ("小盘端接近极限", "小盘端极端", "小盘端极限", "小盘占优", "小盘成长占优", "小盘风格占优"),
    "small": ("大盘端接近极限", "大盘端极端", "大盘端极限", "大盘占优", "大盘价值占优", "大盘价值防御"),
    "growth": ("价值端极端", "价值端接近极限", "价值端极限", "价值风格全面占优", "价值防御全面占优"),
    "value": ("成长端极端", "成长端接近极限", "成长端极限", "成长风格全面占优", "成长全面占优"),
}


def parse_coords(note: str) -> tuple[float, float] | None:
    m = COORD_RE.search(note or "")
    return (float(m.group(1)), float(m.group(2))) if m else None


def parse_prev(note: str) -> tuple[str, float, float] | None:
    m = PREV_RE.search(note or "")
    return (m.group(1), float(m.group(2)), float(m.group(3))) if m else None


def size_side(x: float) -> str:
    """50 为中性轴，±5 内视为中性，避免 38.1 等中等偏离被误判无方向。"""
    return "large" if x < 45 else ("small" if x > 55 else "mid")


def style_side(y: float) -> str:
    """y=50+45·tanh((300价值−300成长)/2.55)：y 小=成长，y 大=价值。"""
    return "growth" if y < 45 else ("value" if y > 55 else "mid")


def quadrant(x: float, y: float) -> str:
    s, v = size_side(x), style_side(y)
    sm = {"large": "大盘", "small": "小盘", "mid": "规模中性"}[s]
    vm = {"growth": "成长", "value": "价值", "mid": "风格中性"}[v]
    if s == "mid" and v == "mid":
        return "风格象限中性"
    if s == "mid":
        return f"规模中性·{vm}端"
    if v == "mid":
        return f"{sm}端·风格中性"
    return f"{sm}{vm}区间"


def _dir_tags(text: str) -> set[str]:
    tags: set[str] = set()
    if "大盘" in text:
        tags.add("large")
    if "小盘" in text or "小微盘" in text:
        tags.add("small")
    if "价值" in text or "红利" in text:
        tags.add("value")
    if "成长" in text:
        tags.add("growth")
    return tags


def detect_conflicts(rec: dict[str, Any]) -> list[str]:
    """返回高置信方向矛盾列表；空列表=通过。"""
    comp = rec.get("compass") or {}
    today = comp.get("today") or {}
    tx, ty = today.get("x"), today.get("y")
    note = rec.get("compassNote") or ""
    cap = rec.get("compassCap") or ""
    issues: list[str] = []
    if tx is None or ty is None:
        return ["compass.today 缺失"]

    parsed = parse_coords(note)
    if parsed is None:
        # 早期快照采用旧叙述格式、不含「今日{x,y}」锚点 ⇒ 无可校验坐标，
        # 不计为方向矛盾（由 check_history 单独统计 skipped_no_today_coord）。
        return []
    if (round(parsed[0], 1), round(parsed[1], 1)) != (round(float(tx), 1), round(float(ty), 1)):
        issues.append(f"坐标数值失配：note={parsed} vs compass.today=({tx},{ty})")

    sx, sy = size_side(float(tx)), style_side(float(ty))
    # 1) 今日状态段禁用短语
    head = re.split(r"较前(?:一)?交易日|——", note, maxsplit=1)[0]
    active = [k for k, side in (("large", sx), ("small", sx), ("growth", sy), ("value", sy))
              if k == side and k in ("large", "small", "growth", "value")]
    for side in active:
        for phrase in STATE_BANNED.get(side, ()):
            if phrase in head:
                issues.append(f"状态短语冲突：{side}端坐标({tx},{ty}) 却写「{phrase}」")

    # 2) 尾部总结「切向/转向/收于 ...」目标方向
    tail = note.split("——", 1)[1] if "——" in note else ""
    for seg in TARGET_RE.findall(tail):
        tags = _dir_tags(seg)
        if "large" in tags and sx == "small":
            issues.append(f"尾部目标冲突：目标「{seg.strip()}」为大盘，坐标 x={tx} 属小盘端")
        if "small" in tags and sx == "large":
            issues.append(f"尾部目标冲突：目标「{seg.strip()}」为小盘，坐标 x={tx} 属大盘端")
        if "value" in tags and sy == "growth":
            issues.append(f"尾部目标冲突：目标「{seg.strip()}」为价值，坐标 y={ty} 属成长端")
        if "growth" in tags and sy == "value":
            issues.append(f"尾部目标冲突：目标「{seg.strip()}」为成长，坐标 y={ty} 属价值端")

    # 3) 标题：箭头取右侧目标；无箭头时仅当方向词单一且与坐标冲突才报
    cap_seg = cap.split("→")[-1] if "→" in cap else cap
    ctags = _dir_tags(cap_seg)
    if sx in ("large", "small") and len(ctags & {"large", "small"}) == 1 and next(iter(ctags & {"large", "small"})) != sx:
        issues.append(f"compassCap 规模方向冲突：「{cap}」vs x={tx}")
    if sy in ("growth", "value") and len(ctags & {"growth", "value"}) == 1 and "退潮" not in cap_seg and "回落" not in cap_seg and next(iter(ctags & {"growth", "value"})) != sy:
        issues.append(f"compassCap 风格方向冲突：「{cap}」vs y={ty}")
    return issues


def render_compass_note(
    x: float,
    y: float,
    prev_x: float | None = None,
    prev_y: float | None = None,
    prev_date: str | None = None,
    sw_x: float | None = None,
    sw_y: float | None = None,
) -> str:
    """由坐标同源生成 compassNote，杜绝手写方向词偏差。"""
    sx, sy = size_side(x), style_side(y)
    size_desc = {"large": "大盘端", "small": "小盘端", "mid": "规模中性"}[sx]
    if sy == "mid":
        style_desc = "成长/价值接近平衡"
    else:
        style_desc = "价值端占优" if sy == "value" else "成长端占优"
    body = f"今日坐标{{x:{x}, y:{y}}}：{size_desc}、{style_desc}。"
    if prev_x is not None and prev_y is not None:
        dx = round(x - prev_x, 1) if sw_x is None else sw_x
        dy = round(y - prev_y, 1) if sw_y is None else sw_y
        x_move = "向小盘端移动" if dx > 3 else ("向大盘端回归" if dx < -3 else "规模端基本持平")
        y_move = "向价值端上摆" if dy > 3 else ("向成长端回落" if dy < -3 else "风格端基本持平")
        when = f"较前一交易日{prev_date}" if prev_date else "较前一交易日"
        body += f"{when}{{x:{prev_x}, y:{prev_y}}}横摆{dx:+g}（{x_move}）、纵摆{dy:+g}（{y_move}）。"
    body += "坐标公式：x=50+45·tanh((中证2000−上证50)/1.06)、y=50+45·tanh((300价值−300成长)/2.55)。"
    return body


def render_compass_cap(x: float, y: float) -> str:
    return f"风格罗盘 · {quadrant(x, y)}"


def check_history(history_path: Path, date: str | None = None, recent: int | None = None) -> dict[str, Any]:
    data = json.loads(Path(history_path).read_text(encoding="utf-8"))
    snaps = sorted(data["snapshots"], key=lambda s: s["date"])
    if date:
        snaps = [s for s in snaps if s["date"] == date]
    elif recent:
        snaps = snaps[-recent:]
    conflicts = []
    skipped = 0
    for s in snaps:
        issues = detect_conflicts(s)
        if issues:
            conflicts.append({
                "date": s["date"],
                "compass": (s.get("compass") or {}).get("today"),
                "cap": s.get("compassCap"),
                "issues": issues,
            })
        elif parse_coords(s.get("compassNote") or "") is None:
            skipped += 1
    return {
        "checked": len(snaps),
        "conflict_count": len(conflicts),
        "skipped_no_today_coord": skipped,
        "conflicts": conflicts,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="罗盘文字↔坐标同源校验（只读）")
    sub = p.add_subparsers(dest="cmd", required=True)

    pc = sub.add_parser("check", help="扫描 history.json 中的方向矛盾")
    pc.add_argument("--history", default=str(DEFAULT_HISTORY))
    pc.add_argument("--date", help="仅检查指定日期")
    pc.add_argument("--recent", type=int, help="仅检查最近 N 个快照")
    pc.add_argument("--json", action="store_true")

    pn = sub.add_parser("build-note", help="按坐标同源生成 compassNote 标准文本")
    pn.add_argument("--x", type=float, required=True)
    pn.add_argument("--y", type=float, required=True)
    pn.add_argument("--prev-x", type=float)
    pn.add_argument("--prev-y", type=float)
    pn.add_argument("--prev-date", default="")
    pn.add_argument("--swing-x", type=float)
    pn.add_argument("--swing-y", type=float)

    pa = sub.add_parser("cap", help="按坐标同源生成 compassCap")
    pa.add_argument("--x", type=float, required=True)
    pa.add_argument("--y", type=float, required=True)

    a = p.parse_args(argv)
    if a.cmd == "check":
        out = check_history(Path(a.history), a.date, a.recent)
        if a.json:
            print(json.dumps(out, ensure_ascii=False, indent=2))
        else:
            print(f"CHECKED {out['checked']} | DIRECTION_CONFLICTS {out['conflict_count']} | SKIPPED_NO_TODAY_COORD {out['skipped_no_today_coord']}")
            for c in out["conflicts"]:
                print(f"  {c['date']} {c['compass']}: {'; '.join(c['issues'])}")
        return 0 if out["conflict_count"] == 0 else 2
    if a.cmd == "build-note":
        print(render_compass_note(a.x, a.y, a.prev_x, a.prev_y, a.prev_date or None, a.swing_x, a.swing_y))
    else:
        print(render_compass_cap(a.x, a.y))
    return 0


if __name__ == "__main__":
    sys.exit(main())
