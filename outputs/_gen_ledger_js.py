# -*- coding: utf-8 -*-
"""
B2 · 从 calls_ledger.json 生成观点记账本 JS 数据并注入仪表盘 HTML。
幂等：替换 /* __LEDGER_JS__ */ 标记注释段（无标记则插入到 let CUR 之后）。
产物：const LEDGER = {...}（含 settle_stats / dir 方向回测 / rows 明细）。
"""
import json, os, re, time
from datetime import datetime

ROOT = os.path.dirname(os.path.abspath(__file__))
LEDGER = os.path.join(ROOT, "calls_ledger.json")
HTML = os.path.join(ROOT, "A股行业轮动与资金流向监控仪表盘.html")

VORDER = {"证伪": 0, "证实": 1, "矛盾": 2, "待观察": 3, "pending": 4, "needs_review": 5}


def fmt_th(v):
    if isinstance(v, float) and v == int(v):
        return str(int(v))
    return str(v)


def load_lint():
    """读取 CALLS 判据质量门禁结果（由 _calls_lint.py 产出）；缺失/损坏时优雅降级为 null，不阻塞。"""
    p = os.path.join(ROOT, "calls_lint.json")
    if not os.path.exists(p):
        return None
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return None


def build():
    with open(LEDGER, encoding="utf-8") as f:
        L = json.load(f)

    # 方向回测 by_call → {call_id: {dn, targets, T1/T3/T5}}
    dir_by_call = {}
    for b in L.get("direction_backtest", {}).get("by_call", []):
        e = {"dn": b.get("dir_norm"), "targets": b.get("targets", [])}
        for n in (1, 3, 5):
            k = f"T{n}"
            v = b.get("fwd", {}).get(k)
            if v:
                e[k] = {"r": v.get("ret"), "h": v.get("hit")}
        dir_by_call[b["call_id"]] = e

    rows = []
    for s in L["settlements"]:
        cid = s["call_id"]
        trig = []
        for d in (s.get("details") or []):
            for cr in d.get("conds", []):
                if cr.get("present") and cr.get("all_ok"):
                    c = cr["cond"]
                    vv = " / ".join("—" if v is None else f"{v:g}" if isinstance(v, float) else str(v)
                                    for v in (cr.get("vals") or []))
                    trig.append({
                        "txt": f"{c['metric']}({c['target']}){c['op']}{fmt_th(c['threshold'])}={vv} [{d['kind']}]",
                        "hit": d["kind"] == "falsify",
                    })
        conds = []
        for d in (s.get("details") or []):
            for cr in d.get("conds", []):
                c = cr["cond"]
                conds.append({
                    "kind": d["kind"], "window": d.get("window"),
                    "metric": c["metric"], "target": c["target"],
                    "op": c["op"], "threshold": fmt_th(c["threshold"]),
                    "vals": [None if v is None else (round(v, 2) if isinstance(v, float) else v)
                             for v in (cr.get("vals") or [])],
                    "ok": bool(cr.get("all_ok")), "present": bool(cr.get("present")),
                })
        # falsify 原文
        falsify = next((r.get("falsify_text") for r in L["rules"] if r["call_id"] == cid), None)
        rows.append({
            "id": cid, "d": s["date"], "no": s.get("no"),
            "dir": s.get("direction"), "title": s.get("title"),
            "v": s["verdict"], "h": s.get("horizon"),
            "trig": trig, "conds": conds,
            "reason": s.get("reason"), "unv": s.get("unverifiable") or [],
            "falsify": falsify,
        })
    rows.sort(key=lambda r: (VORDER.get(r["v"], 9), r["d"], r.get("no") or 0))

    out = {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "settle_stats": L.get("settle_stats"),
        "dir": {
            "noise_band": L.get("direction_backtest", {}).get("noise_band"),
            "horizons": L.get("direction_backtest", {}).get("horizons"),
            "summary": L.get("direction_backtest", {}).get("summary"),
            "by_call": dir_by_call,
        },
        "rows": rows,
        "overview": build_overview(L),
        "lint": load_lint(),
    }
    return out


def build_overview(L):
    """总体结算情况总结分析（全部数字现算，禁写死；数据缺失处显式标 —）。"""
    S = L.get("settlements") or []
    st = L.get("settle_stats") or {}
    vc = st.get("verdict_count") or {}
    DB = L.get("direction_backtest") or {}
    total = len(S)
    final = st.get("settled_final") or 0
    watch = vc.get("待观察", 0)
    pend = vc.get("pending", 0)
    needs = vc.get("needs_review", 0)
    frozen = final + watch + pend
    confirmed, falsified, contra = vc.get("证实", 0), vc.get("证伪", 0), vc.get("矛盾", 0)

    def pct(n, d):
        return round(100.0 * n / d, 1) if d else None

    def ps(v):
        return "—" if v is None else f"{float(v):.1f}%"

    dates = sorted(s.get("date") for s in S if s.get("date"))
    span = {"from": dates[0] if dates else None, "to": dates[-1] if dates else None,
            "days": len(set(dates))}

    # pending 拆分：数据缺口 / 未到期
    gap_dates, gap = [], 0
    for s in S:
        if s.get("verdict") == "pending" and "数据缺口" in (s.get("reason") or ""):
            gap += 1
            if s.get("date"):
                gap_dates.append(s["date"])
    notdue = max(pend - gap, 0)

    # 证伪中由 window=1 单日 falsify 判据触发的条数
    w1 = 0
    for s in S:
        if s.get("verdict") != "证伪":
            continue
        hit = False
        for d in (s.get("details") or []):
            if d.get("kind") == "falsify" and d.get("window") == 1:
                for c in (d.get("conds") or []):
                    if c.get("present") and c.get("all_ok"):
                        hit = True
        if hit:
            w1 += 1

    funnel = [{"k": k, "n": vc.get(k, 0), "pct": pct(vc.get(k, 0), total)}
              for k in ("证实", "证伪", "矛盾", "待观察", "pending", "needs_review")]

    dir_rows = []
    for w in (DB.get("horizons") or ["T1", "T3", "T5"]):
        sm = (DB.get("summary") or {}).get(w) or {}
        row = {"w": w}
        for d in ("看多", "看空", "中性"):
            v = sm.get(d) or {}
            row[d] = {"rate": v.get("rate"), "hit": v.get("hit"), "n": v.get("n_effective")}
        dir_rows.append(row)

    def dget(w, d):
        for r in dir_rows:
            if r["w"] == w:
                return r.get(d) or {}
        return {}

    def hitfmt(v):
        return "—" if v.get("rate") is None else f"{v['rate']:g}%（{v.get('hit')}/{v.get('n')}）"

    bd_rows = []
    for k, v in (st.get("by_direction") or {}).items():
        n = v.get("证实", 0) + v.get("证伪", 0) + v.get("矛盾", 0)
        if n >= 3:
            bd_rows.append({"d": k, "n": n, "confirm": v.get("证实", 0),
                            "falsify": v.get("证伪", 0), "contra": v.get("矛盾", 0),
                            "rate": pct(v.get("证实", 0), n)})
    bd_rows.sort(key=lambda x: (-(x["rate"] or 0), -x["n"], x["d"]))

    sec_rows = []
    for k, v in (DB.get("by_sector_T3") or {}).items():
        if (v.get("n") or 0) >= 5:
            sec_rows.append({"s": k, "n": v.get("n"), "hit": v.get("hit"), "rate": v.get("rate")})
    sec_rows.sort(key=lambda x: (-(x.get("rate") or 0), -(x.get("n") or 0)))

    t3u, t3d, t3z = dget("T3", "看多"), dget("T3", "看空"), dget("T3", "中性")
    t5u, t5d, t5z = dget("T5", "看多"), dget("T5", "看空"), dget("T5", "中性")
    ratio = round(falsified / confirmed, 1) if confirmed else None

    headline = (
        f"全量 {total} 条观点中 {frozen} 条（{ps(pct(frozen, total))}）进入自动判据结算，"
        f"终态 {final} 条：证实 {confirmed} / 证伪 {falsified} / 矛盾 {contra}"
        f"（证实率 {ps(st.get('证实率'))}、证伪率 {ps(st.get('证伪率'))}）。"
        f"结构特征：判据偏严且对单日噪声敏感（{falsified} 条证伪中 {w1} 条由 window=1 判据触发）；"
        f"方向校准不对称（T+3 看空 {ps(t3d.get('rate'))} ＞ 看多 {ps(t3u.get('rate'))} ＞ 中性 {ps(t3z.get('rate'))}）；"
        f"最大瓶颈是 {needs} 条（{ps(pct(needs, total))}）判据不可机器验证（needs_review）。"
    )

    bd_parts = []
    for b in bd_rows:
        extra = "·".join(x for x in [f"{b['falsify']} 证伪" if b["falsify"] else "",
                                     f"{b['contra']} 矛盾" if b["contra"] else ""] if x)
        bd_parts.append(f"「{b['d']}」{b['confirm']}/{b['n']} 证实（{ps(b['rate'])}" +
                        (f"，{extra}）" if extra else "）"))

    sec_top = "、".join(f"{s['s']} {ps(s.get('rate'))}（{s.get('hit')}/{s.get('n')}）" for s in sec_rows[:4]) or "—"
    sec_bot = "、".join(f"{s['s']} {ps(s.get('rate'))}（{s.get('hit')}/{s.get('n')}）" for s in sec_rows[-2:]) or "—"

    bullets = [
        {"tag": "判定结构",
         "title": f"终态 {final} 条：证实 {confirmed} · 证伪 {falsified} · 矛盾 {contra}（证伪率 {ps(st.get('证伪率'))}）",
         "text": (f"证实率 {ps(st.get('证实率'))}、证伪率 {ps(st.get('证伪率'))}，证伪/证实 ≈ {ratio} 倍；"
                  f"{falsified} 条证伪中 {w1} 条（{ps(pct(w1, falsified))}）由 window=1 单日 falsify 判据触发——"
                  "止损判据对日度噪声偏敏感，不等于观点方向全错。")},
        {"tag": "方向校准",
         "title": f"T+3：看空 {ps(t3d.get('rate'))} ＞ 看多 {ps(t3u.get('rate'))} ＞ 中性 {ps(t3z.get('rate'))}",
         "text": (f"T+3 命中：看空 {hitfmt(t3d)}、看多 {hitfmt(t3u)}、中性 {hitfmt(t3z)}；"
                  f"T+5：看空 {hitfmt(t5d)}、看多 {hitfmt(t5u)}、中性 {hitfmt(t5z)}。"
                  "风险提示类（看空/谨慎）质量显著高于进攻类（看多），中性/观察类几乎无信息量；样本量小，仅作指示性基线。")},
        {"tag": "方向标签",
         "title": f"终态样本≥3 的方向类型：{'；'.join(bd_parts) if bd_parts else '—'}",
         "text": "谨慎/防御类证实率显著高于进攻类；「标配偏多」类为当前主要失分来源（样本小，仅作提示）。"},
        {"tag": "结算瓶颈",
         "title": f"{ps(pct(needs, total))} 判据不可机读 · needs_review {needs} 条 · pending {pend} 条",
         "text": (f"全量 {total} 条中 {needs} 条（{ps(pct(needs, total))}）含不可机器验证条件悬置；"
                  f"pending {pend} 条 = 数据缺口 {gap} 条"
                  + (f"（{'、'.join(gap_dates)}）" if gap_dates else "")
                  + f" + 未到期 {notdue} 条。把 falsify 写成纯阈值主句、保持 AND 链纯净，是提高可结算率的最大杠杆。")},
        {"tag": "行业命中",
         "title": f"T+3 行业方向命中（样本≥5）：{sec_top} 领先；{sec_bot} 靠后",
         "text": "行业分化明显，样本量小的行业（n<5）未列入，避免以少样本下结论。"},
    ]

    advice = [
        f"判据可机读化：falsify 阈值条件单独成句，事件/个股/外盘另起「补充观察」句，优先消化 {needs} 条 needs_review。",
        f"证伪判据引入 ≥2 日确认或量价双条件，降低单日噪声打停（当前 {w1}/{falsified} 条证伪为 window=1 判据触发）。",
        f"看多观点须 ≥2 项独立证据（资金/价格/成交）方可发布，否则降级观察；压缩中性/观察类（T+3 中性命中 {ps(t3z.get('rate'))}）。",
        f"样本提示：终态仅 {final} 条，证实率/命中率仅作指示性基线，持续累积后再做稳健归因。",
    ]

    return {
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "span": span,
        "total": total, "frozen": frozen, "frozen_pct": pct(frozen, total),
        "final": final,
        "verdict": {k: vc.get(k, 0) for k in ("证实", "证伪", "矛盾", "待观察", "pending", "needs_review")},
        "rates": {"证实率": st.get("证实率"), "证伪率": st.get("证伪率"), "矛盾率": st.get("矛盾率")},
        "funnel": funnel,
        "dir_rows": dir_rows,
        "sectors_t3_top": sec_rows[:4],
        "sectors_t3_bottom": sec_rows[-2:] if len(sec_rows) > 4 else [],
        "headline": headline,
        "bullets": bullets,
        "advice": advice,
        "notes": ("口径：判据以发布日 falsify 原文冻结、事后不改；只结算可机读阈值判据，needs_review 不纳入统计；"
                  "pending 含数据缺口与未到期；方向命中 ≠ 判据结算；样本量小时比率仅供参考，不作稳健归因。"),
    }


def main():
    data = build()
    js = json.dumps(data, ensure_ascii=False, separators=(",", ":"))
    with open(HTML, encoding="utf-8") as f:
        html = f.read()
    marker = "/* __LEDGER_JS__ —— 观点记账本数据（由 outputs/_gen_ledger_js.py 自动生成注入，请勿手改） */"
    block = marker + "\nconst LEDGER = " + js + ";\n"
    if "const LEDGER = " in html:
        pat = re.compile(re.escape(marker) + r"\s*const LEDGER = [\s\S]*?;\n", re.M)
        if pat.search(html):
            html = pat.sub(lambda m: block, html, count=1)
        else:
            # 无标记但有旧数据（异常态）：插到 let CUR 之后
            html = re.sub(r"(let CUR = \"[^\"]+\";\n)", lambda m: m.group(1) + block, html, count=1)
    elif marker in html:
        html = html.replace(marker, block, 1)
    else:
        # P2 加固：无标记且无 LEDGER 声明时，禁止静默失败；
        # 定位 SNAPS 结束位置，清理可能残留的旧 LEDGER 残片后显式注入。
        ms = re.search(r"const\s+SNAPS\s*=\s*", html)
        if not ms:
            raise RuntimeError("HTML 缺少 const SNAPS 声明，拒绝静默跳过 LEDGER 注入")
        _, end = json.JSONDecoder().raw_decode(html[ms.end():])
        pos = ms.end() + end
        anchor = html.find("const S = ()=>SNAPS[CUR];")
        if anchor > pos:
            gap = html[pos:anchor]
            if ("settle_stats" in gap or "falsify" in gap) and not re.search(
                r"(?:const|let|var)\s+[A-Za-z_$][\w$]*\s*=", gap
            ):
                html = html[:pos] + ";\n" + block + "\n" + html[anchor:]
                print("[B2][INFO] 已清理损坏的旧 LEDGER 残片并重建注入块")
            else:
                html = html[:pos] + ";\n" + block + "\n" + html[pos:]
        else:
            html = html[:pos] + ";\n" + block + "\n" + html[pos:]
    if "const LEDGER = " not in html:
        raise RuntimeError("LEDGER 注入失败：HTML 中未找到 const LEDGER = 声明，拒绝静默返回")
    tmp = HTML + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        f.write(html)
    # Windows 上偶发 WinError 5（文件被占用/句柄未释放）→ 重试后回退到直接写入
    for attempt in range(6):
        try:
            os.replace(tmp, HTML)
            break
        except PermissionError:
            if attempt == 5:
                try:
                    os.remove(tmp)
                except OSError:
                    pass
                with open(HTML, "w", encoding="utf-8") as f:
                    f.write(html)
                print("[B2][WARN] os.replace 持续被拒，已回退为直接覆写")
            else:
                time.sleep(0.4 * (attempt + 1))
    print(f"[B2] LEDGER 注入完成：rows={len(data['rows'])} · {len(js)/1024:.1f} KB · settle_stats+方向回测 by_call={len(data['dir']['by_call'])}")


if __name__ == "__main__":
    main()
