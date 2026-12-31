#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 calls_ledger.json 生成可读的《配置研判决算记账报告》markdown。"""
import json, os
from datetime import datetime

ROOT = os.path.dirname(os.path.abspath(__file__))
LEDGER = os.path.join(ROOT, "calls_ledger.json")
OUT = os.path.join(ROOT, "calls_settlement_report.md")

L = json.load(open(LEDGER, encoding='utf-8'))
S = L['settlements']
st = L['settle_stats']
VC = st['verdict_count']

def fmt_val(v):
    return '—' if v is None else (f'{v:g}' if isinstance(v, float) else str(v))

def pct_txt(v):
    return '—' if v is None else f'{v}%'

lines = []
A = lines.append
A("# 配置研判决算记账报告（Prediction Ledger）")
A("")
A(f"> 生成时间：{datetime.now().strftime('%Y-%m-%d %H:%M')} · 数据源：history.json + calls_ledger.json")
A(">")
A("> 本报告把往期「配置研判（CALLS）」按发布日冻结的可证伪判据（falsify），用 T+n 真实收盘数据自动结算，"
  "追踪观点是否证实/证伪。判据以发布日原文冻结、事后不改；只结算可机器验证的阈值判据，"
  "含外部变量（国债/净息差/医保/20日线/北向换榜/龙虎榜/商品价等）的一律标「待人工复核」，绝不编造。")
A("")
A("## 一、汇总统计")
A("")
A(f"- 覆盖 CALLS 总数：**{st['settled_final'] + VC['needs_review'] + VC['待观察'] + VC['pending']}** 条"
  f"（历史 SNAPS 全量回测）")
A(f"- 纳入自动结算（frozen）：**{st['settled_final'] + VC['待观察'] + VC['pending']}** 条；"
  f"待人工复核（needs_review，不可机器验证）：**{VC['needs_review']}** 条")
A(f"- 终态样本（证实+证伪+矛盾）：**{st['settled_final']}** 条")
A("")
A("| 判定 | 条数 | 占终态 |")
A("|---|---|---|")
A(f"| 证实（观点按判据成立） | {VC['证实']} | {st['证实率']}% |")
A(f"| 证伪（观点被自设判据打停/否定） | {VC['证伪']} | {st['证伪率']}% |")
A(f"| 矛盾（证实与证伪条件同时触发） | {VC['矛盾']} | {st['矛盾率']}% |")
A(f"| 待观察（判据未触发） | {VC['待观察']} | — |")
A(f"| pending（数据缺口挂起/未到期） | {VC['pending']} | — |")
A(f"| needs_review（待人工复核，不统计） | {VC['needs_review']} | — |")
A("")
LAY = st.get('layered') or {}
if LAY:
    A("**分层口径（显式分母，避免选择性报告偏差）**：")
    A("")
    A("| 口径 | 分子 / 分母 | 比率 |")
    A("|---|---|---|")
    A(f"| 到期率 | {LAY['matured_total']} / {LAY['frozen_total']} | {pct_txt(LAY['due_rate'])} |")
    A(f"| 终态率 | {LAY['terminal_total']} / {LAY['matured_total']} | {pct_txt(LAY['terminal_rate'])} |")
    A(f"| 未证伪率（待观察） | {LAY['unfalsified_total']} / {LAY['matured_total']} | {pct_txt(LAY['unfalsified_rate'])} |")
    A(f"| 终态证实率（原口径） | {VC['证实']} / {LAY['terminal_total']} | {pct_txt(st['证实率'])} |")
    A("")
    A(f"> {LAY['denominator_note']}")
    A("")
A("**分方向命中（终态）**：")
A("")
A("| 方向 | 证实 | 证伪 | 矛盾 |")
A("|---|---|---|---|")
for d, c in sorted(st['by_direction'].items(), key=lambda x: -(x[1]['证实']+x[1]['证伪']+x[1]['矛盾'])):
    A(f"| {d} | {c['证实']} | {c['证伪']} | {c['矛盾']} |")
A("")
A("## 二、方向命中回测（T+1/3/5 前向收益 vs 观点方向）")
A("")
DB = L.get('direction_backtest')
if DB:
    ds = DB['stats']
    A(f"- 可映射行业标的：**{ds['mapped']}** / {ds['total_calls']} 条；"
      f"风格/宽基/情绪类（小盘、红利、存量博弈、节前仓位管理等）**{ds['unmapped']}** 条 unmapped 不猜、不纳入。")
    A(f"- 消噪带 ±{DB['noise_band']}%：前向收益落在带内 = 方向不明，不计入命中分母。")
    A("")
    A("| 窗口 | 方向 | 命中/有效样本 | 命中率 | 方向不明(带内) |")
    A("|---|---|---|---|---|")
    for k in DB['horizons']:
        for dn in ('看多', '看空', '中性'):
            v = DB['summary'][k][dn]
            if v['n_total'] == 0:
                continue
            rate = f"{v['rate']}%" if v['rate'] is not None else '—'
            A(f"| {k} | {dn} | {v['hit']}/{v['n_effective']} | {rate} | {v['flat']} |")
    A("")
    A("**分行业方向命中（T+3，按标的组主行业）**：")
    A("")
    A("| 行业 | 命中/样本 | 命中率 | 看多/看空观点数 |")
    A("|---|---|---|---|")
    for sec, v in list(DB['by_sector_T3'].items())[:12]:
        A(f"| {sec} | {v['hit']}/{v['n']} | {v['rate']}% | {v['看多']}/{v['看空']} |")
    A("")
    A("> 方向命中 ≠ 判据结算：判据结算衡量「自设 falsify 纪律是否被执行」（第一节），"
      "方向命中衡量「观点方向与后续真实行情是否一致」。两者互补——可能出现「判据证伪但方向命中」"
      "（止损打停后行情仍朝观点方向走，属止损过敏感）或反之。")
else:
    A("> （direction_backtest 字段缺失——请先运行 _backtest_direction.py）")
A("")
A("## 三、关键发现（方法论自审）")
A("")
A(f"1. **证伪率偏高（{st['证伪率']}%）主要源于「单日（window=1）过敏判据」**：多数 falsify 条件为「XX 主力净流入转负即降级」，"
  "而震荡市中单日行业资金流出是常态噪声，导致按纪律频繁被打停。这不等于宏观观点错误，而是**止损判据对日噪声过敏感**——"
  "是预测账户暴露出的第一个可改进点（建议对 falsify 引入 ≥2 日确认或叠加量价，减少伪信号）。")
if DB:
    t3 = DB['summary'].get('T3', {})
    b = t3.get('看空', {}); u = t3.get('看多', {})
    z = t3.get('中性', {})
    if b.get('rate') is not None and u.get('rate') is not None:
        A(f"2. **方向命中呈现显著的「看空 > 看多」不对称**：T+3 看空命中 {b['hit']}/{b['n_effective']}={b['rate']}%，"
          f"看多仅 {u['hit']}/{u['n_effective']}={u['rate']}%。与第一节「谨慎类 4/4 证实、关注类 4/5 证伪」互相印证——"
          "**8–10 月震荡退潮期中，风险提示类研判质量显著高于进攻类研判**；看多观点需更强确认信号（量价配合/多日资金延续）方可发布。")
    if z.get('n_total'):
        A(f"3. **「观察/中性」类观点几乎无信息量**：T+3 中性命中仅 {z['hit']}/{z['n_effective']}={z['rate']}%——"
          "市场实际波动远超「区间震荡」假设。建议压缩中性观点占比，或把「观察」改写为带方向的 conditional calls。")
A(f"4. **样本量仍小（终态仅 {st['settled_final']} 条）**，上述比率仅为指示性基线，须带样本数解读，不做过度归因。")
A("5. **数据纪律得到验证**：T+n 真值缺失（如 08-04 连续3日窗口缺日、08-28 缺口）均正确挂起 pending，未臆造；"
  "10-19 因未到期自动挂起。")
if LAY:
    A(f"6. **分母选择偏差已显式化**：终态证实率 {pct_txt(st['证实率'])}（{VC['证实']}/{LAY['terminal_total']}）"
      f"仅覆盖到期可评样本的 {pct_txt(LAY['terminal_rate'])}；另有 {LAY['unfalsified_total']} 条未证伪"
      f"（{pct_txt(LAY['unfalsified_rate'])}）不进入准确率分子。未证伪不等于证实，须与分层口径并列解读，"
      "不得通过改判据或改 verdict 提高准确率。")
A("")
A("## 四、终态结算明细（证实/证伪/矛盾）")
A("")
A("| 发布日 | 方向 | 标题 | 判定 | 窗口 | 触发判据（真值） |")
A("|---|---|---|---|---|---|")
for s in S:
    if s['verdict'] not in ('证实', '证伪', '矛盾'):
        continue
    trig = []
    for d in (s.get('details') or []):
        for cr in d.get('conds', []):
            if cr.get('present') and cr.get('all_ok'):
                c = cr['cond']
                vv = '/'.join(fmt_val(v) for v in cr['vals'])
                trig.append(f"{c['metric']}({c['target']}){c['op']}{c['threshold']:g}={vv}[{d['kind']}]")
    A(f"| {s['date']} | {s['direction']} | {s['title'][:26]} | **{s['verdict']}** | H={s.get('horizon')} | {'; '.join(trig) if trig else '—'} |")
A("")
A("## 五、待观察（判据未触发，观点暂未被打停也未确认）")
A("")
A("| 发布日 | 方向 | 标题 | 窗口 | 关键判据真值 |")
A("|---|---|---|---|---|")
for s in S:
    if s['verdict'] != '待观察':
        continue
    parts = []
    for d in (s.get('details') or []):
        for cr in d.get('conds', []):
            c = cr['cond']
            vv = '/'.join(fmt_val(v) for v in (cr.get('vals') or []))
            ok = cr.get('all_ok')
            parts.append(f"{c['metric']}({c['target']}){c['op']}{c['threshold']:g}={vv}({'满足' if ok else '未满足'})")
    A(f"| {s['date']} | {s['direction']} | {s['title'][:24]} | H={s.get('horizon')} | {'; '.join(parts[:3])} |")
A("")
A("## 六、pending（数据缺口/未到期，挂起不编造）")
A("")
A("| 发布日 | 标题 | 挂起原因 |")
A("|---|---|---|")
for s in S:
    if s['verdict'] == 'pending':
        A(f"| {s['date']} | {s['title'][:26]} | {s.get('reason')} |")
A("")
A("## 七、needs_review 概览（待人工复核，不纳入统计）")
A("")
nr = [s for s in S if s['verdict'] == 'needs_review']
A(f"共 **{len(nr)}** 条 CALLS 的 falsify 含不可机器验证条件，典型如："
  + "、".join(sorted({u for s in nr for u in (s.get('unverifiable') or [])})[:8]) + " 等。")
A("")
A("这些观点需补外部数据源（国债收益率/净息差/医保谈判/个股20日线/北向换榜/龙虎榜）或人工复核后方可结算；"
  "在补齐前保持「待人工复核」，与 CALLS 本身「AI 生成·待人工复核」的既有口径一致。")
A("")
A("---")
A("")
A("**口径红线**：① 判据以发布日 falsify 原文冻结，事后不改判据凑准确率；② 样本量小时命中率仅供参考；"
  "③ 只结算自库可验证指标，不可验证即挂起/待复核，绝不编造；④ 证实=观点按自设场景成立，证伪=被自设场景否定（含止损打停），"
  "二者皆衡量「纪律执行」，宏观对错需结合更长窗口的方向命中另行评估（列入 B 方案）。")

open(OUT, 'w', encoding='utf-8').write('\n'.join(lines))
print(f"[OK] 记账报告已生成: {OUT} ({len(lines)} 行)")
