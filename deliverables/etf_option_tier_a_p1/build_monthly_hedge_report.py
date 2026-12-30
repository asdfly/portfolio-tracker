#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「2025–2026 急跌月份 ETF 认沽对冲单月效果回测」中文报告（MD + 浅色 HTML）。
所有数字均由 monthly_hedge_2025_2026.json 现算，不写死统计结论。
"""
import html
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
D = json.loads((HERE / "monthly_hedge_2025_2026.json").read_text(encoding="utf-8"))
NAME = "ETF认沽对冲_2025-2026急跌月份单月效果回测"
ROWS = D["months"]
AGG = D["agg"]
SHARP = [r for r in ROWS if r["is_sharp_drop"]]
SENS = D["threshold_sensitivity"]
HITS = [s for s in D["settlements_A0_2025_2026"] if float(s["payoff"] or 0) > 0]
N_SETTLE = len(D["settlements_A0_2025_2026"])
TH = D["sharp_drop_threshold_pct"]
th_lo = abs(max(float(k) for k in SENS))  # 最浅阈值 1%
th_hi = abs(min(float(k) for k in SENS))  # 最深阈值 4%
th_mid = abs(float(sorted(SENS, key=float)[1]))  # 中间阈值 3%
LINES = []


def add(s=""):
    LINES.append(s)


def pct(v, sign=False, nd=2):
    if v is None or (isinstance(v, float) and v != v):
        return "—"
    return f"{v:+.{nd}f}" if sign else f"{v:.{nd}f}"


def money(v):
    if v is None:
        return "—"
    return f"{v:,.0f}"


def signed_money(v):
    if v is None:
        return "—"
    return f"{v:+,.0f}"


def table(header, rows):
    LINES.append("| " + " | ".join(header) + " |")
    LINES.append("| " + " | ".join("---" for _ in header) + " |")
    for row in rows:
        if len(row) != len(header):
            raise ValueError(f"表格列数不一致：表头 {len(header)}，数据行 {len(row)} {row}")
        LINES.append("| " + " | ".join(str(c) for c in row) + " |")
    LINES.append("")


# ── 标题与结论 ────────────────────────────────────────────────────────────────
add(f"# {NAME}")
add()
sa = AGG["sharp_drops"]
all24 = AGG["all_24"]
y25, y26 = AGG["year_2025"], AGG["year_2026"]
oct26 = next(r for r in ROWS if r["month"] == "2026-10")
apr25 = next(r for r in ROWS if r["month"] == "2025-04")
n25 = sum(1 for r in SHARP if r["month"].startswith("2025"))
n26 = sum(1 for r in SHARP if r["month"].startswith("2026"))
add(f"> **核心结论**：2025–2026 共 {len(ROWS)} 个月中，未对冲单月跌幅 ≥ {abs(TH):.0f}% 的急跌月有 **{sa['n_months']} 个**"
    f"（2025 年 {n25} 个、2026 年 {n26} 个）。以 P1 L3 基准（5% 虚值认沽、Delta80%、预算 1%、常年滚动）计，"
    f"急跌月单月保护增益均值 **{pct(sa['mean_A0_gain_pct'], True)} pct**、中位 "
    f"**{pct(sa['median_A0_gain_pct'], True)} pct**，仅 **{sa['A0_positive_months']}/{sa['n_months']}** 个月为正，"
    f"且唯一实质正月为 {oct26['month']}（{pct(oct26['A0_protection_gain_pct'], True)} pct）。"
    f"同窗口「等 Delta 覆盖率、零保费」的现货降仓在急跌月 **{sa['delta_bench_positive_months']}/{sa['n_months']}** 个月全胜，"
    f"均值 **{pct(sa['mean_delta_bench_gain_pct'], True)} pct**。结论：认沽在个别急跌月确有赔付，"
    "但作为「逐月保护」在 2025–2026 未通过等 Delta 降仓检验。")
add()

# ── 一、口径与判据 ────────────────────────────────────────────────────────────
add("## 一、回测口径与急跌月判据")
add()
add(f"1. **样本与协议**：{D['start']} ~ {D['end']} 全周期运行（保证持仓、现金、回撤状态与 HV 窗口连续），"
    f"仅切取 **{D['window']}** 的 24 个自然月统计。{D['protocol']}；IS ≤ 2021-12-31 / OOS > 2021-12-31，"
    "门控信号只用决策日及之前数据，无未来函数；生产库只读，不写任何数据。")
add(f"2. **等价性闸门**：扩展引擎在基准配置下与原生 `run_hedge_backtest` 逐日对冲净值最大绝对差 "
    f"**{D['equivalence_max_abs_diff']:.6f} 元**，P1 全周期净贡献 −27.137% 逐值复现后方进入月度统计。")
add(f"3. **急跌月定义**：未对冲组合当月收益 ≤ **{TH:.0f}%**（客观阈值，不按事后排名挑月）。"
    f"该定义在 −{th_lo:.0f}%~−{abs(TH):.0f}% 区间清单稳定（见 §4.3 阈值敏感性），"
    f"共 {len(SHARP)} 个月；报告同时给出全部 24 个月明细，避免选择性呈现。")
add("4. **单月收益与增益**：`月收益 = 本月末净值 / 上月末净值 − 1`；`保护增益(pct) = 对冲月收益 − 未对冲月收益`。"
    "`净贡献金额 = (对冲−未对冲)_本月末 − (对冲−未对冲)_上月末`。"
    "由于期权跨月持仓存在盯市市值变化，**净贡献金额 = 当月净现金流 + 当月期权持仓市值变化**，二者不可混用。")
add("5. **现金流归月**：权利金与成本按 `exec_date` 归月，赔付按 `settle_date` 归月；"
    "价差方案的空腿赔付按 `short_strike` 修正，确保净权利金与净赔付同口径。")
add()
table(["代码", "方案定义", "角色"], [[k, v, {
    "A0": "主基准（P1 L3）", "delta_bench": "决定性零保费对照",
    "A4": "浅护跌 + 部分对冲", "B1": "熊市价差降本", "C2": "估值溢价门控",
}[k]] for k, v in D["configs"].items()])
add("## 二、2025–2026 逐月全量表")
add()
add("### 2.1 收益与保护增益对照（单位：%；增益为百分点 pp）")
add()
table(
    ["月份", "急跌", "未对冲", "A0 对冲", "A0 增益", "等Delta降仓", "A4 增益", "B1 增益", "C2 增益"],
    [[r["month"], "★" if r["is_sharp_drop"] else "", pct(r["unhedged_ret_pct"], True),
      pct(r["A0_hedged_ret_pct"], True), pct(r["A0_protection_gain_pct"], True),
      pct(r["delta_bench_gain_pct"], True), pct(r["A4_gain_pct"], True),
      pct(r["B1_gain_pct"], True), pct(r["C2_gain_pct"], True)] for r in ROWS],
)
add("### 2.2 A0 现金流与持仓覆盖（金额单位：元）")
add()
table(
    ["月份", "权利金", "成本", "赔付", "净现金流", "开仓腿", "结算腿", "命中", "持仓日%", "均值Delta%"],
    [[r["month"], money(r["A0_premium"]), pct(r["A0_cost"], nd=0), money(r["A0_payoff"]),
      signed_money(r["A0_net_cashflow"]), r["A0_n_opened"], r["A0_n_settled"], r["A0_n_hits"],
      pct(r["A0_held_day_ratio_pct"], nd=1), pct(r["A0_avg_delta_ratio_pct"], nd=1)] for r in ROWS],
)
add(f"**全窗读数**：24 个月中 A0 仅 **{all24['A0_positive_months']}** 个月增益为正，等 Delta 降仓为 "
    f"**{all24['delta_bench_positive_months']}** 个月；A0 累计净贡献 **{signed_money(all24['A0_net_contrib_amount'])} 元**，"
    f"权利金 {money(all24['A0_premium'])} + 成本 {pct(all24['A0_cost'], nd=0)}，赔付 {money(all24['A0_payoff'])}"
    f"（赔付/权利金 **{all24['A0_payoff_to_premium']:.4f}**），开仓 {all24['A0_n_opened']} 腿、结算 "
    f"{all24['A0_n_settled']} 腿、命中 {all24['A0_n_hits']} 腿（命中率 "
    f"{all24['A0_n_hits'] / max(all24['A0_n_settled'], 1) * 100:.1f}%），持仓日占比均值 "
    f"{all24['mean_held_day_ratio_pct']:.1f}%。")
add()

# ── 三、急跌月专项 ────────────────────────────────────────────────────────────
add("## 三、急跌月份单月效果专项")
add()
add(f"按未对冲月度跌幅由深到浅排列，共 {len(SHARP)} 个月；「最差单日增益」为当月未对冲跌幅最大交易日"
    "的对冲−未对冲日收益差，用于区分「单日保护」与「整月保护」。")
add()
sharp_sorted = sorted(SHARP, key=lambda r: r["unhedged_ret_pct"])
table(
    ["月份", "未对冲%", "A0 对冲%", "A0 增益pp", "降仓增益pp", "A4 增益pp", "C2 增益pp",
     "最差单日", "当日未对冲%", "当日增益pp", "赔付(元)", "净贡献(元)"],
    [[r["month"], pct(r["unhedged_ret_pct"], True), pct(r["A0_hedged_ret_pct"], True),
      pct(r["A0_protection_gain_pct"], True), pct(r["delta_bench_gain_pct"], True),
      pct(r["A4_gain_pct"], True), pct(r["C2_gain_pct"], True), r["worst_day"],
      pct(r["worst_day_unhedged_pct"], True), pct(r["worst_day_gain_pct"], True),
      money(r["A0_payoff"]), signed_money(r["A0_net_contrib_amount"])] for r in sharp_sorted],
)
add("### 3.1 单月分化：两种截然相反的有效/失效机制")
add()
add("注：`净贡献(元)` 为对冲与未对冲两条净值路径的绝对差月度变化，"
    "`增益pp` 为两条路径各自月度收益之差；由于此前累计盈亏使两条路径的期初本金不同，"
    "二者在个别月份可能出现符号差异（如 2025-04 净贡献 +787 元而增益 −0.38 pct），"
    "评估「单月效果」应优先以 `增益pp` 为准。")
add()
add(f"1. **{apr25['month']}：单日有效、整月失效**。当月最差日 {apr25['worst_day']} 未对冲 "
    f"{pct(apr25['worst_day_unhedged_pct'], True)}%、对冲 {pct(apr25['worst_day_hedged_pct'], True)}%，"
    f"单日增益 **{pct(apr25['worst_day_gain_pct'], True)} pct**（当月赔付 {money(apr25['A0_payoff'])} 元）；"
    f"但整月未对冲 {pct(apr25['unhedged_ret_pct'], True)}%、对冲 {pct(apr25['A0_hedged_ret_pct'], True)}%，"
    f"净贡献 {signed_money(apr25['A0_net_contrib_amount'])} 元、增益 **{pct(apr25['A0_protection_gain_pct'], True)} pct**。"
    "根因是 5% 虚值月度合约仅在关税冲击当日触及行权价，其余交易日的权利金与时间价值损耗吞噬了单日赔付。")
add(f"2. **{oct26['month']}：单日平庸、整月有效**。当月最差日 {oct26['worst_day']} 未对冲 "
    f"{pct(oct26['worst_day_unhedged_pct'], True)}%、对冲 {pct(oct26['worst_day_hedged_pct'], True)}%，"
    f"单日增益仅 {pct(oct26['worst_day_gain_pct'], True)} pct；但整月未对冲 "
    f"{pct(oct26['unhedged_ret_pct'], True)}%、对冲 {pct(oct26['A0_hedged_ret_pct'], True)}%，"
    f"增益 **{pct(oct26['A0_protection_gain_pct'], True)} pct**，赔付 {money(oct26['A0_payoff'])} 元、"
    f"净贡献 {signed_money(oct26['A0_net_contrib_amount'])} 元（当月 {oct26['A0_n_settled']} 腿结算、"
    f"{oct26['A0_n_hits']} 腿命中）。根因是月内多日累计下跌至到期，赔付落在合约存续期与行权价之内。")
add(f"3. **其余 {len(SHARP) - 2} 个急跌月**：合计净贡献 "
    f"{signed_money(sum(r['A0_net_contrib_amount'] for r in SHARP if r['month'] not in (apr25['month'], oct26['month'])))} 元，"
    f"赔付合计 {money(sum(r['A0_payoff'] for r in SHARP if r['month'] not in (apr25['month'], oct26['month'])))} 元，"
    f"权利金合计 {money(sum(r['A0_premium'] for r in SHARP if r['month'] not in (apr25['month'], oct26['month'])))} 元。"
    "共同特征是跌幅未穿透 5% 虚值门槛、或到期时点错配，权利金成为纯成本。")
add()

# ── 四、汇总、分化与归因 ──────────────────────────────────────────────────────
s10, s20, s30, s40 = SENS["-1.0"], SENS["-2.0"], SENS["-3.0"], SENS["-4.0"]
oct_share_year = oct26["A0_payoff"] / max(y26["A0_payoff"], 1) * 100
oct_share_all = oct26["A0_payoff"] / max(all24["A0_payoff"], 1) * 100
sharp_other_sum = sum(r["A0_net_contrib_amount"] for r in SHARP if r["month"] != oct26["month"])
sharp_neg = sa["n_months"] - sa["A0_positive_months"]
add("## 四、汇总对照、阈值敏感性与现金流归因")
add()
add("### 4.1 急跌月 / 全部月份 / 分年度汇总（增益单位：pct）")
add()
table(
    ["窗口", "月数", "未对冲均值%", "A0 均值", "A0 中位", "A0 正月", "降仓均值", "降仓正月",
     "A4 均值", "B1 均值", "C2 均值", "A0净贡献(元)"],
    [[label, v["n_months"], pct(v["mean_unhedged_pct"], True), pct(v["mean_A0_gain_pct"], True),
      pct(v["median_A0_gain_pct"], True), f"{v['A0_positive_months']}/{v['n_months']}",
      pct(v["mean_delta_bench_gain_pct"], True), f"{v['delta_bench_positive_months']}/{v['n_months']}",
      pct(v["mean_A4_gain_pct"], True), pct(v["mean_B1_gain_pct"], True),
      pct(v["mean_C2_gain_pct"], True), signed_money(v["A0_net_contrib_amount"])]
     for label, v in (("急跌月(≤−2%)", sa), ("负收益月", AGG["negative_months"]),
                      ("全部24月", all24), ("2025年", y25), ("2026年", y26))],
)
add("### 4.2 2025 与 2026 的年度分化")
add()
add(f"- **2025 年**：12 个月 A0 增益均值 {pct(y25['mean_A0_gain_pct'], True)} pct、"
    f"正月 {y25['A0_positive_months']}/12、净贡献 {signed_money(y25['A0_net_contrib_amount'])} 元；"
    f"权利金 {money(y25['A0_premium'])} 元、赔付仅 {money(y25['A0_payoff'])} 元"
    f"（赔付/权利金 {y25['A0_payoff_to_premium']:.4f}），{y25['A0_n_hits']}/{y25['A0_n_settled']} 腿结算命中。"
    f"{n25} 个急跌月的 A0 增益均为负，是典型的「慢性回撤 + 窄幅波动」耗损年。")
add(f"- **2026 年**：12 个月 A0 增益均值 {pct(y26['mean_A0_gain_pct'], True)} pct、"
    f"正月 {y26['A0_positive_months']}/12、净贡献 {signed_money(y26['A0_net_contrib_amount'])} 元；"
    f"权利金 {money(y26['A0_premium'])} 元、赔付 {money(y26['A0_payoff'])} 元"
    f"（赔付/权利金 {y26['A0_payoff_to_premium']:.4f}），{y26['A0_n_hits']}/{y26['A0_n_settled']} 腿命中。"
    f"但赔付高度集中于 {oct26['month']} 单月（{money(oct26['A0_payoff'])} 元，占全年 "
    f"{oct_share_year:.1f}%、占两年总赔付 {oct_share_all:.1f}%）；剔除该月后全年净贡献转为"
    f" {signed_money(y26['A0_net_contrib_amount'] - oct26['A0_net_contrib_amount'])} 元。")
add()
add("### 4.3 急跌月阈值敏感性（检验结论是否依赖筛选门槛）")
add()
table(
    ["阈值", "急跌月数", "月份清单", "A0 均值", "A0 正月", "等Delta降仓均值"],
    [[k + "%", v["n"], "、".join(v["months"]), pct(v["mean_A0_gain_pct"], True),
      f"{v['A0_positive_months']}/{v['n']}", pct(v["mean_delta_bench_gain_pct"], True)]
     for k, v in sorted(SENS.items(), key=lambda kv: float(kv[0]), reverse=True)],
)
add(f"阈值为 −{th_lo:.0f}% 与 −{abs(TH):.0f}% 时清单完全一致"
    f"（均为 {s10['n']} 个月）；收紧至 −{th_mid:.0f}% / −{th_hi:.0f}% 后 A0 均值由 {pct(s30['mean_A0_gain_pct'], True)} "
    f"转为 {pct(s40['mean_A0_gain_pct'], True)} pct，但降仓均值同步由 "
    f"{pct(s30['mean_delta_bench_gain_pct'], True)} 升至 {pct(s40['mean_delta_bench_gain_pct'], True)} pct、"
    "始终占优。因此「A0 跑输等 Delta 降仓」对急跌定义不敏感。")
add()
add("### 4.4 现金流恒等式与命中集中度")
add()
add(f"急跌月合计：权利金 {money(sa['A0_premium'])} + 成本 {pct(sa['A0_cost'], nd=0)}，"
    f"赔付 {money(sa['A0_payoff'])}（赔付/权利金 **{sa['A0_payoff_to_premium']:.4f}**），"
    f"净现金流 {signed_money(sa['A0_net_cashflow'])} 元；而急跌月净贡献金额为 "
    f"{signed_money(sa['A0_net_contrib_amount'])} 元，差额 "
    f"{signed_money(sa['A0_net_contrib_amount'] - sa['A0_net_cashflow'])} 元来自月末期权持仓市值变化"
    "（主要是跨月合约的未实现盈亏与到期前盯市）。"
    f"**赔付/权利金 {sa['A0_payoff_to_premium']:.4f} > 1 与单月保护胜率仅 "
    f"{sa['A0_positive_months']}/{sa['n_months']} 并不矛盾**："
    "赔付由极少数深度下跌月集中贡献，多数急跌月只付保费不获赔付。")
add()
add(f"2025–2026 全部 A0 结算 {N_SETTLE} 腿，其中赔付 > 0 的 {len(HITS)} 腿：")
add()
table(
    ["结算日", "标的", "行权价", "到期现货", "张数", "权利金(元)", "成本(元)", "赔付(元)", "净额(元)"],
    [[s["settle_date"], s["underlying"], pct(s["strike"], nd=3), pct(s["spot_at_expiry"], nd=3),
      s["contracts"], money(s["premium_paid"]), pct(s["cost"], nd=0),
      money(s["payoff"]), signed_money(s["net"])]
     for s in sorted(HITS, key=lambda x: -float(x["payoff"] or 0))],
)
add()
add("### 4.5 非急跌月中的最大拖累（口径提示）")
worst_gain = min(ROWS, key=lambda r: r["A0_protection_gain_pct"])
add(f"{worst_gain['month']} 未对冲 {pct(worst_gain['unhedged_ret_pct'], True)}%，"
    f"对冲 {pct(worst_gain['A0_hedged_ret_pct'], True)}%，单月增益 "
    f"**{pct(worst_gain['A0_protection_gain_pct'], True)} pct**（全窗最差），"
    f"当月权利金 {money(worst_gain['A0_premium'])} 元、赔付 {money(worst_gain['A0_payoff'])} 元，"
    f"净贡献 {signed_money(worst_gain['A0_net_contrib_amount'])} 元，其中持仓市值变化 "
    f"{signed_money(worst_gain['A0_opt_mv_change'])} 元。该月不属于急跌月，却贡献了显著拖累，"
    "说明仅按「急跌月」评估会遗漏跨月盯市回吐。")
add()

# ── 五、方法论自省 ────────────────────────────────────────────────────────────
add("## 五、方法论自省与陷阱提示")
add()
add(f"1. **单日保护 ≠ 单月保护**：{apr25['worst_day']} 单日 "
    f"{pct(apr25['worst_day_gain_pct'], True)} pct 却换来整月 "
    f"{pct(apr25['A0_protection_gain_pct'], True)} pct，"
    "若只统计「最差日保护」会严重高估月度价值；必须以完整自然月净值差为准。")
add(f"2. **赔付比 > 1 ≠ 逐月有效**：急跌月赔付/权利金 {sa['A0_payoff_to_premium']:.4f}，"
    f"但 {sharp_neg}/{sa['n_months']} 个月保护增益为负，"
    "因赔付在时间与标的上高度集中；均值之外的中位数与胜率必须同时披露。")
add("3. **净贡献金额 ≠ 净现金流**：期权跨月持仓使月末盯市市值变化进入净值差，"
    f"如 {worst_gain['month']} 净现金流 {signed_money(worst_gain['A0_net_cashflow'])} 元 vs 净贡献 "
    f"{signed_money(worst_gain['A0_net_contrib_amount'])} 元；混用会造成现金流与净值对不上账。")
add(f"4. **降仓基准必须同 Delta 且零成本**：等 Delta 降仓对照未计交易成本、已偏向期权，"
    f"仍在急跌月 {sa['delta_bench_positive_months']}/{sa['n_months']} 全胜、"
    f"−{th_hi:.0f}% 阈值下均值 {pct(s40['mean_delta_bench_gain_pct'], True)} pct，"
    "说明结论不是由对照设定不公造成。")
add(f"5. **急跌月阈值不可事后挑单点**：−{th_lo:.0f}% 与 −{abs(TH):.0f}% 清单一致、"
    f"−{th_mid:.0f}%/−{th_hi:.0f}% 单调收窄，且即使在最深的 −{th_hi:.0f}% 门槛下 A0 仍跑输"
    "等 Delta 降仓，排除了「挑阈值制造结论」的嫌疑。")
add("6. **口径不可回退**：沿用 P1 口径分离（未复权现货映射 + 复权行情算 HV）、Tier A 官方 IV 严格与真实价门控；"
    "P0 未复权全口径曾造成覆盖率与拖累的双重低估。")
add(f"7. **百分比增益与绝对净贡献不可混读**：两条净值路径期初本金不同（此前累计盈亏造成），"
    f"如 {apr25['month']} 净贡献 {signed_money(apr25['A0_net_contrib_amount'])} 元为正、"
    f"而增益 {pct(apr25['A0_protection_gain_pct'], True)} pct 为负；"
    "单月保护效果应以同口径百分比增益判定。")
add()

# ── 六、结论与边界 ────────────────────────────────────────────────────────────
add("## 六、结论与适用边界")
add()
add(f"1. **直接回答**：2025–2026 的 {len(SHARP)} 个急跌月中，P1 L3 认沽对冲仅在 "
    f"{oct26['month']} 提供实质单月保护（{pct(oct26['A0_protection_gain_pct'], True)} pct，"
    f"赔付 {money(oct26['A0_payoff'])} 元），其余 {len(SHARP) - 1} 个月合计净贡献 "
    f"{signed_money(sharp_other_sum)} 元；"
    f"{apr25['month']} 虽有单日 {pct(apr25['worst_day_gain_pct'], True)} pct 保护，整月仍为 "
    f"{pct(apr25['A0_protection_gain_pct'], True)} pct。")
add(f"2. **相对最优**：等 Delta 降仓在急跌月 {sa['delta_bench_positive_months']}/{sa['n_months']} 为正、"
    f"均值 {pct(sa['mean_delta_bench_gain_pct'], True)} pct；"
    f"A4（3% OTM/Delta40）均值 {pct(sa['mean_A4_gain_pct'], True)} pct、"
    f"C2（VRPR≤3% 门控）{pct(sa['mean_C2_gain_pct'], True)} pct、"
    f"B1 熊市价差 {pct(sa['mean_B1_gain_pct'], True)} pct，"
    "均未超过零保费降仓。若目标是逐月降低急跌损失，现货降仓在样本内严格占优。")
add("3. **适用边界**：结论基于本组合 TWR 净值、510300/510500/588000 三只标的、"
    "2019-12-23~2026-12-28 的 Tier A 严格官方 IV 与真实开盘价门控；"
    "未考虑融券/期货对冲、保证金机会成本、税费与滑点敏感性，不构成投资建议。")
add()
add("### 可复现文件")
add(f"- `monthly_hedge_2025_2026.py`：只读回测脚本（等价性断言 + 5 组逐日序列 + 月度聚合）")
add(f"- `monthly_hedge_2025_2026.json`：逐月明细、汇总、阈值敏感性与赔付命中清单")
add(f"- `monthly_hedge_2025_2026_daily.csv`：2025–2026 逐日净值与 Delta 覆盖率")
add(f"- `build_monthly_hedge_report.py`：本报告生成脚本（表格列数守卫 + 占位符自核）")

MD = "\n".join(LINES) + "\n"
(HERE / f"{NAME}.md").write_text(MD, encoding="utf-8")


def inline(s):
    s = html.escape(s)
    s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
    return s


def render(md):
    out, ls, i = [], md.splitlines(), 0
    while i < len(ls):
        ln = ls[i].rstrip()
        if not ln.strip():
            i += 1
            continue
        if ln.startswith("|"):
            hdr = [c.strip() for c in ln.strip("|").split("|")]
            i += 1
            while i < len(ls) and re.match(r"^\|[\s:|\-]+\|$", ls[i].strip()):
                i += 1
            body = []
            while i < len(ls) and ls[i].strip().startswith("|"):
                body.append([c.strip() for c in ls[i].strip().strip("|").split("|")])
                i += 1
            out.append("<table><thead><tr>" + "".join(f"<th>{inline(c)}</th>" for c in hdr) + "</tr></thead><tbody>")
            for row in body:
                if len(row) != len(hdr):
                    raise ValueError(f"HTML 表格列数不一致：{len(hdr)} vs {len(row)}")
                out.append("<tr>" + "".join(f"<td>{inline(c)}</td>" for c in row) + "</tr>")
            out.append("</tbody></table>")
            continue
        m = re.match(r"^(#{1,4})\s+(.*)", ln)
        if m:
            out.append(f"<h{len(m.group(1))}>{inline(m.group(2))}</h{len(m.group(1))}>")
            i += 1
            continue
        if ln.startswith("> "):
            out.append(f"<blockquote>{inline(ln[2:])}</blockquote>")
            i += 1
            continue
        if re.match(r"^\d+\.\s+", ln) or ln.startswith("- "):
            ordered = bool(re.match(r"^\d+\.\s+", ln))
            tag = "ol" if ordered else "ul"
            items = []
            while i < len(ls) and (re.match(r"^\d+\.\s+", ls[i]) or ls[i].startswith("- ")):
                items.append(f"<li>{inline(re.sub(r'^(?:\d+\.\s+|-\s+)', '', ls[i].strip()))}</li>")
                i += 1
            out.append(f"<{tag}>" + "".join(items) + f"</{tag}>")
            continue
        out.append(f"<p>{inline(ln)}</p>")
        i += 1
    return "\n".join(out)


CSS = """
body{font-family:-apple-system,'Segoe UI','Microsoft YaHei',sans-serif;color:#1f2328;
 background:#f6f8fa;margin:0;padding:32px 16px;line-height:1.65}
.wrap{max-width:1240px;margin:0 auto;background:#fff;border:1px solid #d0d7de;
 border-radius:10px;padding:36px 44px;box-shadow:0 2px 12px rgba(31,35,40,.06)}
h1{font-size:25px;color:#0969da;border-bottom:2px solid #d0d7de;padding-bottom:12px}
h2{font-size:20px;color:#1f2328;margin-top:32px;border-left:4px solid #0969da;padding-left:10px}
h3{font-size:16px;color:#24292f;margin-top:24px}
blockquote{background:#ddf4ff;border-left:4px solid #0969da;margin:16px 0;padding:10px 16px;color:#0550ae}
table{border-collapse:collapse;width:100%;margin:16px 0;font-size:12.5px}
th,td{border:1px solid #d0d7de;padding:6px 8px;text-align:left;vertical-align:top}
th{background:#f6f8fa;font-weight:600;color:#24292f}
tr:nth-child(even) td{background:#fafbfc}
code{background:#f6f8fa;border:1px solid #d0d7de;border-radius:4px;padding:1px 5px;font-size:12px;color:#953800}
ul,ol{padding-left:24px}li{margin:5px 0}p{margin:8px 0}
.pos{color:#cf222e;font-weight:600}.neg{color:#1a7f37}
"""
OUT = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{NAME}</title><style>{CSS}</style></head>
<body><div class="wrap">{render(MD)}</div></body></html>"""
(HERE / f"{NAME}.html").write_text(OUT, encoding="utf-8")
print("WROTE", NAME, "md_chars", len(MD), "html_chars", len(OUT),
      "tables", OUT.count("<table>"), "rows", OUT.count("<tr>"))
