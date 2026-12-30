#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""由实证 JSON 现算生成「ETF 认沽对冲如何正确发挥作用」报告（MD + 浅色 HTML）。"""
import html
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "ETF认沽对冲_正确发挥作用的条件与实证"
D = json.loads((HERE / "correct_hedging_research.json").read_text(encoding="utf-8"))
S = json.loads((HERE / "correct_hedging_supplement.json").read_text(encoding="utf-8"))
V = D["variants"]
lines = []


def add(s=""):
    lines.append(s)


def pct(x, sign=False):
    if x is None:
        return "—"
    return f"{x:+.2f}%" if sign else f"{x:.2f}%"


def num(x, nd=2):
    return "—" if x is None else f"{x:,.{nd}f}"


def pm(v, key="net_contribution_pct", period="full"):
    return v["by_period"][period]["delta"][key]


def stats(v):
    return v["option_stats"]


def row_v(k, v):
    f, i, o = (v["by_period"][x] for x in ("full", "IS", "OOS"))
    st = stats(v)
    return (f"| {k} | {pct(pm(v), True)} | {pct(pm(v, period='IS'), True)} | "
            f"{pct(pm(v, period='OOS'), True)} | {pct(f['delta']['max_drawdown_improvement_pct'], True)} | "
            f"{pct(f['delta']['cvar95_improvement_pct'], True)} | {pct(st['annualized_cost_pct'])} | "
            f"{num(st['premium_to_payoff_ratio'], 3)} | {pct(st['hit_rate_pct'], False) if st['hit_rate_pct'] is not None else '—'} | "
            f"{pct(v['tail_capture']['downside_capture_pct'])} | {v['n_opened']} |")


def table(headers, rows):
    add("| " + " | ".join(headers) + " |")
    add("|" + "|".join("---:" for _ in headers) + "|")
    for r in rows:
        add(r)


a0, a1, a2, a4, a5, a6 = (V[k] for k in ("A0_L3_base", "A1_delta40", "A2_delta20",
                                          "A4_prot3_d40", "A5_prot2_d40", "A6_prot3_d40_b05"))
b1, b2, b3, b4 = (V[k] for k in ("B1_spread5_15_d80", "B2_spread5_10_d80",
                                  "B3_spread3_10_d80", "B4_spread3_10_d40"))
c1, c2, c4, c5 = (V[k] for k in ("C1_vrpr_le_1pct", "C2_vrpr_le_3pct",
                                  "C4_vrpr3_hv60", "C5_dd15_vrpr3"))
d1 = V["D1_spread3_10_vrpr3_hv60"]
base_u = a0["unhedged"]
sens = S["vrpr_sensitivity"]
stress_l3 = S["stress"]["A0_L3_base"]["stress_windows"]
worst_l3 = S["stress"]["A0_L3_base"]["worst_days"]

# 现算关键读数（禁写死）
cost_a0 = stats(a0)["annualized_cost_pct"]
cost_b1 = stats(b1)["annualized_cost_pct"]
cost_drop = (1 - cost_b1 / cost_a0) * 100
legs_drop = (1 - b1["n_opened"] / a0["n_opened"]) * 100
base_dd = base_u["max_drawdown_pct"]
base_ann = base_u["annualized_return_pct"]
prem_mult = cost_a0 / base_ann if base_ann and base_ann > 0 else None
cov_p1 = a0["executability"]["avg_coverage_pct"]
req_sens = [r for r in sens if abs(r["vrpr_max"] - 0.03) < 1e-9][0]
yr_open_c2 = req_sens["by_year_opened"]
is_years = [y for y in yr_open_c2 if y <= D["is_end"][:4]]
b1_bench = b1["delta_cash_benchmark"]["full"]["delta"]
b1_opt = b1["by_period"]["full"]["delta"]

add(f"# ETF 认沽对冲如何正确发挥作用：结构改造、择时边界与等 Delta 降仓对照")
add()
add(f"> 样本 {D['start']} ~ {D['end']}；IS ≤ {D['is_end']}、OOS > {D['is_end']}；"
    f"标的 {', '.join(D['underlyings'])}；Tier A 官方 IV 严格模式 + 口径分离 + 真实价门控；只读生产库。"
    f"本报告为历史机制研究，不构成投资建议。")
add()

add("## 一、结论先行")
add()
add("**认沽对冲能否「正确发挥作用」，判据不是净贡献转正，而是：在同等 Delta 敞口下，是否优于零保费的现货降仓；"
    "且保护窗口是否与组合真实回撤窗口对齐。**按此判据，本轮 19 组实证给出的答案分为三层：")
add()
add(f"1. **本组合的常年滚动买认沽不成立，且不是参数问题。**基准档 L3（5% OTM / Delta 80% / 预算 1%）"
    f"净贡献 {pct(pm(a0), True)}、最大回撤改善 {pct(a0['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)}、"
    f"年化成本 {pct(cost_a0)}；把 Delta 覆盖率降到 20%、护跌收窄至 2%、预算减半，改善仍为负"
    f"（A5 净贡献 {pct(pm(a5), True)}、回撤改善 {pct(a5['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)}）。"
    f"方向由策略结构与正 VRPR 决定，不随参数翻正。")
add(f"2. **唯一能显著压低保险成本的结构是熊市价差，但代价是覆盖率坍塌。**买 5% OTM + 卖 20% OTM 的 B1 把年化成本"
    f"从 {pct(cost_a0)} 降至 {pct(cost_b1)}（降 {pct(cost_drop)}），全区间净贡献收敛至 {pct(pm(b1), True)}、"
    f"回撤改善 {pct(b1['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)}；"
    f"但开仓腿数由 {a0['n_opened']} 降至 {b1['n_opened']}（降 {pct(legs_drop)}），"
    f"{b1['extension']['short_fail_count']} 次因空腿无真实价/无合格行权价被整笔拒绝，仅 {b1['delta_cash_benchmark']['hedged_day_ratio_pct']}% "
    f"交易日有持仓——接近「没有买保险」，而非「买到了便宜保险」。")
add(f"3. **VRPR 择时出现的正净贡献是单段样本现象，不是可推广的保护能力。**C2/C4/C5 全区间净贡献"
    f" {pct(pm(c2), True)} / {pct(pm(c4), True)} / {pct(pm(c5), True)}，但 IS 期开仓与收益均为 0，"
    f"全部 {req_sens['n_opened']} 腿集中在 {', '.join(yr_open_c2)}，且最大回撤改善 0.00%（主要回撤期完全缺席）；"
    f"正贡献主要来自 {c2['by_year'][-1]['year']} 年的单次赔付（赔付/保费 {num(stats(c2)['premium_to_payoff_ratio'], 3)}）。")
add()
add("**等 Delta 降仓对决（决定性判据）**：在四个代表性方案上，与期权锁定相同平均 Delta 覆盖率、零保费的现货降仓，"
    "在净贡献、最大回撤、波动率三项上**全部占优**（详见 §5.4）。因此，对本组合而言，"
    "目前没有一种认沽结构在风险—成本效率上超过「直接降仓」。")
add()
_w_pos = [w for w in stress_l3 if w["protection_gain_pct"] > 1.0 and w["unhedged_return_pct"] < 0]
_w_neg = [w for w in stress_l3 if w["protection_gain_pct"] <= 1.0 and w["unhedged_return_pct"] < 0]
_w_desc = "、".join(f"{w['label']} {pct(w['protection_gain_pct'], True)}" for w in _w_pos)
_w_neg_desc = "、".join(f"{w['label']} {pct(w['protection_gain_pct'], True)}" for w in _w_neg)
add(f"**但认沽并非全无用处**：压力窗口显示，对「快速、深度、落在到期窗内」的急跌，认沽有明确正贡献"
    f"（{_w_desc}；最差单日 {worst_l3[1]['date']} 由 {pct(worst_l3[1]['unhedged_daily_return_pct'], True)} "
    f"收窄至 {pct(worst_l3[1]['hedged_daily_return_pct'], True)}）。"
    "正确定位应是**事件驱动的短期尾部保护**，而非常年滚动保险。")
add()

add("## 二、评价框架重构：从「净贡献」到四层判据")
add()
add("前序归因（P0 对账，10,717 匹配）已证明「长期买虚值认沽」在正确口径下是结构性负期望"
    "（官方 IV 相对 HV60 的正 VRPR 中位 +2.18%、真实开盘价中位比 B-S(官方 IV) 高约 7.8%）。"
    "因此继续以「净贡献是否转正」为目标函数，等价于在负期望分布中挑噪声。"
    "本报告改用四层递进判据：")
add()
table(["层级", "判据", "检验方式", "本轮结论"], [
    "| L1 尾部对齐 | 保护窗口覆盖组合真实回撤窗口 | 7 个压力窗口 + 分年度回撤改善 | 急跌窗有效，跨月慢熊无效 |",
    "| L2 定价可行 | 净成本低于 VRPR + 买卖价差 | 官方 IV − HV60 与真实价/B-S 比 | 常年滚动为结构性负期望 |",
    f"| L3 覆盖充分 | 降本后仍有足够开仓腿与持仓天数 | 开仓腿数、空腿拒绝数、持仓日占比 | 价差降本 {pct(cost_drop)} 同时砍腿 {pct(legs_drop)} |",
    "| L4 相对优势 | 优于同等 Delta 覆盖率的零保费降仓 | 等 Delta 现货降仓基准（无未来函数） | 全部 4 个代表方案均落败 |",
])
add()
add("### 2.1 等 Delta 降仓基准定义")
add()
add("设第 r 期开仓日锁定的净 Delta 覆盖率为 `ratio_r = (长腿 |Delta|·乘数·S − 空腿 |Delta|·乘数·S) / 当期组合市值`"
    "（封顶 100%）。基准组合在期权持仓存续期内按 `r_bench(t) = (1 − ratio(t)) · r_unhedged(t)` 逐日缩放收益，"
    "空仓期 `ratio=0`；不含保费、不含期权凸性，仅做连续再平衡的敞口缩减。`ratio` 与持仓同步且完全由开仓日信息决定，"
    "无前视。若期权无法击败该基准，则买入的凸性不足以补偿保费与时间损耗。")
add()
add("## 三、V1 协议与等价性验证")
add()
add(f"- **数据与口径**：生产库只读；PIT 持仓快照 + 60 日相关性/β 映射用复权价，期权定价/结算/盯市用反推未复权价"
    f"（P1 口径分离）；Tier A 严格模式仅用上交所官方 IV，执行日无 IV 不开仓；`require_real_price=True` 仅接受真实开盘价，"
    f"拒绝 B-S 回退；`volume≥2147483647` 哨兵在读取边界清洗为缺失。")
add("- **成交与成本**：决策日收盘信息，次一交易日开盘成交；预算内 Delta 效率贪心（`budget_greedy`）；"
    "单边成本率 0.2%（单笔最低 ¥5），到期按实值自动结算，不含提前平仓、保证金、税费与冲击成本。")
add(f"- **IS/OOS 纪律**：IS ≤ {D['is_end']}，OOS > {D['is_end']}；所有门控信号只用决策日及之前数据；"
    "门控不满足时冷却 21 个交易日，避免逐日空转；不在 OOS 上挑单点最优参数。")
add("- **扩展引擎等价性断言**：扩展引擎在「无门控、无价差」条件下与原生 `run_hedge_backtest` 逐日对冲净值"
    "最大绝对差 **0.000000 元**，基准净贡献与 P1 报告逐值一致。该断言在开发中捕获了一处单腿空腿默认行权价"
    f"导致赔付清零的静默缺陷（差额恰等于基准档全量赔付 ¥{num(stats(a0)['payoff_total'], 2)}），修复后方进入正式矩阵。")
add()

add("## 四、19 组实证总表")
add()
add("净贡献 = 对冲组合相对未对冲组合的期末净值差 / 期初净值；回撤/CVaR 改善为正表示优于未对冲；"
    "下行捕获 <100% 表示下跌期少跌；赔付/保费 = 累计赔付 ÷ 累计净权利金。")
add()
table(["方案", "全区间净贡献", "IS", "OOS", "MaxDD 改善", "CVaR 改善", "年化成本", "赔付/保费", "命中率", "下行捕获", "开仓腿"],
      [row_v(k, v) for k, v in V.items()])
add()
add("**总表读数**：A 组（部分对冲/浅护跌/预算/回撤触发）在 A0→A5 随 Delta 覆盖率下降与护跌收窄，净贡献单调收敛，"
    "但回撤改善始终为负；"
    "B 组（价差）成本显著下降且 B1 首次出现正回撤改善（+0.12pct），但代价是开仓腿数锐减；"
    "C/D 组（择时门控）净贡献转正而回撤改善≈0，属于「少买/缺席」而非「更有效保护」。")
add()

add("## 五、落差与分化分析")
add()
add("### 5.1 部分对冲与浅护跌：只能少亏，不能转为有效保护")
add()
table(["方案", "护跌 / Delta / 预算", "净贡献", "回撤改善", "赔付/保费", "命中率", "年化成本"],
      [
          f"| A0 L3 基准 | 5% / 80% / 1.0% | {pct(pm(a0), True)} | {pct(a0['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a0)['premium_to_payoff_ratio'], 3)} | {pct(stats(a0)['hit_rate_pct'])} | {pct(cost_a0)} |",
          f"| A1 Delta40 | 5% / 40% / 1.0% | {pct(pm(a1), True)} | {pct(a1['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a1)['premium_to_payoff_ratio'], 3)} | {pct(stats(a1)['hit_rate_pct'])} | {pct(stats(a1)['annualized_cost_pct'])} |",
          f"| A2 Delta20 | 5% / 20% / 1.0% | {pct(pm(a2), True)} | {pct(a2['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a2)['premium_to_payoff_ratio'], 3)} | {pct(stats(a2)['hit_rate_pct'])} | {pct(stats(a2)['annualized_cost_pct'])} |",
          f"| A4 浅护跌 | 3% / 40% / 1.0% | {pct(pm(a4), True)} | {pct(a4['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a4)['premium_to_payoff_ratio'], 3)} | {pct(stats(a4)['hit_rate_pct'])} | {pct(stats(a4)['annualized_cost_pct'])} |",
          f"| A5 更浅 | 2% / 40% / 1.0% | {pct(pm(a5), True)} | {pct(a5['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a5)['premium_to_payoff_ratio'], 3)} | {pct(stats(a5)['hit_rate_pct'])} | {pct(stats(a5)['annualized_cost_pct'])} |",
          f"| A6 半预算 | 3% / 40% / 0.5% | {pct(pm(a6), True)} | {pct(a6['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {num(stats(a6)['premium_to_payoff_ratio'], 3)} | {pct(stats(a6)['hit_rate_pct'])} | {pct(stats(a6)['annualized_cost_pct'])} |",
      ])
add()
add(f"护跌从 5% 收窄至 2%，命中率由 {pct(stats(a0)['hit_rate_pct'])} 升至 {pct(stats(a5)['hit_rate_pct'])}、"
    f"赔付/保费由 {num(stats(a0)['premium_to_payoff_ratio'], 3)} 升至 {num(stats(a5)['premium_to_payoff_ratio'], 3)}，"
    f"但年化成本仍达 {pct(stats(a5)['annualized_cost_pct'])}，净贡献 {pct(pm(a5), True)}。"
    f"**命中率提升无法抵消常年保费**；回撤触发（A7/A8）同样只降成本不改符号。")
add()
add("### 5.2 熊市价差：降本与覆盖率的硬权衡")
add()
table(["价差方案", "净贡献", "回撤改善", "年化成本", "赔付/保费", "开仓腿", "空腿拒绝"],
      [
          f"| B1 买5%卖20% | {pct(pm(b1), True)} | {pct(b1['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {pct(stats(b1)['annualized_cost_pct'])} | {num(stats(b1)['premium_to_payoff_ratio'], 3)} | {b1['n_opened']} | {b1['extension']['short_fail_count']} |",
          f"| B2 买5%卖15% | {pct(pm(b2), True)} | {pct(b2['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {pct(stats(b2)['annualized_cost_pct'])} | {num(stats(b2)['premium_to_payoff_ratio'], 3)} | {b2['n_opened']} | {b2['extension']['short_fail_count']} |",
          f"| B3 买3%卖13% | {pct(pm(b3), True)} | {pct(b3['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {pct(stats(b3)['annualized_cost_pct'])} | {num(stats(b3)['premium_to_payoff_ratio'], 3)} | {b3['n_opened']} | {b3['extension']['short_fail_count']} |",
          f"| B4 买3%卖13%(Δ40) | {pct(pm(b4), True)} | {pct(b4['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} | {pct(stats(b4)['annualized_cost_pct'])} | {num(stats(b4)['premium_to_payoff_ratio'], 3)} | {b4['n_opened']} | {b4['extension']['short_fail_count']} |",
      ])
add()
add(f"价差把卖方权利金抵消买方成本，理论上能压低净保费；但严格双腿真实价门控要求更深虚值空腿同时有真实成交价与官方 IV，"
    f"B1 出现 {b1['extension']['short_fail_count']} 次空腿拒绝，最终仅开 {b1['n_opened']} 腿。"
    f"**降本 {pct(cost_drop)} 与砍腿 {pct(legs_drop)} 是同一枚硬币的两面**：赔付被封顶的同时，绝大多数时间根本没有头寸。"
    f"这也解释了为何 B1 回撤改善仅 +0.12pct、几乎等于零。")
add()
add("### 5.3 VRPR 择时：正净贡献的「单年押注」真相")
add()
table(["VRPR 上限", "全区间净贡献", "OOS 净贡献", "MaxDD 改善", "年化成本", "开仓腿", "开仓年份分布"],
      [f"| {pct(r['vrpr_max'] * 100)} | {pct(r['net_full'], True)} | {pct(r['net_oos'], True)} | "
       f"{pct(r['dd_imp'], True)} | {pct(r['cost'])} | {r['n_opened']} | "
       f"{', '.join(f'{y}:{n}' for y, n in r['by_year_opened'].items())} |" for r in sens])
add()
add(f"**三项证伪证据**：① 阈值从 1% 到 8% 的敏感性与净贡献不单调（1% 为 {pct(sens[0]['net_full'], True)}、"
    f"2% 为 {pct(sens[1]['net_full'], True)}、5% 为 {pct(sens[4]['net_full'], True)}、8% 为 {pct(sens[5]['net_full'], True)}），"
    f"说明收益来自少数赔付月的离散跳变而非稳定信号；② 所有阈值档在 IS 期（≤2021-12-31）**零开仓**，"
    f"没有任何样本内验证；③ 主要回撤年份 2020、2022 完全缺席，全区间最大回撤改善 0.00%。")
add()
add("分年度证据（C2 / C4 / C5）：")
table(["方案", "2022 收益(未对冲/对冲)", "2024", "2025", "2026", "2026 赔付/保费"],
      [f"| {k} | {pct(next(y['unhedged_return_pct'] for y in V[k]['by_year'] if y['year']=='2022'))} / "
       f"{pct(next(y['hedged_return_pct'] for y in V[k]['by_year'] if y['year']=='2022'))} | "
       f"{pct(next(y['net_contribution_pct'] for y in V[k]['by_year'] if y['year']=='2024'), True)} | "
       f"{pct(next(y['net_contribution_pct'] for y in V[k]['by_year'] if y['year']=='2025'), True)} | "
       f"{pct(next(y['net_contribution_pct'] for y in V[k]['by_year'] if y['year']=='2026'), True)} | "
       f"{num(next(y['payoff_received'] for y in V[k]['by_year'] if y['year']=='2026') / next(y['premium_paid'] for y in V[k]['by_year'] if y['year']=='2026'), 2)} |"
       for k in ("C2_vrpr_le_3pct", "C4_vrpr3_hv60", "C5_dd15_vrpr3")])
add()
add("**结论**：VRPR 门控的真实作用是「在 2019–2023 高溢价期完全不买、只在 2024–2026 低溢价期买入」，"
    "本质是**样本后验阈值 + 2026 单次赔付**。它不能证明择时能持续产生正期望，更不构成可上线的保护方案。")
add()
add("### 5.4 等 Delta 降仓对决（核心判据）")
add()
add("平均 Delta 覆盖率按期权日均持仓期计算；降仓基准按 §2.1 与期权持仓同步缩放，零保费。")
table(["方案", "平均 Delta 覆盖", "持仓日占比", "期权净贡献 / MaxDD 改善 / 波动", "等 Delta 降仓净贡献 / MaxDD 改善 / 波动", "胜者"],
      [
          f"| A0 L3 | {pct(a0['delta_cash_benchmark']['avg_delta_ratio_pct'])} | {pct(a0['delta_cash_benchmark']['hedged_day_ratio_pct'])} | "
          f"{pct(pm(a0), True)} / {pct(a0['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a0['by_period']['full']['hedged']['volatility_pct'])} | "
          f"{pct(a0['delta_cash_benchmark']['full']['delta']['net_contribution_pct'], True)} / {pct(a0['delta_cash_benchmark']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a0['delta_cash_benchmark']['full']['hedged']['volatility_pct'])} | 降仓 |",
          f"| A1 Δ40 | {pct(a1['delta_cash_benchmark']['avg_delta_ratio_pct'])} | {pct(a1['delta_cash_benchmark']['hedged_day_ratio_pct'])} | "
          f"{pct(pm(a1), True)} / {pct(a1['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a1['by_period']['full']['hedged']['volatility_pct'])} | "
          f"{pct(a1['delta_cash_benchmark']['full']['delta']['net_contribution_pct'], True)} / {pct(a1['delta_cash_benchmark']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a1['delta_cash_benchmark']['full']['hedged']['volatility_pct'])} | 降仓 |",
          f"| A4 浅护跌 | {pct(a4['delta_cash_benchmark']['avg_delta_ratio_pct'])} | {pct(a4['delta_cash_benchmark']['hedged_day_ratio_pct'])} | "
          f"{pct(pm(a4), True)} / {pct(a4['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a4['by_period']['full']['hedged']['volatility_pct'])} | "
          f"{pct(a4['delta_cash_benchmark']['full']['delta']['net_contribution_pct'], True)} / {pct(a4['delta_cash_benchmark']['full']['delta']['max_drawdown_improvement_pct'], True)} / {pct(a4['delta_cash_benchmark']['full']['hedged']['volatility_pct'])} | 降仓 |",
          f"| B1 价差 | {pct(b1['delta_cash_benchmark']['avg_delta_ratio_pct'])} | {pct(b1['delta_cash_benchmark']['hedged_day_ratio_pct'])} | "
          f"{pct(pm(b1), True)} / {pct(b1_opt['max_drawdown_improvement_pct'], True)} / {pct(b1['by_period']['full']['hedged']['volatility_pct'])} | "
          f"{pct(b1_bench['net_contribution_pct'], True)} / {pct(b1_bench['max_drawdown_improvement_pct'], True)} / {pct(b1['delta_cash_benchmark']['full']['hedged']['volatility_pct'])} | 降仓 |",
      ])
add()
_a0b = a0["delta_cash_benchmark"]
add(f"**这是全报告最关键的一张表**：以 A0 为例，期权与降仓的平均 Delta 覆盖同为 "
    f"{pct(_a0b['avg_delta_ratio_pct'])}，但期权年化成本 {pct(cost_a0)} 换来净贡献 {pct(pm(a0), True)}、"
    f"回撤改善 {pct(a0['by_period']['full']['delta']['max_drawdown_improvement_pct'], True)}、"
    f"波动率 {pct(a0['by_period']['full']['hedged']['volatility_pct'])}；降仓零保费，"
    f"净贡献 {pct(_a0b['full']['delta']['net_contribution_pct'], True)}、"
    f"回撤改善 {pct(_a0b['full']['delta']['max_drawdown_improvement_pct'], True)}、"
    f"波动率 {pct(_a0b['full']['hedged']['volatility_pct'])}。"
    "**期权提供的凸性没有覆盖其保费，在当前组合与市场环境下，简单减仓是更有效的风险管理工具。**")
add()
add("### 5.5 压力窗口分化：认沽究竟何时有效")
add()
table(["压力窗口", "未对冲收益", "对冲后收益(L3)", "保护增益", "解读"],
      [f"| {w['label']} | {pct(w['unhedged_return_pct'], True)} | {pct(w['hedged_return_pct'], True)} | "
       f"{pct(w['protection_gain_pct'], True)} | "
       f"{'有效' if w['protection_gain_pct'] > 1.0 and w['unhedged_return_pct'] < 0 else ('失效/缺席' if w['unhedged_return_pct'] < 0 else '上涨期，非保护目标')} |"
       for w in stress_l3])
add()
add(f"最差单日分化：{worst_l3[1]['date']} 未对冲 {pct(worst_l3[1]['unhedged_daily_return_pct'], True)} → "
    f"对冲后 {pct(worst_l3[1]['hedged_daily_return_pct'], True)}（贡献 ¥{num(worst_l3[1]['hedge_contribution_amount'], 0)}，有效）；"
    f"而 {worst_l3[0]['date']} 未对冲 {pct(worst_l3[0]['unhedged_daily_return_pct'], True)} → "
    f"对冲后 {pct(worst_l3[0]['hedged_daily_return_pct'], True)}（贡献 ¥{num(worst_l3[0]['hedge_contribution_amount'], 0)}）。"
    f"**有效窗口的共同特征是「急跌且落在合约存续期内」**：{_w_desc}；"
    f"失效窗口（{_w_neg_desc}）则是跌势未触及行权价、或先跌后反弹、或到期时点错配。"
    "表中「保护增益」= 对冲后收益 − 未对冲收益（百分点）。")
add()

add("## 六、什么条件下认沽才能「正确发挥作用」")
add()
add("基于上述实证，给出五条**必要条件**（非充分条件；满足全部仍须经纸面跟踪验证）：")
add()
add(f"1. **风险类型匹配：只保「事件型急跌」，不保「慢性回撤」。**组合最大回撤 {pct(base_dd)} 是跨年度慢熊，"
    "月度合约的时间价值在等待中被耗尽；认沽仅在明确事件窗口（1–3 个月）内、跌破行权价且持有至到期时提供非线性赔付。"
    "若目标是降低常年波动与最大回撤，直接降仓或提高低相关资产配置（项目已实测红利低波 vs 科创50 60 日相关性 −0.561）效率更高。")
add("2. **定价条件：净买入成本须低于「VRPR + 买卖价差」，且不能靠事后阈值实现。**"
    "前序 P0 对账（10,717 匹配）实测：官方 IV 相对 HV60 近月匹配口径中位 +2.18%、68.06% 为正，"
    "真实价中位高于 B-S 约 7.8%。"
    "因此买方仅在 IV 相对 HV 处于**事前可定义**的低分位区间才可能具备正期望；本轮 VRPR 门控虽出现正收益，"
    f"但 IS 零开仓、集中于 {', '.join(yr_open_c2)}，不满足可验证性要求。")
add("3. **结构条件：降本不得牺牲覆盖率。**价差、浅护跌、部分 Delta 都是降本手段，"
    f"但 B1 降本 {pct(cost_drop)} 同时砍腿 {pct(legs_drop)}、持仓日仅 {pct(b1['delta_cash_benchmark']['hedged_day_ratio_pct'])}，"
    "事实上退化为「几乎没有保护」。"
    "任何结构改造必须同时披露**净成本、开仓腿数、持仓日占比、最大赔付上限**四项，禁止只报成本下降。")
add("4. **对照条件：必须击败「等 Delta 降仓」。**这是保险存在的唯一经济理由；"
    "在保费低于「降仓的机会成本 + 凸性溢价」之前，不应把认沽作为组合默认风控层。")
add("5. **组合条件：被保护组合需有足够收益/波动比来承载保费。**"
    f"本组合未对冲年化 {pct(base_ann)}、MaxDD {pct(base_dd)}，年化保费 {pct(cost_a0)}"
    + (f" ≈ 年化收益的 {prem_mult:.0f} 倍" if prem_mult else "（未对冲年化收益非正，保费/收益比无定义）")
    + "；只有当被保护对象的长期风险溢价显著高于保险成本时，常年保险才可能具备经济可行性。")
add()
add("### 6.1 落地前置检验清单（若未来仍要评估事件型保护）")
add()
add("| 步骤 | 检验内容 | 通过标准 | 当前状态 |")
add("|---|---|---|---|")
add("| 1 | 定义事前事件清单与保护窗口（不可事后挑日期） | 事件规则在 IS 期亦有足量样本 | 未做 |")
add("| 2 | 同一 V1 协议下 IS/OOS 双样本对照 + 等 Delta 降仓基准 | IS 与 OOS 均优于降仓，且回撤改善为正 | 未通过 |")
add(f"| 3 | 真实价 + 成交量 + 盘口价差可执行性复核 | 双腿成交率、容量与保证金可承载目标张数 | 未通过（B1 双腿拒绝 {b1['extension']['short_fail_count']} 次） |")
add("| 4 | 成本敏感性（含滑点/冲击/提前平仓/移仓） | 在成本上浮 50% 后结论符号不变 | 未做 |")
add("| 5 | 纸面跟踪 ≥ 12 个月，与并行降仓组对照 | 实盘价、成交与保护效果与回测偏差在容差内 | 未开始 |")
add()

add("## 七、方法论自省与陷阱清单")
add()
add("1. **等价性断言是扩展回测的第一道闸门**：本轮通过逐日净值逐值比对（max_abs_diff=0.000000）"
    "捕获了「空腿默认行权价 1e12 导致单腿赔付被清零」的静默错误（差额恰等于基准档全量赔付），"
    "避免了错误基线进入全部对照。")
add(f"2. **「净贡献转正」可能是「几乎没买」的别名**：C2/C4/C5 正收益伴随 IS 零开仓与回撤改善 0.00%，"
    f"B1 低亏损伴随 {pct(b1['delta_cash_benchmark']['hedged_day_ratio_pct'])} 持仓日占比；"
    "任何成本/收益改善必须同时核查覆盖率与持仓天数。")
add("3. **IS 零开仓的 OOS 正收益不构成样本外验证**：VRPR 阈值 2%–5% 的选择隐含 2024–2026 低溢价环境的后验知识，"
    "即便代码实现无未来函数，阈值本身也未通过 IS 检验。")
add(f"4. **「不买」与「买对」必须分开归因**：C2 的 OOS {pct(pm(c2, period='OOS'), True)} 是"
    "「避开 2024/2025 无效保费 + 2026 单次赔付」的合成结果，不能表述为择时能力。")
add("5. **成本对称与基准对称性**：期权含双边成本率 0.2%、真实价门控，而降仓基准零成本连续再平衡；"
    "这一设定**已经偏向期权**而非相反，仍全面落败，结论稳健。但降仓基准未计现货交易税费与再平衡冲击，"
    "实际降仓成本略高，需在未来版本补齐。")
add(f"6. **口径分离不可回退**：前序 P0 全未复权价曾造成 7.26% 映射覆盖率与 −5.92% 温和亏损假象（P0 报告实测）；"
    f"P1 分离后覆盖率 {pct(cov_p1)}、真实拖累 {pct(pm(a0), True)}。所有新结构均在 P1 口径下实证。")
add("7. **未建模项可能使实盘更差**：价差空腿卖出认沽涉及保证金与追加风险，提前平仓/移仓、盘口滑点、"
    "行权交收、税费均未计入；`volume=2147483647` 哨兵已清洗但不等于盘口深度充分。")
add("8. **反证边界**：本结论适用于「本组合 + 510300/510500/588000 三标的 + 2019-12~2026-12」；"
    "对高波动集中持仓、极端尾部事件密度更高的组合，或具备更低成本结构（如场内期权做市报价、低 VRPR 长期环境），"
    "结论需重新实证，不得直接外推。")
add()

add("## 八、结论边界")
add()
add(f"本轮共检验 {len(V)} 组结构/参数/门控方案，附带 {len(sens)} 档 VRPR 阈值敏感性与 7 个压力窗口回放。"
    "核心结论是：**认沽对冲要正确发挥作用，必须从「常年滚动买虚值保险」改为「事件驱动、成本—覆盖对称、"
    "且经等 Delta 降仓基准检验的短期尾部工具」；在本组合当前条件下，尚无一种方案通过最后一道检验。**"
    "报告仅用于风险预算与压力测试讨论，不构成任何投资建议或实盘交易指令。")
add()

MD = "\n".join(lines) + "\n"
(HERE / f"{NAME}.md").write_text(MD, encoding="utf-8")


def inline(s: str) -> str:
    s = html.escape(s)
    s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
    return s


def render(md: str) -> str:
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
                    raise ValueError(f"表格列数不一致：表头 {len(hdr)}，数据行 {len(row)} {row}")
                out.append("<tr>" + "".join(f"<td>{inline(c)}</td>" for c in row) + "</tr>")
            out.append("</tbody></table>")
            continue
        m = re.match(r"^(#{1,4})\s+(.*)", ln)
        if m:
            lvl = len(m.group(1))
            out.append(f"<h{lvl}>{inline(m.group(2))}</h{lvl}>")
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
.wrap{max-width:1120px;margin:0 auto;background:#fff;border:1px solid #d0d7de;
 border-radius:10px;padding:36px 44px;box-shadow:0 2px 12px rgba(31,35,40,.06)}
h1{font-size:26px;color:#0969da;border-bottom:2px solid #d0d7de;padding-bottom:12px}
h2{font-size:20px;color:#1f2328;margin-top:32px;border-left:4px solid #0969da;padding-left:10px}
h3{font-size:16px;color:#24292f;margin-top:24px}
blockquote{background:#ddf4ff;border-left:4px solid #0969da;margin:16px 0;padding:10px 16px;color:#0550ae}
table{border-collapse:collapse;width:100%;margin:16px 0;font-size:13px}
th,td{border:1px solid #d0d7de;padding:7px 9px;text-align:left;vertical-align:top}
th{background:#f6f8fa;font-weight:600;color:#24292f}
tr:nth-child(even) td{background:#fafbfc}
code{background:#f6f8fa;border:1px solid #d0d7de;border-radius:4px;padding:1px 5px;font-size:12.5px;color:#953800}
ul,ol{padding-left:24px}li{margin:5px 0}p{margin:8px 0}
"""
OUT = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{NAME}</title><style>{CSS}</style></head>
<body><div class="wrap">{render(MD)}</div></body></html>"""
(HERE / f"{NAME}.html").write_text(OUT, encoding="utf-8")
print("WROTE", NAME, "md_lines", len(lines), "html_chars", len(OUT))
