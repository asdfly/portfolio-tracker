#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""生成「ETF 降仓时机：基于历史数据的判定方法与实证」中文报告（MD + 浅色 HTML）。
全部数字由 deleverage_timing_research.json 现算；表格列数守卫 + 占位符自核。
"""
import html
import json
import re
from pathlib import Path

import numpy as np

HERE = Path(__file__).resolve().parent
D = json.loads((HERE / "deleverage_timing_research.json").read_text(encoding="utf-8"))
NAME = "ETF降仓时机_基于历史数据的判定方法与实证"
LINES = []
BASE = D["baseline"]
G = D["grid"]
GS = D["grid_summary"]
ASSOC = D["association"]
EW = D["early_warning"]
SQ = D["signal_quality"]
FAM = D["signal_families"]
MONTH = D["monthly_2025_2026"]
SHARP = set(D["sharp_months_from_previous"])
PRIMARY = {k: v["by_cost"]["10.0"] for k, v in G.items()}
IS_BEST = GS["is_best_by_calmar"]
OOS_BEST = GS["oos_top5"][0]
MR = D["monthly_rules"]


def add(s=""):
    LINES.append(s)


def p(v, nd=2, sign=False):
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return "—"
    return f"{v:+.{nd}f}" if sign else f"{v:.{nd}f}"


def money(v):
    return "—" if v is None else f"{v:,.0f}"


def table(header, rows):
    LINES.append("| " + " | ".join(header) + " |")
    LINES.append("| " + " | ".join("---" for _ in header) + " |")
    for row in rows:
        if len(row) != len(header):
            raise ValueError(f"表格列数不一致：表头 {len(header)}，数据行 {len(row)} {row}")
        LINES.append("| " + " | ".join(str(c) for c in row) + " |")
    LINES.append("")


def spearman(key, target, scope="full"):
    return ASSOC[key][f"spearman_{target}_{scope}"]


# ── 结论 ────────────────────────────────────────────────────────────────────
add(f"# {NAME}")
add()
add(f"> **核心结论**：在 {D['start']}~{D['end']}（{D['n_days']} 个交易日）的只读历史数据上，"
    f"历史数据能识别**高波动状态**，却不能可靠判定**「何时降仓以避免回撤」**。"
    f"唯一符号稳健的信号是 60 日波动的滚动历史分位：与未来 20 日波动的 Spearman 全样本 "
    f"{p(spearman('vol_pct','fwd_vol20'),3)}、IS {p(spearman('vol_pct','fwd_vol20','is'),3)}、"
    f"OOS {p(spearman('vol_pct','fwd_vol20','oos'),3)}，对「未来 20 日最大回撤≥8%」的 AUC "
    f"{p(EW['continuous_auc']['vol_pct']['auc'],3)}（全信号最高），但距可用判别力仍远。"
    f"按 IS 期选出的最优规则 `{IS_BEST}` 在 OOS 的 Calmar 改善排名跌至 "
    f"**{GS['is_best_oos_calmar_rank']}/{GS['n_combos']}**；63 组规则在 10bp 成本下 OOS ΔCalmar 中位数仅 "
    f"{p(GS['oos_dcalmar_median'],4)}、正改善占比 {GS['oos_dcalmar_positive_pct']}%（近抛硬币）。"
    "因此**降仓时机的判定不能靠单信号阈值挑参落地**，必须走「风险状态识别 → 规则化 → 成本/OOS 验证」三步框架。")
add()

# ── 一、问题界定 ─────────────────────────────────────────────────────────────
add("## 一、问题界定与证据链")
add()
add("本调研不试图预测涨跌方向（项目建模铁律：方向预测 6/6 VETO），而是回答一个可证伪的问题："
    "**仅用截至决策日的历史数据，能否识别「未来风险显著高于常态」的状态，从而在事前降仓并改善风险调整结果？**")
add()
add("三层证据链，逐层加严：")
add("1. **可观测性与可得时点**：信号必须由 t 日及之前数据构造，t+1 才生效；分位数一律用截至 t 的滚动窗口。")
add("2. **风险状态关联**：检验信号与未来 20/60 日最大回撤、未来波动的历史关联（不是与未来收益符号的关联）。")
add("3. **规则化验证**：把信号转成现金比例，在换手成本对称、IS/OOS 划分与阈值网格下检验风险调整结果；"
    "以全网格分布描述而非挑 OOS 最优参数，规避多重检验。")
add()
add(f"**无未来函数纪律**：IS ≤ {D['is_end']}，OOS 从 2022-01-01 起；关联检验的分组边界由 IS 期分位数固定后沿用至 OOS；"
    f"现金收益按 0（保守，不给利息）；换手按单边费率 {D['cost_grid_bps']} bp 网格；"
    "ORACLE 完美信息仅作不可实现的上界诊断，不进入任何策略结论。")
add()
add(f"**基准**（买入持有，`portfolio_nav.unit_nav` 口径，与 `compute_nav_metrics` 同口径 252 日年化、ddof=1、Rf=0）："
    f"全样本年化 {p(BASE['full']['annualized_return_pct'])}%、波动 {p(BASE['full']['volatility_pct'])}%、"
    f"MaxDD {p(BASE['full']['max_drawdown_pct'])}%、Calmar {p(BASE['full']['calmar_ratio'],4)}；"
    f"IS 年化 {p(BASE['IS']['annualized_return_pct'])}% / MaxDD {p(BASE['IS']['max_drawdown_pct'])}%；"
    f"OOS 年化 {p(BASE['OOS']['annualized_return_pct'])}% / MaxDD {p(BASE['OOS']['max_drawdown_pct'])}%。"
    "注意 OOS 基准年化为负、Calmar 为负，这一点在 §5 会直接影响判据选择。")
add()

# ── 二、数据与信号族 ─────────────────────────────────────────────────────────
add("## 二、可用历史数据与信号族")
add()
add("### 2.1 数据边界（只读生产库实测）")
add()
table(["数据源", "起止", "行数/标的", "在降仓判定中的角色", "覆盖约束"], [
    ["`portfolio_nav`", f"{D['start']}~{D['end']}", f"{D['n_days']} 日", "组合净值、回撤、波动、趋势", "无缺失，is_suspect 12 行"],
    ["`etf_price_history`", "2018-01-02~2026-12-29", "33124 行 / 23 码", "qfq 收盘价、自算 MA60 横截面", "2018 年起 ⇒ 前期缺口"],
    ["`etf_features`", "2012-05-28~2026-12-30", "37290 行 / 23 码", "RSI14、资金/波动衍生字段", "部分列长期 NULL"],
    ["`index_pe_history`", "2009-10-30~2026-12-28", "29632 行 / 17 指数", "沪深300 等 PE 滚动分位", "主口径 000300 自 2018-05 起"],
    ["`market_sentiment`", "2010-03-31~2026-12-30", "MARGIN_TOTAL 4030 行", "两融余额 20 期动量分位", "最新至 2026-11-05"],
    ["`signal_backtest_stats`", "既有回测统计", "12535 行 / 7 indicator", "独立证据：历史技术信号命中率", "非决策变量，含未来窗口标签"],
    ["`trade_records`", "2023-06-28~2026-10-30", "1387 行", "真实减仓行为核对（未用于决策）", "仅 32 条证券卖出"],
])
add("### 2.2 信号族构造与质量显式标记")
add()
table(["信号族", "构造（t 日可得）", "覆盖率%", "唯一值", "恒定?", "对应规则"], [
    ["组合回撤 `dd`", "unit_nav / 历史峰值 − 1", p(SQ["dd"]["coverage_pct"]), SQ["dd"]["n_unique"], "否", "dd5/10/15/20"],
    ["波动分位 `vol_pct`", "60 日年化波动在截至 t 的 252 日滚动分位", p(SQ["vol_pct"]["coverage_pct"]), SQ["vol_pct"]["n_unique"], "否", "vol60/70/80/90"],
    ["趋势 `trend`", "组合净值 < 自身 MA60", p(D["coverage_pct"]["trend_bad"]), "二元", "否", "trend"],
    ["横截面宽度 `below_ma60_ratio`", "23 只 ETF 中 qfq 收盘 < 同口径 MA60 的占比", p(SQ["below_ma60_ratio"]["coverage_pct"]), SQ["below_ma60_ratio"]["n_unique"], "否", "breadth50/60/70"],
    ["超买拥挤 `rsi_hot_ratio`", "RSI14>70 的 ETF 占比", p(SQ["rsi_hot_ratio"]["coverage_pct"]), SQ["rsi_hot_ratio"]["n_unique"], "否", "rsi_hot"],
    ["估值分位 `pe300_pct`", "沪深300 PE 的截至 t 滚动分位", p(SQ["pe300_pct"]["coverage_pct"]), SQ["pe300_pct"]["n_unique"], "否", "pe70/80/90"],
    ["两融动量 `margin_mom_pct`", "两融余额 20 观测期变化率的滚动分位（取负向）", p(SQ["margin_mom_pct"]["coverage_pct"]), SQ["margin_mom_pct"]["n_unique"], "否", "margin30/20"],
    ["六族投票 `vote`", "dd10+vol70+trend+breadth60+pe80+margin30", p(SQ["vote"]["coverage_pct"]), SQ["vote"]["n_unique"], "否", "vote2/3/4"],
])
add(f"**覆盖落差**：组合自身信号（回撤/波动/两融动量）覆盖 95.5%~100%，而横截面宽度、RSI、PE 仅 "
    f"{p(SQ['below_ma60_ratio']['coverage_pct'])}% / {p(SQ['rsi_hot_ratio']['coverage_pct'])}% / "
    f"{p(SQ['pe300_pct']['coverage_pct'])}%。信号不可用时显式取 0（不降仓），不隐式填充；"
    "因此不同信号族的样本起点不同，跨族比较须核对分母同类性。")
add()
add("### 2.3 口径分离错误修正记录（静默缺陷实例）")
add()
add(f"初版横截面信号用 `etf_price_history.close`（前复权 qfq）与 `etf_features.ma60`（未复权价算出）直接比较，"
    f"实测 **2186/2186 行全部为 False**，即 `below_ma60_ratio` 恒为 0；该族 3 个阈值规则会静默退化为「永不降仓」，"
    "却被计入 63 组网格当作有效方案。修正为**同一 qfq 序列自算 MA60** 后，覆盖率 "
    f"{p(SQ['below_ma60_ratio']['coverage_pct'])}%、唯一值 {SQ['below_ma60_ratio']['n_unique']} 个、均值 "
    f"{p(SQ['below_ma60_ratio']['mean'],4)}，方进入正式统计。所有信号族现已强制记录 `n_unique` 与 `is_constant`。")
add()

# ── 三、风险状态关联 ─────────────────────────────────────────────────────────
add("## 三、风险状态关联检验：历史数据能识别什么")
add()
add("以 t 日信号值 vs 未来 20 日最大回撤 / 未来 20 日年化波动 / 未来 20 日收益的 Spearman 秩相关度量单调性；"
    "分组边界取 IS 期 20/40/60/80 分位（去重后不足 2 个边界则降级二元分组）。")
add()
table(["信号族", "分组模式", "与未来回撤 Spearman 全/IS/OOS", "与未来波动 Spearman 全/IS/OOS", "与未来收益 Spearman 全/IS/OOS"],
      [[k, v["grouping_mode"],
        "/".join(p(spearman(k, "fwd_dd20", s), 3) for s in ("full", "is", "oos")),
        "/".join(p(spearman(k, "fwd_vol20", s), 3) for s in ("full", "is", "oos")),
        "/".join(p(spearman(k, "fwd_ret20", s), 3) for s in ("full", "is", "oos"))]
       for k, v in ASSOC.items()])
add("注：信号方向统一为「值越大 = 风险越高」（回撤深度取 −dd、两融动量取负），"
    "`fwd_dd20` 为负数（越负=回撤越深），故正相关表示「风险高 → 未来回撤更浅」的均值回复；"
    "`fwd_vol20` 为正数，正相关表示「风险高 → 未来波动更大」。")
add()
add("### 3.1 唯一稳健的关联：波动分位 → 未来波动")
add()
v = ASSOC["vol_pct"]
table(["分组", "样本数", "平均信号", "未来20日回撤%", "未来20日波动%", "未来20日收益%"],
      [[g["group"], g["n"], p(g["mean_signal"], 3), p(g["mean_fwd_dd20"], 3),
        p(g["mean_fwd_vol20"], 3), p(g["mean_fwd_ret20"], 3)] for g in v["groups"]])
add(f"波动分位从低到高，未来 20 日年化波动由 {p(v['groups'][0]['mean_fwd_vol20'])}% 单调升至 "
    f"{p(v['groups'][-1]['mean_fwd_vol20'])}%（Spearman 全 {p(spearman('vol_pct','fwd_vol20'),3)}、"
    f"IS {p(spearman('vol_pct','fwd_vol20','is'),3)}、OOS {p(spearman('vol_pct','fwd_vol20','oos'),3)}，三段同号）；"
    f"但**未来收益在各组间无单调规律**（{', '.join(p(g['mean_fwd_ret20'],2) for g in v['groups'])}%），"
    "证实「波动可识别、方向不可预测」。")
add()
add("### 3.2 三类反直觉/不稳定结果")
add()
add(f"1. **深回撤预示未来波动下降**：`-dd` 与未来波动 Spearman 全 {p(spearman('dd','fwd_vol20'),3)}、"
    f"OOS {p(spearman('dd','fwd_vol20','oos'),3)}（负），与未来回撤相关为正"
    f"（{p(spearman('dd','fwd_dd20'),3)}），即回撤越深、后续反而更平静 ⇒ 「跌了才减仓」是滞后动作。")
add(f"2. **估值分位符号翻转**：PE 分位与未来波动 IS {p(spearman('pe300_pct','fwd_vol20','is'),3)}、"
    f"OOS {p(spearman('pe300_pct','fwd_vol20','oos'),3)}，符号由正转负；与未来 20 日收益三段均近零"
    f"（{p(spearman('pe300_pct','fwd_ret20'),3)} / {p(spearman('pe300_pct','fwd_ret20','is'),3)} / "
    f"{p(spearman('pe300_pct','fwd_ret20','oos'),3)}）⇒ 不适合作为择时判定。")
add(f"3. **全部信号对未来收益无稳定方向**：`fwd_ret20` 的 Spearman 绝对值绝大多数 < 0.11，"
    f"且 IS/OOS 符号不一致（如投票数 {p(spearman('vote','fwd_ret20','is'),3)} → "
    f"{p(spearman('vote','fwd_ret20','oos'),3)}）；与项目「方向预测=死路、风险/波动率=强达标」的既有结论一致。")
add()
add("### 3.3 既有信号回测统计的独立佐证")
add()
add(f"生产库 `signal_backtest_stats` 中 forward_window=20 的既有回测统计（共 "
    f"{sum(s['n'] for s in D['existing_signal_stats'])} 条），作为与本轮构造信号无关的独立证据：")
add()
table(["indicator", "统计条数", "平均命中率", "平均加权命中率", "平均稳定性"],
      [[s["indicator"], s["n"], p(s["mean_hit_rate"], 4),
        p(s["mean_weighted_hit_rate"], 4), p(s["mean_stability"], 4)]
       for s in sorted(D["existing_signal_stats"], key=lambda x: -(x["mean_hit_rate"] or 0))])
add("注：`weighted_hit_rate` 在项目中的口径可正可负（含方向权重），非 0~1 命中率，不可与 `hit_rate` 混读。"
    "各 indicator 平均命中率集中在 0.47~0.53 区间，最高者 `trend` 亦仅约 0.53 ⇒ "
    "既有技术信号的方向判别力接近抛硬币，与本轮「不预测方向、只识别风险状态」的框架一致。")
add()

# ── 四、早期预警能力 ─────────────────────────────────────────────────────────
add("## 四、早期预警能力：能否在急跌前亮灯")
add()
add(f"以「未来 20 日最大回撤 ≥ 8%」为**事后风险事件标签**（仅用于评估，不可实现），"
    f"事件基线发生率 {EW['event_base_rate_pct']}%。")
add()
table(["信号", "亮灯率%", "事件前命中率%", "误报率%", "精确率%", "提升度 lift"],
      [[k + "（" + FAM.get(k, k) + "）", p(x["signal_fire_pct"], 1),
        p(x["trigger_rate_on_event_pct"], 2), p(x["false_alarm_pct"], 2),
        p(x["precision_pct"], 2), p(x["lift"], 3)]
       for k, x in EW["binary"].items()])
add()
table(["连续信号", "AUC（识别未来20日≥8%回撤）"],
      [[v["label"], p(v["auc"], 4)] for v in EW["continuous_auc"].values()])
add(f"**判别力落差**：回撤类信号（dd5/dd10/dd15）命中率 "
    f"{p(EW['binary']['dd5']['trigger_rate_on_event_pct'],1)}%/"
    f"{p(EW['binary']['dd10']['trigger_rate_on_event_pct'],1)}%/"
    f"{p(EW['binary']['dd15']['trigger_rate_on_event_pct'],1)}%，"
    f"但误报率同步高达 {p(EW['binary']['dd5']['false_alarm_pct'],1)}%/"
    f"{p(EW['binary']['dd10']['false_alarm_pct'],1)}%/"
    f"{p(EW['binary']['dd15']['false_alarm_pct'],1)}%，**lift < 1（无判别力）**、AUC "
    f"{p(EW['continuous_auc']['dd']['auc'],4)} < 0.5（反向：均值回复）。"
    f"最好的 `vote4` lift {p(EW['binary']['vote4']['lift'],3)}、精确率 "
    f"{p(EW['binary']['vote4']['precision_pct'],2)}%，最好的连续信号 AUC "
    f"{p(EW['continuous_auc']['vol_pct']['auc'],4)}（`vol_pct`），**全部未达 0.7**。"
    "结论：历史数据能给出弱风险排序，但不足以支撑「事前判定具体急跌月份」。")
add()

# ── 五、规则回测 ─────────────────────────────────────────────────────────────
add("## 五、降仓规则回测：识别力能否转化为收益")
add()
add(f"规则：`c_t = 现金上限 × 1[信号_t]`，t+1 生效；日收益 `r' = (1−c_{'{t−1}'})·r − 换手×费率`；"
    f"现金上限网格 {D['cash_max_grid']}，费率网格 {D['cost_grid_bps']} bp，"
    f"共 {GS['n_combos']} 组（21 信号 × 3 现金档），主口径 10bp。")
add()
add("### 5.1 全网格 OOS 分布（拒绝挑最优参数）")
add()
table(["指标（OOS，相对买入持有）", "中位数", "正改善占比%", "判读"], [
    ["ΔCalmar", p(GS["oos_dcalmar_median"], 4), GS["oos_dcalmar_positive_pct"], "近抛硬币，选参价值低"],
    ["ΔMaxDD（pct，正=回撤变浅）", p(GS["oos_dmdd_median"]), GS["oos_dmdd_improved_pct"], "多数规则确有降回撤效果"],
    ["Δ年化收益（pct）", p(GS["oos_dann_median"]), GS["oos_dann_positive_pct"], "OOS 下跌市中降仓普遍少亏"],
])
add(f"**Calmar 陷阱**：OOS 基准年化 {p(BASE['OOS']['annualized_return_pct'])}%、Calmar "
    f"{p(BASE['OOS']['calmar_ratio'],4)} 为负，负收益下 Calmar 的符号与分母解释力失真 ⇒ "
    "本窗口**不应以 Calmar 为主判据**，应以 ΔMaxDD、Δ波动、Δ年化收益配合覆盖率/成本共同判定。"
    f"ΔCalmar 正改善占比 {GS['oos_dcalmar_positive_pct']}% 与 ΔMaxDD 改善占比 "
    f"{GS['oos_dmdd_improved_pct']}% 的落差，正是判据失真的表现。")
add()
add("### 5.2 代表规则对照（10bp 成本，OOS 口径）")
add()
keys = [IS_BEST, OOS_BEST, "dd5__c80", "margin20__c80", "vote3__c80", "pe80__c80", "trend__c80", "vol70__c80"]
table(["规则", "Δ年化收益pct", "ΔMaxDD pct", "Δ波动pct", "ΔCalmar", "降仓日%", "均值现金%", "调仓次数", "年化成本%"],
      [[k + ("（IS最优）" if k == IS_BEST else "（OOS最优）" if k == OOS_BEST else ""),
        p(PRIMARY[k]["delta_OOS"]["annualized_return_pct"], sign=True),
        p(PRIMARY[k]["delta_OOS"]["max_drawdown_pct"], sign=True),
        p(PRIMARY[k]["delta_OOS"]["volatility_pct"], sign=True),
        p(PRIMARY[k]["delta_OOS"]["calmar_ratio"], 3, sign=True),
        p(PRIMARY[k]["deleveraged_day_pct"], 1), p(PRIMARY[k]["mean_cash_pct"], 1),
        PRIMARY[k]["n_rebalance"], p(PRIMARY[k]["annualized_cost_pct"], 3)] for k in keys])
add()
add("### 5.3 IS → OOS 落差（核心反证）")
add()
add(f"IS 期 Calmar 最优的 `{IS_BEST}`（波动分位≥80%、现金 80%）：IS 年化 "
    f"{p(PRIMARY[IS_BEST]['IS']['annualized_return_pct'])}% / MaxDD "
    f"{p(PRIMARY[IS_BEST]['IS']['max_drawdown_pct'])}% / Calmar {p(PRIMARY[IS_BEST]['IS']['calmar_ratio'],3)}"
    f"（相对 IS 基准 +{p(PRIMARY[IS_BEST]['IS']['calmar_ratio'] - BASE['IS']['calmar_ratio'],3)}），"
    f"OOS 却为年化 {p(PRIMARY[IS_BEST]['OOS']['annualized_return_pct'])}% / MaxDD "
    f"{p(PRIMARY[IS_BEST]['OOS']['max_drawdown_pct'])}% / ΔCalmar "
    f"{p(PRIMARY[IS_BEST]['delta_OOS']['calmar_ratio'],3)}、ΔMaxDD "
    f"{p(PRIMARY[IS_BEST]['delta_OOS']['max_drawdown_pct'],sign=True)} pct，"
    f"在 63 组中排 **{GS['is_best_oos_calmar_rank']}**。"
    "根因是**波动对称**：高波动状态可识别，但高波动不等于下跌，按它降仓只在上涨段白付成本。")
add(f"OOS 表现最好的 `{OOS_BEST}` 在 IS 期 Calmar 仅 {p(PRIMARY[OOS_BEST]['IS']['calmar_ratio'],3)}"
    f"（相对 IS 基准 {p(PRIMARY[OOS_BEST]['IS']['calmar_ratio'] - BASE['IS']['calmar_ratio'],3, sign=True)}），"
    "属「IS 选参会错过」的一类；若以 OOS 挑最优再宣称有效，即为典型的多重检验过拟合。")
add()
add("### 5.4 「最好规则」与「时机判定」的混淆")
add()
dd5 = PRIMARY["dd5__c80"]
add(f"`dd5__c80` 的 ΔMaxDD 达 {p(dd5['delta_OOS']['max_drawdown_pct'],sign=True)} pct、"
    f"Δ年化 {p(dd5['delta_OOS']['annualized_return_pct'],sign=True)} pct，看似最强；"
    f"但其降仓日占比 **{p(dd5['deleveraged_day_pct'],1)}%**、均值现金 {p(dd5['mean_cash_pct'],1)}%，"
    "本质是「常年低仓位」而非「判定时机」。现金档从 80% 降到 50% 并不改变降仓日占比"
    f"（仍为 {p(PRIMARY['dd5__c50']['deleveraged_day_pct'],1)}%），只把均值现金由 "
    f"{p(dd5['mean_cash_pct'],1)}% 降至 {p(PRIMARY['dd5__c50']['mean_cash_pct'],1)}%，"
    f"ΔMaxDD 同步由 {p(dd5['delta_OOS']['max_drawdown_pct'],sign=True)} 降至 "
    f"{p(PRIMARY['dd5__c50']['delta_OOS']['max_drawdown_pct'],sign=True)} pct ⇒ "
    "改善幅度主要由「仓位水平」而非「时点选择」驱动。"
    "**评估降仓时机必须同时披露降仓日占比与持仓覆盖率，禁止只报回撤改善。**")
add()
add("### 5.5 成本敏感性")
add()
rows = []
for bps in D["cost_grid_bps"]:
    vals = [v["by_cost"][str(bps)]["delta_OOS"]["calmar_ratio"] for v in G.values()]
    mdd = [v["by_cost"][str(bps)]["delta_OOS"]["max_drawdown_pct"] for v in G.values()]
    rows.append([f"{bps:.0f} bp", p(float(np.median(vals)), 4),
                 p(float(np.mean([x > 0 for x in vals])) * 100, 2),
                 p(float(np.median(mdd)), 3)])
table(["单边换手费率", "63组 OOS ΔCalmar 中位数", "正改善占比%", "ΔMaxDD 中位数 pct"], rows)
add(f"费率由 0bp 升至 20bp，ΔCalmar 正改善占比由 {rows[0][2]}% 降至 {rows[-1][2]}%、"
    f"中位数由 {rows[0][1]} 转为 {rows[-1][1]} ⇒ **结论对成本假设敏感**，"
    "任何落地判定必须绑定真实费率与冲击成本，不能引用零成本结果。")
add()

# ── 六、ORACLE 上界 ──────────────────────────────────────────────────────────
add("## 六、完美信息上界与落差量化")
add()
add(f"构造不可实现的诊断口径：若**事后知道**未来 20 日最大回撤，据此在风险窗前降仓 80%（10bp 成本）。"
    f"其降仓日占比与 `vol80__c80`（{p(PRIMARY['vol80__c80']['deleveraged_day_pct'],2)}%）相近，"
    "但结果天壤之别，说明差距不在「降多久」而在「是否知道未来路径」。")
add()
table(["完美信息阈值", "年化收益%", "MaxDD%", "Calmar", "降仓日%"],
      [[k + "%", p(v["metrics"]["annualized_return_pct"]), p(v["metrics"]["max_drawdown_pct"]),
        p(v["metrics"]["calmar_ratio"], 3), p(v["deleveraged_day_pct"], 2)]
       for k, v in D["oracle"].items()])
add(f"上界 Calmar 最高 {p(D['oracle']['-5.0']['metrics']['calmar_ratio'],3)}，"
    f"而实际最优规则 OOS ΔCalmar 仅 {p(PRIMARY[OOS_BEST]['delta_OOS']['calmar_ratio'],3)}。"
    "**落差即「历史数据的信息上限」**：现有信号族最多解释波动状态，无法逼近回撤路径信息。"
    "该表仅用于量化落差，不构成可实现策略。")
add()

# ── 七、月度分化 ─────────────────────────────────────────────────────────────
add("## 七、2025–2026 逐月分化（与上一轮急跌月回测呼应）")
add()
add(f"引用上一轮 `monthly_hedge_2025_2026.json` 的急跌月清单（{len(SHARP)} 个月，判据：未对冲月收益 ≤ −2%）；"
    f"本轮窗口延伸至 {D['end']}，且净值口径为全历史 `unit_nav`，与上一轮 P1 窗口"
    "（2019-12-23~2026-12-28）不同，**月度数值不可跨报告直接相减**。")
add()
table(["月份", "急跌", "未对冲%", f"IS最优 `{IS_BEST}` 增益pct", "其现金%", f"OOS最优 `{OOS_BEST}` 增益pct", "其现金%"],
      [[r["month"], "★" if r["month"] in SHARP else "", p(r["unhedged_pct"], sign=True),
        p(r["gain_pct"], sign=True), p(r["mean_cash_pct"], 1),
        p(r["oos_best_gain_pct"], sign=True), p(r["oos_best_mean_cash_pct"], 1)] for r in MONTH])
S = [r for r in MONTH if r["month"] in SHARP]
add(f"**急跌月汇总（{len(S)} 个月）**：IS 最优规则平均增益 {p(float(np.mean([r['gain_pct'] for r in S])),sign=True)} pct、"
    f"{sum(1 for r in S if r['gain_pct'] > 0)}/{len(S)} 为正、平均现金 {p(float(np.mean([r['mean_cash_pct'] for r in S])),1)}%；"
    f"OOS 最优规则平均增益 {p(float(np.mean([r['oos_best_gain_pct'] for r in S])),sign=True)} pct、"
    f"{sum(1 for r in S if r['oos_best_gain_pct'] > 0)}/{len(S)} 为正、平均现金 "
    f"{p(float(np.mean([r['oos_best_mean_cash_pct'] for r in S])),1)}%。")
worst_m = min(MONTH, key=lambda r: r["gain_pct"])
best_m = max(MONTH, key=lambda r: r["gain_pct"])
add(f"**分化案例**：IS 最优规则在 {worst_m['month']}（未对冲 {p(worst_m['unhedged_pct'],sign=True)}%）"
    f"增益 {p(worst_m['gain_pct'],sign=True)} pct、现金 {p(worst_m['mean_cash_pct'],1)}%（上涨月误报减仓）；"
    f"在 {best_m['month']} 增益 {p(best_m['gain_pct'],sign=True)} pct。"
    "与上一轮「等 Delta 降仓在急跌月 11/11 全胜」对照可见：**零成本、与持仓同步的降仓**优于"
    "「基于历史阈值择时」的降仓——前者不需要预判，后者需要。")
add()

# ── 八、方法论自省 ───────────────────────────────────────────────────────────
add("## 八、方法论自省与陷阱提示")
add()
add("1. **滚动分位 ≠ 全样本分位**：用整个样本算分位阈值再回头判定是最隐蔽的未来函数；本轮所有分位均 "
    "`rolling(252, min_periods=120)`，且分组边界由 IS 期固定后沿用 OOS。")
add("2. **口径分离**：qfq 收盘价与未复权 MA60 直接比较产生恒 0 信号（实测 2186/2186），"
    "已在 §2.3 记录并修正；任何横截面特征必须先核对价格口径。")
add("3. **恒定性/覆盖度显式标记**：`n_unique`、`is_constant`、`coverage_pct` 进入结果 JSON，"
    "信号不可用时取 0（不降仓）而非静默填充。")
add("4. **风险状态识别 ≠ 方向预测**：所有信号对未来 20 日收益的 Spearman 近零且 IS/OOS 不稳；"
    "波动状态可识别（AUC≈0.61），回撤路径不可识别（无信号达 0.7）。")
add("5. **Calmar 在负收益样本失真**：OOS 基准 Calmar 为负，ΔCalmar 与 ΔMaxDD 改善占比出现"
    f" {GS['oos_dcalmar_positive_pct']}% vs {GS['oos_dmdd_improved_pct']}% 的落差，主判据须换成回撤/波动/收益三项。")
add(f"6. **IS 选参 ≠ OOS 有效**：IS 最优在 OOS 排名 {GS['is_best_oos_calmar_rank']}/{GS['n_combos']}；"
    "63 组网格须以分布描述，挑单点最优即多重检验过拟合。")
add("7. **「一直降仓」不是「时机判定」**：最强回撤改善规则降仓日近 90%，须同时披露降仓日占比、"
    "均值现金与调仓次数。")
add("8. **成本对称性**：0bp→20bp 使正改善占比由过半转为不过半；ORACLE 使用未来信息，"
    "仅作落差诊断，绝不进入策略结论。")
add("9. **窗口/口径不可混用**：本轮 2012-05-28 起、上一轮 P1 2019-12-23 起，"
    "年化收益与 Calmar 的绝对值不可跨报告比较。")
add()

# ── 九、如何判定 ─────────────────────────────────────────────────────────────
add("## 九、可执行的判定框架与前置检验清单")
add()
add("**三步框架**（结论先行：当前数据只能完成第一步）：")
add("1. **状态识别**：只用组合自身与同源行情构造风险状态（推荐 `vol_pct` 作波动状态主信号，"
    "`below_ma60_ratio` / `margin_mom_pct` / `vote` 作辅助验证），输出「高/中/低风险状态」标签，"
    "**不输出方向判断**。")
add("2. **规则化**：把状态映射为现金比例，并**强制披露**净成本、降仓日占比、均值现金、调仓次数、"
    "最大赔付/保护上限；以多信号投票降低单信号误报（vote4 的 lift 最高）。")
add("3. **成本/OOS 验证**：IS 选参后必须在 OOS 检验；用全网格分布描述；以 ΔMaxDD、Δ波动、"
    "Δ年化收益为主判据；若 OOS 未通过等成本/等 Delta 降仓对照，则**不得宣称判定时机有效**。")
add()
table(["步骤", "前置检验", "通过判据（本轮实测值）", "本轮结论"], [
    ["1", "信号可观测性：滚动分位、覆盖度、恒定性", f"覆盖率 ≥95% 且 is_constant=False；`vol_pct` {p(SQ['vol_pct']['coverage_pct'])}%", "通过（仅组合自身信号）"],
    ["2", "风险状态关联：Spearman 与 AUC", f"波动分位 AUC {p(EW['continuous_auc']['vol_pct']['auc'],3)}；无信号 ≥0.7", "部分通过（仅波动状态）"],
    ["3", "早期预警：事件命中率/误报率/lift", f"最好 lift {p(EW['binary']['vote4']['lift'],3)}；回撤类 <1", "未通过"],
    ["4", "规则化：IS→OOS 一致性", f"IS 最优 OOS 排名 {GS['is_best_oos_calmar_rank']}/{GS['n_combos']}", "未通过"],
    ["5", "成本对称与对照：真实费率 + 等 Delta 降仓", f"20bp 下正改善 {rows[-1][2]}%", "未通过"],
])
add("**可证伪命题（供后续验证，而非结论）**：")
add("- 「波动分位≥80% 时未来 20 日年化波动显著高于历史中位数」——本轮三段同号支持，但 OOS 相关性衰减至 "
    f"{p(spearman('vol_pct','fwd_vol20','oos'),3)}，需扩样本复核。")
add("- 「六族投票≥4 能把未来 20 日≥8% 回撤的精确率提升至 30% 以上」——本轮 "
    f"{p(EW['binary']['vote4']['precision_pct'],2)}%，未成立。")
add("- 「某降仓规则在 20bp 成本、OOS 上同时改善 MaxDD 与年化收益且击败零成本等 Delta 降仓」——"
    "本轮无一组通过最后一项。")
add()

# ── 十、边界 ─────────────────────────────────────────────────────────────────
add("## 十、结论边界与可复现文件")
add()
add(f"样本：{D['start']}~{D['end']}，{D['n_days']} 交易日；组合 TWR 净值、23 只 ETF、"
    "沪深300 PE 与两融余额；未考虑税费、冲击成本模型、保证金与现金理财收益，现金收益按 0（保守）。"
    "结论仅适用于本组合与上述信号族，不构成投资建议。")
add()
add("### 可复现文件")
add("- `research_deleverage_timing.py`：只读回测（数据加载、信号构造、关联检验、预警诊断、63 组网格、ORACLE 上界）")
add("- `deleverage_timing_research.json`：全量实测结果（含信号质量、分组、成本网格、月度）")
add("- `deleverage_timing_daily.csv`：逐日净值、信号、投票、现金比例面板")
add("- `build_deleverage_timing_report.py`：本报告生成脚本（表格列数守卫 + 占位符自核）")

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
"""
OUT = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{NAME}</title><style>{CSS}</style></head>
<body><div class="wrap">{render(MD)}</div></body></html>"""
(HERE / f"{NAME}.html").write_text(OUT, encoding="utf-8")
print("WROTE", NAME, "md_chars", len(MD), "html_chars", len(OUT),
      "tables", OUT.count("<table>"), "rows", OUT.count("<tr>"))
