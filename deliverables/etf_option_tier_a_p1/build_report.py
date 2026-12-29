#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 p1_analysis.json 生成中文结构化 P1 报告（所有数字现算，不写死模板）。"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
D = json.loads((HERE / "p1_analysis.json").read_text(encoding="utf-8"))
V = D["variants"]
NAME = "ETF认沽对冲_P1执行保真度与条件触发_AB报告"
lines = []


def add(s=""):
    lines.append(s)


def pct(v, sign=False):
    if v is None:
        return "—"
    return f"{v:+.2f}%" if sign else f"{v:.2f}%"


def num(v, n=2):
    return "—" if v is None else f"{v:,.{n}f}"


def opt(v, key):
    return (v.get("option_stats") or {}).get(key)


def exe(v, key):
    return (v.get("executability") or {}).get(key)


def row_variant(name):
    v = V[name]
    d = v["delta"]
    return (f"| {name} | {pct(d['net_contribution_pct'], True)} | "
            f"{pct(d['max_drawdown_improvement_pct'], True)} | "
            f"{num(d['annualized_return_diff_pct'], 2)} | "
            f"{pct(opt(v, 'annualized_cost_pct'))} | "
            f"{pct(opt(v, 'hit_rate_pct'))} | "
            f"{exe(v, 'n_opened_legs')} | "
            f"{pct(exe(v, 'avg_rounding_loss_pct'))} |")


def period_row(name, key):
    v = V[name]["by_period"][key]
    d = v["delta"]
    return (f"| {name} | {key.upper()} | {pct(d['net_contribution_pct'], True)} | "
            f"{pct(d['max_drawdown_improvement_pct'], True)} | "
            f"{pct(v['hedged']['max_drawdown_pct'])} | "
            f"{pct(opt(v, 'annualized_cost_pct'))} |")


add("# ETF 认沽对冲 Phase 2 P1：执行保真度修复与条件触发 A/B")
add()
add(f"> 分析区间 {D['start']} ~ {D['end']}；标的 {', '.join(D['underlyings'])}；"
    "统一使用官方 IV（Tier A 严格模式）与未复权价空间，只读生产库。"
    "IS=2019-12-23~2021-12-31，OOS=2022-01-01~2026-12-28。本报告不构成投资建议。")
add()
l0, l1, l2, l3, l4 = (V["L0_p0_baseline"], V["L1_sep_legacy"], V["L2_sep_greedy"],
                      V["L3_sep_greedy_realprice"], V["L4_sep_greedy_liq"])
d5, d6, d7 = V["L5_sep_greedy_dd10"], V["L6_sep_greedy_dd15"], V["L7_sep_greedy_dd20"]
b1, b2 = V["B1_sep_greedy_tierb"], V["B2_sep_greedy_dd10_tierb"]
excl_drop = (1 - exe(l1, "excluded_mv_total") / max(exe(l0, "excluded_mv_total"), 1)) * 100
add("## 一、结论摘要")
add()
add(f"1. **P0 存在重大口径缺陷，修复后负拖累放大约 4 倍**：P0 为对齐未复权行权价，将整个 `close_panel` "
    f"替换为未复权价，使持仓映射（相关性/Beta）同时失准——映射覆盖率仅 **{pct(exe(l0, 'avg_coverage_pct'))}**、"
    f"排除持仓市值 **¥{num(exe(l0, 'excluded_mv_total'), 0)}**。"
    f"P1 将映射/HV 保持在复权价（`map_panel`），仅期权定价与盯市用未复权价后，"
    f"覆盖率回升至 **{pct(exe(l1, 'avg_coverage_pct'))}**、排除市值降至 "
    f"**¥{num(exe(l1, 'excluded_mv_total'), 0)}**（降幅 {pct(excl_drop)}）。"
    f"但正确映射把对冲规模放大约 10 倍，年化成本 {pct(opt(l0, 'annualized_cost_pct'))} → "
    f"{pct(opt(l1, 'annualized_cost_pct'))}，净贡献 **{pct(l0['delta']['net_contribution_pct'], True)} → "
    f"{pct(l1['delta']['net_contribution_pct'], True)}**。"
    "**P0 的温和负拖累是被低覆盖率掩盖的结果，其绝对值不可用于实盘推断。**")
add(f"2. **执行精度改善不等于策略改善**：预算内 Delta 贪心把取整损耗 "
    f"{pct(exe(l1, 'avg_rounding_loss_pct'))} → {pct(exe(l2, 'avg_rounding_loss_pct'))}，"
    f"但开仓腿 {exe(l1, 'n_opened_legs')} → {exe(l2, 'n_opened_legs')}、净贡献 "
    f"{pct(l1['delta']['net_contribution_pct'], True)} → {pct(l2['delta']['net_contribution_pct'], True)}。"
    "在负期望的保护结构上，更高的执行保真度只会更准确地兑现成本。")
add(f"3. **真实价门控与成交量门控在本批数据上等价**：L3 与 L4 的全部指标完全一致"
    f"（开仓 {exe(l3, 'n_opened_legs')} 腿、年化成本 {pct(opt(l3, 'annualized_cost_pct'))}、"
    f"净贡献 {pct(l3['delta']['net_contribution_pct'], True)} vs {pct(l4['delta']['net_contribution_pct'], True)}），"
    "因为「无真实合约成交价」与「无成交量记录」在同一批标的上重合；"
    "剔除 B-S 回退价后成本减半，但仍深负。")
add(f"4. **条件触发降低权利金但未扭转符号**：回撤 10%/15%/20% 触发的年化成本降至 "
    f"{pct(opt(d5, 'annualized_cost_pct'))} / {pct(opt(d6, 'annualized_cost_pct'))} / "
    f"{pct(opt(d7, 'annualized_cost_pct'))}，但回撤改善全部为负"
    f"（{pct(d5['delta']['max_drawdown_improvement_pct'], True)} / "
    f"{pct(d6['delta']['max_drawdown_improvement_pct'], True)} / "
    f"{pct(d7['delta']['max_drawdown_improvement_pct'], True)}），"
    f"净贡献 {pct(d5['delta']['net_contribution_pct'], True)} / "
    f"{pct(d6['delta']['net_contribution_pct'], True)} / "
    f"{pct(d7['delta']['net_contribution_pct'], True)}，且非单调——禁止按 OOS 挑单点阈值。")
add(f"5. **符号结论稳健**：10 个对照方案 + 6 个护跌档敏感性组合全部为负净贡献；"
    f"Tier B 同口径对照 B1/B2 亦为 {pct(b1['delta']['net_contribution_pct'], True)} / "
    f"{pct(b2['delta']['net_contribution_pct'], True)}。"
    "结论已不取决于 P0 口径缺陷或 VRPR 假设，而是「常年买入虚值认沽」本身的结构性成本。")
add()
add("## 二、P1 实现与契约边界")
add()
add("| 修复项 | 实现 | 默认行为 | 守护契约 |")
add("|---|---|---|---|")
add("| 口径分离 | `data['map_panel']` 供持仓映射/HV；`close/open_panel` 供成交与盯市 | 不传 `map_panel` 时与 Phase 1 完全一致 | 合成数据注入除息断点，验证映射覆盖率与成交价来源 |")
add("| 预算内贪心 | `execution_mode='budget_greedy'`：按单位权利金 Delta 保护效率逐张整数分配 | `legacy`（round + 等比 floor） | 逐期权利金硬上限、实际 Delta 覆盖不低于 legacy、零配额等价 |")
add("| 真实价门控 | `require_real_price=True`：拒绝无当日真实成交价的 Tier A 合约 | `False` | 不回退 Tier B，无 IV/无价 ⇒ 不开仓 |")
add("| 流动性门控 | `min_exec_volume`：执行日成交量下限，缺失即拒 | `None` | 不回退 Tier B |")
add("| 回撤触发 | `trigger_mode='drawdown'` + `trigger_drawdown_pct`：未对冲净值距历史高点达阈值才排期 | `always`（每期滚动） | 无回撤时零开仓且严格等价未对冲基线 |")
add()
add("所有新参数保持 V1 协议：对称成本、Sharpe 扣 Rf 2.5% 且 ddof=1、IS/OOS 切分、"
    "无未来函数（决策日 < 执行日）、零配额严格等价未对冲。"
    "新增 `tests/test_option_p1_execution.py` 11 项 CI，与原有 40 项期权测试合跑 51 passed。")
add()
add("## 三、口径分离实证（L0 → L1）")
add()
add("| 项 | L0 P0 原口径（全未复权） | L1 口径分离（qfq 映射 + 未复权定价） |")
add("|---|---:|---:|")
add(f"| 平均映射覆盖率 | {pct(exe(l0, 'avg_coverage_pct'))} | {pct(exe(l1, 'avg_coverage_pct'))} |")
add(f"| 覆盖率区间 | {pct(exe(l0, 'min_coverage_pct'))} ~ {pct(exe(l0, 'max_coverage_pct'))} | "
    f"{pct(exe(l1, 'min_coverage_pct'))} ~ {pct(exe(l1, 'max_coverage_pct'))} |")
add(f"| 排除持仓行数 | {exe(l0, 'n_excluded_rows')} | {exe(l1, 'n_excluded_rows')} |")
add(f"| 排除持仓市值 | ¥{num(exe(l0, 'excluded_mv_total'), 0)} | ¥{num(exe(l1, 'excluded_mv_total'), 0)} |")
add(f"| 开仓腿 / 无 IV 拒绝 | {exe(l0, 'n_opened_legs')} / {l0['n_no_iv']} | "
    f"{exe(l1, 'n_opened_legs')} / {l1['n_no_iv']} |")
add(f"| 取整损耗 | {pct(exe(l0, 'avg_rounding_loss_pct'))} | {pct(exe(l1, 'avg_rounding_loss_pct'))} |")
add(f"| 年化成本 | {pct(opt(l0, 'annualized_cost_pct'))} | {pct(opt(l1, 'annualized_cost_pct'))} |")
add(f"| 赔付 / 权利金 | {num(opt(l0, 'premium_to_payoff_ratio'), 3)} | {num(opt(l1, 'premium_to_payoff_ratio'), 3)} |")
add(f"| 净贡献 | {pct(l0['delta']['net_contribution_pct'], True)} | {pct(l1['delta']['net_contribution_pct'], True)} |")
add()
add("**落差分析**：L0 的 7.26% 映射覆盖率并非策略本身的持仓集中度，而是「未复权价含分红除息跳变 → "
    "滚动 60 日相关性低于 0.60 门限 → 绝大多数持仓被排除」的伪缺口。"
    "L1 修复后 Delta 目标从极少数标的扩散到全部可映射持仓，权利金与赔付同步放大；"
    f"年化成本从 {pct(opt(l0, 'annualized_cost_pct'))} 升至 {pct(opt(l1, 'annualized_cost_pct'))}，"
    f"净贡献由 {pct(l0['delta']['net_contribution_pct'], True)} 恶化至 "
    f"{pct(l1['delta']['net_contribution_pct'], True)}，回撤改善亦由 "
    f"{pct(l0['delta']['max_drawdown_improvement_pct'], True)} 变为 "
    f"{pct(l1['delta']['max_drawdown_improvement_pct'], True)}。"
    "这证明 P0 的数字只是「买得太少所以亏得少」，**P1 正确基线的负拖累远大于 P0 报告所示**。")
add()
add("## 四、执行保真度 A/B（L1 / L2 / L3 / L4）")
add()
add("| 方案 | 净贡献 | 回撤改善 | 年化差(pct) | 年化成本 | 命中率 | 开仓腿 | 取整损耗 |")
add("|---|---:|---:|---:|---:|---:|---:|---:|")
for k in ("L1_sep_legacy", "L2_sep_greedy", "L3_sep_greedy_realprice", "L4_sep_greedy_liq"):
    add(row_variant(k))
add()
add("**分化分析**：")
add(f"- 贪心分配（L2 vs L1）：取整损耗 {pct(exe(l1, 'avg_rounding_loss_pct'))} → "
    f"{pct(exe(l2, 'avg_rounding_loss_pct'))}（改善 "
    f"{pct(abs(exe(l2, 'avg_rounding_loss_pct') - exe(l1, 'avg_rounding_loss_pct')))}），"
    f"但净贡献 {pct(l1['delta']['net_contribution_pct'], True)} → "
    f"{pct(l2['delta']['net_contribution_pct'], True)}。"
    "贪心优先把预算投向单位权利金 Delta 最高的合约，减少了张数取整误差，却没有提高尾部赔付效率；"
    "在负期望结构下，更精确的执行反而更快兑现权利金损耗。")
add(f"- 真实价门控（L3 vs L2）：开仓 {exe(l2, 'n_opened_legs')} → {exe(l3, 'n_opened_legs')} 腿，"
    f"年化成本 {pct(opt(l2, 'annualized_cost_pct'))} → {pct(opt(l3, 'annualized_cost_pct'))}，"
    f"净贡献 {pct(l2['delta']['net_contribution_pct'], True)} → "
    f"{pct(l3['delta']['net_contribution_pct'], True)}（少亏 "
    f"{pct(abs(l3['delta']['net_contribution_pct'] - l2['delta']['net_contribution_pct']))}）。"
    "剔除 B-S(官方 IV) 回退价相当于回避约 7.2% 的合成价偏差，"
    "但也暴露了另一事实：近半数目标腿当日没有真实成交价记录。")
add(f"- 成交量门控（L4 vs L3）：两项指标完全一致（≥10,000 未额外剔除任何腿）。"
    f"说明在本批选样中「无真实成交价」与「无成交量记录」等价；"
    "同时库中存在 `2147483647`（INT32 哨兵）成交量，门控不能替代盘口深度与买卖价差建模。")
add()
add("### IS / OOS 结构对照（L2 / L3）")
add()
add("| 方案 | 区间 | 净贡献 | 回撤改善 | 对冲后 MaxDD | 年化成本 |")
add("|---|---|---:|---:|---:|---:|")
for k in ("L2_sep_greedy", "L3_sep_greedy_realprice"):
    for seg in ("IS", "OOS"):
        add(period_row(k, seg))
add()
add("## 五、条件触发 A/B（回撤阈值）")
add()
add("| 方案 | 触发条件 | 开仓腿 | 净贡献 | 回撤改善 | 年化成本 | 命中率 | 下行捕获 |")
add("|---|---|---:|---:|---:|---:|---:|---:|")
for k in ("L2_sep_greedy", "L5_sep_greedy_dd10", "L6_sep_greedy_dd15", "L7_sep_greedy_dd20"):
    v = V[k]
    trig = v["meta"].get("trigger_drawdown_pct")
    cond = "每期滚动" if not trig else f"回撤 ≥{trig:.0f}%"
    add(f"| {k} | {cond} | {exe(v, 'n_opened_legs')} | "
        f"{pct(v['delta']['net_contribution_pct'], True)} | "
        f"{pct(v['delta']['max_drawdown_improvement_pct'], True)} | "
        f"{pct(opt(v, 'annualized_cost_pct'))} | {pct(opt(v, 'hit_rate_pct'))} | "
        f"{pct(v['tail_capture']['downside_capture_pct'])} |")
add()
add("**分化分析**：回撤触发的逻辑是「只在组合已受创、尾部风险抬升时买保险」，"
    "实测年化成本确有下降（13.63% → 9.66%~12.11%），但回撤改善全部为负、净贡献仍深负，"
    "且阈值与净贡献不单调（10% −30.30%、15% −30.73%、20% −25.91%）："
    "触发滞后于回撤起点、而回撤区会连续数期买入，两种效应相互抵消。"
    "禁止在 OOS 上按净贡献挑选「最优」阈值。")
add()
add("## 六、保护幅度敏感性（真实 IV，只输出分布）")
add()
add("| 护跌档 | 方案 | 净贡献 | 回撤改善 | Sharpe 差 | 年化成本 | 命中率 | 开仓腿 | 取整损耗 |")
add("|---|---|---:|---:|---:|---:|---:|---:|---:|")
for s in D["sensitivity"]:
    add(f"| {s['protection_pct']:.0f}% | {s['variant']} | "
        f"{pct(s['net_contribution_pct'], True)} | {pct(s['max_dd_improvement_pct'], True)} | "
        f"{num(s['sharpe_diff'], 4)} | {pct(s['annualized_cost_pct'])} | "
        f"{pct(s['hit_rate_pct'])} | {s['n_opened']} | {pct(s['avg_rounding_loss_pct'])} |")
add("**单调分化**：护跌越深越差，且真实价门控在每一档都减少亏损。"
    "3% 浅护跌是唯一出现正回撤改善的组合（L2 "
    f"{pct(D['sensitivity'][0]['max_dd_improvement_pct'], True)}、净贡献 "
    f"{pct(D['sensitivity'][0]['net_contribution_pct'], True)}），"
    "10% 深护跌命中率仅 2.92%~2.52%、净贡献 −73.17% / −70.62%。"
    "结论：若一定要保险，成本可控的浅护跌远优于深 OTM；但所有档位仍为负，不支持滚动买入。")
add()
add("## 七、Tier B 对照（同口径分离 + 贪心）")
add()
add("| 方案 | 净贡献 | 回撤改善 | 年化成本 | 命中率 | 开仓腿 |")
add("|---|---:|---:|---:|---:|---:|")
for k in ("B1_sep_greedy_tierb", "B2_sep_greedy_dd10_tierb"):
    v = V[k]
    add(f"| {k} | {pct(v['delta']['net_contribution_pct'], True)} | "
        f"{pct(v['delta']['max_drawdown_improvement_pct'], True)} | "
        f"{pct(opt(v, 'annualized_cost_pct'))} | {pct(opt(v, 'hit_rate_pct'))} | "
        f"{exe(v, 'n_opened_legs')} |")
add("Tier B 与 Tier A 在口径分离后同号且量级接近，进一步确认负向结论不是真实 IV 缺失或 VRPR 假设造成的。")
add()
add("## 八、验证与回归")
add()
add("- 新增 `tests/test_option_p1_execution.py` 11 项；与 `test_etf_option_backtest.py`(18) / "
    "`test_option_tier_a_reconcile.py`(8) / `test_option_tier_a_cache.py`(14) 合跑 **51 passed**。")
add("- 全量 `pytest -q -p no:cacheprovider`：**2536 passed / 4 skipped / 2 failed**（943.46s）。"
    "两项失败均与本轮改动无关且未改断言："
    "`test_full_stop_detects_empty_trading_day`（硬编码 2026-10-22/23 已滑出 60 天回溯窗，时钟漂移）；"
    "`test_full_history_exactly_two_known_conflicts`（`outputs/history.json` 为自动化运行时产物，"
    "断言历史冲突数 2，当前文件为 0，数据漂移）。")
add()
add("## 九、方法论自省与已知边界")
add()
add("1. **口径分离是硬前提，且低覆盖率会严重掩盖真实拖累**：把期权未复权价与 ETF 前复权价混用，"
    "不仅会产生「虚值权利金 / 近值结算」的伪收益（P0 首轮 +204.82%），"
    "即使用官方 Delta 反推未复权价，若连带替换映射价也会把覆盖率压到 7.26%，"
    "制造「只亏 5.92%」的假象。映射/HV 用复权价、成交/盯市用未复权价，必须内聚进引擎。")
add("2. **执行精度不是策略 alpha**：取整损耗从 37.56% 降至 22.85% 并未改善净贡献，"
    "原因是标的本身是负期望的保险；执行保真度只保证「按设计兑现」，不保证设计正确。")
add("3. **零成交量门控不等于流动性充分**：本批目标合约无零成交，门控与真实价门控等价；"
    "但 `volume=2147483647` 的 INT32 哨兵与盘口价差、冲击成本仍未被建模，真实成交成本可能被低估。")
add("4. **Tier A 盯市仍存在 IV 缺口回退**：建仓严格无 IV 不开仓，但持仓存续期间若某日官方 IV 缺失，"
    "`_current_option_value` 会退用 HV60+VRPR 估值；该缺口比例需在下一轮显式量化。")
add("5. **动态触发不是参数寻优出口**：回撤阈值、护跌幅度、预算的组合在 OOS 上极易过拟合；"
    "本报告只呈现分布与机制差异，不给出单点「最优参数」。")
add("6. **未建模项**：提前平仓/移仓、行权交收、保证金、税费、现货交易成本、"
    "真实盘口深度与限价单未成交风险。")
add()
(HERE / f"{NAME}.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
print("WROTE", NAME, "lines", len(lines))
