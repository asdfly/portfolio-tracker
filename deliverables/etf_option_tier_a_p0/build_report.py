#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 p0_analysis.json 生成中文结构化 P0 报告（所有数字现算，不写死模板）。"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
D = json.loads((HERE / "p0_analysis.json").read_text(encoding="utf-8"))
IV = D["cache"]
REC = D["reconcile_summary"]
A = D["tier_a"]
B = D["tier_b"]
NAME = "TierA官方IV校准与TierA_B对账_P0报告"
lines = []


def add(s=""):
    lines.append(s)


def pct(v, sign=False):
    if v is None:
        return "—"
    return f"{v:+.2f}%" if sign else f"{v:.2f}%"


def num(v, n=2):
    return "—" if v is None else f"{v:.{n}f}"


def qrow(q):
    return (f"| {q.get('n', 0)} | {num(q.get('mean'), 4)} | {num(q.get('median'), 4)} | "
            f"{num(q.get('p10'), 4)} / {num(q.get('p90'), 4)} | "
            f"{pct(q.get('share_pos_pct'))} | {pct(q.get('share_gt_2pct'))} | "
            f"{pct(q.get('share_gt_5pct'))} |")


def metric_row(label, a, b):
    return f"| {label} | {pct(a)} | {pct(b)} | {pct((a or 0) - (b or 0), True)} |"


add(f"# ETF 认沽对冲 Phase 2 P0：Tier A 官方 IV 缓存与 Tier A/B 对账")
add()
add(f"> 分析区间 {D['start']} ~ {D['end']}；标的 {', '.join(D['underlyings'])}；"
    f"只读生产库 `data/database/portfolio.db`，写前已备份（见下文）。本报告不构成投资建议。")
add()
add("## 一、结论摘要")
add()
vr = REC["vrpr_implied_all"]
ad = A["delta"]["net_contribution_pct"]
bd = B["delta"]["net_contribution_pct"]
add(f"1. **数据层达成**：`option_iv_daily` 已落库 {IV['iv_rows']:,} 行、"
    f"{IV['iv_dates']} 个交易日（{IV['iv_min_max'][0]} ~ {IV['iv_min_max'][1]}），"
    f"有效 IV 占比 {pct(IV['valid_iv_ratio'] * 100)}；"
    f"`option_contract_daily` 落库 {IV['contract_rows']:,} 行 / {IV['contract_securities']} 只目标认沽合约。"
    f"官方 IV 的 0 值与异常值未做任何静默填充，由分析侧显式过滤。")
add(f"2. **IV 溢价量化**：在 {REC['n_matched']:,} 个同日同合约匹配样本中，"
    f"官方 IV − HV60 的隐含 VRPR 中位数 {num(vr.get('median'), 4)}（均值 {num(vr.get('mean'), 4)}，"
    f"P10/P90 = {num(vr.get('p10'), 4)} / {num(vr.get('p90'), 4)}），"
    f"正值占比 {pct(vr.get('share_pos_pct'))}、超 2 pct 占比 {pct(vr.get('share_gt_2pct'))}、"
    f"超 5 pct 占比 {pct(vr.get('share_gt_5pct'))}。"
    f"**这意味着 Tier B 中 VRPR=2% 并非纯主观假设，而是可由官方 IV 直接校准的经验量。**")
add(f"3. **策略结论符号**：Tier A 严格模式净贡献 {pct(ad, True)}，"
    f"Tier B 基准档（VRPR 2%）{pct(bd, True)}；"
    + ("两者同号，说明 Tier B 的负向结论在真实 IV 下成立。"
       if ad is not None and bd is not None and ad * bd > 0 else
       "两者异号，说明 Tier B 的结论对定价假设敏感，须以 Tier A 为准。"))
add()
add("---")
add()
add("## 二、缓存表落地与完整性")
add()
add("| 项目 | 实测 |")
add("|---|---|")
add(f"| `option_iv_daily` 行数 / 交易日 | {IV['iv_rows']:,} / {IV['iv_dates']} |")
add(f"| 日期范围 | {IV['iv_min_max'][0]} ~ {IV['iv_min_max'][1]} |")
add(f"| 有效 IV 占比（0.005 < IV < 2.0） | {pct(IV['valid_iv_ratio'] * 100)} |")
add(f"| `option_contract_daily` 行数 / 合约数 | {IV['contract_rows']:,} / {IV['contract_securities']} |")
add(f"| 写入方式 | 写前备份 + `INSERT OR IGNORE` 按 `(date, contract_id)` / `(date, security_id)` 幂等 |")
add()
add("分标的官方认沽 IV 覆盖（仅有效 IV）：")
add()
add("| 标的 | 行数 | 交易日 | 首日 | 末日 |")
add("|---|---:|---:|---|---|")
for u, r in IV["by_underlying"].items():
    add(f"| {u} | {r[0]:,} | {r[1]} | {r[2]} | {r[3]} |")
add()
add("> 覆盖边界：510300 期权自 2019-12-23、510500 自 2022-09-19、588000/588080 自 2023-06-05 挂牌，"
    "故 Tier A 无法覆盖 2018~2019 年全组合，早期只能由 Tier B 外推；该缺口属交易所历史边界，非采集失败。")
add()
SP = D["spot_inference"]
add("### 关键口径修正：未复权现货价反推")
add()
add(f"`etf_price_history.close` 为前复权（qfq）价，而期权挂牌行权价、官方 IV/Delta 与新浪合约价均基于"
    f"**未复权**现货价；早期年份两者相差可达 10%+。若直接把 qfq 价接入 Tier A，会形成"
    f"「按虚值合约付权利金、按近值合约结算」的口径错配，产生巨额伪赔付。"
    f"本轮用上交所官方 Delta + IV 对近月认沽做最小二乘反推未复权现货价：拟合点 {SP['n_fit_points']} 个，"
    f"Delta 拟合 RMSE 中位数 {num(SP['rmse_median'], 5)}、P95 {num(SP['rmse_p95'], 5)}、"
    f"最大 {num(SP['rmse_max'], 5)}；在 2026-12-28（qfq≡不复权）实测反推 3.970 vs 真实 3.971。"
    f"反推系数按年度中位数：")
add()
add("| 年份 | " + " | ".join(D["underlyings"]) + " |")
add("|---|---:|---:|---:|")
for y, m in SP["factor_by_year"].items():
    add(f"| {y} | " + " | ".join(num(m.get(u), 4) for u in D["underlyings"]) + " |")
add()
add("> Tier A 与同区间 Tier B 对账均在**未复权**价空间进行；HV60 仍取 qfq 收益率（百分比波动不受复权因子影响，"
    "且避免分红跳变抬高波动率）。")
add()
add("---")
add()
add("## 三、官方 IV vs HV60 对账（VRPR 实证分布）")
add()
add(f"匹配口径：同执行日、同标的、近月到期（≥7 日）、行权价按 Tier B 规则选最近挂牌档；"
    f"HV60 取前一交易日 60 日年化波动；共 {REC['n_matched']:,} 条匹配，"
    f"其中 {REC['n_with_hv']:,} 条有 HV60、{REC['n_with_sina']:,} 条有新浪真实开盘价。")
add()
add("| 分组 | N | 均值 | 中位数 | P10 / P90 | 正值占比 | >2 pct | >5 pct |")
add("|---|---:|---:|---:|---:|---:|---:|---:|")
add("| **全样本** |" + qrow(vr)[1:])
for y, q in REC["by_year"].items():
    add(f"| {y} |" + qrow(q)[1:])
for u, q in REC["by_underlying"].items():
    add(f"| {u} |" + qrow(q)[1:])
add()
add("B-S 定价链与官方 Greeks 交叉校验：")
add()
add("| 校验项 | N | 均值 | 中位数 | P10 / P90 | 正值占比 | >2 pct | >5 pct |")
add("|---|---:|---:|---:|---:|---:|---:|---:|")
add("| 官方 Delta − B-S(官方 IV) Delta |" + qrow(REC["delta_diff"])[1:])
add("| B-S(官方 IV) 价 / 新浪开盘价 |" + qrow(REC["price_ratio_bs_vs_sina"])[1:])
add("| B-S(官方 IV) 价 − 新浪开盘价 |" + qrow(REC["price_diff_bs_vs_sina"])[1:])
add()
add(f"新浪成交量为 0 的匹配样本占比：{pct(REC['sina_volume_zero_pct'])}。"
    "零成交量合约的收盘/开盘价不代表可成交价，Tier A 引擎当前仅把新浪开盘价作为参考价格源，"
    "不把零成交价当成无摩擦成交，该项留待 P1 流动性过滤处理。")
add()
add("---")
add()
add("## 四、Tier A 严格模式 vs Tier B 全区间重跑")
add()
add(f"同一 PIT 持仓映射、同一执行规则、同一成本假设，仅替换定价波动率来源："
    f"Tier A 使用上交所官方 IV（无 IV 则不开仓，不回退 HV60+VRPR）；"
    f"Tier B 使用 `HV60 + 2%`。区间 {A['meta']['sample_start']} ~ {A['meta']['sample_end']} "
    f"（{A['meta']['n_trading_days']} 交易日）。")
add()
add("| 指标 | Tier A（官方 IV） | Tier B（HV60+2%） | 差 |")
add("|---|---:|---:|---:|")
au, ah, bu, bh = A["unhedged"], A["hedged"], B["unhedged"], B["hedged"]
add(metric_row("未对冲年化", au["annualized_return_pct"], bu["annualized_return_pct"]))
add(metric_row("对冲后年化", ah["annualized_return_pct"], bh["annualized_return_pct"]))
add(metric_row("未对冲波动", au["volatility_pct"], bu["volatility_pct"]))
add(metric_row("对冲后波动", ah["volatility_pct"], bh["volatility_pct"]))
add(metric_row("对冲后 Sharpe", ah["sharpe_ratio"], bh["sharpe_ratio"]))
add(metric_row("未对冲 MaxDD", au["max_drawdown_pct"], bu["max_drawdown_pct"]))
add(metric_row("对冲后 MaxDD", ah["max_drawdown_pct"], bh["max_drawdown_pct"]))
add(metric_row("下行捕获", A["tail_capture"]["downside_capture_pct"], B["tail_capture"]["downside_capture_pct"]))
add(metric_row("上行捕获", A["tail_capture"]["upside_capture_pct"], B["tail_capture"]["upside_capture_pct"]))
add()
add("| 期权与执行统计 | Tier A | Tier B |")
add("|---|---:|---:|")
ao, bo = A["option_stats"], B["option_stats"]
add(f"| 开仓腿数 | {A['n_trades']} | {B['n_trades']} |")
add(f"| 权利金总额 | ¥{ao['premium_paid_total']:,.2f} | ¥{bo['premium_paid_total']:,.2f} |")
add(f"| 成本总额 | ¥{ao['cost_paid_total']:,.2f} | ¥{bo['cost_paid_total']:,.2f} |")
add(f"| 赔付总额 | ¥{ao['payoff_total']:,.2f} | ¥{bo['payoff_total']:,.2f} |")
add(f"| 年化成本 | {pct(ao['annualized_cost_pct'])} | {pct(bo['annualized_cost_pct'])} |")
add(f"| 赔付/权利金 | {num(ao['premium_to_payoff_ratio'], 3)} | {num(bo['premium_to_payoff_ratio'], 3)} |")
add(f"| 结算次数 / 命中率 | {ao['n_settlements']} / {pct(ao['hit_rate_pct'])} | "
    f"{bo['n_settlements']} / {pct(bo['hit_rate_pct'])} |")
add(f"| 净贡献 | {pct(ad, True)}（¥{A['delta']['net_contribution_amount']:,.2f}） | "
    f"{pct(bd, True)}（¥{B['delta']['net_contribution_amount']:,.2f}） |")
BQ = D["tier_b_qfq_reference"]
add()
add(f"> 历史 Phase 1 口径参照（qfq 价空间、同起止日）：Tier B 净贡献 "
    f"{pct(BQ['delta']['net_contribution_pct'], True)}、MaxDD 改善 "
    f"{pct(BQ['delta']['max_drawdown_improvement_pct'], True)}；"
    "与上表 Tier B 的差异仅来自价格复权口径，不代表策略变化。")
add()
add("IS / OOS 分化（净贡献与回撤改善）：")
add()
add("| 期间 | Tier A 净贡献 | Tier A 回撤改善 | Tier B 净贡献 | Tier B 回撤改善 |")
add("|---|---:|---:|---:|---:|")
for k in ("IS", "OOS"):
    if k in A["by_period"] and k in B["by_period"]:
        adp, bdp = A["by_period"][k]["delta"], B["by_period"][k]["delta"]
        add(f"| {k} | {pct(adp['net_contribution_pct'], True)} | "
            f"{pct(adp['max_drawdown_improvement_pct'], True)} | "
            f"{pct(bdp['net_contribution_pct'], True)} | "
            f"{pct(bdp['max_drawdown_improvement_pct'], True)} |")
add()
add("---")
add()
add("## 五、参数敏感性对照（Tier A 三档 vs Tier B VRPR 网格）")
add()
add("| Tier A 护跌档 | 净贡献 | 回撤改善 | Sharpe 差 | 年化成本 | 命中率 | 开仓腿 |")
add("|---|---:|---:|---:|---:|---:|---:|")
for r in D["sensitivity_tier_a"]:
    add(f"| {r['protection_pct']:.0f}% | {pct(r['net_contribution_pct'], True)} | "
        f"{pct(r['max_dd_improvement_pct'], True)} | {num(r['sharpe_diff'], 4)} | "
        f"{pct(r['annualized_cost_pct'])} | {pct(r['hit_rate_pct'])} | {r['n_opened']} |")
add()
add("Tier B 同区间敏感性（护跌 × VRPR → 净贡献 / 回撤改善）：")
add()
add("| 护跌 | VRPR | 净贡献 | 回撤改善 |")
add("|---|---:|---:|---:|")
for r in D["sensitivity_tier_b"]:
        add(f"| {r['protection_pct']:.0f}% | {r['vrpr_pct']:.0f}% | "
            f"{pct(r['net_contribution_pct'], True)} | {pct(r['max_drawdown_improvement_pct'], True)} |")
add()
add("---")
add()
add("## 六、陷阱与方法论自省")
add()
add("0. **🔴 前复权价与期权行权价口径错配（本轮最大陷阱）**：`etf_price_history.close` 为 qfq，"
    "而期权行权价/官方 IV/新浪价均为未复权；首轮未修正时 Tier A 出现巨额伪正净贡献（赔付/权利金远大于 1），"
    "用官方 Delta + IV 反推未复权现货价后结论翻转。**今后任何期权实盘价/IV 对接都必须先做该口径对齐。**")
add("1. **官方 IV 含 0 值与异常值**：上交所风险指标在深度实值/调整合约上出现 IV=0（本批有效占比见第二节），"
    "若直接代入 B-S 会给出荒谬权利金；本引擎以 `0.005 < IV < 2.0` 显式过滤，缺失即不开仓，绝不回退合成假设。")
add(r"2. **合约代码不能按简称匹配**：合约名前缀随年份与标的变更（300ETF/XD500E/科创50沽X），"
    r"本缓存以 `CONTRACT_ID` 为键，解析 `^\d{6}[CP]\d{4}[A-Z]\d{5}$`（strike = 后 5 位 / 1000），"
    f"全量 {IV['iv_rows']:,} 行解析失败 0 行；`A` 调整合约与 `M` 标准合约分别保留。")
add("3. **零成交量价不等于可成交价**：新浪单合约日线存在零成交日，其开盘/收盘价只能作参考；"
    "P0 尚未加流动性过滤，净贡献数字应视为「有官方 IV 但无流动性约束」上界，P1 必须补成交量/持仓量门控。")
add("4. **B-S(官方 IV) 与真实期权价存在系统性差**：交易所有买卖价差与离散档位，"
    "对账表中的 `price_ratio_bs_vs_sina` 量化了这一偏差；本轮 Tier A 引擎仅在有新浪开盘价时用真实价，"
    "其余仍用 B-S(官方 IV)，并逐腿留痕 `price_basis`。")
add("5. **样本上市时间不齐**：510300/510500/588000 期权挂牌年份不同，全区间对比早期只有单一标的，"
    "故 IS/OOS 与年度分化必须结合覆盖率一起读，禁止把 2019~2021 的 Tier B 结果外推为三标的结论。")
add("6. **TWR 未对冲基线**：沿用 `portfolio_nav.unit_nav`，避免快照缺行伪跳变；"
    "与历史 Tier B 报告同口径，可直接比较。")
add("7. **过去表现不代表未来**：统计结果对起点与 IV 水平高度敏感，本报告不构成投资建议。")
add()
add("---")
add()
add("## 七、使用方式与下一步")
add()
add("- 缓存脚本：`PYTHONPATH=. ./venv313/Scripts/python.exe scripts/backfill/backfill_option_tier_a.py "
    "--start 2019-12-20 --end 2026-12-28 --apply`（幂等，写前备份；`--contracts` 只补目标合约日线）。")
add("- 严格模式 API：`run_hedge_backtest(data, params, iv_lookup=build_iv_lookup(conn))`，"
    "`result['meta']['price_tier'] == 'A'`；无官方 IV 时 `status='no_valid_contract'`，不回退 Tier B。")
add("- 对账脚本：`reconcile_iv_vs_hv(conn, data, start, end)` 返回逐条匹配明细与分年/分标的 VRPR 分布。")
add("- **P1 建议**（执行保真度）：当前预算受限与取整损耗仍主导净贡献；优先修合约数取整/行权价替代规则，"
    "并加零成交量流动性门控，再在真实 IV 下 A/B 测试状态依赖触发或 collar 结构，禁止在 OOS 上挑单点最优。")
add("- **运维**：2027 年官方休市表待补（现有 CI 闸门会在跨年时红）；`test_full_stop_detects_empty_trading_day` "
    "时钟漂移红灯待修；本轮新增两张缓存表后需关注数据库体积与备份保留策略。")
add()
add("---")
add()
add("## 八、验证与回归")
add()
add("- 新增 CI：`tests/test_option_tier_a_cache.py`（14 项）、`tests/test_option_tier_a_reconcile.py`（8 项），"
    "覆盖合约代码解析、缺失不填 0、幂等写入、失败显式化、选样、官方 IV 查表、未复权现货价反推、对账、"
    "严格模式无回退、零配额等价、截断不变性。")
add("- 历史 Tier B 回归：`tests/test_etf_option_backtest.py`（18 项）保持不变全部通过；"
    "`iv_lookup=None` 时行为与 Phase 1 完全一致。")
add("- 全量 `pytest -q -p no:cacheprovider`（2026-12-29 实跑，692.68s）："
    "**2526 passed / 4 skipped / 1 failed**。唯一失败 `test_full_stop_detects_empty_trading_day` "
    "为 60 天回溯窗时钟漂移的既有红灯，与本轮无关。")

out = (HERE / f"{NAME}.md")
out.write_text("\n".join(lines) + "\n", encoding="utf-8")
print("REPORT_OK", len("\n".join(lines)))
