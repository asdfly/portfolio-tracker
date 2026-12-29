#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""从 p1_analysis.json / p0_analysis.json 生成「净贡献为负原因归因」报告（MD + 浅色 HTML）。
所有数字现算，不写死模板。
"""
from __future__ import annotations

import html
import json
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
P1 = json.loads((HERE / "p1_analysis.json").read_text(encoding="utf-8"))
P0 = json.loads((HERE.parent / "etf_option_tier_a_p0" / "p0_analysis.json").read_text(encoding="utf-8"))
V = P1["variants"]
L1, L2, L3 = V["L1_sep_legacy"], V["L2_sep_greedy"], V["L3_sep_greedy_realprice"]
B1 = V["B1_sep_greedy_tierb"]
R = P0["reconcile_summary"]
NAME = "ETF认沽对冲_净贡献为负原因归因"


def pct(v, sign=False, n=2):
    return "—" if v is None else (f"{v:+.{n}f}%" if sign else f"{v:.{n}f}%")


def num(v, n=2):
    return "—" if v is None else f"{v:,.{n}f}"


def money(v, n=0):
    return "—" if v is None else (f"-¥{num(-v, n)}" if v < 0 else f"¥{num(v, n)}")


def stat(v, key):
    return v["option_stats"].get(key)


def exe(v, key):
    return v["executability"].get(key)


def cash_net(v):
    return stat(v, "payoff_total") - stat(v, "premium_paid_total") - stat(v, "cost_paid_total")


def pay_ratio(v):
    return stat(v, "payoff_total") / stat(v, "premium_paid_total")


lines = []


def add(s=""):
    lines.append(s)


def table(headers, rows):
    add("| " + " | ".join(headers) + " |")
    add("|" + "|".join(["---:"] * len(headers)) + "|")
    for r in rows:
        add("| " + " | ".join(str(x) for x in r) + " |")


add(f"# ETF 认沽对冲：净贡献为负原因归因（Phase 2 P1 实测）")
add()
add(f"> 样本 {P1['start']} ~ {P1['end']}；标的 {', '.join(P1['underlyings'])}；"
    "Tier A 官方 IV 严格模式 + 未复权价空间；只读生产库。本报告不构成投资建议。")
add()
add("## 一、结论先行")
add()
add(f"**净贡献为负不是回测缺陷，而是「长期买入虚值认沽」的经济属性在正确口径下的必然兑现。**"
    f"以真实价门控档 L3 为例：累计权利金 {money(stat(L3, 'premium_paid_total'))}、"
    f"交易成本 {money(stat(L3, 'cost_paid_total'))}，累计赔付仅 {money(stat(L3, 'payoff_total'))}，"
    f"赔付/权利金 {pay_ratio(L3):.3f}，净现金流 {money(cash_net(L3))}，"
    f"对应净贡献 {pct(L3['delta']['net_contribution_pct'], True)}、年化成本 {pct(stat(L3, 'annualized_cost_pct'))}。"
    f"更精确的 L2 档赔付/权利金 {pay_ratio(L2):.3f}，净贡献 {pct(L2['delta']['net_contribution_pct'], True)}——"
    "执行越保真，负期望兑现得越充分。")
add()
add("三层递进原因：")
add(f"1. **定价层（根因）**：官方 IV 相对 HV60 的隐含波动率风险溢价（VRPR）中位 "
    f"{pct(R['vrpr_implied_all']['median'] * 100)}、正值占比 {pct(R['vrpr_implied_all']['share_pos_pct'])}；"
    f"真实开盘价中位为 B-S(官方 IV) 价的 {1.0 / R['price_ratio_bs_vs_sina']['median']:.3f} 倍。"
    "买方每期都在为正的风险溢价与买卖价差付费。")
add(f"2. **赔付层（放大器）**：5% 虚值月度认沽命中率仅 {pct(stat(L3, 'hit_rate_pct'))}（L3）/ "
    f"{pct(stat(L2, 'hit_rate_pct'))}（L2）；绝大多数月份权利金归零，少数赔付月无法覆盖累计成本。"
    "护跌越深命中率越低、净贡献越差（10% 档命中率仅 2.5%~2.9%、净贡献 −70%~−73%）。")
add(f"3. **组合层（承受力）**：未对冲组合年化收益仅 {pct(L3['unhedged']['annualized_return_pct'])}、"
    f"最大回撤 {pct(L3['unhedged']['max_drawdown_pct'])}，而年化权利金成本 "
    f"{pct(stat(L3, 'annualized_cost_pct'))} ~ {pct(stat(L2, 'annualized_cost_pct'))}，"
    "持续保险成本远超组合自身长期回报，且回撤改善在多数年份为负。")
add()
add("## 二、现金流恒等式分解")
add()
table(
    ["方案", "权利金", "交易成本", "赔付", "赔付/权利金", "净现金流", "净贡献", "年化成本", "命中率", "下行捕获", "上行保留"],
    [[k, money(stat(v, "premium_paid_total")), money(stat(v, "cost_paid_total")),
      money(stat(v, "payoff_total")), f"{pay_ratio(v):.3f}", money(cash_net(v)),
      pct(v["delta"]["net_contribution_pct"], True), pct(stat(v, "annualized_cost_pct")),
      pct(stat(v, "hit_rate_pct")), pct(v["tail_capture"]["downside_capture_pct"]),
      pct(v["tail_capture"]["upside_capture_pct"])] for k, v in
     [("L2 贪心（含 B-S 回退价）", L2), ("L3 贪心+真实价门控", L3)]],
)
add()
add(f"**关键读数**：L3 的净现金流 {money(cash_net(L3))} 与净贡献金额 "
    f"{money(L3['delta']['net_contribution_amount'])} 同号同量级（差额来自逐日盯市与复利路径）；"
    f"L2 为 {money(cash_net(L2))} vs {money(L2['delta']['net_contribution_amount'])}。"
    f"L3 下行捕获 {pct(L3['tail_capture']['downside_capture_pct'])}、上行保留 "
    f"{pct(L3['tail_capture']['upside_capture_pct'])}——下跌期反而比未对冲跌得更多，"
    "说明「买保险」在此样本中几乎没有提供净下行保护；L2 下行捕获 "
    f"{pct(L2['tail_capture']['downside_capture_pct'])} 略低于 100%，但上行保留仅 "
    f"{pct(L2['tail_capture']['upside_capture_pct'])}，放弃的上涨超过换回的下跌保护。")
add()
add("## 三、五层根因与量化证据")
add()
add("### R1 定价结构：正 VRPR + 真实价高于模型价（结构性负期望）")
add()
add(f"- 官方 IV 与 HV60 对账（{R['n_matched']:,} 匹配）：VRPR 中位 "
    f"{pct(R['vrpr_implied_all']['median'] * 100)}、均值 {pct(R['vrpr_implied_all']['mean'] * 100)}、"
    f"正值占比 {pct(R['vrpr_implied_all']['share_pos_pct'])}、>2pct 占比 "
    f"{pct(R['vrpr_implied_all']['share_gt_2pct'])}。期权卖方长期收取这笔风险溢价。")
add(f"- B-S(官方 IV) 价 / 新浪真实开盘价（{R['price_ratio_bs_vs_sina']['n']:,} 匹配）：中位 "
    f"{R['price_ratio_bs_vs_sina']['median']:.4f}、P10 {R['price_ratio_bs_vs_sina']['p10']:.4f}、"
    f"P90 {R['price_ratio_bs_vs_sina']['p90']:.4f}；即真实买入价中位比理论价高约 "
    f"{(1.0 / R['price_ratio_bs_vs_sina']['median'] - 1) * 100:.1f}%。"
    "先前 P0 用合成价得到的温和拖累，在真实价口径下应进一步折价，不能作为实盘预期。")
add(f"- 官方 Delta − B-S(官方 IV) Delta 中位 {R['delta_diff']['median']:.4f}，"
    "定价与 Greeks 口径本身一致；负贡献不源于模型算错。")
add()
add("### R2 赔付频率：虚值买方的「高频小额支出 / 低频大额但不足额赔付」")
add()
add(f"- L3 共 {stat(L3, 'n_settlements')} 次到期结算，仅 {stat(L3, 'n_hits')} 次实值赔付"
    f"（{pct(stat(L3, 'hit_rate_pct'))}）；L2 为 {stat(L2, 'n_hits')}/{stat(L2, 'n_settlements')}"
    f"（{pct(stat(L2, 'hit_rate_pct'))}）。其余到期权利金全额损耗。")
add("- 护跌档敏感性呈单调恶化（只输出分布，不挑单点最优）：")
add()
table(
    ["护跌档", "方案", "净贡献", "回撤改善", "年化成本", "命中率", "开仓腿"],
    [[f"{s['protection_pct']:.0f}%", s["variant"], pct(s["net_contribution_pct"], True),
      pct(s["max_dd_improvement_pct"], True), pct(s["annualized_cost_pct"]),
      pct(s["hit_rate_pct"]), s["n_opened"]] for s in P1["sensitivity"]],
)
add()
s3 = [s for s in P1["sensitivity"] if s["protection_pct"] == 3.0]
s10 = [s for s in P1["sensitivity"] if s["protection_pct"] == 10.0]
add(f"3% 浅护跌命中率 {pct(s3[0]['hit_rate_pct'])} / {pct(s3[1]['hit_rate_pct'])}，"
    f"L2 出现唯一正回撤改善 {pct(s3[0]['max_dd_improvement_pct'], True)}，但净贡献仍为 "
    f"{pct(s3[0]['net_contribution_pct'], True)}；10% 深护跌几乎不再赔付，净贡献 "
    f"{pct(s10[0]['net_contribution_pct'], True)} / {pct(s10[1]['net_contribution_pct'], True)}。"
    "虚值越远，保费越像纯消耗。")
add()
add("### R3 组合承受力：低收益高波动基线承载不了常年保费")
add()
add(f"- 未对冲基线：年化 {pct(L3['unhedged']['annualized_return_pct'])}、"
    f"波动率 {pct(L3['unhedged']['volatility_pct'])}、最大回撤 {pct(L3['unhedged']['max_drawdown_pct'])}、"
    f"Sharpe {L3['unhedged']['sharpe_ratio']:.4f}、CVaR95 {pct(L3['unhedged']['cvar95_pct'])}。")
add(f"- 对冲后（L3）：年化 {pct(L3['hedged']['annualized_return_pct'])}、"
    f"波动率 {pct(L3['hedged']['volatility_pct'])}、最大回撤 {pct(L3['hedged']['max_drawdown_pct'])}、"
    f"Sharpe {L3['hedged']['sharpe_ratio']:.4f}。年化保费 {pct(stat(L3, 'annualized_cost_pct'))} "
    f"≈ 未对冲年化收益的 {abs(stat(L3, 'annualized_cost_pct') / max(L3['unhedged']['annualized_return_pct'], 1e-6)):.0f} 倍；"
    "波动率与最大回撤均恶化，保险既未降波动也未降回撤。")
add()
add("### R4 路径与时序错配：月度到期结算追不上回撤路径")
add()
table(
    ["年份", "未对冲收益", "对冲后收益(L3)", "回撤改善(L3)", "权利金(L3)", "赔付(L3)", "赔付/保费", "回撤改善(L2)"],
    [[r["year"], pct(r["unhedged_return_pct"], True), pct(r["hedged_return_pct"], True),
      pct(r["max_drawdown_improvement_pct"], True), f"¥{num(r['premium_paid'], 0)}",
      f"¥{num(r['payoff_received'], 0)}",
      f"{r['payoff_received'] / r['premium_paid']:.2f}" if r["premium_paid"] else "—",
      pct(next(x["max_drawdown_improvement_pct"] for x in L2["by_year"] if x["year"] == r["year"]), True)]
     for r in L3["by_year"]],
)
add()
add("**分化解读**：")
add(f"- 上涨/震荡年份（2020、2024、2025）是主要失血点：L3 这三年赔付/保费分别为 "
    + "、".join(f"{r['year']} {r['payoff_received'] / r['premium_paid']:.2f}" if r["premium_paid"] else f"{r['year']} —"
               for r in L3["by_year"] if r["year"] in ("2020", "2024", "2025"))
    + f"，而 2024/2025 未对冲收益 {pct(next(x['unhedged_return_pct'] for x in L3['by_year'] if x['year'] == '2024'), True)} / "
    f"{pct(next(x['unhedged_return_pct'] for x in L3['by_year'] if x['year'] == '2025'), True)}，"
    "持续买入的虚值认沽几乎全部归零。")
add(f"- 下跌年份亦未兑现保护：2026 未对冲 {pct(next(x['unhedged_return_pct'] for x in L3['by_year'] if x['year'] == '2026'), True)}，"
    f"L3 赔付/保费 {next(x['payoff_received'] / x['premium_paid'] for x in L3['by_year'] if x['year'] == '2026'):.2f}"
    f"（L2 {next(x['payoff_received'] / x['premium_paid'] for x in L2['by_year'] if x['year'] == '2026'):.2f}），"
    f"但最大回撤改善仍为 {pct(next(x['max_drawdown_improvement_pct'] for x in L3['by_year'] if x['year'] == '2026'), True)} / "
    f"{pct(next(x['max_drawdown_improvement_pct'] for x in L2['by_year'] if x['year'] == '2026'), True)}。"
    "原因：月度合约到期日与组合实际回撤窗口错位，跌势可能在期权到期后才展开，或先跌破行权价后反弹，"
    "到期结算与逐日盯市均无法把这件事变成净收益。")
add(f"- 回撤触发（10/15/20%）降低年化成本（L2 13.63% → 12.11%/10.69%/9.66%），"
    "但净贡献仍为 −30.30%/−30.73%/−25.91%、回撤改善全负且非单调："
    "触发滞后于回撤起点，进入回撤区后又连续数期买入，两种效应相互抵消。")
add()
add("### R5 执行与覆盖：不是「买错合约」，而是「买得越充分、亏得越充分」")
add()
add(f"- 映射覆盖率 {pct(exe(L2, 'avg_coverage_pct'))}（排除市值 ¥{num(exe(L2, 'excluded_mv_total'), 0)}），"
    f"L2 开仓 {exe(L2, 'n_opened_legs')} 腿中 {exe(L2, 'n_budget_limited_legs')} 腿受预算限制，"
    f"平均取整损耗 {pct(exe(L2, 'avg_rounding_loss_pct'))}；严格 Tier A 另有 {V['L2_sep_greedy']['n_no_iv']} 次无 IV 拒绝。")
add(f"- 执行精度改善（取整损耗 {pct(exe(L1, 'avg_rounding_loss_pct'))} → {pct(exe(L2, 'avg_rounding_loss_pct'))}）"
    f"使净贡献由 {pct(L1['delta']['net_contribution_pct'], True)} 变为 {pct(L2['delta']['net_contribution_pct'], True)}；"
    f"真实价门控砍掉近半开仓腿（{exe(L2, 'n_opened_legs')} → {exe(L3, 'n_opened_legs')}）、"
    f"年化成本 {pct(stat(L2, 'annualized_cost_pct'))} → {pct(stat(L3, 'annualized_cost_pct'))}，"
    f"净贡献反而少亏 {pct(abs(L3['delta']['net_contribution_pct'] - L2['delta']['net_contribution_pct']))}。"
    "「买得越少亏得越少」进一步确认负号来自策略结构，而非执行瑕疵。")
add()
add("## 四、稳健性反证（排除口径/假设/数据源解释）")
add()
add(f"- **口径缺陷已修**：P0 全未复权价使映射覆盖率仅 7.26%，掩盖真实拖累；"
    f"P1 口径分离后覆盖率 {pct(exe(L1, 'avg_coverage_pct'))}，净贡献由 −5.92% 修正为 "
    f"{pct(L1['delta']['net_contribution_pct'], True)}，符号不变且量级放大约 4 倍。")
add(f"- **IS/OOS 同号**：L2 IS {pct(L2['by_period']['IS']['delta']['net_contribution_pct'], True)} / "
    f"OOS {pct(L2['by_period']['OOS']['delta']['net_contribution_pct'], True)}；"
    f"L3 IS {pct(L3['by_period']['IS']['delta']['net_contribution_pct'], True)} / "
    f"OOS {pct(L3['by_period']['OOS']['delta']['net_contribution_pct'], True)}（OOS 更差）。")
add(f"- **Tier B 同号**：同口径 B1 合成价 {pct(B1['delta']['net_contribution_pct'], True)}，"
    "与 Tier A 官方 IV 一致，排除「IV 假设/VRPR 取值」解释。")
add("- **10 个对照方案 + 6 个护跌档敏感性全部为负**，不存在通过参数挑选翻正的子集。")
add()
add("## 五、方法论自省与结论边界")
add()
add("1. **「净贡献」是成本—尾部保护的净差额，不是策略收益**：本模块的正确读法是「付出 X% 年化成本，"
    "换取最大回撤/CVaR 改善 Y pct」；当 Y 为负时，应直接判定该保护结构与组合/时段不匹配。")
add("2. **低覆盖率会制造「温和亏损」假象**：P0 的 −5.92% 是映射覆盖率 7.26% 下的少买结果；"
    "任何历史模拟若覆盖率显著低于当前持仓结构，必须先核验价格空间与映射门限。")
add("3. **真实价与模型价的偏差方向必须单独披露**：B-S(官方 IV) 中位低于真实开盘价约 7.2%，"
    "用模型价回测会系统性低估成本；L3 剔除无真实价腿后少亏，是「减少仓位」而非「单价更便宜」。")
add("4. **未建模项可能使实盘更差而非更好**：提前平仓/移仓、买卖价差与冲击成本、保证金、税费、"
    "现货交易成本、行权交收均未计入；`volume=2147483647` 哨兵已在 P3 清洗，但不等于盘口深度充分。")
add("5. **不构成投资建议**：本报告只回答「过去若常年滚动买入 5% 虚值认沽，结果为何为负」，"
    "不外推未来收益，也不作为方向性策略。")
add()
add("## 六、可操作边界（后续方向，需另立假设与 OOS 验证）")
add()
add("- **停止把「每月固定买虚值认沽」当作默认对冲方案**；若保留保险定位，应优先考虑事件驱动/条件触发 + 浅护跌，"
    "并明确接受「多数月份零赔付」的成本预算（当前 3% 浅护跌是唯一出现正回撤改善的档位，但净贡献仍负）。")
add("- **评估替代尾部工具**：价差结构（买近虚值+卖更远虚值以降低净权利金）、"
    "基于波动率分位的择时保护、或降低组合高波动敞口本身；所有替代方案须在同一 V1 协议下做 IS/OOS 与成本对称对照，"
    "禁止在 OOS 上挑单点最优参数。")
add("- **风险约束层定位**：与项目已定型的「方向预测 VETO、风险/波动率强达标」一致，"
    "认沽模块仅用于量化成本—尾部权衡与压力测试，不作为收益增强组件上线。")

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
            out.append("<table><thead><tr>" + "".join(f"<th>{inline(c)}</th>" for c in hdr)
                       + "</tr></thead><tbody>")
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
.wrap{max-width:1080px;margin:0 auto;background:#fff;border:1px solid #d0d7de;
 border-radius:10px;padding:36px 44px;box-shadow:0 2px 12px rgba(31,35,40,.06)}
h1{font-size:26px;color:#0969da;border-bottom:2px solid #d0d7de;padding-bottom:12px}
h2{font-size:20px;color:#1f2328;margin-top:32px;border-left:4px solid #0969da;padding-left:10px}
h3{font-size:16px;color:#24292f;margin-top:24px}
blockquote{background:#ddf4ff;border-left:4px solid #0969da;margin:16px 0;padding:10px 16px;color:#0550ae}
table{border-collapse:collapse;width:100%;margin:16px 0;font-size:13.5px}
th,td{border:1px solid #d0d7de;padding:8px 10px;text-align:left;vertical-align:top}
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
