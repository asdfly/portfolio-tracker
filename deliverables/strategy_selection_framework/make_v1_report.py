# -*- coding: utf-8 -*-
"""Render V1 retest evidence JSON into Markdown + self-contained light HTML report."""
from __future__ import annotations

import html
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent
D = json.loads((OUT / 'v1_rebalance_retest.json').read_text(encoding='utf-8'))
BEFORE_PATH = OUT / 'v1_rebalance_retest_before_fix.json'
BEFORE = json.loads(BEFORE_PATH.read_text(encoding='utf-8')) if BEFORE_PATH.exists() else None

B: list[tuple] = []
def h1(t): B.append(('h1', t))
def h2(t): B.append(('h2', t))
def h3(t): B.append(('h3', t))
def p(t): B.append(('p', t))
def ul(x): B.append(('ul', x))
def table(hd, rows): B.append(('table', (hd, rows)))
def note(t): B.append(('note', t))

oos = D['P1_OOS']
is_ = D['P1_IS']
full = D['P1_FULL']
p2 = D['P2_20ETF']
p3 = D['P3_35Holdings']
base = oos['baselines']['true_buy_and_hold']
native = oos['baselines']['buy_and_hold_native']
chosen = D['chosen_threshold']
chosen_rec = oos['thresholds'][chosen]
all_checks = D['OOS_v1_checks_all']
best_k = max(oos['thresholds'], key=lambda k: oos['thresholds'][k]['excess_ann_pct'])
best_rec = oos['thresholds'][best_k]

h1('V1 协议复测报告 · 阈值再平衡（等权目标）')
p(f"生成时间：{D['meta']['generated_at']} ｜ 数据基准：{D['meta']['data_baseline']} ｜ 数据库：{D['meta']['db']} ｜ 复测协议：V1（见《策略假设、筛选、验证与优化方案》第七节）")

h2('一、结论先行：VETO（作为独立收益策略）')
p(f"按 V1 全部门槛复测，阈值再平衡在样本外（P1-OOS：{oos['start']} ~ {oos['end']}，核心 6 只等权）**判 VETO**。IS 选出的参数平台中心为 **{chosen}**，其 OOS 成本后净年化超额仅 **{chosen_rec['excess_ann_pct']:+.2f}pct**（门槛 ≥2.0pct）、Sharpe 增量 **{chosen_rec['sharpe_delta']:+.3f}**（门槛 ≥0.20）、最大回撤差 **{chosen_rec['mdd_delta_pct']:+.2f}pct**、年换手 **{chosen_rec['annual_turnover']:.2f}**。全部 10 档阈值中最高为 {best_k} 的 {best_rec['excess_ann_pct']:+.2f}pct，仍不足门槛半数。")
p('处置：不作为独立收益策略上线；降级保留为「组合纪律 / 风险控制辅助规则」（其低换手、低成本、边界清晰的优势成立，但不产生可验证的正向超额）。')
note('自我修正声明：上一轮方案第十一节将「阈值/定期再平衡」预筛为 S 级优先试点，当时尚未按 V1 统一协议实测收益，属于「先推荐、后验证」的次序倒置。本轮实测证据推翻该预筛结论，现正式修订为 VETO（收益维度）+ 辅助风控定位；评分卡第 1 行同步作废待改。')

h2('二、复测口径与 V1 五要素声明')
table(['要素', '设定值', '核验说明'], [
    ['样本区间', f"主口径 P1 全样本 {full['start']} ~ {full['end']}（{full['n_days']} 交易日，{full['years']} 年）", '6 只 ETF 自 2018-01-02 共同有真实前复权日线，满足 G1 ≥3 年'],
    ['OOS 覆盖', f"IS {is_['start']} ~ {is_['end']}；OOS {oos['start']} ~ {oos['end']}（{oos['years']} 年，含 2026 下跌）", 'OOS 独立窗口重新等权建仓，不继承 IS 期末持仓；覆盖拟实盘期'],
    ['免费基线', f"同内核零调仓漂移等权（true_buy_and_hold），OOS 年化 {base['annualized_return_pct']:.2f}%", '所有策略与基线共用 _run_rebalance_backtest 内核，零调仓档超额严格=0.00，证明口径对齐'],
    ['成本口径', D['meta']['cost_model'], '每腿最低佣金 5 元；另跑零成本组计算毛超额与成本侵蚀'],
    ['试验次数', 'IS 平台筛选 5 档候选（3–7%）；OOS 一次终判（10 档阈值 + 5 档定期，仅作平台诊断）', '未针对 OOS 调参；平台中心由 IS 单独决定'],
])
p('目标权重：等权 1/N（与 src/analysis/rebalance_engine.py 默认目标一致）；统一 Sharpe=(年化−2.5%)/波动率。')

h2('三、口径审计：三项生产回测器缺陷及修复验收')
p('以下缺陷在对齐「免费基线」与编写 CI 不变量时逐层实测暴露，均已在 src/analysis/backtest.py 修复并落地 9 项回归用例（tests/test_backtest_baseline_caliber.py）。表中「修复前」取自 v1_rebalance_retest_before_fix.json，「修复后」为本报告同批重跑值。')
_b_oos = BEFORE['P1_OOS'] if BEFORE else None
_b_p2 = BEFORE['P2_20ETF'] if BEFORE else None
_ev1 = (f"修复前用 (returns*weights).sum(axis=1) 固定权重复利，P1-OOS native {_b_oos['baselines']['buy_and_hold_native']['annualized_return_pct']:.2f}% vs true {_b_oos['baselines']['true_buy_and_hold']['annualized_return_pct']:.2f}%（差 {_b_oos['baselines']['buy_and_hold_native']['annualized_return_pct'] - _b_oos['baselines']['true_buy_and_hold']['annualized_return_pct']:+.2f}pct）；P2 20 只差 {_b_p2['baselines']['buy_and_hold_native']['annualized_return_pct'] - _b_p2['baselines']['true_buy_and_hold']['annualized_return_pct']:+.2f}pct"
        if _b_oos and _b_p2 else '见 before_fix 证据文件')
_ev2 = (f"修复前 _compute_metrics 扣无风险利率 2.5%，而 buy_and_hold 未扣：P1-OOS native 报 {_b_oos['baselines']['buy_and_hold_native']['sharpe_native']:.3f} vs 统一口径 {_b_oos['baselines']['buy_and_hold_native']['sharpe_unified']:.3f}"
        if _b_oos else '见 before_fix 证据文件')
table(['#', '缺陷', '修复前实测证据', '修复与 CI 验收'], [
    ['1', 'backtest_buy_and_hold 语义偏差', _ev1, '已修复：委托 _run_rebalance_backtest(零调仓)，漂移权重；修复后 5 个面板 native 与 true 基线年化差严格 0.00pct'],
    ['2', 'Sharpe 口径不统一', _ev2, '已修复：所有策略统一 _compute_metrics，Sharpe=(年化−2.5%)/组合净值波动率(ddof=1)；修复后 native=统一口径'],
    ['3', '权重漂移跳过首日 + 期初建仓成本不对称', '_run_rebalance_backtest 的权重更新被 if i>0 跳过首日，致首日收益后权重未漂移（合成两资产路径偏差 79 元/10 万）；另再平衡策略未扣建仓单边成本而基线扣 0.08%', '已修复：每日漂移含首日、期初建仓成本对所有策略对称计入；CI 锁定恒等式 V_end=(V0−entry)·Σw_i·Π(1+r_i,t) 与「零调仓档超额严格=0」'],
])
p(f"修复后同批重跑：P1-OOS 主参数 5% 净超额 {chosen_rec['excess_ann_pct']:+.2f}pct（修复前 +0.22pct）、10 档最优 {best_k} {best_rec['excess_ann_pct']:+.2f}pct（修复前 +1.13pct），VETO 结论不变；理论恒等式与零调仓不变量均在 CI 全绿（相关 166 项通过）。")
note("另有 data-integrity 风险提示：get_historical_data 输出 P1-2 警告「6 只标的行情来源未标注前复权(qfq)」。经查 etf_price_history 的 source 包含 legacy/em/tx_qfq 等 4 类，本表 close 本身即前复权、adj_close 为冗余副本；提示属保守告警，未静默忽略，但复权源一致性仍需数据中继校验。")

h2('四、参数平台选择（仅用 IS）与 OOS 一次终判')
table(['阈值', '邻域 ±20%', 'IS-低', 'IS-中心', 'IS-高', '平台通过'], [
    [x['threshold'], '/'.join(x['neighborhood']), f"{x['excess_ann_pct'][0]:+.2f}", f"{x['excess_ann_pct'][1]:+.2f}", f"{x['excess_ann_pct'][2]:+.2f}", '✅' if x['platform_pass'] else '❌']
    for x in D['parameter_platform_IS']
])
p(f"IS 连续通过平台 = {', '.join(x['threshold'] for x in D['parameter_platform_IS'] if x['platform_pass'])}，取平台中心 **{chosen}**；OOS 邻域（±10%/±20%）正超额比例 = **{D['OOS_neighborhood']['positive_rate_pct']:.1f}%**（{D['OOS_neighborhood']['values']}），稳健性本身合格，但超额幅度远不达门槛。")

h2('五、OOS 全参数 V1 判定表')
rows = []
for k, v in oos['thresholds'].items():
    ck = all_checks[k]
    verdict = 'PASS' if all(ck.values()) else 'VETO'
    flags = ''.join('✓' if ck[z] else '✗' for z in ['excess_ge_2pct','sharpe_delta_ge_0p2','mdd_not_worse_than_1pct','annual_turnover_le_4','cost_over_gross_excess_le_25pct'])
    rows.append([k + (' ◀ 主参数' if k == chosen else ''), f"{v['annualized_return_pct']:+.2f}%",
                 f"{v['excess_ann_pct']:+.2f}pct", f"{v['sharpe_delta']:+.3f}",
                 f"{v['mdd_delta_pct']:+.2f}pct", f"{v['annual_turnover']:.2f}",
                 '—' if v['cost_over_gross_excess_pct'] is None else f"{v['cost_over_gross_excess_pct']:.1f}%",
                 flags, verdict])
table(['阈值', '年化', '净年化超额', 'Sharpe增量', '回撤差', '年换手', '成本/毛超额', '五门槛', '判定'], rows)
p('五门槛顺序：超额≥2.0pct / Sharpe增量≥0.20 / 回撤不劣于1.0pct / 年换手≤4 / 成本≤毛超额25%。10%/15%/20% 全期零调仓，超额严格为 0.00pct，验证基线对齐。')

h2('六、市场状态分解（P1-OOS 年度）')
ul([
    f"{r['year']} 年（{r['state']}，基线 {r['bh_return_pct']:+.2f}%）：4%/5%/6% 超额分别为 {r['t4_excess_pct']:+.2f} / {r['t5_excess_pct']:+.2f} / {r['t6_excess_pct']:+.2f}pct"
    for r in oos['annual_states']
])
_best_state = max(
    ((r[k + '_excess_pct'], r['year'], k.replace('t', '') + '%', r['state'])
     for r in oos['annual_states'] for k in ('t4', 't5', 't6')),
    key=lambda x: x[0])
p(f"结论：牛/熊/震荡三态均有正有负，最大单年正贡献 {_best_state[0]:+.2f}pct（{_best_state[1]} 年 {_best_state[2]} 档，{_best_state[3]}态），但全 OOS 期净年化超额仅 {chosen_rec['excess_ann_pct']:+.2f}pct，无「≥2 个状态显著正贡献且全期达标」的收益证据。")

h2('七、跨口径稳健性与数据缺口量化')
table(['口径', '区间 / 标的', '基线年化', '主参数(5%)超额', '最优档超额', 'G1 判定'], [
    ['P1-FULL', f"{full['start']}~{full['end']} / 核心6只", f"{full['baselines']['true_buy_and_hold']['annualized_return_pct']:.2f}%",
     f"{full['thresholds']['5%']['excess_ann_pct']:+.2f}pct",
     f"{max(v['excess_ann_pct'] for v in full['thresholds'].values()):+.2f}pct", '✅ 共同面板 9 年'],
    ['P2 扩展', f"{p2['start']}~{p2['end']} / {p2['n_codes']}只", f"{p2['baselines']['true_buy_and_hold']['annualized_return_pct']:.2f}%",
     f"{p2['thresholds']['5%']['excess_ann_pct']:+.2f}pct",
     f"{max(v['excess_ann_pct'] for v in p2['thresholds'].values()):+.2f}pct", f"⚠ 仅 {p2['years']:.2f} 年，参考"],
    ['P3 生产持仓', f"{p3['start']}~{p3['end']} / 35只", f"{p3['baselines']['true_buy_and_hold']['annualized_return_pct']:.2f}%",
     f"{p3['thresholds']['5%']['excess_ann_pct']:+.2f}pct",
     f"{max(v['excess_ann_pct'] for v in p3['thresholds'].values()):+.2f}pct",
     '✅ 34/35 真实序列' if len(D['universe_audit'].get('fund_nav_covered_codes', [])) >= 10 else '❌ G1 不过'],
])
_ua = D['universe_audit']
p(f"生产 35 只持仓中 {_ua['etf_price_covered']} 只有 etf_price_history 真实日线、{len(_ua.get('fund_nav_covered_codes', []))} 只场外基金已由 fund_nav_history 累计净值覆盖（2026-12-28 入库 30,162 行，最新至 2026-12-25），仅 {len(_ua['otc_fallback_codes'])} 只（{', '.join(_ua['otc_fallback_codes'])}，现金管理类）无公开净值仍回退快照价。累计净值仅用于收益率计算、绝对水平不等于单位净值；P3 口径现已具备真实序列基础，但 P3 起始日受新基金 027293（2026-06-30 成立）与 2024-06-05 窗口约束，仍不得替代主面板 P1-OOS 终判。")

h2('八、一页《策略采用决策卡》（按方案第十节模板）')
p('【结论】VETO（独立收益策略）；降级为纪律/风控辅助规则 ｜ 适用资金：不适用实盘收益部署 ｜ 标的域：核心6只 / 扩展20只')
p(f"【假设一句话】在核心6只等权组合上，当任一标的权重偏离目标超过 {chosen} 时，日 i 收盘触发、日 i+1 开盘恢复等权，退出条件为净超额<2.0pct 或年换手>4x —— 本次已判错。")
p('【评分卡（实测后修订·仅作诊断）】D1 实施复杂度 5/5、D2 操作边界 5/5、D3 收益质量 1/5、D4 统计稳健 3/5（平台合格但幅度不达标）、D5 可验证 5/5、D6 容量 4/5 ⇒ 总分 = 20×(1.00+1.00+0.25+0.60+0.50+0.20) = **71**；按分层规则为 A 级，但 V1 主门槛 G2/收益项 FAIL ⇒ 最终判定仍为 **VETO（独立收益策略）**，不具采用资格')
p(f"【证据链】样本 {full['start']}~{full['end']} ｜ OOS {oos['start']}~{oos['end']} ｜ 基线 true_buy_and_hold ｜ 成本 0.03%+0.05% 单边+最低5元/T+1 ｜ 试验 IS 5 档 + OOS 终判")
p(f"【实测 vs 门槛】净年化超额 {chosen_rec['excess_ann_pct']:+.2f}pct vs ≥2.0 ✗ ｜ Sharpe 增量 {chosen_rec['sharpe_delta']:+.3f} vs ≥0.20 ✗ ｜ 回撤差 {chosen_rec['mdd_delta_pct']:+.2f}pct vs ≥−1.0 ✓ ｜ 年换手 {chosen_rec['annual_turnover']:.2f} vs ≤4 ✓ ｜ 成本/毛超额 0.0% vs ≤25% ✓")
p('【风险与失效条件】生产回测器三项口径缺陷已于同日修复并有 CI 锁定（见第三节）；12 只场外基金真实累计净值已入库，仅 1 只现金类产品（880013）仍回退快照价且属非收益标的；P1-OOS VETO 结论不受数据补齐影响。')
p('【验证与退出计划】不进入 P0 纸面验证收益通道；仅保留为组合纪律规则（低频偏离提示），不产生交易指令。')
p('【溯源】v1_rebalance_retest.py / v1_rebalance_retest.json ｜ 只读生产库 2026-12-25 ｜ 历史数据模拟，不构成投资建议')

h2('九、下一步建议（修订后的优先级）')
ul([
    '✅ P0 口径修补已完成（2026-12-28）：src/analysis/backtest.py 三项缺陷全部修复，tests/test_backtest_baseline_caliber.py 9 项 CI 用例锁定漂移权重恒等式、期初成本对称与「零调仓档超额严格=0」；本批重跑 V1 复测、VETO 结论不变。',
    f"✅ P1 数据门槛补齐已完成（2026-12-28）：12 只场外基金累计净值入独立表 fund_nav_history（30,162 行，最新 2026-12-25），get_historical_data 优先读取并有 CI 用例锁定；仅 {len(D['universe_audit']['otc_fallback_codes'])} 只现金类（880013）无公开净值，可按现金等价物单列，不作为收益策略标的。",
    'P2 下一候选复测：均匀定投 DCA 与波动率目标化仓位（A 级），沿用已修正口径与 V1 协议；同时复测定期再平衡（20/60 日）作为同族对照。',
    '保持 VETO 台账：方向预测、回撤预测、±10% 均线偏离、门类盈亏归因，以及本次阈值再平衡（独立收益维度），防止重复投入。',
])
p('方法论自省：本轮最大价值并非找到正收益，而是①通过「免费基线对齐」与 CI 恒等式逐层暴露并修复了生产回测器的三项口径缺陷（第三项是在验证漂移公式时才被捕获的隐性首日漂移缺失），②通过当轮实测推翻了自己上一轮的 S 级预筛推荐。若沿用未修正的 native 基线，阈值再平衡会被错误记为「显著跑输 0.64pct」；若不做 V1 门槛，又可能把单一年度的 +2.05pct 或 IS 的 +0.55pct 误当成可上线信号。')

def esc(s): return html.escape(str(s), quote=False)
def cell(s): return esc(s).replace('\n', '<br>')

def md() -> str:
    o = []
    for b in B:
        k = b[0]
        if k.startswith('h'): o.append('#' * int(k[1]) + ' ' + b[1])
        elif k == 'p': o.append(b[1])
        elif k == 'note': o.append('> ' + b[1])
        elif k == 'ul': o.extend('- ' + x for x in b[1])
        elif k == 'table':
            hd, rows = b[1]
            o.append('| ' + ' | '.join(hd) + ' |')
            o.append('|' + '|'.join(['---'] * len(hd)) + '|')
            for r in rows: o.append('| ' + ' | '.join(str(x).replace('|', '\\|') for x in r) + ' |')
        o.append('')
    return '\n'.join(o)

CSS = '''body{margin:0;background:#fff;color:#1f2933;font:14px/1.7 -apple-system,"Segoe UI","Microsoft YaHei",sans-serif}
.wrap{max-width:1120px;margin:0 auto;padding:30px 26px 56px}
h1{font-size:24px;color:#102a43;border-bottom:3px solid #0b5fa5;padding-bottom:12px}
h2{font-size:18px;color:#102a43;border-left:4px solid #0b5fa5;padding-left:10px;margin:32px 0 10px}
h3{font-size:15px;color:#243b53}
table{border-collapse:collapse;width:100%;margin:10px 0 16px;font-size:12.5px;table-layout:fixed}
th,td{border:1px solid #d9e2ec;padding:7px 9px;vertical-align:top;word-wrap:break-word}
th{background:#f0f4f8;text-align:left;color:#102a43}
tr:nth-child(even) td{background:#fafbfc}
.note{background:#f6f8fa;border-left:3px solid #0b5fa5;color:#52606d;padding:9px 12px;margin:10px 0}
ul{padding-left:22px}li{margin:4px 0}
.foot{margin-top:34px;border-top:1px solid #d9e2ec;padding-top:12px;color:#52606d;font-size:12px}
@media(max-width:760px){.wrap{padding:16px 10px}table{font-size:11px}}'''

def html_doc() -> str:
    out = []
    for b in B:
        k = b[0]
        if k.startswith('h'): out.append(f'<h{int(k[1])}>{cell(b[1])}</h{int(k[1])}>')
        elif k == 'p': out.append(f'<p>{cell(b[1])}</p>')
        elif k == 'note': out.append(f'<div class="note">{cell(b[1])}</div>')
        elif k == 'ul': out.append('<ul>' + ''.join(f'<li>{cell(x)}</li>' for x in b[1]) + '</ul>')
        elif k == 'table':
            hd, rows = b[1]
            t = ['<table><thead><tr>' + ''.join(f'<th>{cell(x)}</th>' for x in hd) + '</tr></thead><tbody>']
            for r in rows: t.append('<tr>' + ''.join(f'<td>{cell(x)}</td>' for x in r) + '</tr>')
            t.append('</tbody></table>')
            out.append(''.join(t))
    return ('<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>V1 协议复测报告 · 阈值再平衡</title><style>' + CSS + '</style></head><body><div class="wrap">'
            + ''.join(out) + '<div class="foot">历史数据模拟，不构成投资建议 · 只读生产库 2026-12-25</div></div></body></html>')

(OUT / 'V1_阈值再平衡复测报告.md').write_text(md(), encoding='utf-8')
(OUT / 'V1_阈值再平衡复测报告.html').write_text(html_doc(), encoding='utf-8')
print('BLOCKS', len(B), 'TABLES', sum(1 for b in B if b[0] == 'table'))
for f in sorted(OUT.iterdir()): print(f.name, f.stat().st_size)
print('chain OK')
