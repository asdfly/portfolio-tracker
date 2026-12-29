# -*- coding: utf-8 -*-
"""Render V1 DCA retest JSON to Markdown + self-contained light HTML."""
import html
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent
D = json.loads((OUT / 'v1_dca_retest.json').read_text(encoding='utf-8'))
P = D['panels']
OOS = P['P1_OOS']['dca']
OOS_LS = P['P1_OOS']['lump_sum']
IS = P['P1_IS']['dca']
IS_LS = P['P1_IS']['lump_sum']
FULL = P['P1_FULL']['dca']
FULL_LS = P['P1_FULL']['lump_sum']

B = []
def h1(t): B.append(('h1', t))
def h2(t): B.append(('h2', t))
def p(t): B.append(('p', t))
def ul(x): B.append(('ul', x))
def table(hd, rows): B.append(('table', (hd, rows)))
def note(t): B.append(('note', t))

h1('V1 协议复测报告 · 均匀定投 DCA（A 级候选）')
p(f"生成时间：{D['meta']['generated_at']} ｜ 数据基准：{D['meta']['data_baseline']} ｜ 数据库：{D['meta']['db']} ｜ 协议：{D['meta']['protocol']}")

h2('一、结论先行：VETO（作为独立收益策略）')
p(f"月度均匀定投在 P1-OOS（{P['P1_OOS']['start']} ~ {P['P1_OOS']['end']}，核心 6 只等权，59 期，每期 ¥6,000）的时间加权年化收益为 **{OOS['twr_annualized_pct']:.2f}%**，对照免费基线「同额现金首次执行日一次性等权买入持有」**{OOS_LS['twr_annualized_pct']:.2f}%**，TWR 超额 **{OOS['twr_excess_pct']:+.2f}pct**、TWR Sharpe 增量 **{OOS['twr_sharpe_delta']:+.3f}**（门槛 ≥2.0pct / ≥0.20），均不达标 ⇒ 判 **VETO（收益维度）**。")
p('处置：不作为「提高收益」的策略上线；可保留为「资金执行纪律 / 回撤缓释工具」（OOS 单位资金净值回撤由 −38.96% 收敛至 −34.49%，改善 4.47pct），但须先解决最低佣金对小额定投的侵蚀。')

h2('二、口径声明与免费基线对齐')
table(['要素', '设定值', '说明'], [
    ['策略', D['meta']['strategy'], '等权目标在每期买入后随价格自然漂移，期间不卖出、不调仓'],
    ['免费基线（Lump-Sum）', D['meta']['free_baseline'], '同一总现金（期数×¥6,000），同标的、同成本模型，消除「多投钱」错觉'],
    ['成本', D['meta']['cost_model'], '每期 ¥6,000 均摊到 6 腿 = ¥1,000/腿 ⇒ 触发最低佣金 5 元/腿，实际单边费率 0.50% 而非 0.08%'],
    ['主判定指标', '时间加权收益 TWR（剔除现金流）', 'DCA 与 Lump-Sum 资金在场久期不同，累计收益率与 XIRR 不可直接作 alpha 判定'],
    ['辅助指标', 'XIRR（资金加权年化）、单位资金净值回撤', 'XIRR 反映投入节奏效应；回撤以 市值/累计投入 计算，避免资金累积掩盖风险'],
])
p(D['meta']['note'])

h2('三、四面板实测对照（DCA vs Lump-Sum）')
rows = []
for k, v in P.items():
    a, b = v['dca'], v['lump_sum']
    rows.append([k + f"（{v['start']}~{v['end']}，{a['periods']}期）",
                 f"{a['twr_annualized_pct']:.2f}% / {b['twr_annualized_pct']:.2f}%",
                 f"{a['twr_excess_pct']:+.2f}pct",
                 f"{a['twr_sharpe']:.3f} / {b['twr_sharpe']:.3f}",
                 f"{a['twr_sharpe_delta']:+.3f}",
                 f"{a['xirr_pct']:.2f}% / {b['xirr_pct']:.2f}%",
                 f"{a['mdd_delta_pct']:+.2f}pct",
                 f"¥{a['cost_paid']:,.0f} / ¥{b['cost_paid']:,.0f}",
                 a['verdict']])
table(['面板', 'TWR年化 DCA/LS', 'TWR超额', 'TWR Sharpe DCA/LS', 'Sharpe增量',
       'XIRR DCA/LS(辅)', '回撤差', '累计成本 DCA/LS', '判定'], rows)
p(f"IS 中 DCA 的 XIRR 高达 {IS['xirr_pct']:.2f}% 而 Lump-Sum 仅 {IS_LS['xirr_pct']:.2f}%，但两者 TWR 年化几乎完全一致（{IS['twr_annualized_pct']:.2f}% vs {IS_LS['twr_annualized_pct']:.2f}%）——该 XIRR 优势完全来自资金入场时点的久期差异，不构成可迁移的策略 alpha。若误以 XIRR 为门槛，会把「晚入场」错记为择时能力。")

h2('四、关键实操约束：最低佣金门槛')
_min_leg = 5.0 / 0.0008
p(f"按 V1 成本模型（单边佣金 0.03% + 滑点 0.05% = 0.08%，每腿最低佣金 ¥5），单腿投入需达到 **¥{_min_leg:,.0f}** 才能脱离最低佣金区。核心 6 只月度定投每期 ¥6,000（每腿 ¥1,000）的实际单边成本率为 **0.50%/腿**（约 6.0%/年），累计成本 OOS 达 ¥{OOS['cost_paid']:,.0f}，占累计投入 ¥{OOS['total_invest']:,.0f} 的 **{OOS['cost_pct_of_invest']:.2f}%**，而一次性投入仅 ¥{OOS_LS['cost_paid']:,.0f}（{OOS_LS['cost_pct_of_invest']:.2f}%）。对生产 34 只真实序列标的，脱离最低佣金区需每期投入 ≥ ¥{_min_leg * 34:,.0f}。因此「小额分散定投」在 A 股最低佣金约束下结构性不划算，须合并标的或降低频率。")

h2('五、风险、限制与下一步')
ul([
    '成交价口径：以决策日次一交易日收盘价近似次日开盘价（场外累计净值表无开盘价）；实盘开盘价与收盘价差异会带来执行偏差，纸面阶段需记录。',
    '场外累计净值用于收益率计算（含分红再投资近似），绝对水平不等于单位净值；880013（天添利，现金管理类）无公开净值，已排除在 P3 34 只标的域外。',
    f"全期（P1-FULL）DCA 单位资金回撤 {FULL['mdd_unit_nav_pct']:.2f}% 反而劣于 Lump-Sum {FULL_LS['mdd_unit_nav_pct']:.2f}%（差 {FULL['mdd_delta_pct']:+.2f}pct）⇒「定投必然降低回撤」并非恒真，在长熊与高位持续加仓下同样会加深浮亏。",
    'A 级另一候选「波动率目标化仓位」尚无生产回测实现，须先定义波动率估计窗口、杠杆/现金上下界与换手成本模型，再按 V1 独立复测。',
    '当前 S/A 级均无经 OOS 验证、成本后具备显著正向收益的独立策略；建议维持「免费基线 + 波动率风险门禁辅层」框架，不部署任何收益策略。',
])
note('方法论自省：本轮先按现金流直觉以 XIRR 设门槛，随后发现 IS 出现 +9.74pct 的「DCA 跑赢」却与 TWR 近乎零差异相矛盾，遂改用 TWR 作主门槛并揭示久期陷阱。此为「免费基线同类性」原则在现金流策略上的具体应用。')

def esc(s): return html.escape(str(s), quote=False)
def cell(s): return esc(s).replace('\n', '<br>')
def md():
    o = []
    for k, v in B:
        if k.startswith('h'): o.append('#' * int(k[1]) + ' ' + v)
        elif k == 'p': o.append(v)
        elif k == 'note': o.append('> ' + v)
        elif k == 'ul': o.extend('- ' + x for x in v)
        elif k == 'table':
            hd, rows = v
            o.append('| ' + ' | '.join(hd) + ' |')
            o.append('|' + '|'.join(['---'] * len(hd)) + '|')
            for r in rows: o.append('| ' + ' | '.join(str(x).replace('|', '\\|') for x in r) + ' |')
        o.append('')
    return '\n'.join(o)

CSS = '''body{margin:0;background:#fff;color:#1f2933;font:14px/1.7 -apple-system,"Segoe UI","Microsoft YaHei",sans-serif}
.wrap{max-width:1160px;margin:0 auto;padding:30px 26px 56px}
h1{font-size:24px;color:#102a43;border-bottom:3px solid #0b5fa5;padding-bottom:12px}
h2{font-size:18px;color:#102a43;border-left:4px solid #0b5fa5;padding-left:10px;margin:32px 0 10px}
table{border-collapse:collapse;width:100%;margin:10px 0 16px;font-size:12px;table-layout:fixed}
th,td{border:1px solid #d9e2ec;padding:7px 8px;vertical-align:top;word-wrap:break-word}
th{background:#f0f4f8;text-align:left;color:#102a43}
tr:nth-child(even) td{background:#fafbfc}
.note{background:#f6f8fa;border-left:3px solid #0b5fa5;color:#52606d;padding:9px 12px;margin:10px 0}
ul{padding-left:22px}li{margin:4px 0}
.foot{margin-top:34px;border-top:1px solid #d9e2ec;padding-top:12px;color:#52606d;font-size:12px}
@media(max-width:760px){.wrap{padding:16px 10px}table{font-size:10.5px}}'''

def html_doc():
    o = []
    for k, v in B:
        if k.startswith('h'): o.append(f'<h{int(k[1])}>{cell(v)}</h{int(k[1])}>')
        elif k == 'p': o.append(f'<p>{cell(v)}</p>')
        elif k == 'note': o.append(f'<div class="note">{cell(v)}</div>')
        elif k == 'ul': o.append('<ul>' + ''.join(f'<li>{cell(x)}</li>' for x in v) + '</ul>')
        elif k == 'table':
            hd, rows = v
            t = ['<table><thead><tr>' + ''.join(f'<th>{cell(x)}</th>' for x in hd) + '</tr></thead><tbody>']
            for r in rows: t.append('<tr>' + ''.join(f'<td>{cell(x)}</td>' for x in r) + '</tr>')
            t.append('</tbody></table>')
            o.append(''.join(t))
    return ('<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width,initial-scale=1">'
            '<title>V1 协议复测报告 · 均匀定投 DCA</title><style>' + CSS + '</style></head><body><div class="wrap">'
            + ''.join(o) + '<div class="foot">历史数据模拟，不构成投资建议 · 只读生产库 2026-12-25</div></div></body></html>')

(OUT / 'V1_均匀定投复测报告.md').write_text(md(), encoding='utf-8')
(OUT / 'V1_均匀定投复测报告.html').write_text(html_doc(), encoding='utf-8')
print('DCA REPORT OK', 'tables', sum(1 for k, _ in B if k == 'table'))
