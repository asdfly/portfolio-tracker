"""由 backtest_results.json 数据驱动生成 2026 均线偏离策略回测报告（HTML + Markdown）。"""
from __future__ import annotations

import html
import json
from pathlib import Path

OUT = Path("D:/HuaweiMoveData/Users/HUAWEI/Documents/lingxi-claw/portfolio_tracker/deliverables/2026_ma_deviation_backtest")
D = json.loads((OUT / "backtest_results.json").read_text(encoding="utf-8"))
ORDER = ["创业板50ETF", "科创50ETF", "沪深300ETF", "中证1000ETF", "中证2000ETF"]
COLORS = {"创业板50ETF": "#d62728", "科创50ETF": "#e377c2", "沪深300ETF": "#1f77b4",
          "中证1000ETF": "#2ca02c", "中证2000ETF": "#ff7f0e"}
M = D["meta"]


def f(x, n=2):
    return f"{x:,.{n}f}"


def pct(x):
    return f"{x:+.2f}%"


def equity_svg() -> str:
    """内联 SVG（100,000 元基准归一化），浅色、邮件客户端友好、无 base64。"""
    w, h, pad = 920, 300, 46
    x0, x1, y0, y1 = pad, w - 20, 20, h - 42
    dates = [e["date"] for e in D["primary"]["科创50ETF"]["primary"]["equity_curve"]]
    n = len(dates)
    all_vals = [100000.0]
    for name in ORDER:
        all_vals += [e["equity"] for e in D["primary"][name]["primary"]["equity_curve"]]
    lo, hi = min(all_vals), max(all_vals)
    span = max(hi - lo, 1000)
    lo -= span * 0.05
    hi += span * 0.05
    def xy(i, v):
        return x0 + (x1 - x0) * i / (n - 1), y1 - (y1 - y0) * (v - lo) / (hi - lo)
    parts = [f'<svg viewBox="0 0 {w} {h}" width="100%" style="max-width:920px;font-family:Microsoft YaHei,sans-serif">',
             '<rect width="100%" height="100%" fill="#ffffff"/>']
    for v in [100000, 95000, 90000, 85000]:
        if lo <= v <= hi:
            _, y = xy(0, v)
            parts.append(f'<line x1="{x0}" y1="{y:.1f}" x2="{x1}" y2="{y:.1f}" stroke="#e5e7eb" stroke-dasharray="4,4"/>')
            parts.append(f'<text x="{x0-6}" y="{y+4:.1f}" text-anchor="end" font-size="11" fill="#6b7280">{v:,}</text>')
    for i, d in enumerate(dates):
        if d.endswith("-01-05") or d.endswith("-03-02") or d.endswith("-05-06") or d.endswith("-07-01") or d.endswith("-09-01") or d.endswith("-11-02") or d.endswith("-12-25"):
            x, _ = xy(i, lo)
            parts.append(f'<line x1="{x:.1f}" y1="{y0}" x2="{x:.1f}" y2="{y1}" stroke="#f3f4f6"/>')
            parts.append(f'<text x="{x:.1f}" y="{y1+18}" text-anchor="middle" font-size="10" fill="#6b7280">{d[5:]}</text>')
    for name in ORDER:
        pts = " ".join(f"{xy(i,e['equity'])[0]:.1f},{xy(i,e['equity'])[1]:.1f}"
                       for i, e in enumerate(D["primary"][name]["primary"]["equity_curve"]))
        parts.append(f'<polyline fill="none" stroke="{COLORS[name]}" stroke-width="2" points="{pts}"/>')
    lx = x0
    for name in ORDER:
        parts.append(f'<rect x="{lx}" y="{h-16}" width="12" height="10" fill="{COLORS[name]}"/>')
        parts.append(f'<text x="{lx+16}" y="{h-7}" font-size="11" fill="#374151">{html.escape(name)}</text>')
        lx += 160
    parts.append("</svg>")
    return "\n".join(parts)


def main_table() -> str:
    rows = []
    for name in ORDER:
        p = D["primary"][name]["primary"]
        eq = p["equity_curve"]
        days_pos = sum(1 for e in eq if e["shares"] > 1e-9)
        avg_pos = sum(e["shares"] * e["close"] for e in eq) / len(eq) / M["init_cash"] * 100
        badge = '<span style="color:#b91c1c;font-weight:600">超额来自空仓</span>' if p["n_sell"] == 0 and p["n_buy"] <= 1 else "—"
        rows.append(f"""<tr>
<td><b>{html.escape(name)}</b><br><span class="sub">{D['primary'][name]['code']}</span></td>
<td class="num">{p['n_monitor_days']}</td>
<td class="num">{p['n_buy_signals']} / {p['n_sell_signals']}</td>
<td class="num">{p['n_buy']} / {p['n_sell']}</td>
<td class="num">{f(p['end_equity'])}</td>
<td class="num {pos_cls(p['return_pct'])}">{pct(p['return_pct'])}</td>
<td class="num {pos_cls(p['buy_hold_return_pct'])}">{pct(p['buy_hold_return_pct'])}</td>
<td class="num {pos_cls(p['excess_vs_bh_pct'])}">{pct(p['excess_vs_bh_pct'])}</td>
<td class="num">{pct(-p['max_drawdown_pct'])}</td>
<td class="num">{days_pos}/{len(eq)} · {f(avg_pos,1)}%</td>
</tr>""")
    return "\n".join(rows)


def pos_cls(x):
    return "up" if x > 0 else ("down" if x < 0 else "")


def trades_table() -> str:
    rows = []
    for name in ORDER:
        p = D["primary"][name]["primary"]
        end_close = p["equity_curve"][-1]["close"]
        for t in p["trades"]:
            unreal = (end_close / t["open"] - 1) * 100
            rows.append(f"""<tr><td>{html.escape(name)}</td><td>{t['date']}</td><td>{t['action']}</td>
<td class="num">{f(t['open'],3)}</td><td class="num">{f(t['ma10'],3)}</td><td class="num">{pct(t['dev_vs_ma10_pct'])}</td>
<td class="num">{f(t['amount'])}</td><td class="num {pos_cls(unreal)}">{pct(unreal)}（{f(10000*(end_close/t['open']-1))}元）</td></tr>""")
    if not rows:
        rows.append('<tr><td colspan="8">无成交</td></tr>')
    return "\n".join(rows)


def skipped_signals() -> str:
    """列出未执行的卖出信号（按标的汇总日期）。"""
    parts = []
    for name in ORDER:
        p = D["primary"][name]["primary"]
        dates = [e["date"] for e in p["equity_curve"] if e["action"] == "SKIP_NO_HOLDING"]
        if dates:
            parts.append(f"<li><b>{html.escape(name)}</b>：{len(dates)} 个卖出信号，日期 " + "、".join(dates) + "（均无持仓可执行）</li>")
    return "\n".join(parts) or "<li>无</li>"


def sens_table() -> str:
    rows = []
    variants = [("close_ma_5pct", "收盘MA · ±5%"), ("primary", "收盘MA · ±10%（主口径）"),
                ("close_ma_15pct", "收盘MA · ±15%"), ("ma10_of_open_5pct", "开盘MA · ±5%")]
    for name in ORDER:
        for key, label in variants:
            p = D["primary"][name]["primary"] if key == "primary" else D["sensitivity"][name][key]
            rows.append(f"""<tr><td>{html.escape(name)}</td><td>{label}</td>
<td class="num">{p['n_buy']} / {p['n_sell']}</td>
<td class="num {pos_cls(p['return_pct'])}">{pct(p['return_pct'])}</td>
<td class="num {pos_cls(p['buy_hold_return_pct'])}">{pct(p['buy_hold_return_pct'])}</td>
<td class="num {pos_cls(p['excess_vs_bh_pct'])}">{pct(p['excess_vs_bh_pct'])}</td></tr>""")
    return "\n".join(rows)


def md_report() -> str:
    lines = [
        "# 2026 年指数 ETF 均线偏离策略回测报告",
        "",
        f"> 回测区间：{M['period']}（{M['last_completed_trading_day']} 为最后一个已收盘交易日）；前复权；初始现金 ¥100,000，单次买卖 ¥10,000；零手续费/滑点。不构成投资建议。",
        "",
        "## 1. 主口径年度盈利对比",
        "",
        "| 标的 | 代码 | 监测日 | 买/卖信号 | 实际成交(买/卖) | 期末总资产 | 策略收益 | 买入持有 | 超额(pct) | 策略最大回撤 | 持仓天数/平均仓位 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for name in ORDER:
        p = D["primary"][name]["primary"]
        eq = p["equity_curve"]
        days_pos = sum(1 for e in eq if e["shares"] > 1e-9)
        avg_pos = sum(e["shares"] * e["close"] for e in eq) / len(eq) / M["init_cash"] * 100
        lines.append(f"| {name} | {D['primary'][name]['code']} | {p['n_monitor_days']} | {p['n_buy_signals']}/{p['n_sell_signals']} | "
                     f"{p['n_buy']}/{p['n_sell']} | ¥{f(p['end_equity'])} | {pct(p['return_pct'])} | {pct(p['buy_hold_return_pct'])} | "
                     f"{pct(p['excess_vs_bh_pct'])} | {pct(-p['max_drawdown_pct'])} | {days_pos}/{len(eq)} · {f(avg_pos,1)}% |")
    lines += ["", "## 2. 成交明细", "", "| 标的 | 日期 | 动作 | 开盘价 | MA10 | 偏离MA10 | 金额 | 至年末浮盈亏 |", "|---|---|---|---:|---:|---:|---:|---:|"]
    for name in ORDER:
        p = D["primary"][name]["primary"]
        end_close = p["equity_curve"][-1]["close"]
        for t in p["trades"]:
            unreal = (end_close / t["open"] - 1) * 100
            lines.append(f"| {name} | {t['date']} | {t['action']} | {f(t['open'],3)} | {f(t['ma10'],3)} | {pct(t['dev_vs_ma10_pct'])} | "
                         f"¥{f(t['amount'])} | {pct(unreal)}（¥{f(10000*(end_close/t['open']-1))}） |")
    lines += ["", "## 3. 口径敏感性", "", "| 标的 | 参数变体 | 成交(买/卖) | 策略收益 | 买入持有 | 超额(pct) |", "|---|---|---:|---:|---:|---:|"]
    for name in ORDER:
        for key, label in [("close_ma_5pct", "收盘MA ±5%"), ("primary", "收盘MA ±10%(主)"),
                           ("close_ma_15pct", "收盘MA ±15%"), ("ma10_of_open_5pct", "开盘MA ±5%")]:
            p = D["primary"][name]["primary"] if key == "primary" else D["sensitivity"][name][key]
            lines.append(f"| {name} | {label} | {p['n_buy']}/{p['n_sell']} | {pct(p['return_pct'])} | "
                         f"{pct(p['buy_hold_return_pct'])} | {pct(p['excess_vs_bh_pct'])} |")
    lines += ["", "## 4. 方法论自省", "",
              "1. **空仓超额陷阱**：主口径下 5 只标的累计仅 4 笔买入、0 笔卖出，平均仓位 0%~5.98%；所谓正超额几乎全部来自「空仓躲过 2026 年下跌」，不能归因为择时 alpha。",
              "2. **信号时序错配**：卖出信号集中在 4–7 月（创业板50/科创50），而买入信号最早在 7 月 20 日，缺少「先买后卖」闭环；10 个卖出信号全部因无持仓被跳过。",
              "3. **阈值过宽**：±10% 相对均线在周频（周一/周四）监测下样本极少，统计上无法判定策略优劣；±5% 变体交易次数升至 11–15 买 / 2–10 卖，科创50 仍跑输买入持有 1.29~4.49pct。",
              "4. **复权口径**：本地库 510300/512100 于 2026-01-19 除息，前复权价较新浪不复权价在除息日前恒定低 0.123/0.041 元；若混用不复权价，MA 与收益率均会失真。",
              "5. **交易成本未计**：单笔仅 1 万元，实盘佣金/冲击成本占比更高，会进一步侵蚀策略净收益。",
              "", "## 5. 数据溯源与可复现性", "",
              "- 本地生产库只读：`data/database/portfolio.db` 的 `etf_price_history`（159949/588000/510300/512100）。",
              "- 中证2000 ETF（563300）：新浪日线 `fund_etf_hist_sina('sh563300')`，与腾讯自选股 MCP 前复权 K 线在 2026-01-05~01-20 与 12-22~12-25 锚点逐项一致。",
              "- 脚本：`deliverables/2026_ma_deviation_backtest/backtest.py` → `backtest_results.json` → `make_report.py`。",
              "- 仅作历史数据模拟，不构成投资建议。", ""]
    return "\n".join(lines)


def html_report() -> str:
    cons = "；".join(f"{c['code']} 重叠{c['overlap']}日，最大差{c['max_abs_diff']}"
                    for c in M["db_consistency"])
    return f"""<!DOCTYPE html>
<html lang="zh-CN"><head><meta charset="utf-8"><title>2026 均线偏离策略回测</title>
<style>
body{{font-family:Microsoft YaHei,Arial,sans-serif;color:#1f2937;background:#f8fafc;margin:0;padding:24px;line-height:1.6}}
.wrap{{max-width:980px;margin:auto;background:#fff;border:1px solid #e5e7eb;border-radius:8px;padding:28px}}
h1{{font-size:22px;margin:0 0 6px;color:#111827}} h2{{font-size:16px;margin:26px 0 10px;color:#111827;border-left:4px solid #2563eb;padding-left:10px}}
.sub{{font-size:11px;color:#6b7280}} .note{{background:#f1f5f9;border-left:3px solid #64748b;padding:10px 14px;font-size:13px;margin:12px 0}}
.warn{{background:#fef2f2;border-left:3px solid #dc2626;padding:10px 14px;font-size:13px;margin:12px 0}}
table{{border-collapse:collapse;width:100%;font-size:12px;margin:10px 0}} th,td{{border:1px solid #e5e7eb;padding:7px 8px;text-align:left}}
th{{background:#eff6ff;color:#1e3a8a;font-weight:600}} tr:nth-child(even){{background:#fafafa}}
.num{{text-align:right;font-variant-numeric:tabular-nums}} .up{{color:#b91c1c;font-weight:600}} .down{{color:#15803d;font-weight:600}}
ul{{font-size:13px;padding-left:20px}} li{{margin:6px 0}} code{{background:#f3f4f6;padding:1px 4px;border-radius:3px}}
</style></head><body><div class="wrap">
<h1>2026 年指数 ETF 均线偏离策略回测</h1>
<div class="sub">区间 {M['period']}（末个已收盘交易日 {M['last_completed_trading_day']}）· 前复权 · 初始现金 ¥100,000 · 单笔 ¥10,000 · 零成本假设 · 不构成投资建议</div>

<div class="warn"><b>核心结论：</b>主口径（开盘价 &lt; 0.9×MA10 买、&gt; 1.1×MA20 卖；周一/周四监测）下，5 只标的全年仅触发 <b>4 笔买入、0 笔卖出</b>，平均仓位 0%~5.98%。账面「跑赢买入持有 5.01~37.72pct」<b>几乎全部源于空仓回避 2026 年下跌，而非择时能力</b>；科创50 两笔买入均亏损（合计 −¥3,644.46），中证1000/中证2000 于 11-23 同步买入各浮盈 +¥735.8。</div>

<h2>1. 年度盈利对比（主口径）</h2>
<table><thead><tr><th>标的</th><th>监测日</th><th>买/卖信号</th><th>成交(买/卖)</th><th>期末总资产</th><th>策略收益</th><th>买入持有</th><th>超额(pct)</th><th>策略回撤</th><th>持仓天数·平均仓位</th></tr></thead>
<tbody>{main_table()}</tbody></table>
<div class="note">买入持有基准 = 2026-01-05 开盘价一次性全额买入并持有至 2026-12-25 收盘；红涨绿跌遵循 A 股惯例。沪深300 全年 0 信号，创业板50 仅 3 个卖出信号，故策略资金 100% 空仓。</div>

<h2>2. 策略净值曲线（初始 ¥100,000）</h2>
{equity_svg()}

<h2>3. 逐笔成交与未执行信号</h2>
<table><thead><tr><th>标的</th><th>日期</th><th>动作</th><th>开盘价</th><th>MA10</th><th>偏离MA10</th><th>成交金额</th><th>至 12-25 浮盈亏</th></tr></thead>
<tbody>{trades_table()}</tbody></table>
<b>未执行的卖出信号（无持仓可卖）：</b>
<ul>{skipped_signals()}</ul>

<h2>4. 口径敏感性（阈值 / 均线基准）</h2>
<table><thead><tr><th>标的</th><th>参数变体</th><th>成交(买/卖)</th><th>策略收益</th><th>买入持有</th><th>超额(pct)</th></tr></thead>
<tbody>{sens_table()}</tbody></table>
<div class="note">±5% 变体下交易次数显著上升（11–15 买 / 2–10 卖）：创业板50 仅微幅跑赢 +0.35pct，科创50 跑输 −1.29 ~ −4.49pct，中证1000/中证2000 则跑赢 14.09~17.19pct（仍主要受空仓与下半年下跌影响）。±15% 下全部标的零成交。</div>

<h2>5. 方法论自省与陷阱提示</h2>
<ul>
<li><b>空仓超额陷阱</b>：策略收益与「买入持有」的差额不可直接解读为 alpha。必须同时核查成交次数与资金利用率：本轮 4 笔买入合计仅动用 ¥40,000（占初始资金 40%），且全部发生在下半年（其中 3 笔在 10–11 月），全年绝大部分时间空仓。</li>
<li><b>信号时序错配</b>：卖出信号集中 4–7 月，而买入最早 7-20，缺少「先买后卖」闭环；10 个卖出信号全部空转，策略在结构上被截断。</li>
<li><b>阈值与监测频率耦合</b>：±10% 偏离 + 周频 2 次监测 ⇒ 全年 95 个监测日仅 14 个信号；样本量不足以支撑策略优劣结论，须对阈值与监测日做稳健性检验。</li>
<li><b>复权口径一致性</b>：本地库 510300/512100 于 2026-01-19 除息，前复权价在除息日前较新浪不复权价恒定低 0.123/0.041 元；本回测统一使用前复权（本地库口径），不可与不复权源混用。</li>
<li><b>成本与执行假设</b>：按开盘价成交、零手续费/滑点/税费、不含分红再投；单笔 1 万元规模下，实盘成本对小额收益的侵蚀比例更高。</li>
<li><b>数据溯源</b>：本地库 4 只 ETF 与新浪日线一致性核验：{cons}；中证2000ETF（563300）取自新浪日线并与腾讯自选股前复权 K 线锚点逐项一致（2026-01-05~01-20 与 12-22~12-25）。</li>
</ul>
<div class="note">复现路径：<code>deliverables/2026_ma_deviation_backtest/backtest.py</code> → <code>backtest_results.json</code> → <code>make_report.py</code>。本报告为历史数据模拟，不构成投资建议。</div>
</div></body></html>"""


if __name__ == "__main__":
    (OUT / "2026_均线偏离策略回测报告.html").write_text(html_report(), encoding="utf-8")
    (OUT / "2026_均线偏离策略回测摘要.md").write_text(md_report(), encoding="utf-8")
    print("REPORT_OK", (OUT / "2026_均线偏离策略回测报告.html").stat().st_size)
