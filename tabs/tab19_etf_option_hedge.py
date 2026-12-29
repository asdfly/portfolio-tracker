#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Tab19: ETF 认沽期权下跌对冲参考方案

回答「若当前持仓 ETF 出现下跌，如何用可交易的 ETF 认沽期权做保护，
需要几张、花多少钱、保护效果与代价如何」——纯风险对冲参考，不做方向预测、
不自动下单、不构成投资建议。

数据来源（全部显式标注）
- 持仓：data/database/portfolio.db portfolio_snapshots（最新快照）
- 标的价 / 历史波动率 / 代理相关性 β：etf_price_history（只读）
- 认沽期权链：上交所官方 T 型报价（akshare.option_finance_board）
- Greeks：由真实认沽价反解 IV 后按 B-S 模型自洽推导（非交易所官方 Greeks）
"""
from __future__ import annotations

from datetime import date

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from components.ui import render_chart
from src.analysis.etf_option_hedge import (
    OPTION_UNDERLYINGS,
    available_expiry_months,
    fetch_option_chain,
    generate_hedge_plan,
)
from src.analysis.etf_option_backtest import (
    DEFAULT_SENSITIVITY_GRID,
    HedgeBacktestParams,
    export_rows,
    load_backtest_data,
    run_hedge_backtest,
    run_sensitivity,
)
from src.analysis.etf_option_pricing import expiry_from_ym
from src.analysis.option_tier_a import build_iv_lookup
from src.utils.database import get_db_connection


@st.cache_data(ttl=1800, show_spinner="正在拉取上交所 ETF 期权 T 型报价…")
def _fetch_all_chains(expiry_ym: str):
    chains, errors = {}, {}
    for u in OPTION_UNDERLYINGS:
        df, err = fetch_option_chain(u, expiry_ym)
        if err:
            errors[u] = err
        elif not df.empty:
            chains[u] = df
    return chains, errors


def _fmt(v, digits=2, suffix=""):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return "—"
    if isinstance(v, float):
        return f"{v:,.{digits}f}{suffix}"
    return f"{v}{suffix}"


def _plan_frame(plan: dict) -> pd.DataFrame:
    rows = []
    for r in plan["rows"]:
        rows.append({
            "期权标的": r["underlying_name"],
            "标的代码": r["underlying"],
            "映射持仓数": r.get("n_linked"),
            "其中直接": r.get("direct_count"),
            "其中代理": r.get("proxy_count"),
            "等效敞口(元)": r.get("effective_exposure"),
            "平均相关性": r.get("avg_corr"),
            "标的现价": r.get("spot_price"),
            "合约代码": r.get("contract", "—"),
            "行权价": r.get("strike"),
            "认沽价": r.get("put_price"),
            "报价基准": r.get("price_basis", "—"),
            "报价日期": r.get("quote_date", "—"),
            "到期日": r.get("expiry_date", "—"),
            "剩余天数": r.get("days_left"),
            "隐含波动率IV": r.get("iv"),
            "60日已实现HV": r.get("hv60"),
            "Delta": r.get("delta"),
            "建议张数": r.get("contracts"),
            "权利金(元)": r.get("premium"),
            "实际Delta覆盖%": r.get("actual_delta_pct"),
            "深跌赔付倍数": r.get("deep_payoff_ratio"),
            "评估": r.get("grade", r.get("status")),
            "风险标签": "；".join(r.get("tags", [])) or r.get("reason", "—"),
        })
    return pd.DataFrame(rows)


def _scenario_chart(plan: dict):
    sc = plan["scenarios"]
    if not sc:
        return None
    x = [r["shock_pct"] for r in sc]
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=x, y=[r["spot_pnl"] for r in sc], name="未对冲（现货损益）",
        mode="lines+markers", line=dict(color="#8b949e", width=2, dash="dot"),
    ))
    fig.add_trace(go.Scatter(
        x=x, y=[r["hedged_pnl"] for r in sc], name="对冲后（含权利金）",
        mode="lines+markers", line=dict(color="#58a6ff", width=3),
    ))
    fig.add_trace(go.Bar(
        x=x, y=[r["option_net"] for r in sc], name="认沽期权净贡献",
        marker_color="#f0883e", opacity=0.45, yaxis="y2",
    ))
    fig.add_hline(y=0, line_color="#30363d", line_width=1)
    fig.update_layout(
        title="到期情景损益：组合等效敞口 × 认沽保护（线性 β 近似）",
        xaxis_title="映射标的冲击 (%)", yaxis_title="损益 (元)",
        yaxis2=dict(title="期权净贡献 (元)", overlaying="y", side="right", showgrid=False),
        template="plotly_dark", paper_bgcolor="#0d1117", plot_bgcolor="#161b22",
        legend=dict(orientation="h", y=-0.22), height=380, margin=dict(t=48, b=70),
    )
    return fig


def render_tab19():
    st.markdown("### 🛡️ ETF 认沽期权下跌对冲参考方案")
    st.caption(
        "以当前持仓为基础，生成可执行的认沽期权保护参考：哪些持仓可直接/代理对冲、"
        "买哪档行权价、几张合约、成本几何、跌多少能补回多少。**仅风险对冲参考，"
        "不做涨跌预测、不自动下单、不构成投资建议。**"
    )

    today = date.today()
    months = available_expiry_months(today)
    exp_labels = []
    for m in months:
        exp = expiry_from_ym(m)
        tag = " (日历退化)" if exp and exp.year not in (2024, 2025, 2026) else ""
        exp_labels.append(f"{m} 到期 {exp}{tag}" if exp else m)
    default_idx = 1 if len(months) > 1 else 0

    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        sel_idx = st.selectbox("合约月份", list(range(len(months))), index=default_idx,
                               format_func=lambda i: exp_labels[i], key="opt_expiry_idx")
        expiry_ym = months[sel_idx]
    with c2:
        protection_pct = st.slider("护跌触发幅度 (%)", 3, 20, 5, 1, key="opt_prot_pct")
    with c3:
        target_delta = st.slider("目标 Delta 保护 (%)", 20, 100, 80, 5, key="opt_delta_pct")
    with c4:
        budget_pct = st.slider("权利金预算上限 (% 市值)", 0.2, 5.0, 1.0, 0.1, key="opt_budget_pct")
    with c5:
        min_corr = st.slider("代理最低相关性", 0.4, 0.9, 0.6, 0.05, key="opt_min_corr")

    include_otc = st.checkbox(
        "纳入场外基金代理（累计净值 T+1 滞后，仅作近似敞口）", value=False, key="opt_include_otc")

    chains, chain_errors = _fetch_all_chains(expiry_ym)
    if not chains:
        st.error(f"⚠ 期权行情不可用（{expiry_ym}），无法生成对冲方案；未编造报价。")
        if chain_errors:
            st.caption("；".join(f"{OPTION_UNDERLYINGS[k]['name']}: {v}" for k, v in chain_errors.items()))
        return

    conn = get_db_connection()
    try:
        plan = generate_hedge_plan(
            conn, expiry_ym,
            protection_pct=float(protection_pct),
            target_delta_ratio=float(target_delta),
            budget_pct=float(budget_pct),
            include_otc=bool(include_otc),
            min_corr=float(min_corr),
            chain_by_underlying=chains,
            chain_errors=chain_errors,
            as_of=today,
        )
    finally:
        conn.close()

    # ===== 数据来源与时间对齐横幅 =====
    aligned = plan["price_quote_aligned"]
    basis = plan.get("price_basis") or "—"
    is_prev_settle = "前结算价" in str(basis)
    if plan.get("quote_date_missing"):
        st.warning(
            f"持仓快照 {plan['snapshot_date']} ｜ 标的收盘 {plan['price_date']} ｜ "
            f"⚠ 期权报价日期字段缺失（盘前/集合竞价），当前价格基准：{basis}，"
            f"不得视作实时成交价 ｜ 来源：{plan['quote_source']}"
        )
    elif is_prev_settle:
        st.info(
            f"持仓快照 {plan['snapshot_date']} ｜ 标的收盘 {plan['price_date']} ｜ "
            f"期权报价 {','.join(plan['quote_dates'])} 采用「{basis}」（盘前无成交价），"
            f"标的价与期权价跨日，属参考估算而非实时成交价 ｜ 来源：{plan['quote_source']}"
        )
    else:
        msg = (
            f"持仓快照 {plan['snapshot_date']} ｜ 标的收盘价与期权报价 "
            f"{plan['price_date']} {'✅ 同日对齐' if aligned else '⚠ 日期不一致，请复核'}"
            f" ｜ 价格基准：{basis} ｜ 来源：{plan['quote_source']}"
        )
        (st.success if aligned else st.warning)(msg)
    if plan["calendar_degraded"]:
        st.warning("⚠ 到期日落在本地交易日历未覆盖年份，第 4 个周三顺延按仅周末规则推算，法定节假日需人工复核。")
    bad_chains = {k: v for k, v in chain_errors.items() if k in OPTION_UNDERLYINGS}
    if bad_chains:
        st.caption("未取得报价的标的：" + "；".join(f"{k} {OPTION_UNDERLYINGS[k]['name']}({v})" for k, v in bad_chains.items()))

    tot = plan["totals"]
    k1, k2, k3, k4 = st.columns(4)
    k1.metric("可对冲等效敞口", f"¥{tot['hedged_exposure']:,.0f}",
              f"占组合 {_fmt(tot['hedged_pct_of_portfolio'], 2, '%')}")
    k2.metric("建议认沽张数", f"{tot['n_contracts']} 张",
              f"{tot['n_generated']} 个期权标的")
    k3.metric("总权利金", f"¥{tot['total_premium']:,.0f}",
              f"占组合 {_fmt(tot['premium_pct_of_portfolio'], 3, '%')} / 预算 {budget_pct:.1f}%")
    k4.metric("加权 Delta 覆盖率", _fmt(tot["weighted_delta_pct"], 2, "%"),
              f"目标 {target_delta:.0f}%")

    if tot["n_generated"] == 0:
        st.warning("当前持仓未生成任何认沽方案：请检查相关性阈值、行情或持仓标的。")
        return

    # ===== 方案明细 =====
    st.markdown("#### ① 认沽对冲参考方案明细")
    df = _plan_frame(plan)
    st.dataframe(df, width="stretch", hide_index=True)
    st.caption(
        "等效敞口 = Σ(映射持仓市值 × 代理 β)；每张合约 10,000 份；"
        "Delta 由真实认沽价反解 IV 后按 B-S 计算，为对冲张数的即时敏感度依据。"
        "深跌赔付倍数 = −30% 情景下认沽赔付 / 现货损失，>1.5 提示虚值期权的 Gamma 非线性超额赔付。"
    )
    csv = df.to_csv(index=False).encode("utf-8-sig")
    st.download_button("导出方案 CSV", data=csv,
                       file_name=f"ETF认沽对冲参考方案_{today.isoformat()}.csv",
                       mime="text/csv", key="opt_export_csv")

    # ===== 情景损益 =====
    st.markdown("#### ② 到期情景损益评估")
    fig = _scenario_chart(plan)
    if fig is not None:
        render_chart(fig)
    sc_df = pd.DataFrame([{
        "标的冲击(%)": r["shock_pct"],
        "现货损益(元)": r["spot_pnl"],
        "认沽赔付(元)": r["put_payoff"],
        "权利金(元)": r["premium"],
        "期权净贡献(元)": r["option_net"],
        "对冲后损益(元)": r["hedged_pnl"],
        "相对未对冲改善(元)": round(r["hedged_pnl"] - r["spot_pnl"], 2),
    } for r in plan["scenarios"]])
    st.dataframe(sc_df, width="stretch", hide_index=True)

    # ===== 持仓映射明细 =====
    with st.expander("③ 持仓映射明细（直接 / 代理 / 排除）", expanded=False):
        map_df = pd.DataFrame([{
            "代码": m["code"], "名称": m["name"],
            "估值市值(元)": round(float(m["market_value"]), 2),
            "映射方式": m["link"],
            "期权标的": m.get("underlying", m.get("proxy_underlying", "—")),
            "β": round(float(m["beta"]), 3) if m.get("beta") is not None else "—",
            "相关性": round(float(m["corr"]), 3) if m.get("corr") is not None else "—",
            "共同样本": m.get("n_obs", "—"),
            "价格来源": m.get("price_source", "—"),
        } for m in plan["mappings"]])
        if not map_df.empty:
            st.dataframe(map_df, width="stretch", hide_index=True)
        else:
            st.info("无有效映射持仓。")
        ex_df = pd.DataFrame([{
            "代码": e["code"], "名称": e["name"],
            "市值(元)": round(float(e["market_value"]), 2), "排除原因": e["reason"],
        } for e in plan["excluded"]])
        st.caption(f"排除市值合计 ¥{tot['excluded_mv']:,.0f}（债券/现金类、无序列或代理相关性不足，未计入对冲敞口）")
        if not ex_df.empty:
            st.dataframe(ex_df, width="stretch", hide_index=True)

    # ===== 方法论与限制 =====
    with st.expander("④ 评估口径、数据来源与风险限制", expanded=False):
        for lim in plan["limits"]:
            st.markdown(f"- {lim}")
        st.markdown(
            "- **成本与保护取舍**：预算上限触发后会等比缩减所有合约张数，可能导致实际 Delta 覆盖率低于目标；"
            "护跌幅度越大、行权价越虚值，单张 Delta 越小但深跌时 Gamma 杠杆越高，需结合情景表判断。"
        )

    _render_history_block(
        protection_pct=float(protection_pct),
        target_delta=float(target_delta),
        budget_pct=float(budget_pct),
        include_otc=bool(include_otc),
        min_corr=float(min_corr),
    )


# ---------------------------------------------------------------------------
# ⑤ Tier B 历史模拟结果分析（2018 起，点内时间持仓 + B-S 合成价）
# ---------------------------------------------------------------------------
@st.cache_data(ttl=3600, show_spinner="正在运行历史模拟（首次约 1 分钟）…")
def _run_history_backtest(start: str, end: str, protection_pct: float, target_delta: float,
                          budget_pct: float, vrpr: float, include_otc: bool, min_corr: float,
                          is_end: str, execution_mode: str = "legacy", trigger_mode: str = "always",
                          trigger_drawdown_pct: float = 10.0, require_real_price: bool = False,
                          min_exec_volume=None, price_tier: str = "B"):
    conn = get_db_connection()
    try:
        data = load_backtest_data(conn, start=start, end=end)
        iv_lookup = build_iv_lookup(conn, start, end) if price_tier == "A" else None
    finally:
        conn.close()
    params = HedgeBacktestParams(
        start=start, end=end, protection_pct=protection_pct,
        target_delta_ratio=target_delta, budget_pct=budget_pct, vrpr=vrpr,
        include_otc=include_otc, min_corr=min_corr, is_end=is_end,
        execution_mode=execution_mode, trigger_mode=trigger_mode,
        trigger_drawdown_pct=trigger_drawdown_pct,
        require_real_price=require_real_price, min_exec_volume=min_exec_volume,
    )
    return run_hedge_backtest(data, params, iv_lookup=iv_lookup)


@st.cache_data(ttl=3600, show_spinner="正在计算参数敏感性网格（3×3，约 1 分钟）…")
def _run_history_sensitivity(start: str, end: str, protection_pct: float, target_delta: float,
                             budget_pct: float, vrpr: float, include_otc: bool, min_corr: float,
                             is_end: str, price_tier: str = "B"):
    conn = get_db_connection()
    try:
        data = load_backtest_data(conn, start=start, end=end)
        iv_lookup = build_iv_lookup(conn, start, end) if price_tier == "A" else None
    finally:
        conn.close()
    params = HedgeBacktestParams(
        start=start, end=end, protection_pct=protection_pct,
        target_delta_ratio=target_delta, budget_pct=budget_pct, vrpr=vrpr,
        include_otc=include_otc, min_corr=min_corr, is_end=is_end,
    )
    return run_sensitivity(data, params, DEFAULT_SENSITIVITY_GRID, iv_lookup=iv_lookup)


def _history_nav_chart(res: dict):
    s = res["series"]
    u = s["unhedged"]
    h = s["hedged"]
    if not u or u[0] == 0:
        return None
    u_idx = [round(x / u[0] * 100.0, 2) for x in u]
    h_idx = [round(x / u[0] * 100.0, 2) for x in h]
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=s["dates"], y=u_idx, name="未对冲（组合 TWR 基线）",
                             mode="lines", line=dict(color="#8b949e", width=2)))
    fig.add_trace(go.Scatter(x=s["dates"], y=h_idx, name="对冲后（含期权市值与现金流）",
                             mode="lines", line=dict(color="#58a6ff", width=2.4)))
    fig.add_hline(y=100, line_color="#30363d", line_width=1)
    fig.update_layout(
        title=f"Tier B 历史模拟：净值对比（{res['meta']['sample_start']} ~ {res['meta']['sample_end']}，起点=100）",
        xaxis_title="日期", yaxis_title="净值（起点=100）",
        template="plotly_dark", paper_bgcolor="#0d1117", plot_bgcolor="#161b22",
        legend=dict(orientation="h", y=-0.18), height=380, margin=dict(t=48, b=70),
    )
    return fig


def _history_drawdown_chart(res: dict):
    s = res["series"]
    if not s["dates"]:
        return None
    u = pd.Series(s["unhedged"], index=s["dates"])
    h = pd.Series(s["hedged"], index=s["dates"])
    dd_u = (u / u.cummax() - 1.0) * 100.0
    dd_h = (h / h.cummax() - 1.0) * 100.0
    fig = go.Figure()
    fig.add_trace(go.Scatter(x=s["dates"], y=dd_u.round(2), name="未对冲回撤",
                             mode="lines", line=dict(color="#f0883e", width=1.6)))
    fig.add_trace(go.Scatter(x=s["dates"], y=dd_h.round(2), name="对冲后回撤",
                             mode="lines", line=dict(color="#3fb950", width=2)))
    fig.update_layout(
        title="回撤对比（%）", xaxis_title="日期", yaxis_title="回撤 (%)",
        template="plotly_dark", paper_bgcolor="#0d1117", plot_bgcolor="#161b22",
        legend=dict(orientation="h", y=-0.18), height=340, margin=dict(t=48, b=70),
    )
    return fig


def _render_history_block(protection_pct: float, target_delta: float, budget_pct: float,
                          include_otc: bool, min_corr: float):
    """Tab19 ⑤ 历史模拟结果分析区块（Tier A/B + P1 执行保真参数，按需运行，结果缓存 1 小时）"""
    with st.expander("⑤ 历史模拟结果分析（点内时间持仓 + Tier A 官方 IV / Tier B 合成价，非实盘成交）",
                     expanded=False):
        st.caption(
            "对历史每个决策日按当日真实持仓重算映射，次一交易日开盘成交、逐日盯市、到期结算，"
            "回答「持续买入认沽保护，组合净值/回撤/成本如何」。"
            "Tier B 以 HV60+VRPR 合成价（机制量级评估）；Tier A 使用官方 IV 严格模式（无官方 IV 不开仓、不回退）。"
            "**结果不构成投资建议，不得当作实盘可成交收益。**"
        )
        c1, c2, c3 = st.columns(3)
        with c1:
            start_year = st.selectbox("回测起始年", [2018, 2019, 2020, 2021, 2022],
                                      index=0, key="hist_start_year")
        with c2:
            vrpr_pct = st.selectbox("波动率风险溢价 VRPR (%)（Tier B 生效）", [0.0, 2.0, 5.0],
                                    index=1, key="hist_vrpr")
        with c3:
            is_end = st.selectbox("IS/OOS 切分日", ["2021-12-31", "2022-12-31", "2023-12-31"],
                                  index=0, key="hist_is_end")

        c4, c5, c6 = st.columns(3)
        with c4:
            price_tier_label = st.selectbox("价格口径", ["Tier B 合成价", "Tier A 官方 IV 严格模式"],
                                            index=0, key="hist_price_tier")
            price_tier = "A" if price_tier_label.startswith("Tier A") else "B"
        with c5:
            execution_mode = st.selectbox("张数分配", ["legacy（等比缩放）", "budget_greedy（预算内贪心）"],
                                          index=0, key="hist_exec_mode")
            execution_mode = "budget_greedy" if execution_mode.startswith("budget_greedy") else "legacy"
        with c6:
            trigger_mode = st.selectbox("开仓触发", ["always（每期滚动）", "drawdown（回撤触发）"],
                                        index=0, key="hist_trigger_mode")
            trigger_mode = "drawdown" if trigger_mode.startswith("drawdown") else "always"

        c7, c8, c9 = st.columns(3)
        with c7:
            trigger_drawdown_pct = float(st.selectbox(
                "回撤触发阈值 (%)（仅回撤触发生效）", [10.0, 15.0, 20.0], index=0, key="hist_dd_pct"))
        with c8:
            require_real_price = bool(st.checkbox(
                "仅真实成交价开仓（Tier A）", value=False, key="hist_require_real_price"))
        with c9:
            min_vol = st.selectbox("执行日成交量下限（Tier A；0=不设限）",
                                   [0, 1000, 10000, 50000], index=0, key="hist_min_vol")
            min_exec_volume = int(min_vol) if int(min_vol) > 0 else None

        start = f"{int(start_year)}-01-01"
        end = "2026-12-31"
        vrpr = float(vrpr_pct) / 100.0
        if st.button(f"运行历史模拟（{price_tier_label}）", key="hist_run_btn") is True:
            with st.spinner(f"正在运行 {price_tier_label} 历史模拟…"):
                st.session_state["hist_result"] = _run_history_backtest(
                    start, end, protection_pct, target_delta, budget_pct, vrpr,
                    include_otc, min_corr, is_end,
                    execution_mode=execution_mode, trigger_mode=trigger_mode,
                    trigger_drawdown_pct=trigger_drawdown_pct,
                    require_real_price=require_real_price,
                    min_exec_volume=min_exec_volume, price_tier=price_tier)
            st.session_state.pop("hist_sens", None)

        res = st.session_state.get("hist_result")
        if not (isinstance(res, dict) and res.get("meta")):
            st.info("点击上方按钮运行历史模拟：首次约 1 分钟，结果缓存 1 小时；参数取自上方 ①–④ 的当前设置。")
            return

        meta = res["meta"]
        m = res["metrics"]
        st.warning(
            f"口径：price_tier={meta['price_tier']}（{meta['pricing_model']}）｜VRPR={meta['vrpr_assumption']*100:.1f}%｜"
            f"执行={meta.get('execution_mode', 'legacy')}｜触发={meta.get('trigger_mode', 'always')}"
            f"（阈值 {meta.get('trigger_drawdown_pct')}%）｜真实价门控={meta.get('require_real_price')}｜"
            f"成交量下限={meta.get('min_exec_volume')}｜"
            f"映射价空间={meta.get('price_spaces', {}).get('mapping_and_hv', '—')}｜"
            f"样本 {meta['sample_start']} ~ {meta['sample_end']}（{meta['n_trading_days']} 个交易日）｜"
            f"日历退化={meta['calendar_degraded']}｜{meta['cost_assumption']}"
        )
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("未对冲年化收益", _fmt(m["unhedged"]["annualized_return_pct"], 2, "%"),
                  f"最大回撤 {_fmt(m['unhedged']['max_drawdown_pct'], 2, '%')}")
        k2.metric("对冲后年化收益", _fmt(m["hedged"]["annualized_return_pct"], 2, "%"),
                  f"最大回撤 {_fmt(m['hedged']['max_drawdown_pct'], 2, '%')}")
        k3.metric("最大回撤改善", _fmt(m["delta"]["max_drawdown_improvement_pct"], 2, " pct"),
                  f"CVaR95 改善 {_fmt(m['delta']['cvar95_improvement_pct'], 2, ' pct')}")
        k4.metric("年化权利金成本", _fmt(m["option_stats"]["annualized_cost_pct"], 2, "%"),
                  f"净贡献 {_fmt(m['delta']['net_contribution_pct'], 2, '%')}")

        fig = _history_nav_chart(res)
        if fig is not None:
            render_chart(fig)
        dd_fig = _history_drawdown_chart(res)
        if dd_fig is not None:
            render_chart(dd_fig)

        st.markdown("**分期间 KPI（全区间 / IS / OOS）**")
        kpi_df = pd.DataFrame(export_rows(res))
        st.dataframe(kpi_df, width="stretch", hide_index=True)
        st.download_button(
            "导出历史模拟 KPI CSV", data=kpi_df.to_csv(index=False).encode("utf-8-sig"),
            file_name=f"ETF认沽对冲历史模拟_KPI_{meta['sample_start']}_{meta['sample_end']}.csv",
            mime="text/csv", key="hist_export_kpi",
        )

        st.markdown("**分年度分化（熊市保护 vs 牛市成本）**")
        if res["by_year"]:
            st.dataframe(pd.DataFrame(res["by_year"]), width="stretch", hide_index=True)

        st.markdown("**压力事件回放（真实大跌窗口）**")
        if res["stress_events"]["stress_windows"]:
            st.dataframe(pd.DataFrame(res["stress_events"]["stress_windows"]),
                         width="stretch", hide_index=True)

        ex = res["executability"]
        iv_fb = ex.get("mtm_iv_fallback_pct")
        st.caption(
            f"可执行性：共 {ex['n_rounds']} 期、开仓 {ex['n_opened_legs']} 腿（预算受限 {ex['n_budget_limited_legs']} 腿、"
            f"无合约 {ex['n_no_contract_legs']} 腿）；平均可映射覆盖率 {_fmt(ex['avg_coverage_pct'], 2, '%')}"
            f"（区间 {_fmt(ex['min_coverage_pct'], 1, '%')} ~ {_fmt(ex['max_coverage_pct'], 1, '%')}）；"
            f"平均取整损耗 {_fmt(ex['avg_rounding_loss_pct'], 2, '%')}；期末未平仓 {ex['n_open_at_end']} 腿"
            + (f"；Tier A 盯市 IV 缺口回退 {_fmt(iv_fb, 2, '%')}（{ex.get('mtm_iv_fallback_days', 0)} / "
               f"{ex.get('mtm_iv_hit_days', 0) + ex.get('mtm_iv_fallback_days', 0)} 持仓日）" if iv_fb is not None else "")
            + f"；成交量哨兵拦截 {ex.get('n_volume_sentinel_rejects', 0)} 腿。"
        )
        with st.expander("历史模拟口径、不可核实项与限制", expanded=False):
            st.markdown(
                f"- 净值基线：{meta.get('nav_source', '—')}；IS/OOS 切分日 {meta['is_end']}。\n"
                f"- 行权价档位假设：{meta['strike_grid_assumption']}\n"
                f"- 成交假设：{meta['execution_basis']}\n"
                "- 不可核实项：" + "；".join(meta.get("unverifiable_items", []))
            )
            for lim in meta.get("limits", []):
                st.markdown(f"- {lim}")

        if st.button("计算参数敏感性网格（护跌 3/5/10% × VRPR 0/2/5%，约 1 分钟）",
                     key="hist_sens_btn") is True:
            with st.spinner("正在计算参数敏感性网格…"):
                st.session_state["hist_sens"] = _run_history_sensitivity(
                    start, end, protection_pct, target_delta, budget_pct, vrpr,
                    include_otc, min_corr, is_end, price_tier=price_tier)
        sens = st.session_state.get("hist_sens")
        if isinstance(sens, list) and sens:
            st.markdown("**参数敏感性矩阵（输出分布与稳健区间，不给出单点最优参数）**")
            st.dataframe(pd.DataFrame(sens), width="stretch", hide_index=True)
