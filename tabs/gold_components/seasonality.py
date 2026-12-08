"""
黄金季节性规律分析模块
"""

from components.ui import render_chart, render_empty_state
import streamlit as st
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import pandas as pd
import numpy as np

from .gold_utils import fetch_sge_hist, calc_monthly_returns, base_layout

MONTH_LABELS = ["1月","2月","3月","4月","5月","6月","7月","8月","9月","10月","11月","12月"]

# 上游 ak.spot_hist_sge 现网实测约 10 年（2016-12 起），「15年」档无数据支撑。
UPSTREAM_MAX_YEARS = 10


def data_sufficiency_notice(actual_years: int, n_samples: int, selected_years: int,
                            upstream_max_years: int = UPSTREAM_MAX_YEARS):
    """数据充足性提示。返回告警文案；数据充足则返回 None。

    纯函数，便于单元测试，不依赖 streamlit 运行时。
    selected_years: 0 表示「全部」，不做充足性校验。
    """
    if selected_years <= 0:
        return None
    if selected_years > upstream_max_years:
        return (
            f"数据不足：所选「{selected_years}年」超过上游 SGE 历史约 "
            f"{upstream_max_years} 年的上限，实际最多只能分析约 {upstream_max_years} 年。"
        )
    if actual_years < selected_years:
        return (
            f"数据不足：所选「{selected_years}年」，但库内实际仅 {actual_years} 个年份 / "
            f"{n_samples} 个月度收益样本（每月平均 {n_samples / max(actual_years * 12, 1):.1f} 个）。"
            f"当前已使用全部可用数据，结论仅供参考，不足以支撑季节性推断。"
        )
    return None


def render_seasonality():

    st.markdown(
        '<div class="tip-title" style="font-size:14px;border-bottom:none;padding:5px 0;">季节性规律<span class="tip-arrow" style="left: 4px; top: calc(100% + 5px);"></span><span class="tip-text" style="left: 4px; top: calc(100% + 10px);">分析黄金价格的月度/季节性规律，识别历史上涨概率较高的时段，辅助择时决策。</span></div>',
        unsafe_allow_html=True,
    )
    st.markdown("**黄金季节性规律分析**")

    col_ctrl = st.columns([2, 2])
    with col_ctrl[0]:
        symbol = st.selectbox("品种", ["Au99.99", "Au99.95", "Au(T+D)"], key="seas_symbol")
    with col_ctrl[1]:
        min_years = st.selectbox("最少年数", ["5年", "10年", "15年", "全部"], key="seas_years")

    sge_df = fetch_sge_hist(symbol=symbol)
    if sge_df is None or sge_df.empty:
        st.warning("SGE历史数据获取失败")
        return

    if "close" not in sge_df.columns:
        for c in sge_df.columns:
            if "收盘" in c or "close" in c.lower():
                sge_df["close"] = pd.to_numeric(sge_df[c], errors="coerce")
                break
    sge_df["close"] = pd.to_numeric(sge_df["close"], errors="coerce")

    monthly = calc_monthly_returns(sge_df)
    if monthly.empty:
        st.info("数据不足，无法计算月度收益率")
        return

    year_map = {"5年": 5, "10年": 10, "15年": 15, "全部": 0}
    min_y = year_map.get(min_years, 0)

    # 数据充足性告警：过滤前用全量数据评估，避免静默用不足 2 年的数据冒充 5/10 年分析
    actual_years = int(monthly["year"].nunique())
    notice = data_sufficiency_notice(actual_years, len(monthly), min_y)
    if notice:
        st.warning(notice)
    if min_y == 15:
        st.caption(f"注：上游 SGE 历史约 {UPSTREAM_MAX_YEARS} 年，「15年」档通常无法被满足。")

    if min_y > 0:
        latest_year = monthly["year"].max()
        monthly = monthly[monthly["year"] >= latest_year - min_y + 1]
        if monthly.empty:
            st.warning("所选年数范围内没有可用数据，已停止渲染。")
            return

    pivot = monthly.pivot_table(index="year", columns="month", values="monthly_return")
    pivot = pivot.reindex(columns=range(1, 13))
    years = [str(y) for y in pivot.index]

    fig_heat = go.Figure(data=go.Heatmap(
        z=pivot.values * 100,
        x=MONTH_LABELS, y=years,
        colorscale=[[0, "#26a69a"], [0.5, "#1a1a2e"], [1, "#ef5350"]],
        zmid=0,
        text=pivot.values * 100,
        texttemplate="%{text:.1f}%",
        textfont=dict(size=9),
        hovertemplate="%{y}年%{x}: %{text:.2f}%<extra></extra>",
    ))
    fig_heat.update_layout(
        title=dict(text=f"{symbol} 月度收益率热力图 ({len(years)}年)", font=dict(size=14)),
        xaxis=dict(gridcolor="#333", side="top"),
        yaxis=dict(gridcolor="#333", autorange="reversed"),
        height=max(300, len(years) * 28 + 80),
        **base_layout(margin=dict(l=50, r=30, t=50, b=30)),
    )
    render_chart(fig_heat)

    # 月度统计柱状图
    stats = monthly.groupby("month")["monthly_return"].agg(["mean", "std", "count", lambda x: (x > 0).sum()])
    stats.columns = ["avg_return", "std_return", "count", "up_count"]
    stats["up_prob"] = stats["up_count"] / stats["count"] * 100
    stats = stats.reindex(range(1, 13))

    fig_bar = make_subplots(specs=[[{"secondary_y": True}]])
    bar_colors = ["#ef5350" if v >= 0 else "#26a69a" for v in stats["avg_return"]]
    fig_bar.add_trace(go.Bar(
        x=MONTH_LABELS, y=stats["avg_return"] * 100,
        name="平均收益率(%)", marker_color=bar_colors, opacity=0.8,
    ), secondary_y=False)
    fig_bar.add_trace(go.Scatter(
        x=MONTH_LABELS, y=stats["up_prob"],
        name="上涨概率(%)", mode="lines+markers+text",
        line=dict(color="#FFD700", width=2), marker=dict(size=6),
        text=[f"{v:.0f}%" for v in stats["up_prob"]],
        textposition="top center", textfont=dict(size=9, color="#FFD700"),
    ), secondary_y=True)

    current_month = pd.Timestamp.now().month
    curr_idx = current_month - 1
    fig_bar.add_vline(x=curr_idx, line_dash="dash", line_color="#FFD700", opacity=0.5)
    curr_avg = stats["avg_return"].iloc[curr_idx] * 100
    fig_bar.add_annotation(
        x=curr_idx, y=curr_avg * 1.5 if curr_avg > 0 else curr_avg * 0.5,
        text="当前月份", showarrow=True, font=dict(color="#FFD700", size=11), arrowhead=2,
    )
    fig_bar.update_layout(
        title=dict(text=f"月度统计汇总 ({len(years)}年数据)", font=dict(size=14)),
        xaxis=dict(gridcolor="#333"), height=400, **base_layout(),
    )
    fig_bar.update_yaxes(title_text="平均收益率(%)", gridcolor="#333", secondary_y=False)
    fig_bar.update_yaxes(title_text="上涨概率(%)", range=[0, 100], gridcolor="#333", secondary_y=True)
    render_chart(fig_bar)

    st.markdown("---")
    st.markdown("**季节性规律摘要**")
    best_month = stats["avg_return"].idxmax()
    worst_month = stats["avg_return"].idxmin()
    best_prob_month = stats["up_prob"].idxmax()

    # 红涨绿跌（A股惯例）：delta 必须以 +/- 开头，Streamlit 才能按符号着色。
    # 配合 delta_color="inverse"：正收益→红、负收益→绿，与热力图/柱状图配色一致。
    # 注意：原写法 f"平均 {x:.2f}%" 不以符号开头，Streamlit 无法判向，故摘要区无颜色。
    best_ret = stats["avg_return"].iloc[best_month - 1] * 100
    worst_ret = stats["avg_return"].iloc[worst_month - 1] * 100

    def _ret_with_sign(v: float) -> str:
        return f"{v:+.2f}%" if pd.notna(v) else "—"

    def _inverse(v: float) -> str:
        return "inverse" if pd.notna(v) else "off"

    s1, s2, s3 = st.columns(3)
    s1.metric("最强月份", MONTH_LABELS[best_month - 1],
              _ret_with_sign(best_ret), delta_color=_inverse(best_ret))
    s2.metric("最弱月份", MONTH_LABELS[worst_month - 1],
              _ret_with_sign(worst_ret), delta_color=_inverse(worst_ret))
    # 上涨概率是概率值（非涨跌方向），保持中性不着色。
    s3.metric("上涨概率最高", MONTH_LABELS[best_prob_month - 1],
              f"{stats['up_prob'].iloc[best_prob_month - 1]:.0f}%", delta_color="off")
