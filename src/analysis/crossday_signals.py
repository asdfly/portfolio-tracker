# -*- coding: utf-8 -*-
"""⑤ 跨日跟踪判据的纯函数集合（无 DB / 无 IO 依赖，便于 CI 单测）。

设计动机（2026-11-30 跨日跟踪优化方案）：
- `gen_combo_report.py` 顶层即连库并跑快照熔断，无法被 tests 直接 import；
  把 ⑤ 块判据收敛到本模块，使两条数据纪律可被单测直接断言：
    ① 冻结值不得充当当前值（数据日 ≠ 基准日 ⇒ 标「—」）；
    ② 假阴性不得以 False 冒充（无法判定 ⇒ 标「无法判定」，不是「非第一」）。
- 判据单一来源：观测池 WATCH_SECTORS 与写入方 HEAVY_REFERENCE 严格同源。
  HEAVY_REFERENCE 是 `scripts/fetch_market_data.py:HEAVY` 的显式镜像，
  由 `tests/test_crossday_signals.py` 跨文件断言守门（防止一方改了另一方漏改）。
"""
from __future__ import annotations

# 军工系细分集合（与 fetch main_line / HEAVY 口径一致）
MIL_SECTORS = ('地面兵装Ⅱ', '航空装备Ⅱ', '军工电子Ⅱ', '航海装备Ⅱ', '航天装备Ⅱ')

# 写入方 scripts/fetch_market_data.py:HEAVY 的镜像（13 个板块，无「种植业」）。
# 🔴 必须与 fetch_market_data.HEAVY 保持集合一致；一致性由测试跨文件断言强制。
HEAVY_REFERENCE = (
    '航天装备Ⅱ', '军工电子Ⅱ', '地面兵装Ⅱ', '航空装备Ⅱ', '航海装备Ⅱ',
    '化学制药', '生物制品', '医疗服务', '证券Ⅱ',
    '电池', '光伏设备', '半导体', '通信设备',
)

# ⑤ 观测池 = 写入方 HEAVY（2026-11-30 移除「种植业」，由 14 → 13 个，严格同源）
# 历史缺陷：原 WATCH12 含「种植业」，而写入方从不采集该板块 ⇒ `None not in _m12`
# 恒为 False ⇒ mil_top_today 结构性假阴性（12 期 sidecar 全 False）。
WATCH_SECTORS = tuple(MIL_SECTORS) + (
    '化学制药', '生物制品', '医疗服务', '证券Ⅱ',
    '电池', '光伏设备', '半导体', '通信设备',
)


def watch_alignment(watch=WATCH_SECTORS, heavy=HEAVY_REFERENCE):
    """返回 (ok, missing_in_watch, extra_in_watch)：观测池须与写入方集合严格同源。"""
    w, h = set(watch), set(heavy)
    return (w == h, sorted(h - w), sorted(w - h))


def watch_missing_for_date(day_map, data_date, watch=WATCH_SECTORS):
    """返回 data_date 当日观测池中「无值」的板块列表。

    day_map: {date: {sector: change_pct}}（来自 sector_daily_change 全表）。
    """
    row = day_map.get(data_date, {}) if day_map else {}
    return [s for s in watch if row.get(s) is None]


def mil_top_state(today_best, watch_vals, missing):
    """判定「军工系当日最优是否为观测池第一」。

    返回 (state, top_bool_or_none)：
      - state='unjudgeable' 且 top=None：观测池缺员或值缺失 ⇒ 无法判定。
        数据纪律：此时**不得**用 False 冒充「非第一」（假阴性同理假阳性）。
      - state='ok' 且 top 为真实布尔：判据齐全，正常比较。
    """
    if missing or today_best is None or any(v is None for v in watch_vals):
        return 'unjudgeable', None
    return 'ok', bool(today_best == max(watch_vals) and today_best > 0)


# ---------------- P0-1 证券信号诚实闸门 ----------------

def sec_signal_state(rows, data_date, threshold=3):
    """证券净流出信号的状态判定（冻结值不得充当当前值）。

    rows: [(date, net_inflow_yi), ...] 按日期 DESC（来自 fund_flows，已排除混入源）。
    data_date: 组合数据基准日。threshold: 连续净流出趋势阈值（默认 3 日）。

    返回 dict：
      streak        倒推的连续净流出天数（**冻结时不可作为决策依据**）
      sig_date      最新数据日
      today_yi / prev_yi  最新/前一日净流入（亿元）
      usable        sig_date == data_date（数据新鲜，可用）
      stale_days    data_date - sig_date 的日历天数（不可用时的冻结时长）
      display       'live' | 'frozen'：渲染层据此决定输出数字还是「—」
      thresh_remain / triggered  仅 usable 时有意义；frozen 时置 None
    """
    sig_date = rows[0][0] if rows else None
    today_yi = rows[0][1] if rows else None
    prev_yi = rows[1][1] if len(rows) > 1 else None
    streak = 0
    for _d, yi in rows:
        if yi is None:
            break
        if yi < 0:
            streak += 1
        else:
            break
    usable = bool(sig_date and data_date and sig_date == data_date)
    stale_days = None
    if sig_date and data_date:
        try:
            from datetime import date as _dt
            stale_days = (_dt.fromisoformat(data_date) - _dt.fromisoformat(sig_date)).days
        except Exception:
            stale_days = None
    return {
        'streak': streak, 'sig_date': sig_date,
        'today_yi': today_yi, 'prev_yi': prev_yi,
        'usable': usable, 'stale_days': stale_days,
        'display': 'live' if usable else 'frozen',
        'thresh_remain': (max(0, threshold - streak) if usable else None),
        'triggered': (bool(streak >= threshold) if usable else None),
    }


def sec_display_text(state):
    """返回证券信号的（结论句, 阈值句）二元组，frozen 时禁出数字与「差 N 日」。

    数据纪律：冻结时主结论是「判定暂停，标 —」，冻结告警升格为主结论；
    禁止输出「当前 0 日 / 差 3 日」这种带告警的确定数字。
    """
    if state['display'] == 'frozen':
        sig = state['sig_date'] or '—'
        lag = state['stale_days']
        lag_txt = f'{lag} 日历日' if lag is not None else '多日'
        return (
            f'证券资金流数据源断采（最后数据日 {sig}，已滞后 {lag_txt}），'
            f'连续净流出判定暂停：<b>—</b>',
            '连续 3 日趋势阈值判定暂停（标 —），冻结值不作为决策依据',
        )
    return (
        f'当前 <b>{state["streak"]} 日</b>',
        f'距"连续 3 日趋势"阈值尚差 {state["thresh_remain"]} 日'
        + ('；已触发趋势确认' if state['triggered'] else ''),
    )


def aero_signal_state(rows, data_date):
    """航天ETF(159267) 资金流符号 + 新鲜度（P1-C 统一口径）。

    rows: [(date, net_inflow_yi), ...] DESC。
    返回 dict(sign, today_yi, prev_sign, sig_date, usable, stale_days, display)。
    """
    def _sign(yi):
        return '正' if (yi is not None and yi > 0) else ('负' if (yi is not None and yi < 0) else '—')

    sig_date = rows[0][0] if rows else None
    today_yi = rows[0][1] if rows else None
    prev_sign = _sign(rows[1][1]) if len(rows) > 1 else None
    usable = bool(sig_date and data_date and sig_date == data_date)
    stale_days = None
    if sig_date and data_date:
        try:
            from datetime import date as _dt
            stale_days = (_dt.fromisoformat(data_date) - _dt.fromisoformat(sig_date)).days
        except Exception:
            stale_days = None
    return {
        'sign': _sign(today_yi), 'today_yi': today_yi, 'prev_sign': prev_sign,
        'sig_date': sig_date, 'usable': usable, 'stale_days': stale_days,
        'display': 'live' if usable else 'frozen',
    }


# ---------------- P1-C streak 陈旧硬闸门 ----------------

def freshness_gate(value, sig_date, data_date):
    """统一陈旧闸门：数据日 ≠ 基准日 ⇒ 返回 (None, True)，渲染层强制标「—（数据冻结）」。

    应用到 sec / mil / aero 三个跨日信号；禁止在 stale 时输出数字。
    """
    stale = not (sig_date and data_date and sig_date == data_date)
    return ((None, True) if stale else (value, False))


# ---------------- P1-A 信号源白名单策略 ----------------

# 每个跨日信号允许的 source 口径（杜绝「一半排除、一半不排除」）。
# 注：sec 仍保持 ths 口径（排除补数源），换源评估另行进行，不在本方案内擅自切源。
SOURCE_POLICY = {
    'sec': {'table': 'fund_flows', 'category': 'sector', 'name': '证券',
            'exclude_sources': ('westock_mcp', 'neodata_mcp'), 'primary': 'ths'},
    'aero': {'table': 'fund_flows', 'category': 'etf', 'code': '159267',
             'exclude_sources': (), 'primary': 'neodata_mcp'},
    'mil': {'table': 'sector_daily_change', 'source': 'neodata_q4', 'primary': 'neodata_q4'},
}


# ---------------- P1-B 跨日续接基准性质 ----------------

def continuity_basis(run_date, prev_run_date, data_date, prev_data_date, is_backfill=False):
    """返回本期相对上期的续接性质：'trading_day' / 'backfill_run' / 'same_data_date' / 'first'。

    - first: 无上期；
    - same_data_date: 两期数据日相同（周末补跑 / 同日重生成 / 盘前未结算）；
    - backfill_run: 本期或上期为回溯补跑（run_date ≠ 实际生成日）；
    - trading_day: 真实跨交易日推进。
    """
    if not prev_run_date:
        return 'first'
    if data_date and prev_data_date and data_date == prev_data_date:
        return 'same_data_date'
    if is_backfill:
        return 'backfill_run'
    return 'trading_day'


# ---------------- P2-A/B/C 可读性与演进 ----------------

SCHEMA_VERSION = 2

# ③ 块「与路径 X 维持条件」的路径由 MA20 位置 + 量能区间数据驱动（原硬编码 'A'）。
# 判据沿用本脚本既有 ma20_ok 语义：站稳 MA20 且量能 1.7–2.0 万亿舒适区 ⇒ A；
# 站稳 MA20 但量能偏离 ⇒ B；跌破 MA20 ⇒ C。
def phase_path(pos_to_ma20, amt_yi, ma20_ok):
    """返回路径标识 'A' / 'B' / 'C' / '—'（数据缺失）。"""
    if pos_to_ma20 is None or amt_yi is None:
        return '—'
    if ma20_ok:
        return 'A'
    if pos_to_ma20 > 0:
        return 'B'
    return 'C'


# ⑤ 块信号健康度总览：每信号 (usable, sig_date) → 一句汇总。
def signal_health(signals):
    """signals: dict(name -> {'usable': bool, 'sig_date': str|None})。

    返回 (available_n, frozen_n, text)：
      - 可用数：usable=True 的信号；
      - 冻结数：数据日 ≠ 基准日（usable=False）的信号；
      - text：一句可直接嵌入 HTML 的中文汇总。
    """
    total = len(signals)
    avail = sum(1 for v in signals.values() if v.get('usable'))
    frozen = total - avail
    detail = '；'.join(
        f"{name}{'🟢' if v.get('usable') else '🔴'}{v.get('sig_date') or '—'}"
        for name, v in signals.items()
    )
    return avail, frozen, f'信号健康度：🟢 可用 {avail} / 🔴 冻结或失效 {frozen}（{detail}）'


# ---------------- 30 日窗口跟踪（2026-12-01 升级：航天/医药/证券重点方向） ----------------

WINDOW_DAYS = 30

# 医药类 ETF 资金流聚合口径（gen 侧按 code 查 fund_flows category='etf'，单位元 → 亿元）
PHARMA_ETF_CODES = ('512010', '515120', '159992')
AERO_ETF_CODE = '159267'
# 医药板块日涨跌聚合口径（sector_daily_change sector_name）
PHARMA_SECTORS = ('化学制药', '生物制品', '医疗服务')

# 证券Ⅱ补数口径（2026-12-01 补全后纳入跨日跟踪窗口统计）：
# 与主线 ths「证券」序列严格分离。补数序列 name='证券Ⅱ'，source∈{neodata_mcp,westock_mcp}，
# 数据日 10-16~11-30；主线 name='证券' 冻结于 10-15（P0-1 闸门）。两口径禁拼接 streak。
SEC_PATCH_NAME = '证券Ⅱ'
# 2026-12-01 方案E1起纳入东财日更源 em_bk_push2his（与 neodata 同日 32/32 同号、
# |diff| 均值 0.12 亿，口径等价）；主线 P0-1 判据仍读 name='证券' 排除本清单全部源。
SEC_PATCH_SOURCES = ('neodata_mcp', 'westock_mcp', 'em_bk_push2his')
SEC_PATCH_LABEL = '证券Ⅱ补数口径（neodata_mcp+westock_mcp+em_bk_push2his）'


def sec_patch_window_text(st, patch_label=SEC_PATCH_LABEL, fmt=None):
    """证券Ⅱ补数序列的窗口统计 → 一行 HTML 描述（历史参照，非决策信号）。

    st: window_flow_stats 的返回 dict（sum_yi / recent5_sum 单位为亿元）。
    fmt: 数字格式化 callable（gen 侧传 `fy`；测试省略时用 str）。纪律：
      - 显式标注补数口径与数据日，绝不冒充主线 ths 信号；
      - 方向/净额仅供窗口跟踪描述，冻结（sig_date≠窗口末）时仍标历史参照；
      - 强制附「不接入连续净流出决策、与 ths 不可拼接」的口径声明。
    """
    _fmt = fmt or (lambda v: str(v))
    if st is None:
        return f"{patch_label}：无补数序列，标 —。"
    sig = st.get('sig_date') or '—'
    return (
        f"<b>{patch_label}</b>：补数序列数据日 {sig}，"
        f"{st.get('win_lo') or '—'}~{st.get('win_hi') or '—'} 窗口内正值 "
        f"{st.get('pos_days', 0)} 日 / 负值 {st.get('neg_days', 0)} 日"
        f"（缺 {st.get('missing_days', 0)} 日、有值但空 {st.get('null_days', 0)} 日），"
        f"净额 {_fmt(st.get('sum_yi'))}、近 5 个有值日 {_fmt(st.get('recent5_sum'))}，"
        f"方向「{st.get('direction', '—')}」；"
        f"<b>该口径仅窗口跟踪参照，不接入连续净流出决策信号，与 ths 冻结序列禁拼接</b>。")


def flow_direction(recent5_avg, window_avg):
    """由近 5 日均值 vs 全窗口均值判定资金流向演变，返回短标签。

    纪律：任一输入为 None 或样本不足 ⇒ 返回 '—'（不猜测方向）；
    两均值相等（含同为 0）⇒ '均衡'（增强/放缓必须严格不等才成立）。
    """
    if recent5_avg is None or window_avg is None:
        return '—'
    if recent5_avg > 0 and window_avg <= 0:
        return '近端转正'
    if recent5_avg < 0 and window_avg >= 0:
        return '近端转负'
    if recent5_avg == window_avg:
        return '均衡'
    if recent5_avg > 0:
        return '流入增强' if recent5_avg > window_avg else '流入放缓'
    if recent5_avg < 0:
        return '流出增强' if recent5_avg < window_avg else '流出放缓'
    return '均衡'


def window_flow_stats(rows, window_dates=None, data_date=None):
    """资金流序列的窗口统计（30 交易日；纪律：缺失日显式计数，不插值不补零）。

    rows: [(date, yi), ...] DESC（单位亿元；yi=None 表示当日有行但值缺失）。
    window_dates: 交易日历窗口（升序，最近 WINDOW_DAYS 个完整交易日）；None ⇒
                  按序列自身最近 WINDOW_DAYS 行计窗口（用于冻结序列的历史参照窗口）。

    返回 dict：
      sig_date        最新数据日（序列首行）
      usable/frozen   sig_date == data_date 时的 live/frozen 判定（data_date=None ⇒ frozen=False）
      win_lo/win_hi   窗口日期范围
      covered         窗口内有值日数（值非 None）
      missing_days    窗口内「日历有日但序列无行」日数（calendar 窗口时才有意义）
      null_days       窗口内「有行但值为 None」日数
      pos_days/neg_days  窗口内正值/负值日数
      sum_yi          窗口内正值+负值净额合计（None 值不计入，covered=0 ⇒ None）
      recent5_sum     最近 5 个有值日的净额合计（不足 5 日 ⇒ None）
      recent5_avg/window_avg  对应均值（None 同上）
      direction       flow_direction(recent5_avg, window_avg)
    """
    seq = [(d, v) for d, v in rows if v is not None]
    if window_dates is None:
        win = sorted(d for d, _ in seq[:WINDOW_DAYS])   # 行口径取最近 WINDOW_DAYS 行后排序
        missing_days = 0        # 行口径窗口：无「日历有日无行」概念
        rows_in_win = {d: dict(rows).get(d) for d in win}
    else:
        wset = set(window_dates)
        win = sorted(wset)
        rows_map = dict(rows)
        rows_in_win = {d: rows_map.get(d) for d in win}
        # 缺行日 = 日历有日但序列无行；「有行但值 None」属 null_days，不重复计入 missing
        missing_days = sum(1 for d in win if d not in rows_map)
    vals = [v for v in rows_in_win.values() if v is not None]
    sig_date = rows[0][0] if rows else None
    usable = bool(sig_date and data_date and sig_date == data_date)
    recent5_vals = [v for _, v in seq[:5]]
    return {
        'sig_date': sig_date,
        'usable': usable, 'frozen': not usable,
        'win_lo': win[0] if win else None, 'win_hi': win[-1] if win else None,
        'covered': len(vals), 'missing_days': missing_days,
        # null_days 仅计「有行但值 None」；缺行日已计入 missing_days（禁双重计数）
        'null_days': sum(1 for d, v in rows_in_win.items()
                         if v is None and (window_dates is None or d in rows_map)),
        'pos_days': sum(1 for v in vals if v > 0),
        'neg_days': sum(1 for v in vals if v < 0),
        'sum_yi': (sum(vals) if vals else None),
        'recent5_sum': (sum(recent5_vals) if len(recent5_vals) >= 5 else None),
        'recent5_avg': (sum(recent5_vals) / len(recent5_vals) if recent5_vals else None),
        'window_avg': (sum(vals) / len(vals) if vals else None),
        'direction': (flow_direction(
            sum(recent5_vals) / len(recent5_vals) if len(recent5_vals) >= 5 else None,
            sum(vals) / len(vals) if vals else None)),
    }


def window_change_stats(day_map, sectors, window_dates):
    """板块日涨跌序列的窗口统计（sector_daily_change 口径；纪律：缺员日显式计数）。

    day_map: {date: {sector: change_pct}}。
    sectors: 参与聚合的板块元组；单板块时 combined 即该板块自身。
    window_dates: 交易日历窗口（升序）。

    返回 dict：
      per: {sector: {'up','down','flat','null','mean','sum','best','worst'}}（best/worst=(date,val)）
      combined: 逐日取「当日有值板块的均值」聚合，统计字段同上 + 'null_days_all'
                （当日任一板块缺值的天数，显式暴露，不插值）
    """
    win = sorted(set(window_dates))

    def _stats(pairs):
        vals = [v for _, v in pairs if v is not None]
        if not vals:
            return {'up': 0, 'down': 0, 'flat': 0, 'null': len(pairs),
                    'mean': None, 'sum': None, 'best': None, 'worst': None}
        real = [(d, v) for d, v in pairs if v is not None]
        best = max(real, key=lambda p: p[1])
        worst = min(real, key=lambda p: p[1])
        return {
            'up': sum(1 for v in vals if v > 0),
            'down': sum(1 for v in vals if v < 0),
            'flat': sum(1 for v in vals if v == 0),
            'null': sum(1 for _, v in pairs if v is None),
            'mean': sum(vals) / len(vals), 'sum': sum(vals),
            'best': (best[0], best[1]), 'worst': (worst[0], worst[1]),
        }

    per = {}
    for s in sectors:
        per[s] = _stats([(d, (day_map.get(d) or {}).get(s)) for d in win])
    combo_pairs = []
    null_all_days = 0
    for d in win:
        row = day_map.get(d) or {}
        vals = [row.get(s) for s in sectors]
        avail = [v for v in vals if v is not None]
        if not avail:
            combo_pairs.append((d, None))
            null_all_days += 1
            continue
        if any(v is None for v in vals):
            null_all_days += 1
        combo_pairs.append((d, sum(avail) / len(avail)))
    combined = _stats(combo_pairs)
    combined['null_days_all'] = null_all_days
    return {'per': per, 'combined': combined, 'win_lo': win[0] if win else None,
            'win_hi': win[-1] if win else None, 'win_n': len(win)}
