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


# ---------------- 阶段 2：primary 切换常量（E2-a 达标后用户拍板，2026-12-14） ----------------
# 决策事实：证券决策级资金面 primary 从 ths「证券」（断采于 2026-10-15）切至
#   「证券Ⅱ」多源合并视图（neodata_mcp+westock_mcp+em_bk_push2his）。
# 🔴 口径切换点必须显式标注：历史 ths 段不与新段拼 streak（P1-2 铁律）。
SEC_PRIMARY_SWITCH_DATE = '2026-12-14'      # 决策生效运行日
SEC_PRIMARY_LABEL = '证券Ⅱ多源合并视图（neodata_mcp+westock_mcp+em_bk_push2his）'
SEC_PRIMARY_LEGACY = {'name': '证券', 'primary': 'ths', 'last_date': '2026-10-15'}
SEC_PRIMARY_MERGE_RULE = 'mean_per_trading_day'   # 同交易日多源取均值（E2-a 已验证同日 |diff|<1 亿且口径同号）


# ---------------- P1-A 信号源白名单策略 ----------------

# 每个跨日信号允许的 source 口径（杜绝「一半排除、一半不排除」）。
# 🔴 阶段 2（2026-12-14）：sec 已按 E2-a 达标切 primary 至「证券Ⅱ」多源合并视图；
#    历史 ths 口径见 SEC_PRIMARY_LEGACY，仅存档不参与新 streak。
SOURCE_POLICY = {
    'sec': {'table': 'fund_flows', 'category': 'sector', 'name': '证券Ⅱ',
            'include_sources': ('neodata_mcp', 'westock_mcp', 'em_bk_push2his'),
            'primary': 'sec_multi_merge', 'merge_rule': SEC_PRIMARY_MERGE_RULE,
            'switch_date': SEC_PRIMARY_SWITCH_DATE,
            'legacy': SEC_PRIMARY_LEGACY},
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


# ---------------- 阶段 1a：证券Ⅱ稳定供给判据（E2-a，不切 primary / 不解冻信号） ----------------
# 触发判据从「em_bk 源标签连续供给」改为「证券Ⅱ口径按交易日连续覆盖（不限 source 标签）」。
# 架构成因（2026-12-14 诊断）：collect_sector_fund_flow_em() 幂等守卫「同日已有任何 source
# 行则跳过」使 em_bk 源在 westock 先写入当日后必然写 0 行 ⇒ 按源标签计永远无法连续供给。
# 四项条件缺一不可（详见 docs/证券资金流数据问题评估与根治方案_2026-12-14.md 第六节）：
#   ① 以基准日结尾、按交易日连续覆盖 ≥ window 日（看数据日覆盖，不看单一 source 标签）
#   ② 基准日当日已覆盖（最新日缺席则「稳定供给」无从谈起）
#   ③ 窗口内同日多源 |diff| < max_diff_yi（口径稳定；差异用同日 max−min 度量）
#   ④ 切换点后最近 window 窗口内证券Ⅱ与 ths 主线零同日重叠（禁跨口径拼 streak，重现 P1-2
#      静默污染）。注意 E1 东财历史回填段（09-29~10-15）与 ths 有 8 日并存，属切换前的
#      既成事实，只作透明披露、不阻断判据——否则 ready 永不可达，重演源标签判据错误。
# 🔴 边界：ready=True 仅表示「稳定供给验证达标，可进入阶段 2 拍板」；本函数**不修改
#    SOURCE_POLICY、不切 primary、不解冻主线信号**（P0-1 闸门始终 retained）。
SEC_SUPPLY_WINDOW = 5
SEC_SUPPLY_MAX_DIFF_YI = 1.0


def sec_supply_readiness(patch_by_date, ths_dates, trading_days, asof_date,
                         window=SEC_SUPPLY_WINDOW, max_diff_yi=SEC_SUPPLY_MAX_DIFF_YI):
    """证券Ⅱ口径「稳定供给」判据（阶段 1a / E2-a）。

    纯函数：不连库、不写库、不改 SOURCE_POLICY。所有输入由调用方（gen 侧）从生产库聚合。

    patch_by_date: {date_str: [net_inflow_yi, ...]} 证券Ⅱ口径按交易日聚合的多源值，**不限
                   source 标签**（neodata_mcp / westock_mcp / em_bk_push2his 任一有值即算覆盖）；
                   值为 None 表示该日有行但无数值（不充当覆盖）。
    ths_dates:     主线 name='证券'（ths 口径，排除补数源）的数据日集合，用于零重叠检查。
    trading_days:  升序交易日字符串列表（调用方按交易日历构建），用于「连续覆盖」计数。
    asof_date:     组合数据基准日（最新应有数据的交易日）。
    window:        连续覆盖交易日阈值（默认 5）。
    max_diff_yi:   同日多源差异容差（亿元，默认 1；|diff| 严格小于才算稳定）。

    返回 dict：
      ready            四项条件全满足才 True（仅表「达标可拍板」，不自动切源）
      asof_covered     基准日是否被证券Ⅱ口径覆盖
      consecutive_days 以基准日结尾、按交易日倒推的连续覆盖天数（遇首个缺日即停）
      window_covered   最近 window 个交易日内被覆盖的天数（显式计缺，不插值）
      window / max_diff_yi / same_day_groups / max_same_day_diff_yi  判据参数与实测值
      diff_ok          窗口内同日多源差异是否全部 < max_diff_yi（无同日多源时 True 且显式标注）
      overlap_ths      最近 window 窗口内证券Ⅱ ∩ ths 同日重叠（应为空；非空即拒，禁拼接）
      overlap_ths_all  全历史证券Ⅱ ∩ ths 同日重叠（E1 回填既成事实，透明披露、不阻断）
      reasons          未达标原因列表（ready=True 时为空）
      display          一行中文结论（数字显式；缺项标「—」，不静默）
    """
    reasons = []
    trading_days = [str(d) for d in (trading_days or []) if d is not None]
    asof = str(asof_date) if asof_date is not None else None
    patch = patch_by_date or {}

    if not trading_days:
        return {
            'ready': False, 'asof_covered': False, 'consecutive_days': 0,
            'window_covered': 0, 'window': window, 'max_diff_yi': max_diff_yi,
            'same_day_groups': 0, 'max_same_day_diff_yi': None, 'diff_ok': False,
            'overlap_ths': [], 'overlap_ths_all': [],
            'reasons': ['交易日历为空，无法判定稳定供给'],
            'display': '证券Ⅱ稳定供给判据：交易日历为空，标 —（无法判定）。',
        }

    covered_all = {d for d, vals in patch.items()
                   if any(v is not None for v in (vals or []))}
    window_days = trading_days[-window:] if window > 0 else []
    window_covered = sum(1 for d in window_days if d in covered_all)

    # 同日多源差异（仅窗口内，体现「持续」稳定；历史离群点不永久污染判据）
    max_diff = None
    same_day_groups = 0
    diff_ok = True
    for d in window_days:
        vals = [v for v in patch.get(d, []) if v is not None]
        if len(vals) >= 2:
            same_day_groups += 1
            spread = max(vals) - min(vals)
            max_diff = spread if max_diff is None else max(max_diff, spread)
            if spread >= max_diff_yi:
                diff_ok = False

    # 零同日拼接：判据只约束「切换点后的最近 window 窗口」——E1 东财 push2his 历史回填
    #   自 09-29 起与 ths 主线（止于 10-15）有 8 日并存，属既成事实；若按全历史要求零
    #   重叠会让 ready 永远不可达，重演「按 em_bk 源标签计不可达」的错误（2026-12-14
    #   实测）。切换点后的干净连续序列才是 E2-a 要验证的对象，故 ready 判定用窗口内
    #   重叠；全历史重叠仅透明披露，不阻断。
    ths_set = {str(d) for d in (ths_dates or []) if d is not None}
    overlap_all = sorted(covered_all & ths_set)
    overlap = sorted(set(window_days) & ths_set & covered_all)

    asof_covered = bool(asof and asof in covered_all)
    consecutive = 0
    if asof and asof in trading_days:
        idx = trading_days.index(asof)
        for d in reversed(trading_days[:idx + 1]):
            if d in covered_all:
                consecutive += 1
            else:
                break

    checks = {
        'asof_covered': asof_covered,
        'consecutive_ok': consecutive >= window,
        'diff_ok': diff_ok,
        'no_ths_overlap': not overlap,
    }
    if not asof_covered:
        reasons.append(f'基准日 {asof or "—"} 无证券Ⅱ数据')
    if not checks['consecutive_ok']:
        reasons.append(f'连续覆盖 {consecutive}/{window} 交易日'
                       f'（最近 {window} 交易日覆盖 {window_covered}/{window}）')
    if not diff_ok:
        _d_txt = f'{max_diff:.2f}' if max_diff is not None else '—'
        reasons.append(f'同日多源最大差值 {_d_txt} 亿 ≥ {max_diff_yi} 亿'
                       f'（窗口内 {same_day_groups} 组同日多源）')
    if overlap:
        reasons.append(f'窗口内与 ths 主线同日重叠 {overlap}（禁跨口径拼接）')

    ready = all(checks.values())
    _md = f'{max_diff:.2f} 亿' if max_diff is not None else '—'
    _ov_txt = ('窗口内零同日重叠' if not overlap else f'窗口内同日重叠 {overlap}')
    _ov_all_txt = ('' if not overlap_all else
                   f'（切换前历史段另有 {len(overlap_all)} 日与 ths 并存，仅披露不阻断）')
    _verdict = ('四项条件达标，可进入阶段 2 拍板（本判据不自动切 primary、不解冻信号）'
                if ready else '未达标：' + '；'.join(reasons))
    display = (
        f'证券Ⅱ稳定供给判据（按数据日覆盖、不限 source）：连续覆盖 {consecutive}/{window} 交易日，'
        f'基准日 {asof or "—"}{"已覆盖" if asof_covered else "未覆盖"}，'
        f'同日多源最大差值 {_md}（阈值 <{max_diff_yi} 亿，窗口内 {same_day_groups} 组），'
        f'与 ths 主线{_ov_txt}{_ov_all_txt}；'
        f'{_verdict}')

    return {
        'ready': ready, 'asof_covered': asof_covered,
        'consecutive_days': consecutive, 'window_covered': window_covered,
        'window': window, 'max_diff_yi': max_diff_yi,
        'same_day_groups': same_day_groups, 'max_same_day_diff_yi': max_diff,
        'diff_ok': diff_ok, 'overlap_ths': overlap, 'overlap_ths_all': overlap_all,
        'reasons': reasons, 'display': display,
    }


def merge_sources_by_day(rows, rule=SEC_PRIMARY_MERGE_RULE):
    """阶段 2：把证券Ⅱ多源行按交易日合并为单一序列，供 sec_signal_state 判 streak。

    rows: [(date, net_inflow_yi, source), ...]（不限序，值可为 None）。
    rule: 'mean_per_trading_day'（同交易日多源取算术均值）。

    返回 [(date, merged_yi), ...] 按日期 DESC（与 sec_signal_state 输入约定一致）。

    纪律：
      - 同交易日多源必须先合并再判 streak，否则同日两条会被误计为连续 2 日（虚增 streak）；
        这是切换 primary 后最易静默出错处，故收敛为可单测纯函数。
      - 同日全为 None ⇒ merged=None（保留该日占位，供 freshness 判定，不丢弃）。
      - E2-a 已验证同日多源 |diff|<1 亿且口径同号（neodata vs 东财 32/32），故均值不失真；
        若未来同日差异超阈值，应由 sec_supply_readiness 先拦截，本函数不自行放宽。
    """
    buckets = {}
    for d, yi, src in rows:
        buckets.setdefault(d, []).append(yi)
    out = []
    for d in sorted(buckets, reverse=True):
        vals = [v for v in buckets[d] if v is not None]
        merged = (sum(vals) / len(vals)) if vals else None
        out.append((d, merged))
    return out


def sec_switch_note(switch_date=SEC_PRIMARY_SWITCH_DATE, legacy=SEC_PRIMARY_LEGACY,
                    label=SEC_PRIMARY_LABEL, data_date=None):
    """阶段 2 口径切换点标注（报告必须显式展示，禁静默切源）。

    返回一段中文说明：新 primary 口径 + 生效运行日 + 历史 ths 段不拼接声明。
    data_date 给定时补注「本报告数据基准日」，便于读者区分决策日与数据日。
    """
    _dd = f'；本报告数据基准日 {data_date}' if data_date else ''
    return (
        f'口径切换点：自 {switch_date} 起，证券决策级资金面 primary 由 '
        f'{legacy["primary"]} 口径（name=\'{legacy["name"]}\'，止于 {legacy["last_date"]}）'
        f'切至 {label}；历史 {legacy["primary"]} 段不与新段拼 streak、不参与当前趋势判定{_dd}。'
    )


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
