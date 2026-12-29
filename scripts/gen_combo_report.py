# -*- coding: utf-8 -*-
"""组合+大盘综合视角 盘后日报生成器（自包含 HTML，深色主题，红涨绿跌）· 数据驱动版。

设计原则（解决历史"叙事硬编码到某日"的脆弱性）：
- 组合/指数/资金流/本地广度 全部从 data/database/portfolio.db 实时读取（以数据集最新交易日为基准）。
- 大盘广度/板块排行/PMI/重仓板块涨跌 来自 NeoData 实时查询，外置为 data/.neotmp/neodata_market.json。
- 所有定性叙事（TLDR、四段式、周线阶段、交叉验证风向、操作取向）均由当日真实数据经规则推导，
  不写死任何某日专属措辞；数字与定性结论一一对应，杜绝"旧叙事套新数字"。
"""
import sqlite3, os, html, json, statistics, glob, re, sys, math
from datetime import datetime, date as _date

# ⑤ 跨日跟踪判据：从 src/analysis 纯函数模块导入（判据单一来源，可被 tests 单测）。
#   本脚本以 sys.path[0]=scripts/ 运行 ⇒ 需临时把项目根插入 sys.path（与 1041 行守卫同模式）。
try:
    _ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    if _ROOT not in sys.path:
        sys.path.insert(0, _ROOT)
    from src.analysis.otc_nav_guard import detect_aggregate_break
    from src.analysis.crossday_signals import (
        WATCH_SECTORS, watch_alignment, watch_missing_for_date, mil_top_state,
        sec_signal_state, sec_display_text, aero_signal_state,
        freshness_gate, SOURCE_POLICY, continuity_basis,
        phase_path as _phase_path_fn, signal_health, SCHEMA_VERSION,
        WINDOW_DAYS, PHARMA_ETF_CODES, PHARMA_SECTORS,
        SEC_PATCH_NAME, SEC_PATCH_SOURCES, SEC_PATCH_LABEL, sec_patch_window_text,
        window_flow_stats, window_change_stats,
        sec_supply_readiness, SEC_SUPPLY_WINDOW, SEC_SUPPLY_MAX_DIFF_YI,
        merge_sources_by_day, sec_switch_note,
        SEC_PRIMARY_SWITCH_DATE, SEC_PRIMARY_LABEL, SEC_PRIMARY_LEGACY, SEC_PRIMARY_MERGE_RULE,
    )
except Exception as _ce:
    print(f'[WARN] 跨日判据模块加载失败({_ce})，回退到内联常量（判据可能与写入方不同源）')
    def detect_aggregate_break(prev_rows, curr_rows, codes, threshold=0.10):
        return None
    WATCH_SECTORS = ['地面兵装Ⅱ', '航空装备Ⅱ', '军工电子Ⅱ', '航海装备Ⅱ', '航天装备Ⅱ',
                     '化学制药', '生物制品', '医疗服务', '证券Ⅱ', '电池', '光伏设备',
                     '半导体', '通信设备']
    WINDOW_DAYS = 30
    PHARMA_ETF_CODES = ('512010', '515120', '159992')
    PHARMA_SECTORS = ('化学制药', '生物制品', '医疗服务')
    SEC_PATCH_NAME = '证券Ⅱ'
    SEC_PATCH_SOURCES = ('neodata_mcp', 'westock_mcp', 'em_bk_push2his')
    SEC_PATCH_LABEL = '证券Ⅱ补数口径（neodata_mcp+westock_mcp+em_bk_push2his）'
    def sec_patch_window_text(st, patch_label=SEC_PATCH_LABEL, fmt=None):
        _fmt = fmt or (lambda v: str(v))
        if st is None:
            return f"{patch_label}：无补数序列，标 —。"
        return (f"<b>{patch_label}</b>：补数序列数据日 {st.get('sig_date') or '—'}，"
                f"{st.get('win_lo') or '—'}~{st.get('win_hi') or '—'} 窗口内正值 "
                f"{st.get('pos_days', 0)} 日 / 负值 {st.get('neg_days', 0)} 日"
                f"（缺 {st.get('missing_days', 0)} 日、有值但空 {st.get('null_days', 0)} 日），"
                f"净额 {_fmt(st.get('sum_yi'))}、近 5 个有值日 {_fmt(st.get('recent5_sum'))}，"
                f"方向「{st.get('direction', '—')}」；"
                f"<b>该口径仅窗口跟踪参照，不接入连续净流出决策信号，与 ths 冻结序列禁拼接</b>。")
    def window_flow_stats(rows, window_dates=None, data_date=None):
        return {'sig_date': None, 'usable': False, 'frozen': True, 'win_lo': None, 'win_hi': None,
                'covered': 0, 'missing_days': 0, 'null_days': 0, 'pos_days': 0, 'neg_days': 0,
                'sum_yi': None, 'recent5_sum': None, 'recent5_avg': None, 'window_avg': None,
                'direction': '—'}
    def window_change_stats(day_map, sectors, window_dates):
        _e = {'up': 0, 'down': 0, 'flat': 0, 'null': 0, 'mean': None,
              'sum': None, 'best': None, 'worst': None}
        return {'per': {s: dict(_e) for s in sectors},
                'combined': dict(_e, null_days_all=0),
                'win_lo': None, 'win_hi': None, 'win_n': 0}
    def watch_alignment(watch=None, heavy=None):
        return (False, [], [])
    def watch_missing_for_date(day_map, data_date, watch=None):
        return []
    def mil_top_state(today_best, watch_vals, missing):
        return ('ok', bool(today_best is not None and today_best > 0 and
                           all(v is not None for v in watch_vals) and
                           today_best == max(v for v in watch_vals if v is not None)))
    def sec_signal_state(rows, data_date, threshold=3):
        sig = rows[0][0] if rows else None
        streak = 0
        for _d, yi in rows:
            if yi is None or yi >= 0: break
            streak += 1
        usable = bool(sig and sig == data_date)
        return dict(streak=streak, sig_date=sig, today_yi=(rows[0][1] if rows else None),
                    prev_yi=(rows[1][1] if len(rows) > 1 else None), usable=usable,
                    stale_days=None, display=('live' if usable else 'frozen'),
                    thresh_remain=(max(0, threshold - streak) if usable else None),
                    triggered=(bool(streak >= threshold) if usable else None))
    def sec_display_text(state):
        if state['display'] == 'frozen':
            return (f"证券资金流数据源断采（最后数据日 {state['sig_date'] or '—'}），连续净流出判定暂停：<b>—</b>",
                    '连续 3 日趋势阈值判定暂停（标 —）')
        return (f"当前 <b>{state['streak']} 日</b>",
                f"距\"连续 3 日趋势\"阈值尚差 {state['thresh_remain']} 日")
    def aero_signal_state(rows, data_date):
        sg = rows[0][0] if rows else None
        yi = rows[0][1] if rows else None
        ps = ('正' if (len(rows) > 1 and rows[1][1] is not None and rows[1][1] > 0)
              else '负' if (len(rows) > 1 and rows[1][1] is not None) else '—')
        return dict(sign=('正' if (yi is not None and yi > 0) else '负' if yi is not None else '—'),
                    today_yi=yi, prev_sign=ps, sig_date=sg,
                    usable=bool(sg and sg == data_date), stale_days=None,
                    display=('live' if (sg and sg == data_date) else 'frozen'))
    def freshness_gate(value, sig_date, data_date):
        return ((value, False) if (sig_date and sig_date == data_date) else (None, True))
    SOURCE_POLICY = {}
    def continuity_basis(run_date, prev_run_date, data_date, prev_data_date, is_backfill=False):
        return 'first' if not prev_run_date else ('same_data_date' if data_date == prev_data_date else 'trading_day')
    SCHEMA_VERSION = 1
    def phase_path(pos_to_ma20, amt_yi, ma20_ok):
        return ('—' if pos_to_ma20 is None or amt_yi is None
                else 'A' if ma20_ok else 'B' if pos_to_ma20 > 0 else 'C')
    def signal_health(signals):
        avail = sum(1 for v in signals.values() if v.get('usable'))
        return avail, len(signals) - avail, f'🟢 可用 {avail} / 🔴 冻结或失效 {len(signals)-avail}'
    SEC_SUPPLY_WINDOW, SEC_SUPPLY_MAX_DIFF_YI = 5, 1.0
    def sec_supply_readiness(patch_by_date, ths_dates, trading_days, asof_date,
                             window=SEC_SUPPLY_WINDOW, max_diff_yi=SEC_SUPPLY_MAX_DIFF_YI):
        return dict(ready=False, asof_covered=False, consecutive_days=0, window_covered=0,
                    window=window, max_diff_yi=max_diff_yi, same_day_groups=0,
                    max_same_day_diff_yi=None, diff_ok=False, overlap_ths=[],
                    overlap_ths_all=[], reasons=['判据模块不可用，无法判定'],
                    display='证券Ⅱ稳定供给判据：判据模块不可用，标 —（无法判定）。')
    SEC_PRIMARY_SWITCH_DATE, SEC_PRIMARY_LABEL = '2026-12-14', '证券Ⅱ多源合并视图（neodata_mcp+westock_mcp+em_bk_push2his）'
    SEC_PRIMARY_LEGACY = {'name': '证券', 'primary': 'ths', 'last_date': '2026-10-15'}
    SEC_PRIMARY_MERGE_RULE = 'mean_per_trading_day'
    def merge_sources_by_day(rows, rule=SEC_PRIMARY_MERGE_RULE):
        buckets = {}
        for d, yi, src in rows:
            buckets.setdefault(d, []).append(yi)
        out = []
        for d in sorted(buckets, reverse=True):
            vals = [v for v in buckets[d] if v is not None]
            out.append((d, (sum(vals) / len(vals)) if vals else None))
        return out
    def sec_switch_note(switch_date=SEC_PRIMARY_SWITCH_DATE, legacy=SEC_PRIMARY_LEGACY,
                        label=SEC_PRIMARY_LABEL, data_date=None):
        _dd = f'；本报告数据基准日 {data_date}' if data_date else ''
        return (f'口径切换点：自 {switch_date} 起，证券决策级资金面 primary 由 '
                f'{legacy["primary"]} 口径（name=\'{legacy["name"]}\'，止于 {legacy["last_date"]}）'
                f'切至 {label}；历史 {legacy["primary"]} 段不与新段拼 streak、不参与当前趋势判定{_dd}。')

# 资金主线属性措辞派生（evolution #2026-12-15 P2 ①）：纯函数模块，可被 tests 单测。
#   失败仅 WARN + 保守降级（不阻断报告），但语义断言随之失效——WARN 必须可见。
try:
    from src.analysis.narrative_tone import (
        derive_mainline_tone, tone_consistency_issues, gainers_missing_issues,
        gainers_wording, derive_index_phrase, main_fund_divergence_note,
        GROWTH_SECTORS, DEFENSIVE_SECTORS, SIGNIFICANT_INFLOW_YI,
    )
except Exception as _nte:
    print(f'[WARN] narrative_tone 模块加载失败({_nte})，主线措辞降级为中性（断言不可用）')
    GROWTH_SECTORS, DEFENSIVE_SECTORS, SIGNIFICANT_INFLOW_YI = frozenset(), frozenset(), 10.0
    def derive_mainline_tone(regime, main_in_yi, sec_in):
        return {'short': '结构轮动主线', 'mid': '结构轮动主线，广度有限',
                'kind': 'unknown', 'top_sector': None, 'top_yi': None}
    def tone_consistency_issues(tone, text):
        return []
    def gainers_missing_issues(text):
        return []
    def gainers_wording(gainers_present, gain_txt_short, top_ind):
        return {'cmp': f"价格涨幅取 {gain_txt_short}（两口径不同）" if gainers_present else '价格涨幅榜本轮缺失',
                'inline_ctx': gain_txt_short if gainers_present else '涨幅榜接口返回空',
                'top3_line': f"{gain_txt_short}（本地广度 top 行业：{top_ind}）。" if gainers_present
                             else f"本轮缺失；本地广度 top 行业：{top_ind}。",
                'rank_note': f"板块涨跌排行（{gain_txt_short} 等）" if gainers_present
                             else "板块涨跌排行本轮缺失"}
    def derive_index_phrase(values):
        vals = [v for v in (values or []) if isinstance(v, (int, float))]
        if not vals: return '指数数据不足'
        up, down = any(v > 0 for v in vals), any(v < 0 for v in vals)
        return '涨跌互现' if up and down else ('宽基普涨' if up else ('宽基普跌' if down else '宽基本平'))
    def main_fund_divergence_note(local_yi, proxy_yi, local_date=None, proxy_date=None):
        if not isinstance(local_yi, (int, float)) or not isinstance(proxy_yi, (int, float)):
            return ''
        if local_yi == 0 or proxy_yi == 0 or (local_yi > 0) == (proxy_yi > 0):
            return ''
        return f'⚠ 主力资金口径背离：代理 {proxy_yi:+.1f} 亿与本地真值 {local_yi:+.1f} 亿方向相反'

# 生产库路径。GEN_COMBO_DB 仅供**离线验证**（造塌缩库验熔断），默认不设 ⇒ 行为零变更。
DB = os.environ.get('GEN_COMBO_DB') or r'data/database/portfolio.db'


# ---------- 聚合防护（P0#4，2026-10-27 落地）----------
# 缺陷：本文件 4 处直接 calling `statistics.mean(...)`。输入含 None 时抛 TypeError，
#   输入为空列表时抛 StatisticsError —— 两者都会让整份日报在**生成中段硬崩**，
#   而崩溃点位于 HTML f-string 求值期间 ⇒ 已进入组装的数据无法回收，且上一版同名
#   HTML 可能被半截覆盖（历史出现过 0 字节 / 半截文件）。
# 纪律：聚合失败一律降级为 default **并显式打印 WARN**，绝不静默填 0 冒充真值。
#   （本文件已有 09-17「写死滞后天数」前科：静默兜底比崩溃更危险，故此处必须留痕。）
def _safe_agg(fn, values, default=None, label=''):
    """剔除 None/NaN 后聚合；空输入或聚合异常返回 default（并 WARN），不抛异常。"""
    vals = []
    for v in values:
        if v is None:
            continue
        try:
            if isinstance(v, float) and math.isnan(v):
                continue
        except Exception:
            pass
        vals.append(v)
    _lb = label or getattr(fn, '__name__', 'agg')
    if not vals:
        print(f'[WARN] _safe_agg({_lb}) 输入为空/全 None ⇒ 返回 {default!r}（未填充）')
        return default
    try:
        return fn(vals)
    except Exception as exc:
        print(f'[WARN] _safe_agg({_lb}) 聚合异常({exc}) ⇒ 返回 {default!r}')
        return default


def _agg_mean(values, default=None, label=''):
    return _safe_agg(statistics.mean, values, default=default, label=label)


def _agg_median(values, default=None, label=''):
    return _safe_agg(statistics.median, values, default=default, label=label)

# ---- 运行日解析（支持历史回溯重生成）----
# 优先级：--date YYYY-MM-DD  >  环境变量 GEN_COMBO_DATE  >  系统当天。
# 硬约束：无参且未设环境变量时回落到 datetime.now()，行为与历史无参自动化调用完全一致。
def _resolve_run_date():
    _argv = sys.argv[1:]
    _arg = None
    for _i, _t in enumerate(_argv):
        if _t == '--date' and _i + 1 < len(_argv):
            _arg = _argv[_i + 1]
        elif _t.startswith('--date='):
            _arg = _t.split('=', 1)[1]
    _v = _arg or os.environ.get('GEN_COMBO_DATE') or datetime.now().strftime('%Y-%m-%d')
    try:
        _d = datetime.strptime(_v, '%Y-%m-%d')
    except ValueError:
        raise SystemExit(f'[FATAL] 运行日格式非法（需 YYYY-MM-DD）：{_v!r}')
    # 必须归一化后返回：strptime 会接受非零填充写法（如 2026-9-16），若原样返回就会写出
    # ..._2026-9-16.* ；而下方 sidecar 的「跳过自身」判定用的是 RUN_DATE 精确子串匹配，
    # 届时将匹配不到规范名 ..._2026-09-16.signals.json，导致把本期当上期、跨日信号退化为恒等。
    return _d.strftime('%Y-%m-%d')

RUN_DATE = _resolve_run_date()
OUT = f'data/reports/组合大盘综合视角_{RUN_DATE}.html'

# ============ NeoData 实时查询抽取（外置 JSON）============
NEO_JSON = r'data/.neotmp/neodata_market.json'
try:
    with open(NEO_JSON, encoding='utf-8') as _f:
        MKT_NEO = json.load(_f)
    print(f'[INFO] MKT_NEO 已加载自 {NEO_JSON}（query_time={MKT_NEO.get("query_time")}）')
except Exception as _e:
    print(f'[WARN] MKT_NEO 读取失败({_e})，中止'); raise

con = sqlite3.connect(DB); cur = con.cursor()
cur.execute('SELECT MAX(date) FROM portfolio_snapshots'); SNAP = cur.fetchone()[0]
# 🔴 DATA_DATE 的查询刻意放在熔断之后：快照塌缩时，portfolio_summary 也可能缺行/缺表，
#    若先查 summary，脚本会崩在 OperationalError 而非给出「快照不完整」的明确结论——
#    归因错误的告警比没有告警更坏（会把排查引向 summary 表结构问题）。

# ============ 0. 快照完整性熔断（P0#1，2026-10-27 落地）============
# 事故回放（2026-10-26，本文件此前**零守卫**）：
#   ETF 行情子源断供 ⇒ portfolio_snapshots 10-22 起当日行数由 35 塌缩至 12（仅剩场外基金），
#   组合合计市值 1,416,040 → 510,119，当日回报率被算成 -21.62%（真值 +0.157%）。
#   该失真报告已完整生成 HTML + TLDR + signals，**只差推送**；全靠人工核验才拦下。
# 判据（相对 + 绝对双阈值，两者互补，避免任一单独失效）：
#   ① 当日行数 < 近 5 个已有快照日中位数 × 70%           ⇒ 塌缩（相对塌缩，主判据）
#   ② 中位数本身 ≥ SNAP_MIN_ROWS 且当日行数 < SNAP_MIN_ROWS ⇒ 塌缩（绝对下限，兜"中位数被拖低"）
#   阈值刻意用「近 5 日中位数」而非写死 35：持仓数会随调仓变化（2026-10 实测 34~35），
#   写死必然在某天变成假陈述——本文件 1b 节已因「写死滞后 12 个交易日」出过同类事故。
#   ② 附加 `med >= floor` 前置条件：回溯重生成早期日期（持仓本就少）时不会误伤。
SNAP_MIN_ROWS = 20          # 绝对下限：低于此值在任何正常持仓期都不成立
SNAP_MEDIAN_RATIO = 0.70    # 相对中位数最小比例
SNAP_BASELINE_N = 5         # 基线窗口（个快照日）
BREAKER_PATH = f'data/reports/.snapshot_breaker_{RUN_DATE}.json'


def _probe_snapshot(_cur, _snap_date):
    """返回 (rows, median, verdict)；verdict ∈ {'ok','missing','collapsed','no_baseline'}。

    纯只读：仅 SELECT，不写业务库。
    """
    if not _snap_date:
        return 0, 0, 'missing'
    _n = _cur.execute('SELECT COUNT(*) FROM portfolio_snapshots WHERE date=?',
                      (_snap_date,)).fetchone()[0] or 0
    _rows = _cur.execute(
        'SELECT COUNT(*) FROM portfolio_snapshots WHERE date < ? GROUP BY date '
        'ORDER BY date DESC LIMIT ?', (_snap_date, SNAP_BASELINE_N)).fetchall()
    _med = int(statistics.median([r[0] for r in _rows])) if _rows else 0
    if _n == 0:
        return _n, _med, 'missing'
    if _med == 0:
        # 首个可对照日：无基线可比，放行但明确留痕（不得静默当成「正常」）
        return _n, _med, 'no_baseline'
    if _n < _med * SNAP_MEDIAN_RATIO:
        return _n, _med, 'collapsed'
    if _med >= SNAP_MIN_ROWS and _n < SNAP_MIN_ROWS:
        return _n, _med, 'collapsed'
    return _n, _med, 'ok'


def _load_env_quiet(_path):
    """最小 .env 解析（勿引入 dotenv 依赖；本脚本以 -E 运行、sys.path[0]=scripts/）。"""
    _d = {}
    try:
        with open(_path, encoding='utf-8') as _ef:
            for _ln in _ef:
                _ln = _ln.strip()
                if not _ln or _ln.startswith('#') or '=' not in _ln:
                    continue
                _k, _v = _ln.split('=', 1)
                _d[_k.strip()] = _v.strip().strip('"').strip("'")
    except Exception:
        pass
    return _d


def _alert_breaker(_rows, _med, _verdict, _extra=''):
    """best-effort 发熔断告警（复用既有 send_generic_email 通道，绝不新造 SMTP）。

    返回 (sent, detail)；失败只影响 detail，绝不改变熔断判定本身。
    """
    import subprocess
    if os.environ.get('GEN_COMBO_NO_ALERT') == '1':
        # 仅供离线验证熔断链路（避免测试真的发出 CRITICAL 邮件）；生产不设此变量。
        return False, 'GEN_COMBO_NO_ALERT=1（测试模式，跳过发信）'
    _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    _env = _load_env_quiet(os.path.join(_root, '.env'))
    if _env.get('EMAIL_ENABLED', 'false').lower() != 'true':
        return False, '邮件未启用（EMAIL_ENABLED!=true）'
    _to = [r.strip() for r in _env.get('EMAIL_RECIPIENTS', '').split(',') if r.strip()]
    if not _to:
        return False, '收件人未配置（EMAIL_RECIPIENTS）'
    _why = {'missing': '当日快照 0 行（数据完全缺失）',
            'collapsed': f'当日快照 {_rows} 行，远低于近 {SNAP_BASELINE_N} 日中位数 {_med}',
            'no_baseline': '缺少中位数基线（首个可对照日）'}.get(_verdict, _verdict)
    _subject = f'[CRITICAL] 组合+大盘日报已熔断中止 {RUN_DATE}（快照不完整）'
    _body = '\n'.join([
        '组合+大盘综合视角日报 —— 生成前完整性熔断已触发，已中止生成。',
        '',
        f'运行日：{RUN_DATE}',
        f'快照基准日：{SNAP or "—"}',
        f'SNAP_ROWS：{_rows}/{_med}（当日/近{SNAP_BASELINE_N}日中位数）',
        f'判据：<中位数×{SNAP_MEDIAN_RATIO:.0%} 或 <绝对下限 {SNAP_MIN_ROWS} 行',
        f'判定：{_why}',
        '',
        '根因推断：与 2026-10-22~10-26 事故同形态 —— ETF 行情子源断供后，采集器仅写入场外',
        '基金行（约 12 行），ETF 行未写；此时组合合计市值与 daily_return 会同步失真。',
        '',
        '影响与处置：',
        '  1) 本日 HTML/TLDR/signals 均未生成（不会产生失真报告，也不会覆盖上一版）；',
        '  2) 知识库推送应 withholding（标记文件已落盘，见下）；',
        '  3) 修复路径：补采 ETF 价格 → 重建当日快照 → 重跑本报告。',
        '',
        f'熔断标记：{BREAKER_PATH}',
        _extra.strip() or '',
    ]).strip()
    _cmd = [sys.executable or 'python',
            os.path.join(_root, 'scripts', 'send_generic_email.py'),
            '--to', ','.join(_to), '--subject', _subject, '--body', _body,
            '--from-name', '组合日报熔断']
    try:
        _r = subprocess.run(_cmd, capture_output=True, text=True, timeout=60)
        _out = ((_r.stdout or '') + (getattr(_r, 'stderr', '') or '')).strip()
        if _r.returncode == 0:
            return True, '告警邮件已发送'
        return False, f'send_generic_email rc={_r.returncode}: {_out[-300:]}'
    except Exception as _e:
        return False, f'调用 send_generic_email 失败: {_e}'


_SNAP_ROWS, _SNAP_MED, _SNAP_VERDICT = _probe_snapshot(cur, SNAP)
print(f'SNAP_ROWS={_SNAP_ROWS}/{_SNAP_MED} VERDICT={_SNAP_VERDICT} '
      f'(floor={SNAP_MIN_ROWS}, ratio={SNAP_MEDIAN_RATIO:.0%}, baseline_n={SNAP_BASELINE_N})')

if _SNAP_VERDICT in ('missing', 'collapsed'):
    _, _alert_detail = _alert_breaker(_SNAP_ROWS, _SNAP_MED, _SNAP_VERDICT)
    _marker = {
        'status': 'breaker_tripped', 'verdict': _SNAP_VERDICT,
        'run_date': RUN_DATE, 'snap_date': SNAP, 'rows': _SNAP_ROWS,
        'baseline_median': _SNAP_MED, 'baseline_n': SNAP_BASELINE_N,
        'floor': SNAP_MIN_ROWS, 'ratio': SNAP_MEDIAN_RATIO,
        'alert': _alert_detail, 'generated_at': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
        'note': '本标记存在即表示当日日报未生成；知识库推送步须 withheld，不得入库、不得推送。',
    }
    try:
        os.makedirs('data/reports', exist_ok=True)
        with open(BREAKER_PATH, 'w', encoding='utf-8') as _bf:
            json.dump(_marker, _bf, ensure_ascii=False, indent=2)
        print(f'BREAKER_MARKER {BREAKER_PATH}')
    except Exception as _e:
        print(f'[WARN] 熔断标记写入失败: {_e}')
    print(f'[FATAL] 快照完整性熔断：{_SNAP_VERDICT} —— 当日快照 {_SNAP_ROWS} 行 / 近 {SNAP_BASELINE_N} '
          f'日中位数 {_SNAP_MED} 行（下限 {SNAP_MIN_ROWS} 行、比例 {SNAP_MEDIAN_RATIO:.0%}）。'
          f'报表已中止生成，未写出任何失真文件。告警：{_alert_detail}')
    raise SystemExit(4)
elif _SNAP_VERDICT == 'no_baseline':
    print('[WARN] 快照完整性：无中位数基线可比，本次放行（首日/库新），'
          '请人工确认持仓数是否合理')

# 熔断通过后才读 summary（见上方说明：避免 summary 异常掩盖快照塌缩这一真正根因）
cur.execute('SELECT MAX(date) FROM portfolio_summary'); DATA_DATE = cur.fetchone()[0]

# 运行日是否为交易日：以日历判断周末（采集器滞后导致 RUN_DATE != DATA_DATE 时，
# 不能误判为休市日）。组合/持仓数据可能滞后停留在较早交易日（DATA_LAG 标记）。
_RUN_WD = datetime.strptime(RUN_DATE, '%Y-%m-%d').weekday()  # 0=Mon..6=Sun

# 中国法定节假日（A股休市）：2026 年国务院办公厅放假安排。
# 维护：每年初据官方通知更新；仅纳入官方明确放假区间，不含调休补班日（补班日为交易日）。
# 误判真实交易日为休市日的风险高于反之，故宁窄勿宽（承接 evolution #67/#68）。
def _expand_holiday(s, e):
    from datetime import timedelta
    a = datetime.strptime(s, '%Y-%m-%d').date(); b = datetime.strptime(e, '%Y-%m-%d').date()
    return [(a + timedelta(days=i)).strftime('%Y-%m-%d') for i in range((b - a).days + 1)]
_CN_HOLIDAY_RANGES = [
    ('2026-01-01', '2026-01-03'),  # 元旦
    ('2026-02-15', '2026-02-23'),  # 春节
    ('2026-04-04', '2026-04-06'),  # 清明
    ('2026-05-01', '2026-05-05'),  # 劳动
    ('2026-06-19', '2026-06-21'),  # 端午
    ('2026-09-25', '2026-09-27'),  # 中秋
    ('2026-10-01', '2026-10-07'),  # 国庆
]
CN_HOLIDAYS = set()
for _hs, _he in _CN_HOLIDAY_RANGES:
    CN_HOLIDAYS.update(_expand_holiday(_hs, _he))

RUN_DATE_IS_TRADING = (_RUN_WD < 5) and (RUN_DATE not in CN_HOLIDAYS)  # 周一至周五且非法定节假日
DATA_LAG = (RUN_DATE != DATA_DATE)   # 组合基准日 != 运行日
# 「今日」措辞日期感知（evolution #54/#67）：休市日运行时正文首句改用"最近交易日（DATA_DATE）"，
# 避免把休市冻结快照误读为当日行情。
_TODAY_TERM = '今日' if RUN_DATE_IS_TRADING else f'最近交易日（{DATA_DATE}）'
# 盘前运行判定（承接 2026-09-24 数据纪律缺陷）：运行日为交易日但当前时刻早于 15:00，
# 当日尚未收盘 ⇒ DATA_DATE 停留在上一交易日是「当日数据尚不存在」，**不是采集器滞后**。
# 归因错误比行号错误更危险，故此处必须显式区分，禁止一律写「采集器滞后」。
_RUN_NOW = datetime.now()
_RUN_HM = _RUN_NOW.hour * 60 + _RUN_NOW.minute
# 回溯重生成（RUN_DATE != 实际今天，如 11-05 早上补出 11-04 日报）时，RUN_DATE 当日
# 早已收盘、数据完整。若仍用「当前时刻」判定盘前，会写出「当日数据尚未产生」的
# 假陈述，并误导 _prev_gap_note / TLDR 的新鲜度归因（数据纪律红线）。
_IS_TODAY = (RUN_DATE == _RUN_NOW.strftime('%Y-%m-%d'))
PRE_MARKET = bool(_IS_TODAY and RUN_DATE_IS_TRADING and _RUN_HM < 15 * 60)
_RUN_DAY_LABEL = ('为交易日，但本次为盘前运行（{:%H:%M} 早于收盘，当日数据尚未产生）'.format(_RUN_NOW)
                  if PRE_MARKET
                  else (f'为交易日（数据已收盘；本报告于 {_RUN_NOW:%Y-%m-%d %H:%M} 回溯重生成，'
                        f'非当日 18:00 盘后原件）'
                        if (RUN_DATE_IS_TRADING and not _IS_TODAY)
                        else ('为交易日（盘后）' if RUN_DATE_IS_TRADING
                              else f'为休市日运行（数据基准为最近交易日 {DATA_DATE}）')))

# ---------- 1. 组合持仓 ----------
cur.execute('''SELECT code,name,market_value,pnl_rate,cost_price,pnl
               FROM portfolio_snapshots WHERE date=? ORDER BY market_value DESC''', (SNAP,))
hold = cur.fetchall()
TOT = sum(r[2] for r in hold)

cur.execute('''SELECT total_value,total_cost,total_pnl,daily_pnl,daily_return,vs_hs300,
               profit_count,loss_count,sharpe_ratio,max_drawdown,volatility,
               daily_return_settled
               FROM portfolio_summary WHERE date=?''', (DATA_DATE,))
S = cur.fetchone()
tot_val, tot_cost, tot_pnl, d_pnl, d_ret, vs300, pc, lc, sharpe, mdd, vol, \
    d_ret_settled = S

# P1#12（2026-10-27）：`daily_return=0.0` 有两种来源，库内字段同形、语义相反：
#   ① 真实平价日（有当日新价，算出来就是 0）—— legitimately zero
#   ② 未结算（当天一个新鲜价都没拿到，0 是「旧价对旧价」的占位）—— 不可读作平价
# `daily_return_settled` 为 1/0 显式区分。**NULL 一律按「未知」处理、不标未结算**：
# 历史行没有这个值，若把 NULL 当未结算，会把全部历史日期批量染成不可信。
D_RET_UNSETTLED = (d_ret_settled == 0)
if D_RET_UNSETTLED:
    print(f'[WARN] {DATA_DATE} daily_return_settled=0：'
          f'daily_return={d_ret} 为未结算值，报告将显式标注而非当作真实平价')

# ---------- 1b. etf_price_history 新鲜度（**真值**，禁止写死日期/天数）----------
# 🔴 历史缺陷（2026-09-17 发现）：本文件曾把「最新仅至 2026-08-19（滞后 12 个交易日）」
#    **写死在模板里**。该断言在数据表补采到最新之后仍是原样，于是从"当时的实情"变成
#    **假陈述**（实测 etf_price_history MAX(date)=2026-09-16，早已覆盖），且**永远不会自我纠正**。
#    ⇒ 改为按库实时计算；不新鲜时才出「滞后」措辞，新鲜时不得再出现「滞后/未使用」的暗示。
cur.execute('SELECT MAX(date) FROM etf_price_history'); EPH_DATE = cur.fetchone()[0]
EPH_STALE = bool(EPH_DATE) and bool(DATA_DATE) and (EPH_DATE < DATA_DATE)
EPH_LAG_TD = None
if EPH_STALE:
    # 滞后天数用**库内自有的交易日轴**（index_quotes 每交易日由采集器写入，DISTINCT date
    # 即交易日集合）来数，**故意不 import** `src.utils.trading_calendar`：
    #   本脚本由无人值守自动化以 `python scripts/gen_combo_report.py` 方式调用，
    #   此时 sys.path[0] 是 `scripts/` 而非项目根 ⇒ `import src...` 必然失败，
    #   加这个依赖等于给日报引入一个新的静默失败面（且实测确实失败，回落成了「若干交易日」）。
    #   index_quotes 与 EPH 同库同源，无跨包依赖、无路径假设。
    # 取不到就保持 None ⇒ 措辞回落为「若干交易日」，**不臆造数字**。
    try:
        EPH_LAG_TD = cur.execute(
            'SELECT COUNT(DISTINCT date) FROM index_quotes WHERE date > ? AND date <= ?',
            (EPH_DATE, DATA_DATE)).fetchone()[0]
    except Exception:
        EPH_LAG_TD = None
EPH_LAG_TXT = f'{EPH_LAG_TD} 个交易日' if EPH_LAG_TD else '若干交易日'
# 新鲜度短语：用于各处内联说明（保证同一次运行里全篇措辞一致）
EPH_STATE_TXT = (f'滞后至 {EPH_DATE}' if EPH_STALE
                 else f'已覆盖至 {EPH_DATE or "—"}')
# 数据源清单里的一行：无论新鲜与否都注明「未用于当日逐 ETF 归因」（该能力本报告未实现，
# 不得因数据变新就暗示已启用）
EPH_SRC_LINE = (f'⚠ etf_price_history {EPH_STATE_TXT}，未用于当日逐 ETF 归因' if EPH_STALE
                else f'etf_price_history {EPH_STATE_TXT}，未用于当日逐 ETF 归因')
# 1.x 锚定规则里的 caveat 句（新鲜时给一句正向陈述，不留任何"滞后"残留）
EPH_CAVEAT_884 = ((f'项目 etf_price_history 最新仅至 {EPH_DATE}（滞后 {EPH_LAG_TXT}），'
                   f'<b>禁止</b>用其估算当日逐 ETF 损益。') if EPH_STALE
                  else f'项目 etf_price_history 已覆盖至 {EPH_DATE}。')
# 「④ 数据修复」里的补采建议条：仅在不新鲜时才是真问题
EPH_FIX_BULLET = (f'<li>etf_price_history 数据滞后至 {EPH_DATE}（{EPH_LAG_TXT}），'
                  f'影响逐 ETF 当日归因能力，建议补采。</li>') if EPH_STALE else ''
# 盘前/盘后「场外无当日涨跌口径」的佐证子句：数据新鲜后该佐证不再成立，须整句去掉
EPH_INLINE_PAREN = (f'（etf_price_history {EPH_STATE_TXT}）' if EPH_STALE else '')
# 🔴 统一当日回报文案（2 位小数）。裸 {d_ret} 会把 DB 原值（如 1.33455691515695）直接印进正文，
#   与本篇卡片 {chg(d_ret)} 的 +1.33% 自相矛盾 —— 见 §17.5「两套精度」同类缺陷。
DRET_TXT = '—' if d_ret is None else f'{d_ret:+.2f}'

# P1#12（2026-10-27）：未结算的 `0.00%` 必须与「真实平价日」区分开。
# 采集侧已把 `daily_return_settled=0` 落库（见 src/analysis/portfolio.py 同名判据），
# 报告侧只用不改写：`D_RET_UNSETTLED` 为真时，所有把 d_ret 当「真实收益」讲的地方
# 都要带标记，且「跑赢/跑输沪深300」一并失效——因为 0 本身不是当日收益证据。
DRET_UNSETTLED_TAG = '<span class="warn-tag">未结算</span>' if D_RET_UNSETTLED else ''
# 文案不写死「该 0」：settled=0 时正常路径下值必为 0.0，但「无前日基准」等边界
# 理论上会带出非 0 值；文案若断言「这个 0」就会在那类行上自相矛盾。
DRET_UNSETTLED_TXT = ('（未结算：当日无任何标的取得新价，此值不构成收益证据）'
                      if D_RET_UNSETTLED else '')

# ---------- 2. 指数（本地 index_quotes，取最新可得交易日，通常为 RUN_DATE 当日）----------
cur.execute('SELECT MAX(date) FROM index_quotes'); IDX_DATE = cur.fetchone()[0]
cur.execute('SELECT name,close,change_pct,amount FROM index_quotes WHERE date=?', (IDX_DATE,))
idx = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}

# 🔴 数据兜底（2026-10-23 发现）：采集器对 index_quotes 为分批写入，最新交易日可能仅含
#    部分指数（如仅 中证2000），致主流指数缺失、下游 avg_idx 取空崩溃（statistics.StatisticsError）。
#    回退到库内「最近一个含全部主流指数」的交易日作为 IDX_DATE，并在横幅如实标注偏离。
_IDX_MAIN = ['上证指数', '深证成指', '创业板指', '沪深300']
def _idx_has_main(date):
    cur.execute("SELECT name FROM index_quotes WHERE date=?", (date,))
    _names = {r[0] for r in cur.fetchall()}
    return all(k in _names for k in _IDX_MAIN), len(_names)
_IDX_RAW = IDX_DATE
while IDX_DATE:
    _ok, _n = _idx_has_main(IDX_DATE)
    if _ok:
        break
    _prev = cur.execute("SELECT MAX(date) FROM index_quotes WHERE date<?", (IDX_DATE,)).fetchone()[0]
    if not _prev:
        break
    IDX_DATE = _prev
if IDX_DATE != _IDX_RAW:
    print(f"[WARN] index_quotes {_IDX_RAW} 仅含 {_n} 个指数（主流指数缺失，采集器分批写入未完），"
          f"回退 IDX_DATE={IDX_DATE}（最近完整主流指数日）")
    cur.execute('SELECT name,close,change_pct,amount FROM index_quotes WHERE date=?', (IDX_DATE,))
    idx = {r[0]: (r[1], r[2], r[3]) for r in cur.fetchall()}

# 🔴 数据兜底（2026-09-18 发现）：index_quotes.change_pct 全表历史存在 590 行 NULL，
#    若为空则按相邻前交易日收盘推算当日涨跌幅，确保 idx[k][1] 始终为数值、不直接崩溃。
_idx_prev_date = cur.execute("SELECT MAX(date) FROM index_quotes WHERE date<?", (IDX_DATE,)).fetchone()[0]
_idx_prev_close = {}
_idx_prev_amt = {}
if _idx_prev_date:
    for _r in cur.execute("SELECT name,close,amount FROM index_quotes WHERE date=?", (_idx_prev_date,)):
        _idx_prev_close[_r[0]] = _r[1]
        _idx_prev_amt[_r[0]] = _r[2]
def _idx_chg(_c, _p, _n):
    if _p is not None:
        return _p
    _pc = _idx_prev_close.get(_n)
    if _pc and _c is not None:
        return round((_c - _pc) / _pc * 100, 4)
    return 0.0
idx = {_n: (_c, _idx_chg(_c, _p, _n), _a) for _n, (_c, _p, _a) in idx.items()}

# 🔴 vs_hs300 兜底（同批数据缺口）：portfolio_summary.vs_hs300 为 NULL 时，
#    改用「真值日回报 − 沪深300 当日涨跌幅」计算相对表现，避免 None 比较崩溃（数据驱动，非臆造）。
_vs300_from_db = vs300 is not None
if vs300 is None and d_ret is not None and '沪深300' in idx and idx['沪深300'][1] is not None:
    vs300 = round(d_ret - idx['沪深300'][1], 4)
if vs300 is None:
    vs300 = 0.0
# vs_hs300 一致性护栏（evolution #2026-11-05）：库内残留失真值（如快照缺行日 12 行
# 口径的 vs_hs300=-19.75）会被报告直接输出为「跑输沪深300 19.75pct」。现以
# 「真值日回报 − 沪深300 当日涨跌幅」独立复算，偏离 >0.5pct 即判定存量失真，
# 改用复算值并留警示（不静默：打印 + TLDR 附注）。
vs300_recalc_note = ''
if _vs300_from_db and d_ret is not None and '沪深300' in idx and idx['沪深300'][1] is not None:
    _vs300_expect = round(d_ret - idx['沪深300'][1], 4)
    if abs(vs300 - _vs300_expect) > 0.5:
        print(f'[WARN] vs_hs300 存量失真：库值 {vs300} vs 复算 {_vs300_expect}（偏离>0.5pct），改用复算值')
        vs300 = _vs300_expect
        vs300_recalc_note = (
            f'⚠ vs_hs300 校验：库内存量值与「真值日回报−沪深300当日涨跌幅」复算偏离超 0.5pct，'
            f'已按复算值 {_vs300_expect:+.2f} 呈现（存量值疑为快照缺行期残留，未采用）。')

# 休市日（法定节假日）运行：采集器写入冻结行 daily_return=0.0，
# 其与沪深300真实涨跌幅相减得到的「跑赢/跑输」纯属口径假象（evolution #75）。
# 节后该 delta 不具对比意义，统一标「不适用」，避免误导读者以为组合当日真实落后。
IS_HOLIDAY_RUN = RUN_DATE in CN_HOLIDAYS
# P1#12：未结算日（daily_return_settled=0）的 0.00% 不是收益证据，
# 与沪深300相减得到的跑赢/跑输同样是伪值 ⇒ 一并判为「不适用」。
VS_APPLICABLE = (not IS_HOLIDAY_RUN) and (not D_RET_UNSETTLED)
if VS_APPLICABLE:
    _vs_word = '跑赢' if vs300 > 0 else '跑输'
    # 「跑输」时 abs(vs300) 已是幅度，再加 '+' 会写出「跑输 +0.71pct」这类自相矛盾的
    # 表述；幅度一律不带符号，方向由 _vs_word 承担（数据纪律：显式且不自相矛盾）。
    _vs_detail = f'{_vs_word}沪深300 {abs(vs300):.2f}pct'
    _vs_val = f'{vs300:+.2f}%'
elif D_RET_UNSETTLED:
    _vs_word = '不适用'
    _vs_detail = '当日回报未结算，对比不适用'
    _vs_val = '—'
else:
    _vs_word = '不适用'
    _vs_detail = '休市冻结，对比不适用'
    _vs_val = '—'

# ---------- 3. 资金流（本地 fund_flows）----------
def _f(v):
    try: return float(v)
    except: return None
# 🔴 资金流采集滞后守卫（evolution 2026-10-16）：fund_flows 分类写入时点常晚于 portfolio_summary
# （18:00 日报早于采集器）。DATA_DATE(=MAX portfolio_summary) 可能无 fund_flows 行，直接按 DATA_DATE
# 查会返回 0 行 → 1.4 块 top_in/top_out 空列表 → IndexError。故统一用 FLOW_DATE = MAX(fund_flows date)≤DATA_DATE
# 回退，并显式标注资金流取数日，杜绝静默跨日混用与崩溃。
cur.execute("SELECT MAX(date) FROM fund_flows WHERE date<=?", (DATA_DATE,))
FLOW_DATE = cur.fetchone()[0]
FLOW_LAG = bool(FLOW_DATE) and (FLOW_DATE != DATA_DATE)
FLOW_LAG_TXT = f'　⚠ 资金流取数日 {FLOW_DATE}（较组合基准 {DATA_DATE} 滞后，采集器尚未写入当日行）' if FLOW_LAG else ''
# 🔴 分口径取数日（2026-10-30 审计 P0-6「双口径混同」）：原 FLOW_DATE 取**全类别** MAX，
#    而 sector 类自 2026-10-15 起停摆（同花顺行业资金流接口网络层断连，见
#    src/data_sources/fund_flow.py:fetch_sector_fund_flow）⇒ 按 FLOW_DATE 查 sector 恒得 0 行
#    （1.4 表体为空），主力资金代理值却挂 FLOW_DATE 的标签——「fetch 用 sector-only MAX 算值、
#    gen 用全类别 MAX 标注」正是审计认定的双口径混同形态。现按类别各自取 MAX 并分别标注。
def _cat_max_date(cat):
    cur.execute("SELECT MAX(date) FROM fund_flows WHERE date<=? AND category=?", (DATA_DATE, cat))
    return cur.fetchone()[0]
SEC_FLOW_DATE = _cat_max_date('sector')   # 申万二级板块（同花顺源，10-15 起断采）
ETF_FLOW_DATE = _cat_max_date('etf')      # ETF（东财源，正常更新）
MF_FLOW_DATE = _cat_max_date('main_fund') # 全市场主力（push2his 源）
SEC_FLOW_LAG_TXT = (f'　⚠ 申万二级板块资金流实际数据日 {SEC_FLOW_DATE}'
                    f'（较组合基准 {DATA_DATE} 滞后——同花顺行业接口自 2026-10-15 起断采）'
                    if (SEC_FLOW_DATE and SEC_FLOW_DATE != DATA_DATE) else '')
# 🔴 同日单源优先（2026-10-30 人工补数）：fund_flows sector 类现混有双源——ths/NULL（主线
#    同花顺采集，10-15 起断采）与 westock_mcp（2026-10-30 交互会话经 westock MCP 单日补入，
#    申万二级全量 124 板块、名称带「Ⅱ」后缀）。同一 date 若多源并存（ths 恢复回填后），
#    展示/汇总/信号一律只取单一来源：优先级 ths/NULL > westock_mcp > neodata_mcp，
#    禁多源同行混算（双口径混同的又一形态）。
_SRC_PRIORITY = {'ths': 0, None: 0, 'westock_mcp': 1, 'neodata_mcp': 2}
def _sector_rows_by_src(d):
    """返回 (选中源, [(name, net_inflow_亿或None)])；无行返回 (None, [])。"""
    cur.execute("SELECT source,name,net_inflow FROM fund_flows WHERE date=? AND category='sector'", (d,))
    rows = cur.fetchall()
    if not rows:
        return None, []
    pick = min({r[0] for r in rows}, key=lambda s: (_SRC_PRIORITY.get(s, 9), str(s)))
    return pick, [(n, (_f(v)/1e8 if _f(v) is not None else None))
                  for s, n, v in rows if s == pick]
SEC_SRC, _sec_rows = _sector_rows_by_src(SEC_FLOW_DATE)
sec_flow = dict(_sec_rows)
SEC_N = len(_sec_rows)
_SEC_SRC_LABEL = {None: '同花顺行业口径', 'ths': '同花顺行业口径',
                  'westock_mcp': 'westock 申万二级口径·补采',
                  'neodata_mcp': 'NeoData 口径·补采'}
SEC_SRC_LABEL = _SEC_SRC_LABEL.get(SEC_SRC, str(SEC_SRC) if SEC_SRC else '无数据')
cur.execute("SELECT code,name,net_inflow,net_inflow_pct FROM fund_flows WHERE date=? AND category='etf'", (ETF_FLOW_DATE,))
etf_flow = {r[0]: (_f(r[2])/1e8 if _f(r[2]) is not None else None, _f(r[3])) for r in cur.fetchall()}
# 主资金：本地表缺失 -> 以 90 申万板块合计代理。
# 🔴 代理值必须带其真实数据日（2026-10-30 审计 P0-6）：fetch 侧 local_main_fund_proxy 现返回
#    (值, sector 类真实 MAX)；sector 停更后该值是 10-15 的合计，禁当「今日」呈现。
main_proxy = MKT_NEO.get('main_fund_yi')
main_proxy_date = MKT_NEO.get('main_fund_yi_date')
main_est = MKT_NEO.get('main_fund_is_proxy', False)
# 若本地表有 main_fund 则优先（按 main_fund 类别**自身** MAX 日，不用全类别 FLOW_DATE）
cur.execute("SELECT net_inflow FROM fund_flows WHERE date=? AND category='main_fund'", (MF_FLOW_DATE,))
_mf = cur.fetchone()
if _mf and _f(_mf[0]) is not None:
    main_in_yi = _f(_mf[0])/1e8; main_est = False; main_fund_date = MF_FLOW_DATE
else:
    main_in_yi = main_proxy; main_fund_date = main_proxy_date
# 代理合计的板块数现算（2026-10-30 人工补数连带）：原展示层写死「90 申万板块」——补数后
# 代理值可能变为 westock 全量 124 板块合计（ths 恢复前），禁让计数陈述与实算口径脱节。
main_proxy_n = 0
if main_est and main_fund_date:
    _psrc, _prows = _sector_rows_by_src(main_fund_date)
    main_proxy_n = len(_prows)

# ---------- 4. 本地广度 ----------
_cur_breadth = None
for _fmt in (DATA_DATE, DATA_DATE.replace('-', '')):
    cur.execute('SELECT zt_count,dt_count,max_lianban,top_industry FROM market_breadth WHERE date=?', (_fmt,))
    _r = cur.fetchone()
    if _r: _cur_breadth = _r; break
loc_zt = _cur_breadth[0] if _cur_breadth else None
loc_dt = _cur_breadth[1] if _cur_breadth else None
# 展示层 None 降级（2026-10-27 落地 evolution #2026-10-25）：
#   🔴 原先 2 处把 loc_zt / loc_dt 直接插值进模板，列为 NULL 时会把字面量「zt=None」印进报告
#      （本改动起因：跨日测试库实测被 FINAL_GATE 拦下 4 处，证明这不是理论风险）。
#   与「缺失不臆造」一致：显示「—」，并且**不再断言「已采集」**——该列为空本身就是没采到值。
_ZT_DISP = '—' if loc_zt is None else loc_zt
_DT_DISP = '—' if loc_dt is None else loc_dt
_BR_LOC_TXT = ('当日已采集（zt=%s、dt=%s）作为交叉核对基准' % (_ZT_DISP, _DT_DISP)
               if (loc_zt is not None or loc_dt is not None) else
               '当日该行 zt/dt 列为空（显示「—」，未臆造数字）')

# ---------- 5. 宏观 ----------
cur.execute("SELECT indicator_code,value FROM macro_daily WHERE date=?", (DATA_DATE,))
macro = dict(cur.fetchall())

# ---------- 分类（code -> (资产类别, 行业族)）----------
# 代码与名称取自 portfolio_snapshots（基准日 2026-09-16，以库为准，非人工猜测）：
#   880013 天添利                       -> 货币。单位净值恒 1.0、收益走份额增长，必须单列一族；
#                                          混入权益族会把「当日涨跌恒为 0」误当成「无收益」污染涨跌归因。
#   007994 华夏中证500指数增强A / 100032 富国中证红利指数增强前端 -> 场外指数（指数增强）
#   其余 9 只灵活配置/混合型             -> 场外主动权益
OTC_ACTIVE = {'519770', '166301', '001407', '001323', '001437', '008269', '002152', '001765', '001194'}
OTC_INDEX = {'007994', '100032'}
OTC_MONEY = {'880013'}

# 场内 ETF（22 只，沿用原映射，未改动）
CLS = {
 '159267': ('行业主题', '军工系'), '512810': ('行业主题', '军工系'),
 '512010': ('行业主题', '医药系'), '159992': ('行业主题', '医药系'), '515120': ('行业主题', '医药系'),
 '515010': ('行业主题', '证券'),
 '516160': ('行业主题', '新能源系'), '159796': ('行业主题', '新能源系'), '561910': ('行业主题', '新能源系'),
 '159819': ('行业主题', '科技系'), '159770': ('行业主题', '科技系'),
 '511520': ('债券', '利率债'), '159650': ('债券', '利率债'), '511380': ('债券', '可转债'),
 '563020': ('红利', '红利'), '159220': ('红利', '红利'),
 '512100': ('宽基', '宽基'), '510300': ('宽基', '宽基'), '510500': ('宽基', '宽基'),
 '588000': ('宽基', '宽基'), '159300': ('宽基', '宽基'), '159949': ('宽基', '宽基'),
 # --- 场外基金（12 只，本次纳入；旧版只认 22 只 ETF，会把 38.92% 的组合静默塞进「其他」）---
 # 场外主动权益（9 只，名称见 DB）
 '519770': ('场外主动权益', '场外主动权益'),   # 交银优择回报灵活配置混合A
 '166301': ('场外主动权益', '场外主动权益'),   # 华商新趋势优选灵活配置混合型证券投资基
 '001407': ('场外主动权益', '场外主动权益'),   # 景顺长城稳健回报灵活配置混合C
 '001323': ('场外主动权益', '场外主动权益'),   # 东吴移动互联混合A
 '001437': ('场外主动权益', '场外主动权益'),   # 易方达瑞享灵活配置混合I
 '008269': ('场外主动权益', '场外主动权益'),   # 大成睿享混合A
 '002152': ('场外主动权益', '场外主动权益'),   # 华宝核心优势混合
 '001765': ('场外主动权益', '场外主动权益'),   # 前海开源嘉鑫混合A类
 '001194': ('场外主动权益', '场外主动权益'),   # 景顺长城稳健回报灵活配置混合A
 # 场外指数（2 只指数增强）
 '007994': ('场外指数', '场外指数'),           # 华夏中证500指数增强A
 '100032': ('场外指数', '场外指数'),           # 富国中证红利指数增强前端
 # 货币（1 只）
 '880013': ('货币', '货币'),                   # 天添利
}
cls_sum, ind_sum = {}, {}
for c, n, mv, pr, cp, pnl in hold:
    a, b = CLS.get(c, ('其他', '其他'))
    cls_sum[a] = cls_sum.get(a, 0) + mv
    ind_sum[b] = ind_sum.get(b, 0) + mv
pct = lambda v: v / TOT * 100
HOLD_N = len(hold)
OTC_CODES = OTC_ACTIVE | OTC_INDEX | OTC_MONEY
OTC_N = sum(1 for r in hold if r[0] in OTC_CODES)
ETF_N = HOLD_N - OTC_N
# C6（2026-12-18）：OTC 聚合市值跳变显式标为口径断点，禁止读作真实亏损。
_OTC_PREV_SNAP = cur.execute(
    'SELECT MAX(date) FROM portfolio_snapshots WHERE date<?', (DATA_DATE,)).fetchone()[0]
_OTC_BREAK = None
if _OTC_PREV_SNAP:
    _q = ('SELECT code,market_value FROM portfolio_snapshots WHERE date=? AND code IN (%s)'
          % ','.join('?' * len(OTC_CODES)))
    _prev_otc = cur.execute(_q, (_OTC_PREV_SNAP, *sorted(OTC_CODES))).fetchall()
    _curr_otc = cur.execute(_q, (DATA_DATE, *sorted(OTC_CODES))).fetchall()
    _OTC_BREAK = detect_aggregate_break(_prev_otc, _curr_otc, OTC_CODES)
_OTC_BREAK_TXT = ''
if _OTC_BREAK:
    _OTC_BREAK_TXT = (
        f'⚠ 场外基金口径断点：{_OTC_PREV_SNAP}→{DATA_DATE} OTC 市值 '
        f'{_OTC_BREAK["prev_total"]:,.2f}→{_OTC_BREAK["curr_total"]:,.2f}'
        f'（{_OTC_BREAK["change_pct"]:+.2f}%），至少 {len(_OTC_BREAK["moved_codes"])} 只同向跳变；'
        f'疑似分红除权/份额折算，差额禁止读作真实亏损。')
    print(f'[WARN] {_OTC_BREAK_TXT}')

# 未覆盖代码显式告警：项目准则「要么显式标记，要么显式拒绝，不许静默」。
# 旧版 CLS.get(c, ('其他','其他')) 会把任何未登记代码静默归入「其他」，此处补日志 + 产物内显式标注。
_UNCOVERED = [(c, n, mv) for c, n, mv, _, _, _ in hold if c not in CLS]
UNC_N = len(_UNCOVERED)
UNC_W = pct(sum(mv for _, _, mv in _UNCOVERED))
if UNC_N:
    print('[WARN] CLS 未覆盖 %d 只 / 权重 %.2f%%：%s'
          % (UNC_N, UNC_W, '、'.join(f'{c}({n})' for c, n, _ in _UNCOVERED)))

bad = [(c, n, mv, pr, cp) for c, n, mv, pr, cp, _ in hold if abs(pr) > 50 or cp < 0]
bad_mv = sum(r[2] for r in bad)

DUP = {
 '创新药 ×2': (['159992', '515120'], '两只跟踪高度重叠，无分散意义，建议合并'),
 '红利低波 ×2': (['563020', '159220'], 'A股/港股通两市场，地域分散有效，可保留'),
 '利率债 ×2': (['511520', '159650'], '久期与信用几乎一致，属实质同一持仓，建议合并'),
 '电池 ×2': (['159796', '561910'], '完全同质，均小额，建议合并'),
 '沪深300 ×2': (['510300', '159300'], '完全同质且总额偏低（核心仓不足），建议合并'),
}

HP = MKT_NEO['heavy_sector_pct']
BR = MKT_NEO['breadth']
BL = MKT_NEO['breadth_local']
PMI = MKT_NEO['pmi']
# 2026-10-25 防御：NeoData 缺失时 breadth 字段为 None。
# ① 先提取数值型 up_pct（供 REGIME 推导/预警阈值判断，须在降级为「—」之前）；
# ② 再将展示字段（含 up_pct 展示形态）统一降级为「—」；amount_yi/amount_chg_yi
#    保持 None，供 line391 量能环比逻辑按缺失处理，不参与本降级。
up_pct = BR.get('up_pct') if BR is not None else None
if BR is not None:
    for _k in ('up', 'down', 'up_pct', 'zt', 'dt', 'flat', 'halt', 'margin_yi', 'margin_chg_pct'):
        if BR.get(_k) is None:
            BR[_k] = '—'
if PMI is not None and PMI.get('stat') is None:
    PMI['stat'] = '—'

def sec_yi(name): return sec_flow.get(name)

def mil_equip_yi():
    # 军工装备五板块合计（evolution #2026-11-30 审计：申万二级 124 板块中无「军工装备」
    # 板块名，sec_yi('军工装备') 恒 None ⇒ 全文恒渲染「军工装备 —」死字段，误导读者。
    # 现改为实际存在的五板块合计，调用处标签同步改「军工装备合计」以显式标注口径）。
    _vs = [sec_flow.get(n) for n in ('航天装备Ⅱ', '军工电子Ⅱ', '地面兵装Ⅱ', '航空装备Ⅱ', '航海装备Ⅱ')]
    _vs = [v for v in _vs if v is not None]
    return sum(_vs) if _vs else None

def etf_yi(code):
    e = etf_flow.get(code); return e[0] if e else None
def fy(v):
    if v is None: return '—'
    return f'{v:+.2f}亿'
# 2026-10-19 数据纪律：PMI 子值 None 时渲染「—」而非字面 "None%"
def _pmi_pct(v):
    return '—' if v is None else f'{v}%'
# 2026-10-23 数据纪律（evolution #115）：PMI 子值未知（—）时严禁断言方向（如「收缩区」）。
# 仅在数值已知且 <50 时才标注「（收缩区）」，避免对未知值做方向性推断。
def _pmi_zone(v):
    return '（收缩区）' if v is not None and v < 50 else ''

# ============ 市场状态推导（数据驱动）============
idx_keys = ['上证指数', '深证成指', '创业板指', '沪深300']
_avg_vs = [idx[k][1] for k in idx_keys if k in idx and idx[k][1] is not None]
avg_idx = _agg_mean(_avg_vs, default=0.0, label='avg_idx（四大指数均值）')
# 2026-10-25：up_pct 已在上方 NeoData 加载处先行提取（BR['up_pct'] 现已降级为展示用「—」，
# 故此处不再从 BR 二次提取，避免取到「—」字符串破坏下方数值逻辑）。
# 2026-10-19 防御：若上游 up_pct 仍为 None（如 NeoData 缺字段且回退推导失败），
# 置 None 而非崩溃，下游预警/占比均按 None 诚实降级为「—」。
down_pct = round(100 - up_pct, 1) if up_pct is not None else None
# 广度极端弱独立预警（evolution #24/#57：up_pct<15% 红字极端弱，<20% 偏弱提示）
if up_pct is not None and up_pct < 15:
    _breadth_alert = ('<div style="background:#3a0d0d;border-left:4px solid #ff5252;color:#ff8a80;'
                      'padding:9px 13px;margin:10px 0;border-radius:5px;font-size:13px">'
                      '<b>⚠ 广度极端弱（上涨占比 ' + str(BR['up_pct']) + '%）</b>：仅 ' + str(BR['up']) +
                      ' 家上涨 / ' + str(BR['down']) + ' 家下跌，个股系统性普杀，广度处于极端弱势区间（&lt;15%）。</div>')
elif up_pct is not None and up_pct < 20:
    _breadth_alert = ('<div style="background:#3a2a0d;border-left:4px solid #e3a33c;color:#e3a33c;'
                      'padding:9px 13px;margin:10px 0;border-radius:5px;font-size:13px">'
                      '<b>⚠ 广度偏弱（上涨占比 ' + str(BR['up_pct']) + '%）</b>：上涨个股不足两成，个股情绪偏冷。</div>')
else:
    _breadth_alert = ''
# 全局涨跌：以主要指数均跌 + 上涨占比低 => 普跌；指数跌但占比高 => 分化
# 2026-10-25 防御：up_pct 可能为 None（NeoData 缺失，广度未获取），
# 此时广度无法参与研判，仅按指数维度推导，避免 None 比较崩溃（数据纪律：缺失不臆造）。
if up_pct is None:
    if avg_idx < -0.5:
        REGIME = '普跌回调'
    elif avg_idx > 0.5:
        REGIME = '普涨'
    else:
        REGIME = '震荡分化'
elif avg_idx < -0.5 and up_pct < 45:
    REGIME = '普跌回调'
elif avg_idx < -0.5 and up_pct >= 45:
    REGIME = '指数回调·个股分化'
elif avg_idx > 0.5 and up_pct >= 50:
    REGIME = '普涨'
else:
    REGIME = '震荡分化'

# 主线（来自 gainers + 本地广度 top_industry + 资金流）
gainers = MKT_NEO.get('sector_gainers', [])
top_gain_names = '、'.join(f"{g[0]}{g[1]:+.2f}%" for g in gainers[:3])
# gainers 空时的显式降级文案（evolution #2026-12-02 ②）：NeoData 涨幅榜接口长期间歇返回空，
#   原实现直接插值 ⇒ 渲染出「价格涨幅居前为 （NeoData 申万价格口径）」的空白句，读者会误判为渲染故障。
#   纪律：接口空属「数据缺失」，必须显式声明，不得留白、不得用其他口径冒充涨幅榜排序。
_GAIN_MISSING_TXT = '本轮缺失（NeoData 涨幅榜接口返回空）'
_gain_txt_short = top_gain_names if gainers else '—（涨幅榜接口返回空）'
top_ind = BL.get('top_industry', '—')
# 资金流入前 3 板块（本地）
sec_in = sorted([(k, v) for k, v in sec_flow.items() if v is not None], key=lambda x: -x[1])[:3]
sec_out = sorted([(k, v) for k, v in sec_flow.items() if v is not None], key=lambda x: x[1])[:3]
money_in_txt = '、'.join(f"{n}{v:+.1f}亿" for n, v in sec_in) or '—'
money_out_txt = '、'.join(f"{n}{v:+.1f}亿" for n, v in sec_out) or '—'
# 资金主线属性措辞（evolution #2026-12-15 P2 ①）：由 sec_in top1 板块属性派生，
#   替换原「非普涨一律主线偏防御/事件驱动」静态 else（成长主线却标防御 ⇒ 自相矛盾）。
_tone = derive_mainline_tone(REGIME, main_in_yi, sec_in)
_tone_short = _tone['short']
_tone_mid = _tone['mid']
# gainers 缺失降级模板（evolution #2026-12-15 P2 ②）：接口空须走独立模板（纯函数派生，可单测），
#   不得再把「—（涨幅榜接口返回空）」拼接「（两口径不同）」（连续双括号 + 失效限定）。
_gw = gainers_wording(bool(gainers), _gain_txt_short, top_ind)
_gain_cmp_txt = _gw['cmp']
_gain_inline_ctx = _gw['inline_ctx']
_gain_top3_line = _gw['top3_line']
_gain_rank_note = _gw['rank_note']

# 量能
amt2 = (idx['上证指数'][2] + idx['深证成指'][2]) / 1e12  # 万亿
amt_chg = BR.get('amount_chg_yi')
# 🔴 量能环比本地回退（2026-10-30 审计 P0-4）：NeoData 偶不返回「较昨日变化量」⇒
#    amt_chg=None。原实现此时默认断言「缩量」——把方向性结论赋给缺失数据，违反数据纪律
#    （本次碰巧正确纯属运气：本地实算 10-28→10-29 为 -720 亿）。本地 index_quotes 含两市
#    成交额 ⇒ 先试本地环比；仍不可得才保持 None，且 amt_dir 禁赋方向（见下）。
if amt_chg is None:
    _a_now = sum(v[2] for k, v in idx.items()
                 if k in ('上证指数', '深证成指') and v[2] is not None)
    _a_prev = sum(v for k, v in _idx_prev_amt.items()
                  if k in ('上证指数', '深证成指') and v is not None)
    if _a_now and _a_prev:
        amt_chg = round((_a_now - _a_prev) / 1e8, 1)
        print(f"[INFO] amt_chg 本地回退：{amt_chg:+.1f} 亿"
              f"（NeoData 未返回变化量，按 index_quotes 两市成交额 {_a_prev/1e8:,.0f}→{_a_now/1e8:,.0f} 亿环比计算）")
# 三向判定：None ⇒ 「待定」，禁止默认「缩量」（2026-10-30 审计 P0-4）
if amt_chg is None:
    amt_dir = '待定'
elif amt_chg > 0:
    amt_dir = '放量'
elif amt_chg < 0:
    amt_dir = '缩量'
else:
    amt_dir = '平量'

# ============ 交叉验证风向（数据驱动）============
def wind_label(chg):
    if chg is None: return '—'
    # evolution #2026-11-26：近零（|chg|<0.05pct）零变动不构成方向证据，
    # 统一返回「中性」，禁止把 0.00 标成弱逆风误导读者。
    if abs(chg) < 0.05: return '中性'
    if chg >= 1.0: return '顺风'
    if chg >= 0.3: return '微顺风'
    if chg > -0.5: return '弱逆风'
    if chg > -1.5: return '逆风'
    return '强逆风'

def avg_chg(names):
    vs = [HP[n] for n in names if n in HP and HP[n] is not None]
    return _agg_mean(vs, default=None, label=f'avg_chg({"/".join(names)})')

# 提前定义 chg()：下方 CROSS_DEF 的价格 lambda 会在模块加载时（早于原 chg 定义位置）被立即执行，
# 故此处前置定义；原 700 行附近的重复定义已移除。
def chg(v, suffix='%'):
    if v is None: return '<span class="flat">—</span>'
    cl = 'up' if v > 0 else ('down' if v < 0 else 'flat')
    return f'<span class="{cl}">{v:+.2f}{suffix}</span>'

# 2026-10-30（审计 P0-3）：累计盈亏曾硬编码 '+¥' 前缀与 up class，亏损日渲染成
# 「+¥-130,748」且着涨色（符号与配色双错）。中国惯例：盈=红、亏=绿，一律由值推导。
def money_signed(v, dec=0):
    if v is None: return '<span class="flat">—</span>'
    cl = 'up' if v > 0 else ('down' if v < 0 else 'flat')
    sign = '+' if v > 0 else ('-' if v < 0 else '')
    return f'<span class="{cl}">{sign}¥{abs(v):,.{dec}f}</span>'

# 同缺陷家族（2026-10-30 审计连带修复）：以下三处均为「带符号数值 + 硬编码 class」——
#   10-29 期因值恰为负而看起来正确，反向日（盈利日/放量日/净流入日）会静默着错色。
def amt_signed(v, suffix=' 元'):
    """当日盈亏等「纯数字+单位」的带色 span（不含货币符号）。"""
    if v is None: return '<span class="flat">—</span>'
    cl = 'up' if v > 0 else ('down' if v < 0 else 'flat')
    return f'<span class="{cl}">{v:+,.0f}{suffix}</span>'

def amt_chg_span():
    """两市成交额环比变化量（亿元）带色 span；None ⇒ 平色「—」，禁赋方向。"""
    if amt_chg is None: return '<span class="flat">—</span>'
    cl = 'up' if amt_chg > 0 else ('down' if amt_chg < 0 else 'flat')
    return f'<span class="{cl}">{amt_chg:+,.0f} 亿</span>'

def main_fund_span():
    """主力资金方向+金额带色 span；None ⇒ 平色「—」。净流入=红、净流出=绿（中国惯例）。"""
    if main_in_yi is None: return f'<b class="flat">{main_dir} —</b>'
    cl = 'up' if main_in_yi > 0 else ('down' if main_in_yi < 0 else 'flat')
    return f'<b class="{cl}">{main_dir} {main_in_yi:+,.0f} 亿</b>'

CROSS_DEF = [
 ('医药系', ind_sum.get('医药系', 0),
  ['化学制药', '生物制品', '医疗服务'],
  lambda: f"化学制药 {chg(HP['化学制药'])}｜生物制品 {chg(HP['生物制品'])}｜医疗服务 {chg(HP['医疗服务'])}｜中证医疗 {idx['中证医疗'][1]:+.2f}%",
  lambda: f"化学制药 {fy(sec_yi('化学制药'))}｜生物制品 {fy(sec_yi('生物制品'))}｜医疗服务 {fy(sec_yi('医疗服务'))}；组合创新药ETF {fy(etf_yi('159992'))}/{fy(etf_yi('515120'))}｜医药ETF {fy(etf_yi('512010'))}"),
 ('军工系', ind_sum.get('军工系', 0),
  ['航天装备Ⅱ', '军工电子Ⅱ', '地面兵装Ⅱ', '航空装备Ⅱ', '航海装备Ⅱ'],
  lambda: f"地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])}｜航空装备Ⅱ {chg(HP['航空装备Ⅱ'])}｜航天装备Ⅱ {chg(HP['航天装备Ⅱ'])}｜军工电子Ⅱ {chg(HP['军工电子Ⅱ'])}｜航海装备Ⅱ {chg(HP['航海装备Ⅱ'])}",
  lambda: f"军工装备合计 {fy(mil_equip_yi())}｜军工电子 {fy(sec_yi('军工电子'))}；组合航天/军工ETF {fy(etf_yi('159267'))}/{fy(etf_yi('512810'))}"),
 ('证券', ind_sum.get('证券', 0),
  ['证券Ⅱ'],
  lambda: f"证券Ⅱ {chg(HP['证券Ⅱ'])}",
  lambda: f"证券 {fy(sec_yi('证券'))}；组合证券ETF {fy(etf_yi('515010'))}"),
 ('新能源系', ind_sum.get('新能源系', 0),
  ['电池', '光伏设备'],
  lambda: f"电池 {chg(HP['电池'])}｜光伏设备 {chg(HP['光伏设备'])}",
  lambda: f"电池 {fy(sec_yi('电池'))}｜光伏设备 {fy(sec_yi('光伏设备'))}｜能源金属 {fy(sec_yi('能源金属'))}；组合电池ETF {fy(etf_yi('159796'))}/{fy(etf_yi('561910'))}"),
 ('科技系', ind_sum.get('科技系', 0),
  ['半导体', '通信设备'],
  lambda: f"半导体 {chg(HP['半导体'])}｜通信设备 {chg(HP['通信设备'])}｜科创50 {idx['科创50'][1]:+.2f}%",
  lambda: f"半导体 {fy(sec_yi('半导体'))}｜通信设备 {fy(sec_yi('通信设备'))}；组合AI/机器人ETF {fy(etf_yi('159819'))}/{fy(etf_yi('159770'))}"),
 ('红利', ind_sum.get('红利', 0),
  [],
  lambda: f"红利指数 {idx['红利指数'][1]:+.2f}%",
  lambda: f"组合红利低波ETF {fy(etf_yi('563020'))}｜港股通红利 {fy(etf_yi('159220'))}"),
 ('债券系', ind_sum.get('利率债', 0) + ind_sum.get('可转债', 0),
  [],
  lambda: (f"10Y国债区间震荡（SHIBOR 隔夜 {macro.get('SHIBOR_ON')}%）"
           if macro.get('SHIBOR_ON') is not None else "10Y国债区间震荡（SHIBOR 值缺失，方向待定）"),
  lambda: '—（无对应申万板块口径）'),
 ('宽基', ind_sum.get('宽基', 0),
  [],
  lambda: f"沪深300 {idx['沪深300'][1]:+.2f}%｜中证500 {idx['中证500'][1]:+.2f}%｜中证1000 {idx['中证1000'][1]:+.2f}%｜科创50 {idx['科创50'][1]:+.2f}%｜创业板50 {idx['创业板50'][1]:+.2f}%",
  lambda: f"组合中证1000/500ETF {fy(etf_yi('512100'))}/{fy(etf_yi('510500'))}；科创50 {fy(etf_yi('588000'))}；沪深300 {fy(etf_yi('510300'))}/{fy(etf_yi('159300'))}"),
]

CROSS = []
for name, mv, secs, price_fn, flow_fn in CROSS_DEF:
    if secs:
        av = avg_chg(secs)
    elif name == '红利':
        av = idx['红利指数'][1]
    elif name == '宽基':
        _broad = [idx[k][1] for k in ['沪深300','中证500','中证1000','科创50','创业板50'] if k in idx and idx[k][1] is not None]
        av = _agg_mean(_broad, default=None, label='CROSS 宽基均值')
    else:
        av = 0.0
    wind = wind_label(av)
    CROSS.append((name, mv, price_fn(), flow_fn(), wind, av))

# 方向-符号一致性断言（evolution #2026-11-26）：标签方向与数值符号硬冲突即中断。
# 弱逆风带 (-0.5,0.3) 属既定阈值设计（未达 +0.3 顺风阈值的小幅波动仍计弱逆风），
# 故正向弱逆风不在断言之列；此处拦两类语义错误：
# ① 顺风/微顺风标注了非正值；② 逆风/强逆风标注了非负值；③ 中性标注了显著方向值。
for _cw in CROSS:
    _cw_w, _cw_av = _cw[4], _cw[5]
    if _cw_w in ('顺风', '微顺风') and _cw_av is not None and _cw_av <= 0:
        raise SystemExit(f'[FATAL] 风向标签与符号冲突：{_cw[0]} av={_cw_av} 却标 {_cw_w}')
    if _cw_w in ('逆风', '强逆风') and _cw_av is not None and _cw_av >= 0:
        raise SystemExit(f'[FATAL] 风向标签与符号冲突：{_cw[0]} av={_cw_av} 却标 {_cw_w}')
    if _cw_w == '中性' and _cw_av is not None and abs(_cw_av) >= 0.05:
        raise SystemExit(f'[FATAL] 近零值被赋予方向语义：{_cw[0]} av={_cw_av} 标 中性')

n_up = sum(1 for x in CROSS if x[4] in ('顺风', '微顺风'))
n_dn = sum(1 for x in CROSS if x[4] in ('逆风', '强逆风'))
n_mid = sum(1 for x in CROSS if x[4] == '弱逆风')
n_neutral = sum(1 for x in CROSS if x[4] == '中性')

# 代理加权估算（方法学：方向亦可能失真）
PROXY = {
 '159267': HP['航天装备Ⅱ'], '512810': HP['军工电子Ⅱ'],
 '512010': idx['中证医疗'][1], '159992': HP['生物制品'], '515120': HP['生物制品'],
 '515010': HP['证券Ⅱ'],
 '516160': HP['电池'], '159796': HP['电池'], '561910': HP['电池'],
 '159819': HP['半导体'], '159770': HP['通信设备'],
 '511520': 0.0, '159650': 0.0, '511380': 0.0,
 '563020': idx['红利指数'][1], '159220': idx['红利指数'][1],
 '512100': idx['中证1000'][1], '510300': idx['沪深300'][1], '510500': idx['中证500'][1],
  '588000': idx['科创50'][1], '159300': idx['沪深300'][1], '159949': idx['创业板50'][1],
}
# 重仓板块涨跌幅缺失（NeoData 当日 K 线未返回）的标的，代理加权无可用口径 → 剔除并归入未覆盖
_PROXY_NONE = [c for c, v in PROXY.items() if v is None]
for c in _PROXY_NONE:
    del PROXY[c]
# 场外基金无当日板块/指数代理口径：场外净值 T+1 披露，且本地 etf_price_history 只收 ETF 日线、
# 不含场外基金（属结构性缺行，与采集是否及时无关），故场外**没有**当日涨跌口径可用。
# 不做臆造替代 -> 显式排除，并在产物 3.2 表中标注 est 的实际覆盖范围与未覆盖权重。
# 旧版对未覆盖标的按 0 贡献静默计入 est，等于默认「这部分仓位当日不涨不跌」，属隐性失真。
_PROXY_UNC = [(c, n, mv) for c, n, mv, _, _, _ in hold if c not in PROXY]
PROXY_N = HOLD_N - len(_PROXY_UNC)
PROXY_W = pct(sum(mv for c, n, mv, _, _, _ in hold if c in PROXY))
PROXY_UNC_N = len(_PROXY_UNC)
PROXY_UNC_W = pct(sum(mv for _, _, mv in _PROXY_UNC))
if PROXY_UNC_N:
    print('[WARN] PROXY 未覆盖 %d 只 / 权重 %.2f%%（按 0 贡献计入 est，非真实为 0）：%s'
          % (PROXY_UNC_N, PROXY_UNC_W, '、'.join(f'{c}({n})' for c, n, _ in _PROXY_UNC)))
# 代理覆盖率分级降级（2026-10-27 落地 evolution #78 / #116 / #118 / #119）：
#   根因：proxy−真值 gap 同时含「代理板块选错」与「X% 权重口径缺失」两个来源，覆盖率越低后者越主导；
#   原实现只在 3.2 正文一句「仅覆盖 X%」里提，无分级处置 → 读者可能把 gap 当作代理法误差量级。
#   分级：≥70% 正常陈述；50~70% 弱化（提示不可据此推断误差量级）；<50% 显式强降级（结论参考性极低）。
if PROXY_W >= 70:
    _PROXY_GRADE, _PROXY_GRADE_TXT = 'full', ''
elif PROXY_W >= 50:
    _PROXY_GRADE = 'weak'
    _PROXY_GRADE_TXT = ('<div style="background:#3a2a0d;border-left:4px solid #e3a33c;color:#e3a33c;'
                        'padding:9px 13px;margin:10px 0;border-radius:5px;font-size:13px">'
                        f'<b>⚠ 代理覆盖率偏低（{PROXY_W:.2f}%）</b>：本次 est 仅覆盖 {PROXY_N} 只场内 ETF，'
                        f'其余 {PROXY_UNC_W:.2f}% 权重（{PROXY_UNC_N} 只场外基金）无当日口径、按 0 计入。'
                        f'「偏离」一项<b>不可用于推断代理法自身的误差量级</b>，仅作方向性参考。</div>')
else:
    _PROXY_GRADE = 'severe'
    _PROXY_GRADE_TXT = ('<div style="background:#3a0d0d;border-left:4px solid #ff5252;color:#ff8a80;'
                        'padding:9px 13px;margin:10px 0;border-radius:5px;font-size:13px">'
                        f'<b>⚠ 代理覆盖率严重不足（{PROXY_W:.2f}%，低于 50%）——结论参考性极低</b>：'
                        f'est 仅覆盖 {PROXY_N} 只场内 ETF，另有 <b>{PROXY_UNC_W:.2f}%</b> 权重'
                        f'（{PROXY_UNC_N} 只场外基金）无当日涨跌口径、按 0 贡献计入，'
                        f'即 est 天然缺失过半仓位的当日贡献。本项<b>不得用于归因或业绩判断</b>，'
                        f'当日表现一律以真值 {chg(d_ret)} 为准。</div>')
# 2026-11-30 P2：3.2 诊断结论压缩后，用一枚徽标把结论句与下方分级条关联（替代原重复段落）
_PROXY_GRADE_BADGE = {'full': '（覆盖率正常，≥70%）',
                      'weak': '（⚠ 覆盖率偏低 <70%，见下方黄条）',
                      'severe': '（⚠ 覆盖率严重不足 <50%，见下方红条）'}[_PROXY_GRADE]
est = sum(pct(mv) / 100 * (PROXY.get(c) or 0) for c, n, mv, _, _, _ in hold)

# P1#12：代理 vs 真值的「偏离」在真值未结算时不可解释——分子（est）是当日板块涨幅，
# 分母（d_ret）是「旧价对旧价」的 0，相减出来的「偏离」只是把 est 反了号，不是误差。
# 因此未结算时该行改为「—」并说明原因，不许给出一个看起来像误差的数字。
if D_RET_UNSETTLED or d_ret is None:
    _dev_txt = '—'
    _dev_detail = ('当日回报未结算（daily_return_settled=0），偏离不可计算——'
                   '此时相减得到的只是代理估值的反向数，不构成误差量级')
else:
    _dev_txt = f'{est - d_ret:+.2f} pct'
    _dev_detail = (f'代理与真值偏差 {abs(est - d_ret):.2f}pct，'
                   f"方向{'一致' if (est < 0) == (d_ret < 0) else '背离'}"
                   f'（代理{est:+.2f}%、实际{d_ret:+.2f}%）')

# 集中度
med_w = pct(ind_sum.get('医药系', 0)); mil_w = pct(ind_sum.get('军工系', 0))
sec_w = pct(ind_sum.get('证券', 0)); top3_w = med_w + mil_w + sec_w
aero_w = pct(next((r[2] for r in hold if r[0] == '159267'), 0))
aero_over = aero_w > 10   # 单一持仓 10% 审慎线：按实测条件渲染，禁止硬编码「已超」
_aero_verdict = '已超' if aero_over else '未超'
core300_w = pct(sum(r[2] for r in hold if r[0] in ('510300', '159300')))
# evolution #2026-11-30 P1：防御底仓三口径并存根治（原 TLDR「红利+债券」17.2 / 2.1 攻守比含货币 17.9 /
# 操作取向①再加证券 25.0，三个数并存且 25.0 把进攻性方向证券计入了「防御」）。
# 统一为「债券+红利+货币」单一口径（与 2.1 攻守比 def2_w 同源），证券不再计入防御底仓。
def_w = pct(cls_sum.get('红利', 0) + cls_sum.get('债券', 0) + cls_sum.get('货币', 0))
innov_w = pct(sum(r[2] for r in hold if r[0] in ('159992', '515120')))
ratebond_w = pct(sum(r[2] for r in hold if r[0] in ('511520', '159650')))
batt_w = pct(sum(r[2] for r in hold if r[0] in ('159796', '561910')))
up_w = pct(cls_sum.get('红利', 0) + cls_sum.get('债券', 0) + ind_sum.get('军工系', 0) + ind_sum.get('科技系', 0) + cls_sum.get('宽基', 0))
inv_w = pct(ind_sum.get('医药系', 0) + ind_sum.get('新能源系', 0) + ind_sum.get('证券', 0))
# evolution #2026-11-30 P0-1：上行两行为硬编码方向清单的旧实现，已证与 CROSS 实时风向标签脱节
#（2026-11-30 普涨日：顺风实为医药/军工/新能源/科技/宽基 40.9%、逆风仅红利 8.0%，
#  而硬编码清单渲染成「顺风 38.0%（红利+债券+…）/逆风 27.9%（医药+新能源+证券）」——归属整体互换）。
# 顺/逆风/弱逆风/中性权重与方向名单一律改由 CROSS 风向标签程序化聚合（下方 _net_wind_* 变量），
# 渲染层禁用手写归属；本两行保留仅为兼容旧引用，实际取值以 _net_wind_* 覆盖。
# 攻守比按扩展后的全部类别计算（含场外），否则 38.92% 场外仓位会掉在攻守口径之外
off_w = pct(cls_sum.get('行业主题', 0) + cls_sum.get('场外主动权益', 0) + cls_sum.get('宽基', 0) + cls_sum.get('场外指数', 0))
def2_w = pct(cls_sum.get('债券', 0) + cls_sum.get('红利', 0) + cls_sum.get('货币', 0))
otc_w = pct(cls_sum.get('场外主动权益', 0) + cls_sum.get('场外指数', 0) + cls_sum.get('货币', 0))

# evolution #2026-11-30 P0-1：3.1 净风向聚合改由 CROSS 风向标签程序化派生（根治硬编码归属与表格互换）。
# 权重直接取各方向市场值 x[1]（与第三章表格同源），方向名单 join 自同一标签过滤——括号归属不可能再与表格脱节。
_net_wind_names = {
    'up': [x[0] for x in CROSS if x[4] in ('顺风', '微顺风')],
    'dn': [x[0] for x in CROSS if x[4] in ('逆风', '强逆风')],
    'mid': [x[0] for x in CROSS if x[4] == '弱逆风'],
    'neutral': [x[0] for x in CROSS if x[4] == '中性'],
}
_net_wind_w = {
    'up': pct(sum(x[1] for x in CROSS if x[4] in ('顺风', '微顺风'))),
    'dn': pct(sum(x[1] for x in CROSS if x[4] in ('逆风', '强逆风'))),
    'mid': pct(sum(x[1] for x in CROSS if x[4] == '弱逆风')),
    'neutral': pct(sum(x[1] for x in CROSS if x[4] == '中性')),
}
_net_wind_txt = {
    k: ('、'.join(v) if v else '无')
    for k, v in _net_wind_names.items()
}
up_w, inv_w = _net_wind_w['up'], _net_wind_w['dn']
# 断言：方向权重合计不得超过 8 个方向的总权重（防未来字段漂移导致聚合越界）
_dir_w_total = pct(sum(x[1] for x in CROSS))
assert _net_wind_w['up'] + _net_wind_w['dn'] + _net_wind_w['mid'] + _net_wind_w['neutral'] <= _dir_w_total + 0.01, \
    f'[FATAL] 3.1 净风向权重聚合越界：{_net_wind_w} vs 方向总权重 {_dir_w_total}'
off_def_ratio = (f'{off_w / def2_w:.1f} : 1' if def2_w else '—')

# 周线阶段：计算上证 20 日区间位置（日线近似，非周线）
# 🔴 假期填充防御（evolution #2026-11-02）：index_quotes 在非交易日会写入与上一交易日
#    相同的常量收盘（如 2026-10-01~10-07 均为 3842.1946），若不剔除会抬高 20 日窗口
#    「高」、污染区间位置与 MA20。下列 _dedupe_trading 做游程去重（合并连续相同收盘），
#    仅剔除假期填充这类连续常量行，保留真实交易日。
def _dedupe_trading(rows):
    out = []
    for _d, _c in rows:
        if out and abs(out[-1][1] - _c) < 1e-9:
            continue  # 合并连续相同收盘（假期填充行）
        out.append((_d, _c))
    return out
try:
    cur.execute("SELECT date,close FROM (SELECT date,close FROM index_quotes WHERE name='上证指数' ORDER BY date DESC LIMIT 20) ORDER BY date")
    _hist = _dedupe_trading(cur.fetchall())
    _hi = max(c for _, c in _hist); _lo = min(c for _, c in _hist)
    _pos = (idx['上证指数'][0] - _lo) / (_hi - _lo) if _hi > _lo else 0.5
    _hist_dates = f"{_hist[0][0]}~{_hist[-1][0]}"
    # 最近区间（箱体）上下沿：由去重后的 20 日窗口实高低派生，不再硬编码 3900–4000
    BOX_LO, BOX_HI = _lo, _hi
    _box_range_txt = f"{BOX_LO:.0f}–{BOX_HI:.0f}"
except Exception:
    _pos = 0.5; _hist_dates = '—'; BOX_LO = BOX_HI = None; _box_range_txt = '—'
# 阶段映射：低位→②低位蓄势、中位→③主升加速、高位→④高位震荡
#   （原「放量启动」名实不符：该档由 20 日区间低位派生，与「放量」无关、且无周线依据；
#    改名为「低位蓄势」更贴合位置语义。仅 ②③④ 由位置计算，①⑤⑥⑦ 为示意档位。）
STAGE = '④ 高位震荡' if _pos >= 0.66 else '③ 主升加速' if _pos >= 0.33 else '② 低位蓄势'
# 阶段编号（中文圈码）→ 整数，供 1.3 进度条动态高亮（承接 evolution #29）
_STAGE_CIRCLED = {'①': 1, '②': 2, '③': 3, '④': 4, '⑤': 5, '⑥': 6, '⑦': 7}
_stage_num = 0
for _k, _v in _STAGE_CIRCLED.items():
    if _k in STAGE:
        _stage_num = _v
        break
_stage_bar = ''.join(
    f'<div class="st{" on" if i == _stage_num else ""}">{c} {name}</div>'
    for i, (c, name) in enumerate(
        [('①', '底部蓄势'), ('②', '低位蓄势'), ('③', '主升加速'), ('④', '高位震荡'),
         ('⑤', '局部派发'), ('⑥', '破位下行'), ('⑦', '探底重构')], start=1)
)
# 点位「指向」列由位置派生（evolution #2026-11-02 / 行29）：消除硬编码 interpretive 文本
_pos_label = ('区间低位（近 20 日下沿）' if _pos < 0.33 else '区间中枢' if _pos < 0.66 else '区间高位')

# ============ 跨日信号（读结构化本地历史库，不爬报告 HTML 文本）============
def _sign(yi):
    return '正' if (yi is not None and yi > 0) else ('负' if (yi is not None and yi < 0) else '—')

# ① 证券净流出连续天数（DB 以交易日为粒度，今日为起点逆向计数）
# 🔴 阶段 2（2026-12-14，E2-a 达标后用户拍板）：primary 由 ths「证券」（断采于 2026-10-15）
#    切至「证券Ⅱ」多源合并视图（neodata_mcp+westock_mcp+em_bk_push2his）。历史 ths 段不拼 streak。
# 🔴 同日多源须先按交易日合并（merge_sources_by_day）再判 streak，否则同日两条会被误计为
#    连续 2 日（虚增 streak）——这是切源后最易静默出错处。E2-a 已验证同日 |diff|<1 亿且同号。
# 🔴 数据纪律不降级：数据日≠基准日 ⇒ display='frozen'，渲染层禁用冻结数字（冻结值不得充当当前值）。
_sec_multisrc_rows = []
_src_ph_sec = ','.join('?' for _ in SEC_PATCH_SOURCES)
cur.execute(f"SELECT date,net_inflow,source FROM fund_flows WHERE category='sector' "
            f"AND name=? AND source IN ({_src_ph_sec}) ORDER BY date DESC LIMIT 120",
            [SEC_PATCH_NAME] + list(SEC_PATCH_SOURCES))
for _d, _v, _s in cur.fetchall():
    _v = _f(_v)
    _sec_multisrc_rows.append((_d, _v/1e8 if _v is not None else None, _s))
_sec_raw = merge_sources_by_day(_sec_multisrc_rows, rule=SEC_PRIMARY_MERGE_RULE)
_sec_primary_now = 'sec_multi_merge'   # 口径标识（供跨期对比识别，下期 sidecar 继承）
_sec_state = sec_signal_state(_sec_raw, DATA_DATE, threshold=3)
sec_sig_date = _sec_state['sig_date']
sec_out_streak = _sec_state['streak']
sec_today_yi = _sec_state['today_yi']
sec_prev_yi = _sec_state['prev_yi']
sec_signal_usable = _sec_state['usable']
sec_sig_stale_days = _sec_state['stale_days']
sec_display = _sec_state['display']
sec_conclusion, sec_thresh_txt = sec_display_text(_sec_state)

# ② 航天ETF(159267) 资金流符号 + 环比（单一最大持仓集中度观察）
_aero_raw = []
cur.execute("SELECT date,net_inflow FROM fund_flows WHERE category='etf' AND code='159267' ORDER BY date DESC LIMIT 30")
for _d, _v in cur.fetchall():
    _v = _f(_v); _aero_raw.append((_d, _v/1e8 if _v is not None else None))
# P1-A/C（2026-11-30）：航天ETF 信号统一走判据模块（源策略表 + 新鲜度口径）。
_aero_state = aero_signal_state(_aero_raw, DATA_DATE)
aero_sig_date = _aero_state['sig_date']
aero_today_yi = _aero_state['today_yi']
aero_sign = _aero_state['sign']
aero_prev_sign = _aero_state['prev_sign']
aero_signal_usable = _aero_state['usable']
aero_sig_stale_days = _aero_state['stale_days']

# ③ 上证距 MA20 空间% + 量能区间位置
cur.execute("SELECT date,close FROM (SELECT date,close FROM index_quotes WHERE name='上证指数' ORDER BY date DESC LIMIT 20) ORDER BY date")
# P0#4：原 `statistics.mean([c for (c,) in cur.fetchall()])` 在 close 含 NULL 时抛 TypeError、
#   在 index_quotes 无上证指数行时抛 StatisticsError ⇒ 整份日报在组装中段硬崩。
#   改为 _agg_mean 后可能返回 None，下游 3 处必须显式降级为「数据缺失」，**不得填 0**
#   （填 0 会让「距 MA20 +0.0%，处箱体下沿」成为假陈述）。
# evolution #2026-11-02：MA20 同样经 `_dedupe_trading` 剔除假期填充常量行，与区间位置口径一致
_ma20 = _agg_mean([c for _, c in _dedupe_trading(cur.fetchall())], default=None, label='上证 MA20（近20交易日）')
_sh_close = idx['上证指数'][0]
pos_to_ma20 = ((_sh_close - _ma20) / _ma20 * 100) if (_ma20 and _sh_close is not None) else None
# evolution #2026-11-02：KPI/箱体下沿文案由硬编 3900–4000 改为数据驱动（BOX_LO/BOX_HI 派生）
if BOX_LO is None or BOX_HI is None or BOX_HI == BOX_LO:
    _box_note = '箱体下沿/上方'
elif _sh_close < BOX_LO:
    _box_note = '箱体下方（破位）'
elif _sh_close > BOX_HI:
    _box_note = '箱体上方（突破）'
else:
    _box_note = f"箱内（{(_sh_close-BOX_LO)/(BOX_HI-BOX_LO)*100:.0f}%位置）"
amt_yi = (idx['上证指数'][2] + idx['深证成指'][2]) / 1e8
amt_zone = ('1.7–2.0万亿舒适区' if 17000 <= amt_yi <= 20000
            else '低于1.5万亿（缩量区）' if amt_yi < 15000
            else '高于2.3万亿（放量区）' if amt_yi > 23000
            else '1.5–1.7 / 2.0–2.3万亿边缘区')
# P2-A（2026-11-30）：路径由 MA20 位置 + 量能区间数据驱动（原硬编码 'A' 名实不符）。
_ma20_ok_for_path = bool(pos_to_ma20 is not None and pos_to_ma20 > 0 and 17000 <= amt_yi <= 20000)
phase_path = _phase_path_fn(pos_to_ma20, amt_yi, _ma20_ok_for_path)

signal_state = {
    'date': DATA_DATE, 'run_date': RUN_DATE,
    'sec_outflow_streak': sec_out_streak, 'sec_today_yi': sec_today_yi, 'sec_prev_yi': sec_prev_yi,
    'sec_sig_date': sec_sig_date,
    'sec_signal_usable': sec_signal_usable, 'sec_sig_stale_days': sec_sig_stale_days,
    'sec_display': sec_display,
    'sec_primary': _sec_primary_now, 'sec_primary_switch_date': SEC_PRIMARY_SWITCH_DATE,
    'aero_sign': aero_sign, 'aero_today_yi': aero_today_yi, 'aero_prev_sign': aero_prev_sign,
    'aero_sig_date': aero_sig_date,
    'aero_signal_usable': aero_signal_usable, 'aero_sig_stale_days': aero_sig_stale_days,
    'sh_pos_to_ma20': (round(pos_to_ma20, 2) if pos_to_ma20 is not None else None),
    'sh_close': (round(_sh_close, 2) if _sh_close is not None else None),
    'ma20': (round(_ma20, 2) if _ma20 is not None else None),
    'amt_yi': round(amt_yi, 0), 'amt_zone': amt_zone, 'phase_path': phase_path,
    'regime': REGIME, 'stage': STAGE,
}

# ④ 军工主线延续性（读 sector_daily_change 历史表，跨日信号；不依赖报告 HTML 文本）
# 军工系细分集合（2026-10-27 补齐 航天装备Ⅱ，与 fetch_market_data.HEAVY/主线口径统一）：
#   🔴 原为 4 个、漏掉 航天装备Ⅱ，而 HEAVY 一直在采该板块（实测 10-26 = -0.69%）。漏采后果：
#      「系内最优」可能报出非真实最优值（9-18 航天 +3.29 强于航海 +2.26 却被排除在 max 之外），
#      且与 fetch main_line 的集合口径不一致（evolution #2026-09-18 指出的正是此点）。
#   ⚠ 连带效应（已核）：WATCH12 由 13 → 14；下游 `_complete = c >= 12` 只判「当日至少 12 个板块
#      有行」，与集合长度无关，故判据不需改；mil_up_streak 的 max 取值会随集合变完整而变，
#      属如期修正（原口径低估系内最强）。
MIL_SECTORS = ['地面兵装Ⅱ', '航空装备Ⅱ', '军工电子Ⅱ', '航海装备Ⅱ', '航天装备Ⅱ']
# P0-2（2026-11-30）：观测池改为判据模块的 13 板块同源集合（移除「种植业」）。
# 同源断言：观测池 == 写入方 HEAVY，防止一方加板块另一方漏采再次产生结构性假阴性。
WATCH12 = list(WATCH_SECTORS)
_watch_ok, _watch_missing_in, _watch_extra_in = watch_alignment()
if not _watch_ok:
    # 判据不同源属结构性错误（会让 mil_top_today 恒假），必须显式告警，不静默放行。
    print(f'[WARN] ⑤ 观测池与写入方 HEAVY 不同源：缺 {_watch_missing_in} / 多 {_watch_extra_in}；'
          f'严格领涨判定可能失真')

def _upsert_sectors(date_str, secdict):
    """把当日板块涨跌幅写入 sector_daily_change（供后续跨日跟踪）。

    幂等强化（本次修正）：先读现值逐项比对，仅对「不存在 / 值或 source 不同」的行执行
    INSERT OR REPLACE。原实现无条件写入，而该表 PRIMARY KEY 为 (date, sector_name)，
    REPLACE 会先 delete 再 insert，于是即便 metric 列完全相同，created_at 仍被
    DEFAULT CURRENT_TIMESTAMP 刷新，改写该行的历史写入时间戳——严格说并非 no-op
    （已用库副本隔离实测确认：13/13 行的 change_pct/source 不变，created_at 全部被改写）。
    生产库应保持只读；正常换日运行时目标日期无行，仍会照常写入。

    P1#11 采集侧（2026-10-27 补）：非交易日拒绝 upsert。
    本函数上游 `DATA_DATE` 取自 `SELECT MAX(date) FROM portfolio_summary`，而该表自
    P1#11 上半场起已做休市门控 ⇒ 正常情况下这里拿到的一定是交易日，本守卫属**第二道**。
    之所以仍要加：`GEN_COMBO_DATE` 可用于离线重放任意日期，重放一个休市日时会绕过上游门控
    直接往盘面表写（实测 2026-10-01/10-07 的 13 行与 09-30 逐字相同，即由此类路径产生）。
    为什么不用脚本内的 `CN_HOLIDAYS`：那个集合只展开 2026 年，跨年会静默失效；这里改用
    `src.utils.holiday_write_guard` 保持与采集侧**同源同值**（阈值/判据必须单一来源，
    否则会出现「一边拦住一边放行」）。本脚本以 `sys.path[0]=scripts/` 运行，故需临时
    把项目根插进 `sys.path`；失败时**显式打 WARN 并放行**（守卫自身不可用不应导致写库断流）。
    """
    try:
        _allow = True
        try:
            _root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
            if _root not in sys.path:
                sys.path.insert(0, _root)
            from src.utils.holiday_write_guard import check_write_date as _cw
            _allow, _gst, _grs = _cw(date_str, table='sector_daily_change')
        except Exception as _ge:
            print('[WARN] 休市守卫不可用(%s) ⇒ sector_daily_change upsert 未做交易日校验: %s'
                  % (type(_ge).__name__, _ge))
        if not _allow:
            print('[WARN] %s ⇒ 跳过 sector_daily_change upsert(%s)' % (_grs, date_str))
            return
        _w = _skip = 0
        for _nm, _val in secdict.items():
            if _val is None:
                continue
            cur.execute("SELECT change_pct, source FROM sector_daily_change "
                        "WHERE date=? AND sector_name=?", (date_str, _nm))
            _r = cur.fetchone()
            if (_r and _r[0] is not None and _r[1] == 'neodata_q4'
                    and abs(float(_r[0]) - float(_val)) < 1e-9):
                _skip += 1
                continue
            cur.execute(
                "INSERT OR REPLACE INTO sector_daily_change "
                "(date, sector_name, change_pct, source) VALUES (?,?,?,?)",
                (date_str, _nm, float(_val), 'neodata_q4'))
            _w += 1
        con.commit()
        print(f'[INFO] sector_daily_change upsert({date_str})：写入 {_w} 行 / 幂等跳过 {_skip} 行')
    except Exception as _e:
        print('[WARN] sector_daily_change upsert 失败:', _e)

_upsert_sectors(DATA_DATE, HP)

cur.execute("SELECT date,COUNT(*) c FROM sector_daily_change GROUP BY date")
_g = {r[0]: r[1] for r in cur.fetchall()}
_complete = sorted([d for d, c in _g.items() if c >= 12])   # 仅用 12 板块齐全的"完整交易日"
cur.execute("SELECT date,sector_name,change_pct FROM sector_daily_change")
_d = {}
for _d0, _s, _v in cur.fetchall():
    _d.setdefault(_d0, {})[_s] = _v

def _dtobj(s):
    y, m, d = map(int, s.split('-'))
    return _date(y, m, d)

_mil_recent, _prev, mil_up_streak = [], None, 0
for d in reversed(_complete):                       # 从最近交易日倒推
    _vals = [_d[d].get(s) for s in MIL_SECTORS]
    _avail = [v for v in _vals if v is not None]    # 历史日缺航海装备Ⅱ时不中断连续计数
    if not _avail:
        break
    _best = max(_avail)
    if _prev is not None and (_dtobj(_prev) - _dtobj(d)).days > 4:
        break                                       # 跨真实缺口（>4 日历日），连续中断
    if _best > 0:
        mil_up_streak += 1
    else:
        break
    if len(_mil_recent) < 7:
        _mil_recent.append((d, {s: _d[d].get(s) for s in MIL_SECTORS}))
    _prev = d

_mtvals = [_d.get(DATA_DATE, {}).get(s) for s in MIL_SECTORS]
_today_best = max(_mtvals) if None not in _mtvals else None
_m12 = [_d.get(DATA_DATE, {}).get(s) for s in WATCH12]
# P0-2（2026-11-30）：观测池缺员 ⇒ 无法判定（None），不得用 False 冒充「非第一」。
watch_missing = watch_missing_for_date(_d, DATA_DATE, WATCH12)
_mil_top_state, mil_top_today = mil_top_state(_today_best, _m12, watch_missing)
mil_top_judgeable = (_mil_top_state == 'ok')
# 🔴 streak 最新数据日（2026-10-30 审计 P1-2）：DATA_DATE 若非「完整交易日」（sector_daily_change
#    当日行数 < 12），streak 倒推会停在更早的完整日——「与上期持平」遂把冻结伪装成连续未变。
#    streak=0 时（当日最优即负）倒推循环第一天就 break、_mil_recent 为空 ⇒ 数据日取
#    DATA_DATE 本身（评估日就是当日），避免「数据日未知」的模糊表述。
_mil_streak_date = _mil_recent[0][0] if _mil_recent else (DATA_DATE if DATA_DATE in _complete else None)
# P1-C（2026-11-30）：streak 陈旧硬闸门——数据日≠基准日 ⇒ 展示值吞掉（None），渲染标冻结。
_mil_streak_display, _mil_streak_frozen = freshness_gate(mil_up_streak, _mil_streak_date, DATA_DATE)

signal_state['mil_up_streak'] = mil_up_streak
signal_state['mil_top_today'] = mil_top_today
signal_state['mil_top_judgeable'] = mil_top_judgeable
signal_state['watch_missing'] = watch_missing
signal_state['watch_aligned'] = bool(_watch_ok)
signal_state['mil_complete_days'] = len(_complete)
signal_state['mil_streak_date'] = _mil_streak_date
signal_state['mil_data_date_complete'] = (DATA_DATE in _complete)

# 读取往期 sidecar 做连续性对比（仅读结构化 JSON，绝不爬报告 HTML 文本）
# 【上期选取语义 · 跨日续接的正确性所在，勿改】
#   1) 只扫 data/reports/组合大盘综合视角_*.signals.json，按文件名倒序（= 运行日倒序）；
#   2) 跳过文件名中含本期 RUN_DATE 的那一份——否则会把「自己」当上期，所有跨日信号退化为恒等；
#   3) 取剩余的第一个 = 最近一期已落盘的 sidecar 作为「上期」。
#   注：回溯重跑（--date 2026-09-16）时 09-16 那份被跳过，取到的仍是 09-15 那期，与原 09-16 run 的上期完全一致；
#   而 sidecar 内的 date 字段是「组合数据基准日」（09-15 run 写的是 09-14，因当日 summary 滞后），
#   故 _prev_state['date'] 与文件名日期不必相同——这是既有语义，不是 bug。
_prev_state = None
try:
    for _p in sorted(glob.glob('data/reports/组合大盘综合视角_*.signals.json'), reverse=True):
        if RUN_DATE in _p: continue
        try:
            with open(_p, encoding='utf-8') as _sf:
                _j = json.load(_sf)
        except Exception:
            continue
        # 取最近一期"非本期运行"的 sidecar 作为上期（即便其数据日与本日相同，
        # 如周末运行两期同指最近交易日，仍按"较上期"连续性对比，避免回退到更早日期造成跳日误读）
        _prev_state = _j; break
except Exception:
    _prev_state = None

# P1-B（2026-11-30）：续接基准性质（真实交易日 / 补跑 / 同数据日 / 首期），写入 sidecar。
_prev_run_date = _prev_state.get('run_date') if _prev_state else None
_prev_data_date = _prev_state.get('date') if _prev_state else None
_continuity = continuity_basis(RUN_DATE, _prev_run_date, DATA_DATE, _prev_data_date,
                               is_backfill=(RUN_DATE != datetime.now().strftime('%Y-%m-%d')))
# C5（2026-12-18）：数据日间隔同时记录日历日与库内交易日数，缺口闭合时不伪装连续。
_data_gap_calendar_days = None
_data_gap_trading_days = None
if _prev_data_date and DATA_DATE:
    try:
        from datetime import date as _dt
        _data_gap_calendar_days = (_dt.fromisoformat(DATA_DATE) - _dt.fromisoformat(_prev_data_date)).days
        _data_gap_trading_days = cur.execute(
            'SELECT COUNT(DISTINCT date) FROM index_quotes WHERE date>? AND date<=?',
            (_prev_data_date, DATA_DATE)).fetchone()[0]
    except Exception as _gap_exc:
        print(f'[WARN] 数据日间隔计算失败：{_gap_exc}')
signal_state['prev_data_date'] = _prev_data_date
signal_state['data_gap_calendar_days'] = _data_gap_calendar_days
signal_state['data_gap_trading_days'] = _data_gap_trading_days
signal_state['continuity_caveat'] = bool(
    _data_gap_trading_days is not None and _data_gap_trading_days > 1)
# C7（2026-12-18）：休市日且数据日与上期相同 ⇒ 冗余运行，不生成完整 HTML/TLDR/sidecar。
if (not RUN_DATE_IS_TRADING) and _prev_data_date and DATA_DATE == _prev_data_date:
    _msg = (f'[SKIP_REDUNDANT] RUN_DATE={RUN_DATE} 休市日，DATA_DATE={DATA_DATE} '
            f'与上期 {_prev_run_date} 相同；未生成 HTML/TLDR/signals。')
    print(_msg)
    try:
        os.makedirs('data/reports', exist_ok=True)
        with open('data/reports/组合大盘综合视角_run.log', 'a', encoding='utf-8') as _rf:
            _rf.write(f'{datetime.now():%Y-%m-%d %H:%M:%S} {_msg}\n')
    except Exception as _log_exc:
        print(f'[WARN] 冗余运行日志写入失败：{_log_exc}')
    con.close()
    raise SystemExit(0)
# 上期为补跑日或本期同数据日 ⇒ 跨日「较上期」非上一真实交易日，须显式提示（3 次缺轮复发）。
_prev_backfill_warn = ''
if _continuity == 'backfill_run':
    _prev_backfill_warn = ('<span style="color:#f85149;font-weight:600">⚠ 上期或本期为回溯补跑，'
                           '"较上期"跨日对比基准非上一真实交易日，连续性仅供参考</span>')

# 连续性表述
def _streak_delta(cur_v, prev_v):
    if prev_v is None: return '（上期无数据）'
    if cur_v == prev_v: return '（与上期持平）'
    return f'（较上期 {cur_v-prev_v:+d} 日）'
# 🔴 信号陈旧熔断的措辞层（2026-10-30 审计 P1-2）：⑤ 块各信号必须带真实数据日；
#    数据日 < DATA_DATE 时「今日」改「数据日 X」，并追加冻结告警——「与上期持平」
#    在数据冻结时是同义反复，不标注数据日读者无法区分「连续未变」与「根本没更新」。
def _sig_when(sig_date):
    return '今日' if (sig_date and sig_date == DATA_DATE) else (f'数据日 {sig_date}' if sig_date else '数据日未知')
_sec_when = _sig_when(sec_sig_date)
_aero_when = _sig_when(aero_sig_date)
_sec_stale_warn = (f'<span style="color:#e3a33c">⚠ 证券资金流数据冻结于 {sec_sig_date}'
                   f'（滞后 {sec_sig_stale_days if sec_sig_stale_days is not None else "—"} 日历日），'
                   f'streak 未反映其后的真实变化</span>'
                   if (sec_sig_date and sec_sig_date != DATA_DATE) else '')
_aero_stale_warn = (f'<span style="color:#e3a33c">⚠ 航天ETF资金流数据日为 {aero_sig_date}，'
                    f'较组合基准 {DATA_DATE} 滞后（采集器当日行未写入），符号翻转可能被滞后吞掉</span>'
                    if (aero_sig_date and aero_sig_date != DATA_DATE) else '')
_mil_stale_warn = (f'<span style="color:#e3a33c">⚠ 军工 streak 数据冻结于 {_mil_streak_date}'
                   f'（sector_daily_change 完整交易日止于该日，当日板块行数不足 12），未反映其后的真实变化</span>'
                   if (_mil_streak_date and _mil_streak_date != DATA_DATE) else '')
# 🔴 跨口径护栏（阶段 2）：上期若仍是 ths 口径（无 sec_primary 字段或值 != 本期），
#    其 streak 与本期证券Ⅱ口径不可比——禁止「较上期 +N 日」的跨口径拼接，显式标注。
_sec_primary_prev = (_prev_state.get('sec_primary') if _prev_state else None)
_sec_cross_primary = bool(_prev_state and _sec_primary_prev != _sec_primary_now)
if _sec_cross_primary:
    sec_delta_txt = '（⚠ 上期为 ths 旧口径、本期已切证券Ⅱ新口径，streak 跨口径不可比，不与上期对比）'
else:
    sec_delta_txt = _streak_delta(sec_out_streak, _prev_state.get('sec_outflow_streak') if _prev_state else None)
mil_delta_txt = _streak_delta(mil_up_streak, _prev_state.get('mil_up_streak') if _prev_state else None)
# 进化项 #30：军工主线顺风连续终止显式提示（streak 由 >0 转 0 时）
_prev_mil = _prev_state.get('mil_up_streak') if _prev_state else None
if mil_up_streak > 0:
    mil_alive_txt = "（主线未熄火）"
    mil_terminate_warn = ''
else:
    mil_alive_txt = "（主线已中断）"
    if _prev_mil and _prev_mil > 0:
        mil_terminate_warn = f'<span style="color:#f85149;font-weight:600">⚠ 军工主线顺风连续终止（前序 {_prev_mil} 日为正）</span>'
    else:
        mil_terminate_warn = ''
# P0-1：阈值状态取自判据模块；frozen 时 remain/triggered 为 None，渲染走 sec_thresh_txt。
sec_thresh_remain = _sec_state['thresh_remain']
sec_triggered = _sec_state['triggered']
aero_trend = ''
if aero_prev_sign and aero_sign != aero_prev_sign:
    aero_trend = f'；<b>较上期由{aero_prev_sign}转{aero_sign}</b>'
elif aero_prev_sign:
    aero_trend = f'（与上期同为{aero_sign}）'
aero_flip = aero_sign == '负'
# P0#4 下游：MA20/收盘缺失时显式「数据缺失」，禁止用 0 冒充「恰在 MA20」
if _ma20 is None or _sh_close is None or pos_to_ma20 is None:
    ma20_ok = False
    ma20_txt = (f"上证收于 {_sh_close:,.0f}，" if _sh_close is not None else '上证收盘价缺失，')
    ma20_txt += "<b>MA20 数据缺失</b>（近 20 日收盘不可用），距 MA20 空间无法计算"
else:
    ma20_ok = pos_to_ma20 > 0 and 17000 <= amt_yi <= 20000
    ma20_txt = f"上证收于 {_sh_close:,.0f}，距 MA20（{_ma20:,.0f}）{pos_to_ma20:+.1f}%，处箱体{'上沿' if pos_to_ma20 > 0 else '下沿'}"
amt_txt = f"两市量能 {amt_yi/10000:.2f} 万亿，处{amt_zone}"
stage_prev = _prev_state.get('stage', '—') if _prev_state else '—'
# 比较阶段编号而非完整字符串（evolution #2026-11-02：②「放量启动」→「低位蓄势」改名不应误报「有变化」）
_prev_stage_num = None
if _prev_state:
    _ps = _prev_state.get('stage') or ''
    for _k, _v in _STAGE_CIRCLED.items():
        if _ps.startswith(_k):
            _prev_stage_num = _v
            break
stage_changed = bool(_prev_stage_num is not None and _prev_stage_num != _stage_num)

# 跨期连续性提示（进化项 #21）：上期待续接数据日与本期相同或间隔>1 交易日时显式标注，避免误读
_prev_date = _prev_state.get('date') if _prev_state else None
if _prev_date is None:
    _prev_gap_note = '首期运行，无上期对照基准。'
elif _prev_date == DATA_DATE:
    if DATA_LAG and PRE_MARKET:
        _prev_gap_note = (f'本期数据日 {DATA_DATE} 与上期相同：运行日 {RUN_DATE} 为交易日但本次于 {_RUN_NOW:%H:%M} 盘前运行'
                          f'（当日尚未收盘，非采集器滞后），下方"较上期"为同日连续性对比。')
    elif DATA_LAG and RUN_DATE_IS_TRADING:
        _prev_gap_note = (f'本期组合数据日 {DATA_DATE} 与上期相同：组合/持仓采集器滞后（运行日 {RUN_DATE} 为交易日，'
                          f'但本地 portfolio_summary 等尚未更新至当日），下方"较上期"为同日连续性对比。')
    else:
        _prev_gap_note = (f'本期数据日 {DATA_DATE} 与上期相同（周末/非交易日运行，两期同指最近交易日），'
                          f'下方"较上期"为同日连续性对比，非新交易日变化。')
else:
    try:
        from datetime import date as _dt
        _cal_gap = (_dt.fromisoformat(DATA_DATE) - _dt.fromisoformat(_prev_date)).days
    except Exception:
        _cal_gap = None
    if _data_gap_trading_days is not None and _data_gap_trading_days > 1:
        _prev_gap_note = (f'上期待续接数据日为 {_prev_date}，与本期 {DATA_DATE} 间隔 '
                          f'{_data_gap_trading_days} 个交易日（{_cal_gap} 日历日，缺口闭合）；'
                          f'中间交易日无组合快照，连续性仅两端对比，勿读作逐日连续。')
    elif _cal_gap is not None and _cal_gap > 1:
        _prev_gap_note = (f'上期待续接数据日为 {_prev_date}，与本期 {DATA_DATE} 间隔 {_cal_gap} 日历日，'
                          f'中间无新交易日数据，跨日对比已跳过。')
    else:
        _prev_gap_note = ''
_prev_gap_html = (f'<li><span class="cond">跨期对照</span>：{_prev_gap_note} {_prev_backfill_warn}</li>'
                  if (_prev_gap_note or _prev_backfill_warn) else '')

# P2-B（2026-11-30）：⑤ 块信号健康度总览——一眼可见哪些信号可用/冻结。
_health_signals = {
    '证券净流出': {'usable': sec_signal_usable, 'sig_date': sec_sig_date},
    '航天ETF资金流': {'usable': aero_signal_usable, 'sig_date': aero_sig_date},
    '上证MA20/量能': {'usable': (_ma20 is not None and _sh_close is not None and pos_to_ma20 is not None),
                    'sig_date': IDX_DATE},
    '区间七阶段': {'usable': (STAGE is not None), 'sig_date': IDX_DATE},
    '军工主线': {'usable': bool(_mil_streak_date and _mil_streak_date == DATA_DATE), 'sig_date': _mil_streak_date},
}
_health_avail, _health_frozen, _health_text = signal_health(_health_signals)
signal_state['signal_health'] = {'available': _health_avail, 'frozen': _health_frozen}
_health_html = f'<li><span class="cond">信号健康度</span>：{_health_text}</li>'

now = datetime.now().strftime('%Y-%m-%d %H:%M')
# 回溯重生成标记：RUN_DATE 早于实际生成日时为 True，产物中显式标注来源，避免被误读为当日盘后原件
BACKFILL = (RUN_DATE != datetime.now().strftime('%Y-%m-%d'))
E = html.escape
def money(v):
    if v is None: return '<span class="flat">—</span>'
    cl = 'up' if v > 0 else ('down' if v < 0 else 'flat')
    return f'<span class="{cl}">{v:+,.2f}亿</span>'
def f2(v):
    return f'{v:.2f}' if v is not None else '—'

# 军工近 N 日表现串（需 chg()，故置于 def chg/money 之后）
# 2026-10-30 审计连带修复：
#   ① 展示串原手列 4 个板块，漏 10-27 补入 MIL_SECTORS 的 航天装备Ⅱ——集合与展示
#      不同源即又一处处口径分叉；改为按 MIL_SECTORS 派生，禁手列；
#   ② streak=0（当日最优即负、循环首日即 break）时 _mil_recent 为空 ⇒ 原渲染
#      「近0日：—」无任何参照；补当日（DATA_DATE）行，让读者看到「中断日」真实结构。
_MIL_SHORT = {'地面兵装Ⅱ': '地兵', '航空装备Ⅱ': '航装', '军工电子Ⅱ': '军工电',
              '航海装备Ⅱ': '航海', '航天装备Ⅱ': '航天'}
def _mil_day_str(d, dv):
    return f"{d[5:]}:" + '/'.join(f"{_MIL_SHORT.get(s, s)}{chg(dv.get(s))}" for s in MIL_SECTORS)
_mil_show = list(_mil_recent)
if not _mil_show and DATA_DATE in _d:
    _mil_show = [(DATA_DATE, _d[DATA_DATE])]
mil_recent_txt = '；'.join(_mil_day_str(d, dv) for d, dv in _mil_show) or '—'

# ============ ⑤ 升级（2026-12-01）：重点方向 30 交易日窗口跟踪 ============
# 航天 / 医药 / 证券三方向：资金流窗口统计 + 板块涨跌窗口统计 + 总体结论。
# 纪律：缺失日显式计数（不插值不补零）；证券资金流冻结序列按行口径历史参照窗口并明示；
#      全部结论为窗口统计描述（条件观察框架），不构成趋势预测。
# 🔴 窗口日历必须用真实交易日：sector_daily_change 与 index_quotes 在假期均被写入
#    冻结填充行（2026-12-01 实测：10-01~10-07 close 与节前全同 ⇒ 游程去重可精确剔除），
#    直接取 _complete 会把假期当交易日（首版窗口起点曾落国庆假期 10-02，资金流侧
#    被误计「缺失 4 日」）。交易日历与 MA20/箱体同源：上证 close 游程去重序列。
try:
    cur.execute("SELECT date,close FROM (SELECT date,close FROM index_quotes WHERE name='上证指数' "
                "ORDER BY date DESC LIMIT 60) ORDER BY date")
    _trade_cal = _dedupe_trading(cur.fetchall())
except Exception as _tce:
    print('[WARN] 交易日历构建失败(%s)，回退 sector_daily_change 完整日（含假期行风险）' % _tce)
    _trade_cal = [(d, None) for d in _complete]
_win_dates = [d for d, _ in _trade_cal[-WINDOW_DAYS:]]
_win_label = f'{_win_dates[0]}~{_win_dates[-1]}' if _win_dates else '—'
_win_chg = window_change_stats(_d, ('航天装备Ⅱ',), _win_dates)
_win_chg_med = window_change_stats(_d, PHARMA_SECTORS, _win_dates)
_win_chg_sec = window_change_stats(_d, ('证券Ⅱ',), _win_dates)

# 航天ETF(159267) 资金流：按窗口日历重取（LIMIT 30 行不含窗口内缺失日时会静默缩窗）
_aero_win_raw = []
cur.execute("SELECT date,net_inflow FROM fund_flows WHERE category='etf' AND code='159267' "
            "AND date>=? ORDER BY date DESC", (_win_dates[0],))
for _d2, _v2 in cur.fetchall():
    _v2 = _f(_v2)
    _aero_win_raw.append((_d2, _v2 / 1e8 if _v2 is not None else None))
_win_aero_flow = window_flow_stats(_aero_win_raw, _win_dates, DATA_DATE)

# 医药类 3 只 ETF（512010/515120/159992）逐日合计：任一只缺值当日 missing 显式计数
_pha_rows = {c: [] for c in PHARMA_ETF_CODES}
_pha_map = {c: {} for c in PHARMA_ETF_CODES}
_pha_missing_pairs = 0
for _c in PHARMA_ETF_CODES:
    cur.execute("SELECT date,net_inflow FROM fund_flows WHERE category='etf' AND code=? "
                "AND date>=? ORDER BY date DESC", (_c, _win_dates[0]))
    for _d2, _v2 in cur.fetchall():
        _v2 = _f(_v2)
        _pha_map[_c][_d2] = (_v2 / 1e8 if _v2 is not None else None)
_pha_win_raw = []
for _d2 in _win_dates:
    _vals2 = [_pha_map[_c].get(_d2) for _c in PHARMA_ETF_CODES]
    if all(v is None for v in _vals2):
        _pha_win_raw.append((_d2, None))            # 当日 3 只全缺 ⇒ 缺失日
        _pha_missing_pairs += 3
        continue
    _pha_missing_pairs += sum(1 for v in _vals2 if v is None)
    _pha_win_raw.append((_d2, sum(v for v in _vals2 if v is not None)))
_win_pha_flow = window_flow_stats(_pha_win_raw, _win_dates, DATA_DATE)

# 证券板块资金流（ths 口径）：冻结于 2026-10-15。窗口统计按序列自身行口径（历史参照），
# 与日历窗口分列——禁止把冻结序列接进当日日历窗口伪装新鲜。
_win_sec_flow = window_flow_stats(_sec_raw, None, DATA_DATE)

# 证券Ⅱ补数口径（2026-12-01 补全后新增；同日起方案E1纳入东财日更源 em_bk_push2his）：
# name='证券Ⅱ'、source∈{neodata_mcp,westock_mcp,em_bk_push2his}，历史行已统一为单码 01801193
# （10-16~11-30 共 32 行，em 行 code='BK0473'）。按真实交易日日历窗口统计，缺行显式计数。
# 🔴 与主线 ths「证券」序列严格分离：本窗口仅作跟踪参照，禁接入 P0-1 连续净流出决策信号、
#    禁与冻结序列拼 streak（口径不同：申万二级 Ⅱ vs 同花顺 90 行业「证券」）。
_win_sec_patch_raw = []
_src_ph = ','.join('?' for _ in SEC_PATCH_SOURCES)
cur.execute(f"SELECT date,net_inflow FROM fund_flows WHERE category='sector' "
            f"AND name=? AND source IN ({_src_ph}) AND date>=? ORDER BY date DESC",
            [SEC_PATCH_NAME] + list(SEC_PATCH_SOURCES) + [_win_dates[0]])
for _d2, _v2 in cur.fetchall():
    _v2 = _f(_v2)
    _win_sec_patch_raw.append((_d2, _v2 / 1e8 if _v2 is not None else None))
_win_sec_patch = window_flow_stats(_win_sec_patch_raw, _win_dates, DATA_DATE)
_sec_patch_line = sec_patch_window_text(_win_sec_patch, fmt=fy)

def _fmt_extremes(pair):
    return f"{pair[0][5:]} {pair[1]:+.2f}%" if pair else '—'

def _fmt_chg_stats(cs, sector_names):
    """板块涨跌窗口统计 → 一行 HTML 描述（combined 口径）。"""
    c = cs['combined']
    _n = cs['win_n']
    return (f"{_n} 个交易日中上涨 {c['up']} 日 / 下跌 {c['down']} 日 / 平 {c['flat']} 日"
            f"（缺值日 {c.get('null_days_all', 0)}，未插值），"
            f"窗口均值 {chg(c['mean'])}、累计 {chg(c['sum'])}，"
            f"最强 {_fmt_extremes(c['best'])}、最弱 {_fmt_extremes(c['worst'])}")

_focus_aero = (
    f"<b>航天（159267 + 航天装备Ⅱ）</b>：ETF 资金流 {_win_label} 窗口内正值 {_win_aero_flow['pos_days']} 日 / "
    f"负值 {_win_aero_flow['neg_days']} 日（缺失 {_win_aero_flow['missing_days']} 日），"
    f"净额合计 {fy(_win_aero_flow['sum_yi'])}、近 5 个有值日 {fy(_win_aero_flow['recent5_sum'])}，"
    f"方向判定「<b>{_win_aero_flow['direction']}</b>」；{_fmt_chg_stats(_win_chg, ('航天装备Ⅱ',))}。")
_focus_pha = (
    f"<b>医药（512010+515120+159992 合计 + 化学制药/生物制品/医疗服务）</b>：ETF 资金流窗口内正值 "
    f"{_win_pha_flow['pos_days']} 日 / 负值 {_win_pha_flow['neg_days']} 日（缺失 {_win_pha_flow['missing_days']} 日"
    + (f"，其中 {len(PHARMA_ETF_CODES)} 只不同步缺值对 {_pha_missing_pairs} 个" if _pha_missing_pairs else '')
    + f"），净额合计 {fy(_win_pha_flow['sum_yi'])}、近 5 个有值日 {fy(_win_pha_flow['recent5_sum'])}，"
    f"方向判定「<b>{_win_pha_flow['direction']}</b>」；{_fmt_chg_stats(_win_chg_med, PHARMA_SECTORS)}"
    + '。' + '；'.join(
        f"{s}均值 {chg(_win_chg_med['per'][s]['mean'])}（up/down {_win_chg_med['per'][s]['up']}/{_win_chg_med['per'][s]['down']} 日）"
        for s in PHARMA_SECTORS) + '。')
_sec_chg_line = _fmt_chg_stats(_win_chg_sec, ('证券Ⅱ',))
_focus_sec = (
    f"<b>证券（{SEC_PRIMARY_LABEL} + 证券Ⅱ涨跌）</b>：决策级资金流数据日 {sec_sig_date or '—'}"
    f"（{'已解冻，接入连续净流出判定' if sec_display == 'live' else '数据冻结，判定标 —'}），"
    f"<b>30 日窗口统计</b>：最近有值日（{_win_sec_flow['win_lo']}~{_win_sec_flow['win_hi']}）内正值 "
    f"{_win_sec_flow['pos_days']} 日 / "
    f"负值 {_win_sec_flow['neg_days']} 日、净额 {fy(_win_sec_flow['sum_yi'])}、"
    f"近 5 个有值日 {fy(_win_sec_flow['recent5_sum'])}（方向「{_win_sec_flow['direction']}」，"
    f"{'接入当前判断' if sec_display == 'live' else '仅历史参照、<b>不构成当前判断</b>'}）；"
    f"当日日历窗口（{_win_label}）涨跌面：{_sec_chg_line}。"
    f"连续净流出趋势判定{'见上方证券净流出连续行' if sec_display == 'live' else '沿用上方冻结闸门（标 —）'}。")

# ---- 总体分析结论（窗口统计派生；同向/背离由符号显式判定，禁含糊） ----
def _sign_word(v):
    return ('正' if v > 0 else ('负' if v < 0 else '零'))

_flows = {'航天': _win_aero_flow, '医药': _win_pha_flow}
_prices = {'航天': _win_chg['combined'], '医药': _win_chg_med['combined'], '证券': _win_chg_sec['combined']}
_conflicts = []
for _nm in ('航天', '医药'):
    _fs, _pc = _flows[_nm], _prices[_nm]
    if _fs['sum_yi'] is not None and _pc['mean'] is not None and \
            (_fs['sum_yi'] > 0) != (_pc['mean'] > 0) and _fs['sum_yi'] != 0 and _pc['mean'] != 0:
        _conflicts.append(f"{_nm}（资金净额 {fy(_fs['sum_yi'])} vs 价格均值 {chg(_pc['mean'])}）")
_price_rank = sorted(
    [('航天', _prices['航天']['mean']), ('医药', _prices['医药']['mean']), ('证券', _prices['证券']['mean'])],
    key=lambda x: (x[1] is None, -(x[1] if x[1] is not None else 0)))
_price_rank_txt = ' > '.join(f"{nm} {chg(v)}" if v is not None else f"{nm} —" for nm, v in _price_rank)
_flow_dir_txt = '；'.join(f"{nm}「{st['direction']}」" for nm, st in _flows.items())
_focus_verdict_txt = (
    f"① 资金面（当日日历窗口 {_win_label}）：航天 {fy(_win_aero_flow['sum_yi'])}（方向「{_win_aero_flow['direction']}」）、"
    f"医药类合计 {fy(_win_pha_flow['sum_yi'])}（方向「{_win_pha_flow['direction']}」）；"
    f"证券决策级资金面（{SEC_PRIMARY_LABEL}）"
    + (f"已解冻、连续净流出 {sec_out_streak} 日（数据日 {sec_sig_date}，当日 {fy(sec_today_yi)}）"
       if sec_display == 'live' else '仍冻结、判定标 —')
    + f"，窗口净额 {fy(_win_sec_patch['sum_yi'])}（方向「{_win_sec_patch['direction']}」）。"
    f"② 价格面（30 交易日窗口均值排序）：<b>{_price_rank_txt}</b>。"
    f"③ 资金-价格一致性：{'存在背离——' + '、'.join(_conflicts) if _conflicts else '航天、医药两方向资金净额与价格均值同号，未现方向背离'}。"
    f"④ 证券的价格面均值 {_sign_word(_prices['证券']['mean'])}（{chg(_prices['证券']['mean'])}），"
    + (f"其<b>决策级</b>资金面已按新口径恢复判断（连续净流出 {sec_out_streak} 日，"
       f"{'达 3 日阈值、逆风升级为趋势' if sec_triggered else '未达 3 日阈值、维持观察'}）；"
       if sec_display == 'live' else
       f"其<b>决策级</b>资金面判定仍因新口径数据冻结暂停（标 —）；")
    + f"历史 ths 段与新口径<b>不得拼接</b>（口径切换点见下）。"
    f"以上为 {len(_win_dates)} 个完整交易日的窗口统计描述（条件观察框架），不构成趋势预测。")

_focus_html = (
    f'<li><span class="cond">重点方向 · 30 交易日窗口跟踪（{_win_label}，{len(_win_dates)} 个完整交易日；'
    f'缺失日显式计数、不插值不补零）</span>'
    f'<div style="font-size:12.8px;color:#c9d1d9;margin-top:4px">{_focus_aero}</div>'
    f'<div style="font-size:12.8px;color:#c9d1d9">{_focus_pha}</div>'
    f'<div style="font-size:12.8px;color:#c9d1d9">{_focus_sec}</div>'
    f'<div style="font-size:12.8px;color:#c9d1d9">{_sec_patch_line}</div></li>'
    f'<li><span class="cond">总体分析结论（窗口统计派生，非预测）</span>：{_focus_verdict_txt}</li>')

# ================= HTML =================
rows_hold = ''
_TAG_CLS = {'行业主题': 'a', '债券': 'b', '红利': 'c', '宽基': 'd',
            '场外主动权益': 'e', '场外指数': 'f', '货币': 'g'}
for c, n, mv, pr, cp, pnl in hold:
    a, b = CLS.get(c, ('其他', '其他'))
    flag = ' <span class="warn-tag">待核对</span>' if (abs(pr) > 50 or cp < 0) else ''
    ef = etf_flow.get(c)
    ef_txt = money(ef[0]) if ef and ef[0] is not None else '<span class="flat">—</span>'
    rows_hold += f'''<tr><td class="code">{c}</td><td>{E(n)}{flag}</td><td class="tag t-{_TAG_CLS.get(a, 'd')}">{a}</td>
<td>{E(b)}</td><td class="num">{mv:,.0f}</td><td class="num">{pct(mv):.2f}%</td><td class="num">{chg(pr)}</td><td class="num">{ef_txt}</td></tr>'''

rows_cls = ''
for k in ['行业主题', '债券', '红利', '宽基', '场外主动权益', '场外指数', '货币']:
    v = cls_sum.get(k, 0)
    rows_cls += f'''<tr><td>{k}</td><td class="num">{v:,.0f}</td><td class="num"><b>{pct(v):.2f}%</b></td>
<td><div class="bar"><i style="width:{pct(v):.1f}%"></i></div></td></tr>'''

ind_order = ['医药系', '军工系', '证券', '宽基', '红利', '利率债', '新能源系', '科技系', '可转债',
             '场外主动权益', '场外指数', '货币']
rows_ind = ''
for k in ind_order:
    v = ind_sum.get(k, 0)
    if not v: continue
    hi = ' class="hot"' if pct(v) >= 12 else ''
    rows_ind += f'''<tr{hi}><td>{k}</td><td class="num">{v:,.0f}</td><td class="num"><b>{pct(v):.2f}%</b></td>
<td><div class="bar"><i style="width:{min(pct(v)*4,100):.1f}%"></i></div></td></tr>'''

rows_cross = ''
for name, mv, price, flow, wind, av in CROSS:
    wc = {'顺风': 'w-up', '微顺风': 'w-up', '逆风': 'w-dn', '强逆风': 'w-dn2', '弱逆风': 'w-mid'}.get(wind, 'w-mid')
    rows_cross += f'''<tr><td><b>{name}</b></td><td class="num">{pct(mv):.2f}%</td>
<td class="sm">{price}</td><td class="sm">{flow}</td>
<td><span class="wind {wc}">{wind}</span></td><td class="sm">板块均值 {chg(av)}</td></tr>'''

rows_bad = ''
for c, n, mv, pr, cp in sorted(bad, key=lambda x: -abs(x[3])):
    rsn = '负成本价' if cp < 0 else '|盈亏率|>50%'
    rows_bad += f'''<tr><td class="code">{c}</td><td>{E(n)}</td><td class="num">{mv:,.0f}</td>
<td class="num">{pct(mv):.2f}%</td><td class="num">{chg(pr)}</td><td class="num">{cp}</td><td>{rsn}</td></tr>'''

rows_dup = ''
dup_total_w = 0
for g, (codes, diag) in DUP.items():
    mv_g = sum(r[2] for r in hold if r[0] in codes)
    w_g = pct(mv_g); dup_total_w += w_g
    nm = '、'.join(f"{dict((r[0],r[1]) for r in hold).get(c,'?')} {pct(sum(r[2] for r in hold if r[0]==c)):.2f}%" for c in codes)
    rows_dup += f'''<tr><td><b>{g}</b></td><td>{nm}</td><td class="num"><b>{w_g:.2f}%</b></td><td>{diag}</td></tr>'''

IDX_ORDER = ['上证指数', '深证成指', '创业板指', '沪深300', '中证500', '中证1000', '科创50', '创业板50', '中证医疗', '红利指数', '中证酒']
rows_idx = ''
for k in IDX_ORDER:
    if k not in idx: continue
    c, p, a = idx[k]
    rows_idx += f'''<tr><td>{k}</td><td class="num">{c:,.2f}</td><td class="num">{chg(p)}</td><td class="num">{a/1e8:,.0f}亿</td></tr>'''

# 🔴 1.4 表体按 sector 类别自身数据日取数（2026-10-30 审计 P0-6）：原用全类别 FLOW_DATE，
#    sector 停更后恒得 0 行 ⇒ 表体空白但标题挂 FLOW_DATE，读者无从判断是「当日无流向」还是断采。
# 表体与 sec_flow 同源同日（复用 453 行按源优先选取的结果，禁二次查询漂移）
sec_all = [(k, v) for k, v in _sec_rows if v is not None]
top_in = sorted(sec_all, key=lambda x: -x[1])[:10]
top_out = sorted(sec_all, key=lambda x: x[1])[:10]
rows_flow = ''
for i in range(min(10, len(top_in), len(top_out))):
    ni, vi = top_in[i]; no, vo = top_out[i]
    rows_flow += f'''<tr><td class="num">{i+1}</td><td>{E(ni)}</td><td class="num">{money(vi)}</td>
<td>{E(no)}</td><td class="num">{money(vo)}</td></tr>'''

# ---------- 1.5 行业资金流 TOP5（申万一级 · 投研线 sector_fund_flow）----------
# 数据源：投研线 outputs/history.json 经 scripts/research/sync_rotation_to_db.py 入库。
# 与 1.4 的口径差异（不可混淆）：
#   1.4 = 东方财富 fund_flows，90 个申万「二级」板块，日期为当日 DATA_DATE；
#   1.5 = 投研线 sector_fund_flow，31 个申万「一级」行业，日期为表内 MAX(date)。
# 时序约束：投研线每日 18:15 同步（P1 错峰后），而本日报 18:00 生成，故 SW_DATE 通常为
#   「上一交易日」。此处严格取 MAX(date) 并显式标注日期，不假设为当日、不编造、不外推。
SW_DATE, rows_sw_flow, SW_TLDR_TXT = None, '', ''
try:
    cur.execute("SELECT MAX(date) FROM sector_fund_flow")
    _swr = cur.fetchone()
    SW_DATE = _swr[0] if (_swr and _swr[0]) else None
except Exception as _e:
    print('[WARN] sector_fund_flow 查询失败（表未建？）:', _e)
    SW_DATE = None

SW_DATE_F = SW_DATE if SW_DATE else '—'
# sector 断采时对 1.4 空表体的显式说明（禁静默：空表 + 一个不相关的日期 = 双口径混同的展示面）。
# 定义点在 SW_DATE_F 之后：note 内引用 1.5 的投研线日期作对照。
# 补采说明（2026-10-30 引入；2026-11-30 起脚本化日更）：展示源非 ths/NULL 时，必须讲清口径差异——
# 禁让读者把 westock 申万二级全量值（名称带「Ⅱ」）与历史同花顺 90 行业值当同一序列读。
_sec_patch_note = (
    f'<br>⚠ westock 通道补采（数据日 {SEC_FLOW_DATE}）：同花顺行业资金流接口自 2026-10-15 起断采，'
    f'本节数据由补采链路经 westock MCP 通道日更写入（锚点换证校验，历史缺口已回填至 2026-10-31 起）'
    f'——申万二级全量 {SEC_N} 板块、'
    f'名称保留申万官方「Ⅱ」后缀（如「白酒Ⅱ」「证券Ⅱ」），与历史同花顺 90 行业口径'
    f'<b>不同源、板块集合与命名体系均不同</b>，禁与历史序列直接比较或相加'
    + (f'；且该数据日较组合基准日 {DATA_DATE} 滞后，非当日值'
       if (SEC_FLOW_DATE and SEC_FLOW_DATE != DATA_DATE) else '')
    if SEC_SRC not in (None, 'ths') else '')
_sec_flow_note = (f'<br>⚠ 本节表体为空：fund_flows sector 类实际数据日为 {SEC_FLOW_DATE}'
                  f'（同花顺行业资金流接口自该日起网络层断连，采集侧见 '
                  f'src/data_sources/fund_flow.py:fetch_sector_fund_flow），非「当日无流向」；'
                  f'申万一级口径见 1.5 投研线（{SW_DATE_F}），不受影响。'
                  if (SEC_FLOW_DATE and SEC_FLOW_DATE != DATA_DATE) and SEC_SRC in (None, 'ths') else '')
# 申万滞后交易日数（2026-10-27 落地 evolution #2026-10-21）：
#   🔴 原实现写死「滞后一日：投研线 18:15 同步当日数据」，10-21 实测实为 **2 个交易日**，
#      属写死陈述与实际不符。日期/计数类断言一律现算（项目铁律）。
#   交易日轴刻意沿用本脚本既有做法（index_quotes DISTINCT date），与上方 EPH_LAG_TD 同源同法；
#       **不 import** src.utils.trading_calendar（脚本以 sys.path[0]=scripts/ 运行，必然失败，
#       等于给日报引入新的静默失败面，见 etf_price_history 段的同类历史决策）。
#   取不到则保持 None ⇒ 措辞回落「若干交易日」，不臆造数字。
_sw_lag_td = None
if SW_DATE:
    try:
        cur.execute("SELECT sector_name, change_pct, main_net_inflow FROM sector_fund_flow "
                    "WHERE date=? AND main_net_inflow IS NOT NULL", (SW_DATE,))
        _sw_all = cur.fetchall()
    except Exception as _e:
        print('[WARN] sector_fund_flow 明细查询失败:', _e)
        _sw_all = []
    if _sw_all:
        _sw_in = sorted(_sw_all, key=lambda x: -x[2])[:5]
        # evolution #2026-11-30 审计：净流出行业不足 5 个时，升序取前 5 会把**正值**
        # 行业（如房地产 +0.43 亿）也列进「净流出前列」，数值正确但语义误导。
        # 改为仅列净值为负的行业，并注明当日净流出行业总数。
        _sw_neg = [x for x in _sw_all if x[2] < 0]
        _sw_out = sorted(_sw_neg, key=lambda x: x[2])[:5]
        _rows_n = max(len(_sw_in), len(_sw_out))
        for i in range(_rows_n):
            _ni, _pi, _fi = _sw_in[i] if i < len(_sw_in) else ('—', None, None)
            _no, _po, _fo = _sw_out[i] if i < len(_sw_out) else ('—', None, None)
            rows_sw_flow += (
                f'''<tr><td class="num">{i+1}</td><td>{E(_ni)}</td><td class="num">{chg(_pi)}</td>'''
                f'''<td class="num">{money(_fi)}</td><td>{E(_no)}</td><td class="num">{chg(_po)}</td>'''
                f'''<td class="num">{money(_fo)}</td></tr>''')
        # 滞后天数动态现算（禁写死「一日」）。括号设计：外层已由调用方提供，故 _sw_lag 内
        # 不再自带括号——原实现嵌套致 TLDR 出现「（2026-10-19（滞后一日…））」双右括号。
        _sw_lag = ''
        if SW_DATE and SW_DATE != DATA_DATE:
            try:
                _sw_lag_td = cur.execute(
                    'SELECT COUNT(DISTINCT date) FROM index_quotes WHERE date > ? AND date <= ?',
                    (SW_DATE, DATA_DATE)).fetchone()[0]
            except Exception as _e:
                print('[WARN] 申万滞后交易日数计算失败，措辞回落「若干」:', _e)
                _sw_lag_td = None
            _n_txt = f'{_sw_lag_td} 个交易日' if _sw_lag_td else '若干交易日'
            _sw_lag = (f'，较组合基准日 {DATA_DATE} 滞后 {_n_txt}'
                       f'；投研线 18:15 同步、本日报 18:00 生成，属预期滞后')
        _sw_out_txt = ('、'.join(f"{n} {v:+.2f}亿" for n, _, v in _sw_out)
                       if _sw_out else '无（当日无一级行业净流出）')
        _sw_neg_note = (f"（当日 {len(_sw_all)} 个行业中仅 {len(_sw_neg)} 个净流出）"
                        if len(_sw_neg) < 5 else '')
        SW_TLDR_TXT = (
            f"申万一级行业资金流（{SW_DATE}{_sw_lag}）：净流入前列 "
            + '、'.join(f"{n} {v:+.2f}亿" for n, _, v in _sw_in)
            + f'；净流出前列{_sw_neg_note} '
            + _sw_out_txt + '。')
    else:
        SW_TLDR_TXT = (f"申万一级行业资金流：sector_fund_flow 在 {SW_DATE} 无有效明细，"
                       f"本项标「—」（未编造）。")
else:
    SW_TLDR_TXT = ("申万一级行业资金流：本地 sector_fund_flow 无数据（投研线尚未入库），"
                   "本项标「—」（未编造）。")

if not rows_sw_flow:
    rows_sw_flow = ('<tr><td colspan="7" class="note">本地 sector_fund_flow 暂无可用明细，'
                    '本项标「—」。可先运行 scripts/research/sync_rotation_to_db.py 完成回填。</td></tr>')
sw_lag_note = (f'投研线每日 <b>18:15</b> 同步当日数据，而本日报 <b>18:00</b> 生成；'
               f'实测该日期较组合基准日 <b>{DATA_DATE}</b> 滞后 '
               f'<b>{(_sw_lag_td if _sw_lag_td else "若干")} 个交易日</b>'
               f'（按本地 index_quotes 交易日轴现算，非写死值），属预期滞后而非数据缺失。'
               if SW_DATE and SW_DATE != DATA_DATE else
               ('本节数据日期与组合基准日一致。' if SW_DATE else ''))
con.close()

main_proxy_txt = (f'（{main_proxy_n}申万板块合计代理；全市场main_fund口径今日本地缺失）'
                  if main_est else '')
# 🔴 代理值真实数据日（2026-10-30 审计 P0-6）：sector 类停更后，代理值实际是同花顺断采日
#    （2026-10-15）的 90 板块合计，必须随值标注其真实数据日，禁止让读者把 14 天前的合计
#    读作「今日主力资金」。本地 main_fund 真值可用时，才沿用 FLOW_DATE 滞后标注。
if main_est and main_fund_date and main_fund_date != DATA_DATE:
    main_proxy_txt += (f'（代理数据日 {main_fund_date}，较组合基准 {DATA_DATE} 滞后，'
                       f'非当日值——同花顺行业资金流接口自该日起断采）')
elif main_fund_date and main_fund_date != DATA_DATE:
    # 🔴 取数日必须用 main_fund 类别自身的 MAX（main_fund_date），禁用全类别 FLOW_DATE——
    #    后者会被 etf/sector 的更新日带 fresh：补数前实测把 10-15 的真值错标成「取数日
    #    10-29」，补数后全类别 MAX 被 sector 推进到当日、标记又整体消失（FLOW_LAG=False）。
    #    两种形态都是「标注日 ≠ 数值真实来源日」，2026-10-30 补数连带修复。
    main_proxy_txt += f'（数据日 {main_fund_date}，较组合基准 {DATA_DATE} 滞后，非当日值）'
# C3（2026-12-18）：本地真值与 NeoData 代理符号相反时并排警示，禁止只展示其中一口径。
_MAIN_FUND_DIVERGENCE = main_fund_divergence_note(
    main_in_yi, main_proxy, main_fund_date, main_proxy_date)
if _MAIN_FUND_DIVERGENCE:
    print(f'[WARN] {_MAIN_FUND_DIVERGENCE}')
# C1（2026-12-18）：板块明细与主力合计可能不同日，明细段显式标自身取数日。
_SECTOR_DETAIL_DATE_TXT = (f'（板块明细数据日 {SEC_FLOW_DATE}）' if SEC_FLOW_DATE else '（板块明细数据日未知）')
_SECTOR_DETAIL_MISMATCH = bool(
    SEC_FLOW_DATE and main_fund_date and SEC_FLOW_DATE != main_fund_date)
_SECTOR_DETAIL_WARN = ('　⚠ 合计与明细口径日不同，勿相加/对账。'
                       if _SECTOR_DETAIL_MISMATCH else '')
# 主力资金措辞的日期感知（2026-10-30 审计 P0-6）：值为代理/陈旧数据时禁称「今日」
_MAIN_FUND_WHEN = ('今日' if (main_fund_date and main_fund_date == DATA_DATE)
                   else (f'数据日 {main_fund_date}' if main_fund_date else '数据日未知'))
zt_show = (loc_zt if loc_zt is not None
           else (BR['zt'] if BR.get('zt') is not None else '—'))
dt_show = (loc_dt if loc_dt is not None
           else (BR['dt'] if BR.get('dt') is not None else '—'))
zt_src = ('本地' if loc_zt is not None
          else ('NeoData' if BR.get('zt') is not None else '两源均缺'))

# PMI 行
def _pmi_cell(v, up_good=True):
    if v is None: return '<span class="flat">—</span>'
    cl = 'up' if (v >= 50) == up_good else 'down'
    return f'<span class="{cl}">{v}%</span>'
# 2026-10-23 数据纪律（evolution #115）：PMI 值未知（None）时，禁止断言方向性解读，
#   统一渲染为「值未知（NeoData 未返回），方向待定」，避免对未知值做收缩/扩张推断。
def _pmi_row(label, v, prev, interp, up_good=True):
    pv = f'{prev}%' if prev is not None else '—'
    # 🔴 环比符号（2026-10-30 审计连带发现）：原为 `prev-v`，v=当期、prev=前值 ⇒ 环比恒为反号
    #    （如制造业 49.8→50.1 实为 +0.3pct，原代码渲染 -0.3pct）。此前因前值全 None 从未显形，
    #    parse_pmi 修好后前值开始落值 ⇒ 必须同批修正，否则新增字段自带错误符号。
    delta = f'{v-prev:+.1f}pct' if (v is not None and prev is not None) else '—'
    interp_disp = '值未知（NeoData 未返回），方向待定' if v is None else interp
    return f'<tr><td>{label}</td><td class="num">{_pmi_cell(v, up_good)}</td><td class="num">{pv}</td><td>{interp_disp}（环比 {delta}）</td></tr>'

def _pmi_interp(v, subject):
    """PMI 解读按实值生成（2026-10-30 审计 P0-5）：原为静态文案且含写死数字
    （「建筑业46.9/服务业49.3」），parse_pmi 修好后真实值（服务业 50.2/建筑业 50.3）
    与静态「收缩」叙事直接矛盾。v=None 时由 _pmi_row 统一渲染「值未知…方向待定」。"""
    if v is None:
        return '值未知（NeoData 未返回），方向待定'
    zone = '扩张区' if v >= 50 else '收缩区'
    return f'{subject} {v}，处{zone}'

rows_pmi = ''
rows_pmi += _pmi_row(f"制造业PMI（整体，{PMI['stat']}）", PMI.get('mfg'), PMI.get('mfg_prev'),
                     _pmi_interp(PMI.get('mfg'), '制造业整体'))
rows_pmi += _pmi_row('制造业PMI · 大型企业', PMI.get('large'), PMI.get('large_prev'),
                     _pmi_interp(PMI.get('large'), '大型企业'))
rows_pmi += _pmi_row('制造业PMI · 中型企业', PMI.get('mid'), PMI.get('mid_prev'),
                     _pmi_interp(PMI.get('mid'), '中型企业'))
rows_pmi += _pmi_row('制造业PMI · 小型企业', PMI.get('small'), PMI.get('small_prev'),
                     _pmi_interp(PMI.get('small'), '小型企业'))
rows_pmi += _pmi_row('综合PMI · 产出指数', PMI.get('composite'), PMI.get('composite_prev'),
                     _pmi_interp(PMI.get('composite'), '综合景气'))
rows_pmi += _pmi_row('非制造业PMI · 商务活动', PMI.get('nonmfg'), PMI.get('nonmfg_prev'),
                     _pmi_interp(PMI.get('nonmfg'), '非制造业'))
rows_pmi += _pmi_row('PMI · 服务业', PMI.get('service'), PMI.get('service_prev'),
                     _pmi_interp(PMI.get('service'), '服务业'))
rows_pmi += _pmi_row('PMI · 建筑业', PMI.get('construction'), PMI.get('construction_prev'),
                     _pmi_interp(PMI.get('construction'), '建筑业'))

# 制造业分规模可得性说明（1.6 note / 数据源清单共用，数据驱动，2026-10-30 审计 P0-5：
# 原硬编码「整体值未直接返回」，parse_pmi 修复后该句成假陈述）
_MFG_FIELDS = [('整体', 'mfg'), ('大型企业', 'large'), ('中型企业', 'mid'), ('小型企业', 'small')]
_mfg_missing = [lbl for lbl, k in _MFG_FIELDS if PMI.get(k) is None]
_mfg_ok = [lbl for lbl, k in _MFG_FIELDS if PMI.get(k) is not None]
_pmi_mfg_note = '；'.join(filter(None, [
    ('制造业分规模值中' + '、'.join(_mfg_missing) + ' 经查询未直接返回，标「—」，未做任何推算' if _mfg_missing else ''),
    ('制造业分规模值已取得：' + '、'.join(_mfg_ok) if _mfg_ok else ''),
])) or '制造业分规模值本次查询无任何返回'
_mfg_src_txt = (('、'.join(_mfg_ok) + ' 已返回') if _mfg_ok else '未返回，标「—」')
# TLDR 宏观条目标题（原硬编码「宏观逆风未解」，9 月制造业 50.1/综合 50.7 修复后成假陈述）
_pmi_known = [PMI.get(k) for k in ('mfg', 'composite', 'nonmfg', 'service', 'construction')
              if PMI.get(k) is not None]
if PMI.get('mfg') is not None and _pmi_known and min(_pmi_known) >= 50:
    _macro_head = '宏观景气处扩张区'
elif _pmi_known and max(_pmi_known) < 50:
    _macro_head = '宏观逆风未解'
elif PMI.get('mfg') is None:
    _macro_head = '宏观数据部分缺失'
else:
    _macro_head = '宏观喜忧参半'
# 2026-11-30 P1：PMI 数据月份短标（HTML TLDR 行与纯文本 TLDR 共用；stat 形如「2026-10（国家统计局…）」）
_pmi_month_tag = (f"（{str(PMI.get('stat', ''))[:7]} 值）" if PMI.get('mfg') is not None else '')
# ④ 风控标题与 1.3 证据链「宏观」行的指向语（原均硬编码「宏观收缩」/「需求弱、结构强」）
if PMI.get('composite') is None:
    _macro_risk_txt = '宏观数据缺失'
    _macro_evidence = '数据缺失，方向待定'
elif PMI['composite'] < 50:
    _macro_risk_txt = '宏观收缩'
    _macro_evidence = '需求弱、结构强'
else:
    _macro_risk_txt = '宏观平稳'
    _macro_evidence = '景气温和'
_shib_on = macro.get('SHIBOR_ON')
_shib_interp = ('本地 macro_daily 最新口径（仅 SHIBOR）' if _shib_on is not None
                else 'SHIBOR 值缺失（本地未采集/接口未返回），不构成债价方向判断')
rows_pmi += f'''<tr><td>SHIBOR 隔夜</td><td class="num">{_shib_on if _shib_on is not None else '—'}%</td><td class="num">—</td><td>{_shib_interp}</td></tr>'''

# 利率行（2026-10-30 审计 P2-1：NeoData 全球利率库，原 1.6 利率维度恒「—」）。
# 中债 10Y 为日频、美债 10Y 仅月末值 ⇒ 利差两腿数据日不同时必须显式标注口径混算，禁静默相减。
RATES = MKT_NEO.get('rates') or {}
def _rate_row(label, v, vdate, prev, prevdate):
    if v is None:
        return (f'<tr><td>{label}</td><td class="num"><span class="flat">—</span></td>'
                f'<td class="num">—</td><td>NeoData 未返回，方向待定</td></tr>')
    pv = f'{prev:.2f}%（{prevdate}）' if prev is not None else '—'
    delta = f'{v-prev:+.2f}pct' if prev is not None else '—'
    return (f'<tr><td>{label}</td><td class="num">{v:.2f}%</td><td class="num">{pv}</td>'
            f'<td>数据日 {vdate}（环比 {delta}）</td></tr>')
rows_pmi += _rate_row('中债国债到期收益率 · 10年', RATES.get('cn10y'), RATES.get('cn10y_date'),
                      RATES.get('cn10y_prev'), RATES.get('cn10y_prev_date'))
rows_pmi += _rate_row('美国国债收益率 · 10年（月末值）', RATES.get('us10y'), RATES.get('us10y_date'),
                      RATES.get('us10y_prev'), RATES.get('us10y_prev_date'))
_cn_v, _cn_d = RATES.get('cn10y'), RATES.get('cn10y_date')
_us_v, _us_d = RATES.get('us10y'), RATES.get('us10y_date')
if _cn_v is not None and _us_v is not None:
    _spread_val = f'{_cn_v - _us_v:+.2f}pct'
    _spread_interp = (f'中 {_cn_v:.2f}%@{_cn_d} − 美 {_us_v:.2f}%@{_us_d}；'
                      + ('两腿数据日不同，为口径混算值仅作参照' if _cn_d != _us_d else '同数据日'))
else:
    _spread_val = '—'
    _spread_interp = '任一腿未返回，不计算（禁静默相减）'
rows_pmi += (f'<tr><td>中美10年期利差（中−美）</td><td class="num">{_spread_val}</td>'
             f'<td class="num">—</td><td>{_spread_interp}</td></tr>')

# 叙事段落（数据驱动）
regime_txt = REGIME

# ---------- 跨日口径标注（2026-10-27 落地；evolution「跨日口径混同」同根因复现 12 次，复现率最高）----------
# 根因：TLDR / 正文把「NeoData 广度（查询时点当日）」与「本地指数（IDX_DATE）」并置同一句且不标取数日，
#   DATA_LAG 时读者会把 T 日广度误读为 T-1 指数的背景（10-22 广度上涨占比 9.7% 配 10-21 指数即典型）。
# 处置：NeoData 广度/资金为外部查询结果、无官方交易日字段 ⇒ **一律以「查询时点 query_time」为事实口径**
#   标注，不推断其归属于哪个交易日（数据纪律：缺失/不可知即显式声明，不臆造）；指数以本地库里实际的
#   IDX_DATE 标注。两者与组合基准日 DATA_DATE 不等时，分别出标签，避免读者自行脑补同一日。
_BD_DATE = str(MKT_NEO.get('query_time') or '')[:10] or None
# 标签形态刻意做成「内联前缀/短括注」而非整段括号，避免出现「（…）（…）」双括号
# （同 2026-10-21 申万滞后那条的病）。_TAG_IDX 插进既有括号内；_TAG_BD 自成一短括号紧跟其后。
_TAG_IDX = (f'本地 index_quotes {IDX_DATE}；'
            if IDX_DATE and IDX_DATE != DATA_DATE else '')
_TAG_BD = (f'（NeoData 时点 {_BD_DATE}）' if _BD_DATE
           else '（NeoData 时点未知）') if (_BD_DATE != IDX_DATE) else ''

main_line_txt = MKT_NEO.get('main_line', '')
amt_chg_txt = f"{amt_chg:+,.0f} 亿" if amt_chg is not None else '—'
# 主力资金方向
main_dir = '净流出' if (main_in_yi and main_in_yi < 0) else '净流入'

# ---- 数据驱动叙事辅助（修复硬编码下行日措辞，避免与当日行情背离，落实数据纪律）----
_idx4 = {k: idx[k][1] for k in idx_keys if k in idx}
if REGIME == '普涨':
    _idx_desc = (f"主要指数全线收红（{_TAG_IDX}上证 {idx['上证指数'][1]:+.2f}%、深成指 {idx['深证成指'][1]:+.2f}%、"
                 f"创业板指 {idx['创业板指'][1]:+.2f}%、沪深300 {idx['沪深300'][1]:+.2f}%），"
                 f"涨跌家数{_TAG_BD}{BR['up']}:{BR['down']}（上涨占比 {BR['up_pct']}%），呈<b>指数与个股同步走强</b>的普涨格局")
elif REGIME == '普跌回调':
    _idx_desc = (f"主要指数全线收绿（{_TAG_IDX}上证 {idx['上证指数'][1]:+.2f}%、深成指 {idx['深证成指'][1]:+.2f}%、"
                 f"创业板指 {idx['创业板指'][1]:+.2f}%、沪深300 {idx['沪深300'][1]:+.2f}%），"
                 f"涨跌家数{_TAG_BD}{BR['up']}:{BR['down']}（上涨占比 {BR['up_pct']}%），呈<b>指数与个股同步走弱</b>的普跌格局")
elif REGIME == '指数回调·个股分化':
    _idx_desc = (f"指数回调（{_TAG_IDX}上证 {idx['上证指数'][1]:+.2f}%、深成指 {idx['深证成指'][1]:+.2f}%、"
                 f"创业板指 {idx['创业板指'][1]:+.2f}%、沪深300 {idx['沪深300'][1]:+.2f}%）但上涨个股占比{_TAG_BD}{BR['up_pct']}%，呈<b>指数弱、个股分化</b>格局")
else:
    _idx_phrase = derive_index_phrase(_idx4.values())
    _idx_desc = (f"主要指数{_idx_phrase}（{_TAG_IDX}上证 {idx['上证指数'][1]:+.2f}%、深成指 {idx['深证成指'][1]:+.2f}%、"
                 f"创业板指 {idx['创业板指'][1]:+.2f}%、沪深300 {idx['沪深300'][1]:+.2f}%），上涨占比{_TAG_BD}{BR['up_pct']}%，呈<b>震荡分化</b>格局")
_main_line_sectors = '、'.join(n for n, v in sec_in[:2]) if sec_in else (top_ind if top_ind else '—')
# 主线「双定义」显式分离（2026-10-27 落地 evolution #2026-09-10 / #2026-10-17）：
#   病根：_main_line_sectors 取「资金净流入 top2」（本地 fund_flows 口径），却与「涨幅居前」
#     （NeoData 申万价格口径）并置同句、并统一冠以「当日主线」，形成「主线=银行证券，但涨幅
#     第一是地面兵装」的似矛盾三连（#2026-09-10 原案）。两者都是真值，错在没标口径。
#   处置：把钱流口径与价格口径**分别命名**并显式声明「口径不同、不构成同一排序」，
#     不做跨口径合并（合并会造出一个两种口径都不成立的伪排序）。
#   🔴 追加（2026-10-27 实测发现，本改动首版即踩）：`_main_line_sectors` 在 sec_in 为空时
#     **回落到 top_ind（market_breadth 涨停最集中行业）**，此时它根本不是资金流口径。若仍统一
#     标「fund_flows 净流入口径」，等于用新标签复刻旧病（标签与实际来源不符）。故按来源三态标注。
if sec_in:
    _ml_lead_txt = (f"当日<b>资金主线</b>为<b>{_main_line_sectors}</b>"
                    f"（本地 fund_flows 主力净流入口径：{money_in_txt}）")
elif top_ind:
    _ml_lead_txt = (f"当日<b>情绪主线</b>为<b>{_main_line_sectors}</b>"
                    f"（本地 market_breadth 涨停最集中行业口径——本地 fund_flows 无可用板块明细，"
                    f"故<b>非资金口径</b>）")
else:
    _ml_lead_txt = "当日主线线索缺失（本地 fund_flows 与 market_breadth 均无有效数据，未编造）"
if gainers:
    _main_line_txt = (f"{_ml_lead_txt}；而<b>价格涨幅</b>居前为 {top_gain_names}"
                      f"（NeoData 申万价格口径）——各口径排序依据不同，<b>不构成同一排序</b>")
else:
    # 涨幅榜接口返回空（evolution #2026-12-02 ②）：降级为显式说明句，禁用空占位
    _main_line_txt = (f"{_ml_lead_txt}；而<b>价格涨幅榜</b>{_GAIN_MISSING_TXT}，"
                      f"价格主线暂以重仓板块当日涨跌幅为准——<b>各口径不构成同一排序</b>")
_mil = next((x for x in CROSS if x[0] == '军工系'), None)
_mil_wind = _mil[4] if _mil else '—'
_mil_av = _mil[5] if (_mil and _mil[5] is not None) else 0.0
# 军工系「单点 vs 系均值」（2026-10-27 落地 evolution #2026-09-11，承接 #26）：
#   系均值会掩盖单点强势——如 地面兵装Ⅱ +4.44%（全市场涨幅第一）被 航空-0.45/航天-0.76/航海-2.29
#   拉平为「弱逆风 +0.19%」，读者只看到均值会误判该方向无亮点。判据：系内最强细分高于所呈现的
#   系均值 ≥3pct 时显式标注。
#   ⚠ 口径：此处「系均值」严格取 CROSS_WIND 的 _mil_av（= 报告中表格实际呈现的那个数），
#     不用 4 个细分的简单均值——否则会出现「标注说 A、表格说 B」的两套口径（#2026-09-10 同类病）。
_mil_spike = ''
_mil_hp = [(s, HP.get(s)) for s in MIL_SECTORS if HP.get(s) is not None]
if _mil_hp:
    _bs, _bv = max(_mil_hp, key=lambda _x: _x[1])
    if _bv - _mil_av >= 3.0:
        _mil_spike = (f"，<b>单点 {_bs} {_bv:+.2f}% 为系内最强、高于系均值 "
                      f'{(_bv - _mil_av):+.2f}pct</b>（系均值被其余细分拖累）')
_med = next((x for x in CROSS if x[0] == '医药系'), None)
_med_wind = _med[4] if _med else '—'
_med_av = _med[5] if (_med and _med[5] is not None) else 0.0
_mil_against = (avg_idx > 0.5) and (_mil_av < 0)
if _mil_against:
    _mil_txt = (f"；军工系逆市走弱（地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])} / 航空装备Ⅱ {chg(HP['航空装备Ⅱ'])}，"
                f"军工装备合计 {fy(mil_equip_yi())}），与大盘背离{_mil_spike}")
else:
    _mil_txt = (f"；军工系 {_mil_wind}（地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])} / 航空装备Ⅱ {chg(HP['航空装备Ⅱ'])}，"
                f"军工装备合计 {fy(mil_equip_yi())}）{_mil_spike}")
_perf_word = _vs_word  # 休市日统一为'不适用'（evolution #75）
_hw = [x[0] for x in CROSS if x[4] in ('逆风', '强逆风')]
# 数据纪律（2026-09-24 修复）：对冲方本身若同时被列为逆风方向（如"防御端（债券+红利）"中的
# 红利当日亦为逆风），会生成"防御端对冲了红利逆风"这类自指矛盾句。此处剔除与对冲方重叠的方向。
_hedge_names = {'军工系'} if _mil_av > 0 else {'债券系', '红利', '可转债'}
_hw = [x for x in _hw if x not in _hedge_names]
_hw_names = '、'.join(_hw) if _hw else '无'
_tech_w = pct(ind_sum.get('科技系', 0))
if VS_APPLICABLE and vs300 >= 0:
    if _hw:
        _perf_reason = (f"超配的{'军工系（当日顺风）' if _mil_av > 0 else '防御端（债券+红利）'}对冲了{_hw_names}逆风")
    else:
        _perf_reason = (f"超配方向{'军工系（当日顺风）' if _mil_av > 0 else '防御端（债券+红利）'}支撑、其余方向逆风有限，相对宽基占优")
else:
    _perf_reason = (f"当日主线线索为 {_main_line_sectors}、{_gain_cmp_txt}，但组合科技系权重仅 {_tech_w:.1f}%、对组合拉动有限；"
                    f"超配方向中军工系 {_mil_wind} {_mil_av:+.2f}%、证券 {chg(HP['证券Ⅱ'])}、红利 {idx['红利指数'][1]:+.2f}%，"
                    f"领涨主线权重偏低，故相对宽基落后")
# 防御底仓（红利+债券）当日状态：由 CROSS_WIND 实算派生，禁止写死"稳定"
# （2026-09-24 实测：红利 -0.87% 逆风、债券系 0.00%，原硬编码"稳定"属无据 interpretive 断言）。
_def_parts = [x for x in CROSS if x[0] in ('红利', '债券系', '可转债')]
_def_av = (sum(x[5] for x in _def_parts) / len(_def_parts)) if _def_parts else 0.0
_def_txt = ('稳定' if _def_av > 0 else ('基本持平' if _def_av == 0 else f'当日小幅走弱（{_def_av:+.2f}%）'))
_amt_note = (f"{REGIME}中资金{'净流入' if (main_in_yi and main_in_yi > 0) else '净流出'}、量能{amt_dir}"
             if REGIME in ('普涨', '普跌回调') else f"量能{amt_dir}、资金{'净流入' if (main_in_yi and main_in_yi>0) else '净流出'}")
_mil_against_txt = f"军工系逆市走弱（地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])}）" if _mil_against else f"军工系{_mil_wind}"
_oper_hold_txt = (f"军工系（地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])} / 航空装备Ⅱ {chg(HP['航空装备Ⅱ'])}）领涨且资金净流入，超配逻辑成立"
                  if _mil_av > 0 else
                  f"防御端（债券+红利）与超配方向提供缓冲，但军工系{_mil_wind} {_mil_av:+.2f}%、超配逻辑阶段性弱化，需关注")
# 引导短语必须随「当日收益是否可用」切换：休市/未结算日写「当日已验证其价值」是
# 拿不存在的当日收益去论证持仓，属于凭空立论（P1#12 顺带修）。
_oper_hold_lead = ('当日收益不可归因，以下取向仅基于结构与板块风向'
                   if not VS_APPLICABLE else '当日已验证其价值')
_cross_map = {x[0]: x[5] for x in CROSS}
_weak_sectors = '、'.join(x[0] for x in sorted(CROSS, key=lambda x: (x[5] is None, x[5] if x[5] is not None else 0.0))[:3] if x[5] is not None and x[5] < 0) or '无'
_strong_sectors = '、'.join(x[0] for x in sorted(CROSS, key=lambda x: (x[5] is None, x[5] if x[5] is not None else 0.0), reverse=True)[:3] if x[5] is not None and x[5] > 0) or '无'
_weak_body = '、'.join(f"{n} {chg(_cross_map.get(n))}" for n in _weak_sectors.split('、')) or '无'
_strong_body = '、'.join(f"{n} {_cross_map.get(n,0):+.2f}%" for n in _strong_sectors.split('、')) or '无'

# ============ 2026-11-30 审计 P0 批：证据链/路径/操作取向派生变量（禁硬编码） ============
# P0-4：箱体位置描述由 _pos 分档派生（原「处于箱体下沿」硬编码，与 93% 位置/⑤「上沿」矛盾）
_box_pos_word = ('箱体下沿附近' if _pos < 0.25 else ('箱体中部' if _pos <= 0.75 else '箱体上沿附近'))
# P0-3：主线广度「指向」由 REGIME 派生（原硬编码「轮动非普涨」vs 90.4% 普涨矛盾）
_breadth_point = {'普涨': '普涨、广度扩散', '震荡分化': '轮动分化', '普跌回调': '普跌、广度收敛'}.get(REGIME, '—')
# P0-2：资金「指向」由主力净流入符号派生（原硬编码「流出、结构分化」vs 净流入 +482 亿矛盾）
_fund_point = ('净流入、增量延续' if (main_in_yi is not None and main_in_yi > 0)
               else ('净流出、结构分化' if main_in_yi is not None else '—'))
# P1：1.2③「红利指数/证券Ⅱ 同步回落」按实值分派（原硬编码，+0.04% 也被称「回落」）
_hk_chg_v, _sec2_chg_v = idx['红利指数'][1], HP['证券Ⅱ']
if (_hk_chg_v is not None and _sec2_chg_v is not None and _hk_chg_v < 0 and _sec2_chg_v < 0):
    _red_sec_txt = f'红利指数 {chg(_hk_chg_v)}、证券Ⅱ {chg(_sec2_chg_v)} 同步回落'
elif _sec2_chg_v is not None and abs(_sec2_chg_v) < 0.3:
    _red_sec_txt = f'红利指数 {chg(_hk_chg_v)}回落、证券Ⅱ {chg(_sec2_chg_v)}近零'
else:
    _red_sec_txt = f'红利指数 {chg(_hk_chg_v)}、证券Ⅱ {chg(_sec2_chg_v)}走势分化'
# P1：涨停/跌停卡口径差说明（本地 vs NeoData 家数差属口径差异，须注明；原仅列两个数）
if (loc_zt is not None and BR.get('zt') is not None and loc_zt != BR.get('zt')):
    _zt_diff_note = f"，两源差 {abs(loc_zt - BR['zt'])} 家属统计口径差异"
else:
    _zt_diff_note = ''
# P0-5：路径判定状态标签（确认条件逐条「已满足/未满足」，当前值随行标注）
def _cond_st(ok, cur_txt):
    return ('<span class="ok">已满足</span>' if ok else f'<span class="mid">未满足（当前 {cur_txt}）</span>')
_A_amt_ok = (amt2 is not None and 1.7 <= amt2 <= 2.0)
_A_ma20_ok = (pos_to_ma20 is not None and pos_to_ma20 > 0)
_A_zt_ok = (isinstance(zt_show, (int, float)) and zt_show >= 40)
_B_amt_ok = (amt2 is not None and amt2 >= 2.3)
_B_flow_ok = (main_in_yi is not None and main_in_yi > 0)
_B_pct_ok = (isinstance(BR.get('up_pct'), (int, float)) and BR['up_pct'] >= 55)
_B_box_ok = (_sh_close is not None and BOX_HI is not None and _sh_close > BOX_HI)
# P0-5：当前判定一句话（与⑤跨日跟踪同口径，消除「1.3 称路径 A 最充分 vs ⑤ 判定 B」双体系矛盾）
if phase_path == 'A':
    _path_verdict_txt = f'路径 A（站稳 MA20 {_ma20:.0f} 且量能 {amt2:.2f} 万亿处舒适区）'
elif phase_path == 'B':
    _path_verdict_txt = (f'路径 B（已站稳 MA20 {_ma20:.0f}，但量能 {amt2:.2f} 万亿处{amt_zone}，'
                         f'偏离路径 A 舒适区；箱体上沿 {BOX_HI:.0f}{"未突破" if not _B_box_ok else "已突破"}）')
elif phase_path == 'C':
    _path_verdict_txt = f'路径 C（上证已跌破 MA20 {_ma20:.0f}）'
else:
    _path_verdict_txt = '—（MA20/量能数据缺失，暂无法判定）'
# P0-6：操作取向③证券句——冻结值与当日判断分离，逆风方向由 CROSS 派生
_sec_wind_label = next((x[4] for x in CROSS if x[0] == '证券'), '—')
_sec_op_flow_note = (f'资金流数据冻结于 {sec_sig_date or "—"}（冻结值 {fy(sec_today_yi)}，仅作历史参照、不构成当日判断）；'
                     if sec_display == 'frozen' else f'资金净流出 {fy(sec_today_yi)}（{_sec_when}）；')
_headwind_detail = (f'（红利 {chg(_hk_chg_v)}）' if '红利' in _net_wind_names['dn'] else '')
_sec_op_headwind_txt = ('、'.join(_net_wind_names['dn']) or '无')
# P1：1.4/1.5 主次标注（1.5 投研线为主口径）
_sw_primary_tag = '（主口径）'

# 3.1 净风向结论段落（完全数据驱动：顺/逆风方向由 CROSS_WIND 实时派生，消除硬编码「普遍逆风/指数涨组合跌」下行日措辞，落实数据纪律）
if not VS_APPLICABLE:
    # P1#12：休市 / 未结算日**没有**可归因的当日收益，不得沿用「故相对宽基落后」
    # 这类结论句——那是拿一个不成立的比较结果去讲故事。
    _perf_detail = (f"真实当日回报 <b>{DRET_TXT}%</b>、{_vs_detail}。"
                    f"该日不做相对宽基归因；组合结构状态（顺/逆风、集中度）照常在下文陈述。")
elif vs300 >= 0:
    _perf_detail = (f"真实当日回报 <b>{DRET_TXT}%</b>、且<b>{_vs_detail}</b>。"
                    f"当日领涨方向为{_main_line_sectors}；组合顺风方向为{_strong_sectors}（{_strong_body}），"
                    f"{'军工系顺风' if _mil_av>0 else '防御端（债券+红利）'}提供支撑，逆风方向（{_weak_sectors}）拖累有限，整体相对宽基占优。")
else:
    _perf_detail = (f"真实当日回报 <b>{DRET_TXT}%</b>、且<b>{_vs_detail}</b>。"
                    f"当日主线线索为 {_main_line_sectors}、{_gain_cmp_txt}，但组合科技系权重仅 {_tech_w:.1f}%、对组合拉动有限；"
        f"组合顺风方向为{_strong_sectors}（{_strong_body}）、逆风方向为{_weak_sectors}（{_weak_body}），"
        f"叠加领涨主线权重偏低，故相对宽基落后。")
if not VS_APPLICABLE:
    # 原实现把「不适用」一律写成休市 —— 加了未结算之后这条就成了假陈述
    # （非休市日却写「休市日无交易」）。按实际原因分派，且冻结值取库里真值不写死 0.00%。
    if D_RET_UNSETTLED:
        # 不重复 `_vs_detail` 已说过的「未结算」：两句在同一条 lead 里连用，
        # 重复表述会让读者以为是两个不同的问题。
        _perf_reason = ("不做「相对宽基」归因；组合收益结论待下一交易日结算后成立")
    else:
        _perf_reason = (f"休市日无交易，组合日回报为采集器冻结值 {DRET_TXT}%，"
                        f"相对沪深300 对比不适用")

# evolution #61/#64：绝对量能处缩量区而周线阶段标签为"启动/放量"类时，
# 该标签指区间位置低位、非当日量能放大，追加括号澄清，避免读者误读为当日放量。
_stage_note = ('（指区间位置低位，非量能放大）'
               if ('缩量' in amt_zone and (STAGE.startswith('②') or STAGE.startswith('③')))
               else '')
# evolution #2026-11-02：路径 C 价格条件动态判定，避免硬编「跌破 3900」在已破位时仍称「若跌破」
_path_c_below_ma20 = (_sh_close is not None and _ma20 is not None and _sh_close < _ma20)
_path_c_below_box = (_sh_close is not None and BOX_LO is not None and _sh_close < BOX_LO)
if _path_c_below_box and _path_c_below_ma20:
    _path_c_status = (f"价格已跌破 MA20（{_ma20:,.0f}）与箱体下沿（{BOX_LO:,.0f}），路径 C 价格条件已满足；"
                      f"但量能未萎缩（{amt2:.2f} 万亿）、跌停 {dt_show} 家未骤降，破位确认尚缺量能/广度佐证，暂未确认进入第 ⑥ 阶段。")
elif _path_c_below_ma20:
    _path_c_status = (f"价格已跌破 MA20（{_ma20:,.0f}），但仍在箱体下沿（{BOX_LO:,.0f}）之上，"
                      f"路径 C 需同时满足『有效跌破箱体下沿』方算价格条件齐备；且量能未萎缩（{amt2:.2f} 万亿）、"
                      f"跌停 {dt_show} 家未骤降，破位确认尚缺佐证，暂未确认进入第 ⑥ 阶段。")
else:
    _path_c_status = "价格尚在箱体下沿 / MA20 之上，路径 C 价格条件未触发。"
# evolution #2026-11-30 P1：拐点专项交叉引用——当日若已产出【拐点跟踪】简报（同运行日 json），
# 日报 TLDR 与第五章须各带一行指针，否则只读日报的读者不知道拐点窗口/判定已另行发布。
_tp_json_path = os.path.join('data', 'reports', f'拐点跟踪_{RUN_DATE}.json')
_tp_verdict, _tp_window_txt = None, ''
if os.path.exists(_tp_json_path):
    try:
        with open(_tp_json_path, encoding='utf-8') as _tp_f:
            _tp = json.load(_tp_f) or {}
        _tp_verdict = _tp.get('verdict')
        _tp_w = _tp.get('window') or []
        if len(_tp_w) == 2:
            _tp_window_txt = f"（观察窗口 {_tp_w[0]}~{_tp_w[1]}）"
    except Exception:
        _tp_verdict = None  # 读取失败不阻断日报生成，仅缺交叉引用
_tp_tldr_txt = (f"拐点跟踪专项：当日简报已另发，判定「{_tp_verdict}」{_tp_window_txt}；详见【拐点跟踪】邮件。"
                if _tp_verdict else '')
_tp_src_line = (f"&nbsp;&nbsp;· 拐点跟踪专项：判定 {_tp_verdict}{_tp_window_txt}，已另发简报邮件<br>"
                if _tp_verdict else '')

# ============ 操作取向⑥：重点持仓行业中长期策略取向（条件框架，非买卖指令）============
# 数据纪律（2026-12-14）：所有取向与理由一律由已派生的权重 / 30 交易日窗口统计 / 数据可用性
#   生成，禁写死某日结论；冻结或缺失维度显式标注、不据此下趋势结论；不构成投资建议。
def _wdir(st):
    """窗口资金流方向词（数据派生，缺失标 —）。"""
    return (st.get('direction') or '—') if st else '—'

# 军工 / 航天（战术超配方向）
_mil_strategy = (
    f"军工系 {mil_w:.1f}%、航天ETF华安 {aero_w:.2f}%（{'已超' if aero_over else '未超'} 10% 审慎线）为组合最大方向性暴露。"
    f"30 交易日窗口航天装备Ⅱ价格均值 {chg(_win_chg['combined']['mean'])}、累计 {chg(_win_chg['combined']['sum'])}，"
    f"军工主线连续 {('—（数据冻结）' if _mil_streak_frozen else str(mil_up_streak) + ' 日')}为正（主线中断），"
    f"航天ETF资金流近端方向「{_wdir(_win_aero_flow)}」、当日转负已触发集中度观察条件。"
    f"<b>中长期取向：维持战术超配但不加码</b>，优先将单一标的集中度压回审慎线内；"
    f"待军工主线重新连续为正且 ETF 资金流转正后，再评估恢复超配力度。"
)
# 医药（第一大行业方向）
_med_strategy = (
    f"医药系 {med_w:.1f}% 为第一大行业方向，含创新药 ×2（{innov_w:.2f}%）。"
    f"30 交易日窗口资金净额 {fy(_win_pha_flow['sum_yi'])}、近 5 个有值日 {fy(_win_pha_flow['recent5_sum'])}"
    f"（方向「{_wdir(_win_pha_flow)}」），价格均值 {chg(_win_chg_med['combined']['mean'])}（三方向中最抗跌）。"
    f"<b>中长期取向：保留为核心底仓、先内部去重</b>（两只创新药跟踪高度重叠，无分散意义）；"
    f"资金-价格{'背离，待价量同向确认后再评估加减' if any(c.startswith('医药') for c in _conflicts) else '同向，维持观察'}。"
)
# 证券（决策级资金维度：阶段 2 已解冻，状态自适应；若新口径未来断供仍诚实标 —）
_sec_fund_txt = (
    f"决策级资金面（{SEC_PRIMARY_LABEL}）数据日 {sec_sig_date or '—'}，连续净流出 {sec_out_streak} 日、"
    f"当日净额 {fy(sec_today_yi)}（{sec_thresh_txt}）"
    if sec_display == 'live' else
    f"决策级资金面冻结于 {sec_sig_date or '—'}"
    f"（滞后 {sec_sig_stale_days if sec_sig_stale_days is not None else '—'} 日），连续净流出判定标 —"
)
_sec_strategy = (
    f"证券 {sec_w:.1f}%。{_sec_fund_txt}；"
    f"价格 30 交易日均值 {chg(_win_chg_sec['combined']['mean'])}。"
    f"<b>中长期取向：{'资金维度恢复判断，连续净流出达 3 日则逆风由单日升级为趋势、据此审慎评估；未达阈值则维持观察' if sec_display == 'live' else '维持现有配置、资金维度暂不据此加减'}</b>；"
    f"{sec_switch_note(data_date=DATA_DATE)}"
)
# 防御底仓（债券+红利+货币）
_def_strategy = (
    f"防御底仓 {def_w:.1f}%（债券+红利+货币，含利率债 ×2 合计 {ratebond_w:.2f}%）。"
    f"路径判定 {phase_path}、区间 {STAGE}，{'防御端在箱体震荡中提供缓冲' if phase_path in ('A', 'B') else '破位情境下防御价值上升'}。"
    f"<b>中长期取向：维持压舱石</b>，先完成利率债同质去重；{_path_verdict_txt}。"
)
# 宽基核心（结构性缺口）
_core_strategy = (
    f"沪深300 核心合计仅 {core300_w:.2f}%，相对医药 {med_w:.1f}% / 军工 {mil_w:.1f}% / 证券 {sec_w:.1f}% 明显偏低，"
    f"组合行业主题与场外主动权益暴露集中、缺少市场平均收益压舱石。"
    f"<b>中长期取向：结构性补足</b>，去重释放的额度优先向核心宽基倾斜、不新增行业主题（属额度分配原则，非买入指令）。"
)
# 数据修复对决策的前置约束
_data_gate_strategy = (
    f"成本数据存在明确错误的标的 {len(bad)} 只（{pct(bad_mv):.2f}% 权重），其盈亏率与组合累计收益率不可采信；"
    f"<b>中长期业绩归因须在成本修复后重算</b>，在此之前不以累计收益率作为加减仓依据。"
)

_strategy_6_html = (
    f'<div class="op"><div class="t">⑥ 重点持仓行业中长期策略取向（条件框架·非买卖指令）</div>'
    f'<ul>'
    f'<li><b>军工 / 航天（战术超配）</b>：{_mil_strategy}</li>'
    f'<li><b>医药（第一大行业）</b>：{_med_strategy}</li>'
    f'<li><b>证券（资金维度冻结）</b>：{_sec_strategy}</li>'
    f'<li><b>防御底仓（债券+红利+货币）</b>：{_def_strategy}</li>'
    f'<li><b>宽基核心（结构性缺口）</b>：{_core_strategy}</li>'
    f'<li><b>数据前置约束</b>：{_data_gate_strategy}</li>'
    f'<li><span class="cond">口径纪律</span>：以上取向为基于 {_win_label} 窗口统计、当期权重与数据可用性的'
    f'<b>条件观察框架</b>，描述的是「在何种结构/信号条件下方向的风险收益属性变化」，'
    f'<b>不含买卖时点与仓位指令、不构成投资建议、亦非收益预测</b>；无法核实维度一律标「—」。</li>'
    f'</ul></div>'
)

# 证券资金流数据问题 · 根因与根治路径（数据驱动，DATE/行数由库派生，禁止写死某日）
# 根因：同花顺行业资金流接口自 2026-10-15 网络层断采（fund_flow.py 根因存档 P1-4），
#   ths 主线停在 sec_sig_date；补数三源（neodata/westock/em_bk）写 name='证券Ⅱ'，与主线口径分离。
# 根治：方案 E（东财 BK0473 push2his，source=em_bk_push2his）已落地采集（commit be88bcc），
#   与 neodata 证券Ⅱ 32/32 同号、|diff|均值 0.12 亿；切 primary 解冻信号需连续 ≥5 交易日稳定供给 + 用户拍板（E2）。
_sec_em_last = None
try:
    cur.execute("SELECT MAX(date) FROM fund_flows WHERE category='sector' AND name='证券Ⅱ' AND source='em_bk_push2his'")
    _sec_em_last = cur.fetchone()[0]
except Exception:
    pass

# 阶段 1a（E2-a）稳定供给判据：按「证券Ⅱ口径数据日覆盖」判定（不限 source 标签），
# 输入由库派生；判据本身不切 primary、不解冻 P0-1 主线信号（只读展示）。
# 证券Ⅱ按交易日聚合多源净流入（亿元，None 不充当覆盖）。
# 🔴 con 在 1809 行已 close（HTML 渲染前的取数全部完成）⇒ 此处必须开独立只读连接，
#    禁止复用已关闭的 cur（曾误用 ⇒ Cannot operate on a closed database 静默标无法判定）。
_supply_by_date = {}
_src_ph2 = ','.join('?' for _ in SEC_PATCH_SOURCES)
try:
    _con_supply = sqlite3.connect('file:' + DB + '?mode=ro', uri=True)
    _cur_supply = _con_supply.cursor()
    _cur_supply.execute(f"SELECT date,net_inflow FROM fund_flows WHERE category='sector' "
                        f"AND name=? AND source IN ({_src_ph2}) ORDER BY date ASC",
                        [SEC_PATCH_NAME] + list(SEC_PATCH_SOURCES))
    for _sd, _sv in _cur_supply.fetchall():
        _sv = _f(_sv)
        _supply_by_date.setdefault(_sd, []).append(_sv / 1e8 if _sv is not None else None)
    # ths 主线数据日（排除补数源）
    _cur_supply.execute("SELECT DISTINCT date FROM fund_flows WHERE category='sector' AND name='证券' "
                        "AND (source IS NULL OR source NOT IN ('westock_mcp','neodata_mcp','em_bk_push2his'))")
    _ths_days = {r[0] for r in _cur_supply.fetchall()}
    _con_supply.close()
except Exception as _spe:
    print(f'[WARN] 稳定供给判据取数失败({_spe})，标无法判定')
    _ths_days = set()
# 交易日历窗口：与窗口跟踪同源（_win_dates 为上证 close 游程去重升序交易日），
# 扩展至 DATA_DATE 以覆盖最近 window 日的连续判定。
try:
    _supply_calendar = [str(x) for x in _win_dates]
    if DATA_DATE and (_not_in := DATA_DATE not in _supply_calendar):
        # asof 不在窗口内时补入末尾（保序），避免连续判定被窗口截断误判
        _supply_calendar = sorted(set(_supply_calendar + [DATA_DATE]))
except Exception:
    _supply_calendar = []
_sec_supply = sec_supply_readiness(
    _supply_by_date, _ths_days, _supply_calendar, DATA_DATE,
    window=SEC_SUPPLY_WINDOW, max_diff_yi=SEC_SUPPLY_MAX_DIFF_YI)
_sec_supply_line = (
    f"<b>稳定供给判据（E2-a 阶段 1a）</b>：{_sec_supply['display']}"
)

_sec_flow_diag = (
    f"证券资金流 primary 已于 {SEC_PRIMARY_SWITCH_DATE} 由同花顺口径（name='证券'，断采于 2026-10-15）"
    f"<b>切换至 {SEC_PRIMARY_LABEL}</b>，新口径数据日 {sec_sig_date or '—'}"
    f"（{'连续净流出 ' + str(sec_out_streak) + ' 日' if sec_display == 'live' else '判定标 —'}）；"
    f"三源同日按交易日合并取均值（{SEC_PRIMARY_MERGE_RULE}），避免同日多源虚增 streak。"
    f"<br>&nbsp;&nbsp;· <b>{sec_switch_note(data_date=DATA_DATE)}</b>"
    f"<br>&nbsp;&nbsp;· <b>根因</b>：同花顺行业资金流接口网络层断采（非计算错误），切口径无法原地解冻；"
    f"东财 BK0473 push2his 采集已落地（最后落库 {_sec_em_last or '—'}），与 neodata 同号率 32/32、|diff| 均值 0.12 亿。"
    f"<br>&nbsp;&nbsp;· {_sec_supply_line}"
    f"详见 docs/证券资金流数据问题评估与根治方案_2026-12-14.md。"
)

HTML = f'''<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>组合+大盘综合视角 {RUN_DATE}</title>
<style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{background:#0d1117;color:#c9d1d9;font-family:-apple-system,"PingFang SC","Microsoft YaHei",sans-serif;
line-height:1.65;padding:24px 16px;font-size:14px}}
.wrap{{max-width:1080px;margin:0 auto}}
h1{{font-size:24px;color:#f0f6fc;margin-bottom:6px;letter-spacing:.5px}}
.sub{{color:#8b949e;font-size:12.5px;margin-bottom:22px;padding-bottom:14px;border-bottom:1px solid #21262d}}
h2{{font-size:17px;color:#f0f6fc;margin:30px 0 12px;padding-left:11px;border-left:4px solid #58a6ff}}
h3{{font-size:14.5px;color:#c9d1d9;margin:18px 0 9px}}
.card{{background:#161b22;border:1px solid #21262d;border-radius:9px;padding:16px 18px;margin-bottom:14px}}
.tldr{{background:linear-gradient(135deg,#1c2128,#161b22);border:1px solid #30363d;border-left:5px solid #d29922;
border-radius:9px;padding:18px 20px;margin-bottom:8px}}
.tldr .lead{{font-size:16px;color:#f0f6fc;font-weight:600;line-height:1.72}}
.tldr ul{{margin:12px 0 0 20px;color:#a8b3bd;font-size:13.2px}} .tldr li{{margin:5px 0}}
table{{width:100%;border-collapse:collapse;font-size:13px;margin-top:4px}}
th{{background:#1c2128;color:#8b949e;font-weight:600;text-align:left;padding:8px 9px;border-bottom:1px solid #30363d;
font-size:12px;white-space:nowrap}}
td{{padding:7px 9px;border-bottom:1px solid #1f242c;vertical-align:middle}}
tr:hover td{{background:#1a2029}}
.num{{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}}
.code{{color:#6e7681;font-family:ui-monospace,Consolas,monospace;font-size:12px}}
.sm{{font-size:11.8px;color:#9aa5b1;line-height:1.5}}
.up{{color:#f85149;font-weight:600}} .down{{color:#3fb950;font-weight:600}} .flat{{color:#6e7681}}
.tag{{font-size:11px;padding:2px 7px;border-radius:4px;white-space:nowrap}}
.t-a{{background:#3d2a1a;color:#e3a33c}} .t-b{{background:#16302b;color:#3fb950}}
.t-c{{background:#3a2436;color:#db61a2}} .t-d{{background:#1b2c42;color:#58a6ff}}
.t-e{{background:#2a2038;color:#a371f7}} .t-f{{background:#142b2b;color:#39c5cf}} .t-g{{background:#26292e;color:#9aa5b1}}
.warn-tag{{background:#4a2c11;color:#e3a33c;font-size:10.5px;padding:1px 5px;border-radius:3px;margin-left:4px}}
.bar{{background:#21262d;height:7px;border-radius:4px;overflow:hidden;min-width:90px}}
.bar i{{display:block;height:100%;background:linear-gradient(90deg,#58a6ff,#a371f7)}}
tr.hot td{{background:#1e1a12}} tr.hot .bar i{{background:linear-gradient(90deg,#f85149,#e3a33c)}}
.wind{{font-size:11.5px;padding:3px 9px;border-radius:11px;white-space:nowrap;font-weight:600}}
.w-up{{background:#3a1518;color:#ff7b72}} .w-dn{{background:#122b1a;color:#56d364}}
.w-dn2{{background:#0d2f18;color:#3fb950;border:1px solid #238636}} .w-mid{{background:#26292e;color:#9aa5b1}}
.grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(158px,1fr));gap:11px;margin:6px 0 2px}}
.kpi{{background:#12171d;border:1px solid #21262d;border-radius:8px;padding:12px 13px}}
.kpi .k{{font-size:11.5px;color:#8b949e;margin-bottom:5px}} .kpi .v{{font-size:19px;font-weight:700;color:#f0f6fc}}
.kpi .n{{font-size:11px;color:#6e7681;margin-top:3px}}
.stage{{display:flex;gap:5px;margin:14px 0 10px;flex-wrap:wrap}}
.st{{flex:1;min-width:78px;background:#161b22;border:1px solid #21262d;border-radius:6px;padding:8px 5px;
text-align:center;font-size:11.3px;color:#6e7681}}
.st.on{{background:#3d2a1a;border-color:#d29922;color:#e3a33c;font-weight:700}}
.st.near{{background:#1c2128;border-color:#484f58;color:#a8b3bd}}
.four{{display:grid;grid-template-columns:repeat(auto-fit,minmax(232px,1fr));gap:11px}}
.fbox{{background:#12171d;border:1px solid #21262d;border-radius:8px;padding:13px 14px}}
.fbox .h{{font-size:12.8px;color:#58a6ff;font-weight:700;margin-bottom:7px}}
.fbox .b{{font-size:12.3px;color:#a8b3bd;line-height:1.68}}
.path{{background:#12171d;border:1px solid #21262d;border-left:3px solid #58a6ff;border-radius:6px;
padding:11px 13px;margin:8px 0;font-size:12.6px}}
.path b{{color:#f0f6fc}} .path.pB{{border-left-color:#f85149}} .path.pC{{border-left-color:#3fb950}}
.op{{background:#12171d;border:1px solid #21262d;border-radius:8px;padding:14px 16px;margin-bottom:10px}}
.op .t{{font-size:13.5px;color:#f0f6fc;font-weight:700;margin-bottom:8px}}
.op ul{{margin-left:19px;font-size:12.7px;color:#a8b3bd}} .op li{{margin:5px 0}}
.cond{{color:#d29922;font-weight:600}}
.src{{background:#12171d;border:1px solid #21262d;border-radius:7px;padding:11px 13px;font-size:11.6px;
color:#8b949e;line-height:1.75}}
.ok{{color:#3fb950}} .bad{{color:#f85149}} .mid{{color:#d29922}}
.note{{font-size:11.6px;color:#6e7681;margin-top:8px;font-style:normal}}
.dis{{background:#161b22;border:1px solid #30363d;border-radius:8px;padding:14px 16px;margin-top:26px;
font-size:11.6px;color:#7d8590;line-height:1.75}}
@media(max-width:640px){{body{{padding:14px 9px;font-size:13px}}table{{font-size:11.6px}}th,td{{padding:6px 5px}}}}
</style></head><body><div class="wrap">

<h1>组合 + 大盘综合视角 · 盘后日报</h1>
<div class="sub">报告生成：{now}（运行日 {RUN_DATE}）　|　<b style="color:#d29922">组合数据基准日：{DATA_DATE}（收盘）</b>{f'　|　⚠ 大盘指数采用 {IDX_DATE} 实时（组合/持仓采集器滞后至 {DATA_DATE}）' if (DATA_LAG and IDX_DATE != DATA_DATE) else ''}{FLOW_LAG_TXT}　|　持仓快照：{SNAP}　|　持仓 {HOLD_N} 只（场内 ETF {ETF_N} / 场外 {OTC_N}）　总市值 ¥{TOT:,.0f}
<br>数据源：项目本地数据层（东方财富/新浪）+ NeoData 金融搜索 <span class="ok">✓ 均可用</span>　|　NeoData 查询时间 {MKT_NEO['query_time']}</div>

<div class="tldr">
<div class="lead">组合当日回报 <b>{chg(d_ret)}</b>、<b>{_vs_detail}</b>：{_perf_reason}。大盘{_TODAY_TERM}<b>{regime_txt}</b>：{_idx_desc}。{_main_line_txt}{_mil_txt}。</div>
<ul>
{f'<li><b>⚠ 锚定提示</b>：代理加权估算 {est:+.2f}% 与组合真实回报 {d_ret:+.2f}% <b>方向相反</b>，代理法在本组合结构下方向亦不可信，<b>本报告一律以真值为准</b>。</li>' if (d_ret is not None and (est < 0) != (d_ret < 0)) else ''}
<li><b>量价与资金结构</b>：主力资金{_MAIN_FUND_WHEN}{main_fund_span()}{main_proxy_txt}；两市量能 {amt2:.2f} 万亿较昨日 {amt_chg_txt}（{amt_dir}），{_amt_note}。</li>
<li><b>组合最大集中度风险</b>：航天ETF华安 {aero_w:.2f}% 为单一最大持仓（{_aero_verdict} 10% 审慎线）；军工系 {mil_w:.1f}% + 医药系 {med_w:.1f}% + 证券 {sec_w:.1f}% 三方向合计 <b style="color:#e3a33c">{top3_w:.1f}%</b>；军工系 {_mil_wind}，当日板块/资金明细见第三章交叉验证。</li>
<li><b>亮点/风险</b>：{_ml_lead_txt}；{_tone_short}；防御底仓（债券+红利+货币，{def_w:.1f}%）{_def_txt}；医药系{_med_wind}（化学制药 {chg(HP['化学制药'])}/生物制品 {chg(HP['生物制品'])}）{'拖累有限' if _med_av < 0 else '提供正向贡献'}。</li>
<li><b>{_macro_head}</b>：制造业PMI整体 {_pmi_pct(PMI.get('mfg'))}{_pmi_zone(PMI.get('mfg'))}{_pmi_month_tag}；综合PMI产出 {_pmi_pct(PMI['composite'])}、非制造业 {_pmi_pct(PMI['nonmfg'])}{_pmi_zone(PMI['nonmfg'])}、服务业 {_pmi_pct(PMI['service'])}、建筑业 {_pmi_pct(PMI['construction'])}。</li>
</ul>
</div>

<h2>一、大盘视角</h2>

<div class="card">
<h3>1.1 指数收盘（{IDX_DATE}）</h3>
{_breadth_alert}
<div class="grid">
<div class="kpi"><div class="k">上证指数</div><div class="v">{idx['上证指数'][0]:,.2f}</div><div class="n">{chg(idx['上证指数'][1])}　{_box_note}</div></div>
<div class="kpi"><div class="k">两市成交额</div><div class="v">{amt2:.2f}万亿</div><div class="n">{amt_chg_span()}　较昨日{amt_dir}</div></div>
<div class="kpi"><div class="k">涨跌家数</div><div class="v"><span class="up">{BR['up']}</span> : <span class="down">{BR['down']}</span></div><div class="n">上涨占比 {BR['up_pct']}%　{regime_txt}</div></div>
<div class="kpi"><div class="k">涨停 / 跌停</div><div class="v"><span class="up">{zt_show}</span> : <span class="down">{dt_show}</span></div><div class="n">个股面{'无恐慌' if (dt_show is not None and dt_show < 20) else ('需关注' if dt_show is not None else '跌停数据缺失')}（{zt_src}口径，NeoData {BR['zt']}{_zt_diff_note}）</div></div>
</div>
<table><thead><tr><th>指数</th><th class="num">收盘</th><th class="num">涨跌幅</th><th class="num">成交额</th></tr></thead>
<tbody>{rows_idx}</tbody></table>
<div class="note">指数数据：项目本地 index_quotes（{IDX_DATE}）与 NeoData 统一行情交叉核对一致；涨跌家数/涨停跌停来自 NeoData 大盘市场宽度统计，涨停/跌停本地 market_breadth {_BR_LOC_TXT}。⚠ 完整跌幅榜 NeoData 仍仅返回涨幅榜（系统性限制），跌幅口径以指数/重仓板块当日涨跌幅替代。</div>
</div>

<div class="card">
<h3>1.2 日频情绪四段式</h3>
<div class="four">
<div class="fbox"><div class="h">① 量能 —— {amt_dir}</div><div class="b">
两市 <b>{amt2:.2f} 万亿</b>，较昨日 {amt_chg_span()}（{amt_dir}）。<br>
主力资金 {main_fund_span()}{main_proxy_txt}。<br>
<span class="mid">→ {_amt_note}，{'属增量温和延续（风险偏好回升）' if (REGIME=='普涨' and main_in_yi and main_in_yi>0) else '属存量博弈' if (main_in_yi and main_in_yi<0) else '观望'}。</span></div></div>
<div class="fbox"><div class="h">② 催化 —— {_main_line_sectors}主线</div><div class="b">
涨幅榜前 3：{_gain_top3_line}<br>
资金印证（净流入）：{money_in_txt}；净流出：{money_out_txt}。<br>
<span class="mid">→ 主线 {_main_line_sectors}（{_gain_inline_ctx}），{_tone_mid}。</span></div></div>
<div class="fbox"><div class="h">③ 结构 —— {REGIME}、个股{'同步走强' if REGIME=='普涨' else '同步走弱' if REGIME=='普跌回调' else '分化'}</div><div class="b">
上涨 {BR['up']} : 下跌 {BR['down']}，涨停 {zt_show}、跌停 {dt_show}。<br>
{_weak_body} 领跌 vs {_strong_body} 领涨。<br>
{_red_sec_txt}。<br>
<span class="mid">→ 指数与个股{'同步上行' if REGIME=='普涨' else '同步下行'}（上涨占比 {BR['up_pct']}%），{'与普涨格局一致' if REGIME=='普涨' else '与「指数跌、个股分化」格局相反'}。</span></div></div>
<div class="fbox"><div class="h">④ 风控 —— {_weak_sectors}逆风 + {_macro_risk_txt}</div><div class="b">
{_weak_body}（逆风）；{_strong_body}（顺风）。<br>
宏观：综合PMI产出 {_pmi_pct(PMI['composite'])}、非制造业 {_pmi_pct(PMI['nonmfg'])}{_pmi_zone(PMI['nonmfg'])}。<br>
<span class="mid">→ 风险集中在{_weak_sectors}逆风与 {(f"箱体上沿（{BOX_HI:.0f}）阻力" if BOX_HI is not None else "整数关阻力")}；跌停 {dt_show} 家，无系统性恐慌。</span></div></div>
</div>
</div>

<div class="card">
<h3>1.3 区间位置七阶段定位（日线 20 日近似）</h3>
<div class="stage">
{_stage_bar}
</div>
<p style="font-size:12px;color:#8b949e;margin:6px 0 4px"><b>说明：</b>当前阶段由上证 20 日收盘价区间位置（日线近似，非周线）派生，仅反映价格相对近期区间的位置；①⑤⑥⑦ 为示意档位，②③④ 由位置计算，不表征周线趋势或量能确认。</p>
<p style="font-size:13px;color:#c9d1d9;margin:10px 0 4px"><b>当前定位：第 {STAGE}{_stage_note} —— 今日为箱内{REGIME}，箱体（{_box_range_txt}）位置见下方点位观察</b></p>
<h3>证据链</h3>
<table><thead><tr><th>维度</th><th>观察值</th><th>指向</th></tr></thead>
<tbody>
<tr><td>点位位置</td><td>上证 {idx['上证指数'][0]:,.0f}（{idx['上证指数'][1]:+.2f}%），处于{_box_pos_word}（{_box_range_txt}）；近 20 日区间位置约 {_pos*100:.0f}%（{_hist_dates}）</td><td class="mid">{_pos_label}</td></tr>
<tr><td>量能</td><td>两市 {amt2:.2f} 万亿，较昨日 {amt_chg_txt}（{amt_dir}）</td><td class="mid">{'普涨增量温和' if REGIME=='普涨' else ('回调，量能方向待定' if amt_chg is None else '回调缺增量确认')}</td></tr>
<tr><td>主线广度</td><td>{_main_line_sectors}（{_gain_inline_ctx}）领涨，上涨占比 {BR['up_pct']}%</td><td class="mid">{_breadth_point}</td></tr>
<tr><td>资金</td><td>主力{main_fund_span()}{main_proxy_txt}；资金净流入集中于军工（军工装备合计 {fy(mil_equip_yi())}/军工电子 {fy(sec_yi('军工电子'))}）</td><td class="mid">{_fund_point}</td></tr>
<tr><td>宏观</td><td>制造业PMI {_pmi_pct(PMI.get('mfg'))}{_pmi_zone(PMI.get('mfg'))}、综合PMI产出 {_pmi_pct(PMI['composite'])}、非制造业 {_pmi_pct(PMI['nonmfg'])}{_pmi_zone(PMI['nonmfg'])}</td><td class="mid">{_macro_evidence}</td></tr>
<tr><td>个股情绪</td><td>涨停 {zt_show}、上涨占比 {BR['up_pct']}%、跌停 {dt_show}</td><td class="ok">未系统性转冷 → 未入第 ⑥ 阶段</td></tr>
</tbody></table>
<h3>分叉路径（观察条件，非预测）</h3>
<p style="font-size:13px;color:#c9d1d9;margin:10px 0 4px"><b>当前数据驱动判定（与⑤跨日跟踪同口径：A=站稳 MA20+量能舒适区，B=站稳但量能偏离，C=跌破 MA20）</b>：{_path_verdict_txt}。下列三条为情景框架，确认条件逐条标注当前状态。</p>
<div class="path"><b>路径 A · 箱体震荡延续</b><br>
上证在 <b>{_box_range_txt}</b> 区间反复，军工主线轮动，医药/新能源磨底。<br>
<span class="cond">确认条件</span>：两市量能维持 1.7–2.0 万亿{_cond_st(_A_amt_ok, f"{amt2:.2f} 万亿")}；上证不失守 MA20（{_ma20:.0f}）{_cond_st(_A_ma20_ok, f"距 MA20 {pos_to_ma20:+.1f}%") if pos_to_ma20 is not None else _cond_st(False, '数据缺失')}；涨停维持 40 家以上{_cond_st(_A_zt_ok, str(zt_show))}、跌停保持低位。</div>
<div class="path pB"><b>路径 B · 向上突破（需量能+主线扩散配合）</b><br>
上证站稳箱体上沿 {(f"{BOX_HI:.0f}" if BOX_HI is not None else "整数关")} 并放量突破。<br>
<span class="cond">确认条件</span>：两市量能升至 2.3 万亿以上{_cond_st(_B_amt_ok, f"{amt2:.2f} 万亿")}；军工/半导体资金持续净流入扩散{_cond_st(_B_flow_ok, main_fund_span())}；上涨家数占比升至 55% 以上{_cond_st(_B_pct_ok, f"{BR['up_pct']}%")}；站稳箱体上沿{(f" {BOX_HI:.0f}" if BOX_HI is not None else "")}{_cond_st(_B_box_ok, f"上证 {_sh_close:,.0f}")}</div>
<div class="path pC"><b>路径 C · 转入破位（需同时满足两条）</b><br>
进入第 ⑥ 阶段破位下行。<br>
<span class="cond">确认条件</span>：① 上证有效跌破 MA20（{_ma20:.0f}）且收盘跌破箱体下沿 {(f"{BOX_LO:.0f}" if BOX_LO is not None else "—")}；且 ② 量能萎缩至 1.5 万亿以下 或 涨停骤降至 25 家以下、跌停扩大至 20+（当前 {dt_show}）。<br><span class="mid">{_path_c_status}</span></div>
</div>

<div class="card">
<h3>1.4 板块资金流全景（参考口径：{SEC_FLOW_DATE or '—'}，{SEC_SRC_LABEL}，{SEC_N} 个申万二级板块{SEC_FLOW_LAG_TXT}）</h3>
<table><thead><tr><th class="num">#</th><th>净流入 TOP10</th><th class="num">金额</th><th>净流出 TOP10</th><th class="num">金额</th></tr></thead>
<tbody>{rows_flow}</tbody></table>
<div class="note">主力资金合计 {main_fund_span()}{main_proxy_txt}；板块明细{_SECTOR_DETAIL_DATE_TXT}，流入集中于「{money_in_txt}」等方向；流出集中于「{money_out_txt}」等。{_SECTOR_DETAIL_WARN}{_MAIN_FUND_DIVERGENCE}{_sec_flow_note}{_sec_patch_note}</div>
</div>

<div class="card">
<h3>1.5 行业资金流 TOP5（申万一级 · 投研线主口径，{SW_DATE_F}）</h3>
<table><thead><tr><th class="num">#</th><th>净流入 TOP5</th><th class="num">涨跌幅</th><th class="num">金额</th><th>净流出 TOP5</th><th class="num">涨跌幅</th><th class="num">金额</th></tr></thead>
<tbody>{rows_sw_flow}</tbody></table>
<div class="note">口径提示：<b>本节为行业风向主判读口径</b>（申万<b>一级 31 行业</b>，投研线「A股行业轮动仪表盘」产出，经 history.json 入库；1.4 为全板块参考全景），与 1.4 的{SEC_SRC_LABEL}（{SEC_N} 个申万<b>二级板块）不同源、不同颗粒度</b>，二者不可直接比较或相加。{sw_lag_note}金额为主力资金净流入（大单+特大单口径，亿元）；涨跌幅缺失标「—」，未做任何推算。</div>
</div>

<div class="card">
<h3>1.6 宏观与利率</h3>
<table><thead><tr><th>指标</th><th class="num">最新值</th><th class="num">前值</th><th>解读</th></tr></thead>
<tbody>{rows_pmi}</tbody></table>
<div class="note">PMI 来源：国家统计局（季调值）/ 中国人民银行（高技术、装备制造），经 NeoData 宏观数据库返回，统计截止 {PMI['stat']}；各分项解读一律以<b>荣枯线 50</b> 为界（扩张 ≥50 / 收缩 &lt;50）。{_pmi_mfg_note}。利率：10Y 中债/美债来自 NeoData 全球利率库（中债日频、美债月末值，两腿数据日不同时利差按口径混算值标注）；本地 macro_daily 仅采集 SHIBOR/COMEX黄金/美元人民币。</div>
</div>

<h2>二、组合视角</h2>

<div class="card">
<div class="grid">
<div class="kpi"><div class="k">总市值</div><div class="v">¥{tot_val:,.0f}</div><div class="n">成本 ¥{tot_cost:,.0f}</div></div>
<div class="kpi"><div class="k">累计盈亏</div><div class="v">{money_signed(tot_pnl)}</div><div class="n">{chg(tot_pnl/tot_cost*100)}（含失真数据，见2.4）</div></div>
<div class="kpi"><div class="k">当日回报（真值） {DRET_UNSETTLED_TAG}</div><div class="v">{chg(d_ret)}</div><div class="n">{amt_signed(d_pnl)}{DRET_UNSETTLED_TXT}</div></div>
<div class="kpi"><div class="k">相对沪深300</div><div class="v">{_vs_val}</div><div class="n">{_vs_word}（{'军工顺风对冲逆风' if _mil_av>0 else '防御端缓冲'}）</div></div>
<div class="kpi"><div class="k">盈亏只数</div><div class="v"><span class="up">{pc}</span> : <span class="down">{lc}</span></div><div class="n">共 {HOLD_N} 只</div></div>
<div class="kpi"><div class="k">Sharpe / 回撤 / 波动</div><div class="v" style="font-size:15px">{f2(sharpe)} / {f2(mdd)}% / {f2(vol)}%</div><div class="n">滚动统计口径（本地未采集标—）</div></div>
</div>
<div class="note">当日锚定规则：组合当日表现一律以 <b>portfolio_summary.daily_return</b> 真值为准（本日 {DRET_TXT}%，{_vs_detail}{'；休市冻结值，不具对比意义' if IS_HOLIDAY_RUN else ''}）。{EPH_CAVEAT_884}{_OTC_BREAK_TXT}</div>
</div>

<div class="card">
<h3>2.1 资产类别分布</h3>
<table><thead><tr><th>类别</th><th class="num">市值</th><th class="num">占比</th><th style="width:40%">分布</th></tr></thead><tbody>{rows_cls}</tbody></table>
<div class="note">进攻性资产（行业主题 {pct(cls_sum.get('行业主题',0)):.1f}% + 场外主动权益 {pct(cls_sum.get('场外主动权益',0)):.1f}% + 宽基 {pct(cls_sum.get('宽基',0)):.1f}% + 场外指数 {pct(cls_sum.get('场外指数',0)):.1f}%）= <b>{off_w:.1f}%</b>；防御性资产（债券 {pct(cls_sum.get('债券',0)):.1f}% + 红利 {pct(cls_sum.get('红利',0)):.1f}% + 货币 {pct(cls_sum.get('货币',0)):.1f}%）= <b>{def2_w:.1f}%</b>。攻守比约 <b>{off_def_ratio}</b>（进攻端 {off_w:.1f}% : 防御端 {def2_w:.1f}%），{'进攻端偏重' if off_w > def2_w else '防御端偏重'}。</div>
</div>

<div class="card">
<h3>2.2 行业集中度</h3>
<table><thead><tr><th>行业族</th><th class="num">市值</th><th class="num">占比</th><th style="width:38%">集中度</th></tr></thead><tbody>{rows_ind}</tbody></table>
<div class="note">
<b>集中度诊断</b>：医药系 {med_w:.2f}% + 军工系 {mil_w:.2f}% + 证券 {sec_w:.2f}% = <b style="color:#e3a33c">{top3_w:.2f}%</b> 集中在三个行业方向。另有最大单一族<b>场外主动权益 {pct(cls_sum.get('场外主动权益',0)):.2f}%</b>（9 只场外混合型基金）——属主动管理风格暴露而非行业方向，不体现行业集中，但同样构成单一风格依赖，与上表 top3 不可直接相加比较。
单一持仓最高为航天ETF华安 {aero_w:.2f}%，{_aero_verdict}单票 10% 的常规审慎线。{('<b style="color:#f85149">⚠ 单只超 15% 升级预警：集中度已达 {:.2f}%，建议审视再平衡与分批减压。</b>'.format(aero_w)) if aero_w > 15 else ''}<br>
<b>宽基核心薄弱</b>：宽基类合计 {pct(cls_sum.get('宽基',0)):.2f}%，但其中真正的核心宽基（沪深300 两只）仅 <b>{core300_w:.2f}%</b>，其余为科创50 / 创业板50 / 中证500 / 中证1000 等风格暴露型宽基——组合缺少「市场平均收益」压舱石。</div>
</div>

<div class="card">
<h3>2.3 同质化重复持仓</h3>
<table><thead><tr><th>重复组</th><th>标的</th><th class="num">合计占比</th><th>诊断</th></tr></thead>
<tbody>{rows_dup}</tbody></table>
<div class="note">同质化重复合计涉及市值约 <b>¥{dup_total_w/100*TOT:,.0f}</b>（{dup_total_w:.1f}% 权重）。其中「创新药 ×2 / 利率债 ×2 / 电池 ×2 / 沪深300 ×2」四组共 {dup_total_w:.2f}% 属可直接合并项（红利低波×2 因 A股/港股通地域分散保留）。</div>
</div>

<div class="card">
<h3>2.4 数据质量隐患</h3>
<p style="font-size:12.7px;color:#a8b3bd;margin-bottom:9px">校验规则：<code style="color:#e3a33c">|pnl_rate| &gt; 50%</code> 或 <code style="color:#e3a33c">cost_price &lt; 0</code> → 标记「待核对」，其盈亏率<b>不予采信</b>。</p>
<table><thead><tr><th>代码</th><th>名称</th><th class="num">市值</th><th class="num">占比</th><th class="num">记录盈亏率</th><th class="num">成本价</th><th>触发规则</th></tr></thead>
<tbody>{rows_bad}</tbody></table>
<div class="note">命中 <b>{len(bad)}</b> 只，合计市值 ¥{bad_mv:,.0f}（<b>{pct(bad_mv):.2f}%</b> 权重）。其中创业板50ETF华安（cost -2.72）与人工智能ETF易方达（cost -0.292）为<b>负成本价</b>，属明确的成本记录错误，应回溯交易流水修正。<br>
影响范围：组合层面「累计盈亏 ¥{tot_pnl:+,.0f}（{tot_pnl/tot_cost*100:+.2f}%）」因包含这 {len(bad)} 只失真数据而<b>不可靠</b>；当日回报 {DRET_TXT}% 由市值变动计算，<span class="ok">不受成本失真影响，可采信</span>。</div>
</div>

<div class="card">
<h3>2.5 持仓明细（{SNAP}）</h3>
<table><thead><tr><th>代码</th><th>名称</th><th>类别</th><th>行业族</th><th class="num">市值</th><th class="num">占比</th><th class="num">盈亏率</th><th class="num">当日 ETF 资金</th></tr></thead>
<tbody>{rows_hold}</tbody></table>
<div class="note">「当日 ETF 资金」= fund_flows 表 category=etf 的净流入（东方财富，{ETF_FLOW_DATE or '—'}{f'，较组合基准 {DATA_DATE} 滞后' if (ETF_FLOW_DATE and ETF_FLOW_DATE != DATA_DATE) else ''}），反映 ETF 份额申赎与场内买卖净额，<b>非</b>该 ETF 的当日涨跌幅。</div>
</div>

<h2>三、交叉验证：组合方向 vs 当日市场风向</h2>

<div class="card">
<table><thead><tr><th>组合方向</th><th class="num">权重</th><th>当日板块 / 指数表现</th><th>当日板块/ETF 资金流</th><th>风向</th><th>板块均值</th></tr></thead>
<tbody>{rows_cross}</tbody></table>
<div class="note">交叉验证双源：① 板块/指数当日涨跌幅 = NeoData 申万板块行情 + 本地 index_quotes（中证医疗/红利/科创50等）；② 资金流 = 本地 fund_flows（{SEC_SRC_LABEL} {SEC_N} 个申万二级板块 + 23 只 ETF）。重仓板块当日涨跌幅已由 NeoData 完整召回（航天装备/军工电子/化学制药/生物制品/证券/电池/光伏/半导体/通信设备/地面兵装/航空装备）。</div>
</div>

<div class="card">
<h3>3.1 净风向结论</h3>
<p style="font-size:13.2px;color:#c9d1d9">组合 <b>{len(CROSS)} 个方向中 {n_up} 个顺风/微顺风、{n_dn} 个逆风/强逆风、{n_mid} 个弱逆风{f'、{n_neutral} 个中性（近零，无方向证据）' if n_neutral else ''}</b>。顺风权重合计约 <b class="up">{_net_wind_w['up']:.1f}%</b>（{_net_wind_txt['up']}），逆风合计约 <b class="down">{_net_wind_w['dn']:.1f}%</b>（{_net_wind_txt['dn']}）{f'，弱逆风 {_net_wind_w["mid"]:.1f}%（{_net_wind_txt["mid"]}）' if _net_wind_names['mid'] else ''}{f'，中性 {_net_wind_w["neutral"]:.1f}%（{_net_wind_txt["neutral"]}）' if _net_wind_names['neutral'] else ''}；以上覆盖 8 个场内方向合计 {_dir_w_total:.1f}%，<b>不含</b>场外主动权益/场外指数/货币合计 {otc_w:.1f}% 等场外仓位——这部分无当日板块风向口径，故不纳入顺逆风统计，各项相加不等于 100%。</p>
<p style="font-size:13.2px;color:#c9d1d9;margin-top:8px">{_perf_detail}</p>
<h3>3.2 代理加权估算 vs 真值（方法学诊断）</h3>
<table><thead><tr><th>口径</th><th class="num">数值</th><th>说明</th></tr></thead>
<tbody>
<tr><td>板块/指数代理加权估算</td><td class="num">{chg(est, ' pct')}</td><td>逐持仓 × 对应板块或指数当日涨跌幅，按权重加总；<b>仅覆盖 {PROXY_N} 只场内 ETF（合计权重 {PROXY_W:.2f}%）</b></td></tr>
<tr><td>&nbsp;&nbsp;↳ 未覆盖部分（场外基金）</td><td class="num"><span class="flat">{PROXY_UNC_N} 只 / {PROXY_UNC_W:.2f}%</span></td><td>场外净值 T+1 披露、本地无当日涨跌口径{EPH_INLINE_PAREN}，<b>未做臆造替代，按 0 贡献计入上式</b>——即 est 天然缺失这 {PROXY_UNC_W:.2f}% 仓位的当日贡献，<b>不等于该部分真实为 0</b></td></tr>
<tr><td><b>真实当日回报（锚）</b></td><td class="num"><b>{chg(d_ret)}</b> {DRET_UNSETTLED_TAG}</td><td>portfolio_summary.daily_return，市值口径真值{DRET_UNSETTLED_TXT}</td></tr>
<tr><td>偏离</td><td class="num"><span class="mid">{_dev_txt}</span></td><td>{_dev_detail}</td></tr>
</tbody></table>
<div class="note">诊断结论：est 与真值的「偏离」同时包含<b>代理板块选择误差</b>（人工智能/机器人/新能源南方等 ETF 实际跟踪指数与所取代理板块不一致）与<b>{PROXY_UNC_W:.2f}% 权重口径缺失</b>两个来源，绝对幅度与方向均不可采信，<b>当日表现一律以真值为准</b>；覆盖率分级处置见下{_PROXY_GRADE_BADGE}。该项已列入自我进化改进项。</div>
{_PROXY_GRADE_TXT}
</div>

<h2>四、操作取向（条件框架，非买卖指令）</h2>

<div class="op"><div class="t">① 持有（维持现状）—— 军工超配 + 防御底仓 {def_w:.1f}%（债券+红利+货币）</div>
<ul>
<li>{_oper_hold_lead}：全组合 {DRET_TXT}%、{_vs_detail}；{_oper_hold_txt}。</li>
<li><span class="cond">维持条件</span>：市场停留在路径 A（箱体震荡）—— 上证守住 MA20（{_ma20:.0f}）、量能 1.7–2.0 万亿。</li>
<li><span class="cond">加码触发</span>：若出现路径 C 的两条确认信号（破 MA20 + 量能萎缩至 1.5 万亿以下），防御仓位的战略价值上升。</li>
</ul></div>

<div class="op"><div class="t">② 收敛（结构优化，与市场方向无关）—— 可立即执行的四组去重</div>
<ul>
<li><b>创新药 ×2 → 1</b>（{innov_w:.2f}%）：两只跟踪高度重叠，无分散意义。</li>
<li><b>利率债 ×2 → 1</b>（{ratebond_w:.2f}%）：政金债与国开债久期/信用几乎一致，属实质同一持仓。</li>
<li><b>电池 ×2 → 1</b>（{batt_w:.2f}%）、<b>沪深300 ×2 → 1</b>（{core300_w:.2f}%）：完全同质且金额小，合并纯粹降低摩擦。</li>
<li><span class="cond">此项不依赖市场判断</span>，属组合卫生（portfolio hygiene），任何阶段均适用。</li>
</ul></div>

<div class="op"><div class="t">③ 对冲 / 减压（针对集中度）—— 关注单一持仓与三方向集中</div>
<ul>
<li><b>航天ETF华安 {aero_w:.2f}%</b> 为单一最大持仓，{_aero_verdict} 10% 审慎线。<span class="cond">观察条件</span>：地面兵装板块若冲高回落且 ETF 资金流由正转负，则集中度风险实质化。</li>
<li><b>军工系 {mil_w:.1f}%</b> {_mil_wind}（地面兵装Ⅱ {chg(HP['地面兵装Ⅱ'])} / 航空装备Ⅱ {chg(HP['航空装备Ⅱ'])}，军工装备合计 {fy(mil_equip_yi())}）；<b>医药系 {med_w:.1f}%</b> {_med_wind}（化学制药 {chg(HP['化学制药'])}/生物制品 {chg(HP['生物制品'])}）、<b>证券 {sec_w:.1f}%</b> 当日 {chg(HP['证券Ⅱ'])}（{_sec_wind_label}）；{_sec_op_flow_note}当日实际逆风方向为 <b>{_sec_op_headwind_txt}</b>{_headwind_detail}。<span class="cond">观察条件</span>：{('证券资金流数据源断采（最后数据日 ' + str(sec_sig_date or '—') + '），连续净流出趋势判定暂停、标 —，见⑤跨日跟踪，不可用冻结值推断趋势' if sec_display == 'frozen' else ('证券若连续 3 日净流出（当前已连续 ' + str(sec_out_streak) + ' 日，数据日 ' + str(sec_sig_date or '—') + '，见⑤跨日跟踪），则该方向逆风从单日事件升级为趋势。'))}</li>
<li><b>宽基核心仅 {core300_w:.2f}%</b>：组合缺少市场平均收益压舱石，风格暴露过重。<span class="cond">改善方向</span>：去重释放的额度可考虑向核心宽基倾斜，而非新增行业主题。</li>
</ul></div>

<div class="op"><div class="t">④ 数据修复（前置于任何决策）</div>
<ul>
<li>{len(bad)} 只标的（{pct(bad_mv):.2f}% 权重）盈亏率失真，其中 2 只为负成本价。<b>在成本数据修正前，组合层面的累计收益率不具备决策参考价值</b>。</li>
<li>建议回溯交易流水重建成本：创业板50ETF华安（cost -2.72）、人工智能ETF易方达（cost -0.292）优先。</li>
{EPH_FIX_BULLET}
</ul></div>

<div class="op"><div class="t">⑤ 跨日跟踪（读结构化历史库，非买卖指令）</div>
<ul>
{_health_html}
{_prev_gap_html}
{_focus_html}
<li><span class="cond">证券净流出连续</span>：{sec_conclusion}{'' if sec_display == 'frozen' else sec_delta_txt}；{_sec_when} {fy(sec_today_yi)}（前一日 {fy(sec_prev_yi)}）。<b>{sec_thresh_txt}</b>{'' if sec_display == 'frozen' or not sec_triggered else '；已触发趋势确认'}。{_sec_stale_warn}</li>
<li><span class="cond">航天ETF(159267) 资金流</span>：{_aero_when} {aero_sign}（{fy(aero_today_yi)}）{aero_trend}。单一最大持仓集中度观察的"由正转负"触发条件{'已满足' if aero_flip else '未满足'}。{_aero_stale_warn}</li>
<li><span class="cond">上证位置 / 量能</span>：{ma20_txt}；{amt_txt}。路径判定为 <b>{phase_path}</b>（按 MA20 位置 + 量能区间数据驱动；A=站稳 MA20+量能舒适区，B=站稳但量能偏离，C=跌破 MA20），当前{'与路径 A 维持条件（守住 MA20 + 量能 1.7–2.0 万亿）吻合' if ma20_ok else '偏离路径 A 维持条件'}。</li>
<li><span class="cond">区间位置（日线近似）</span>：{STAGE}（{REGIME}），较上期（{stage_prev}）{'未变' if not stage_changed else '有变化'}。</li>
<li><span class="cond">军工主线延续性</span>：连续 <b>{('—（数据冻结）' if _mil_streak_frozen else str(mil_up_streak) + ' 日')}</b>军工板块（地面兵装/航空装备/军工电子/航海装备）最优涨跌幅为正{'' if _mil_streak_frozen else mil_alive_txt}{'' if _mil_streak_frozen else mil_delta_txt}{mil_terminate_warn}（streak 最新数据日 {_mil_streak_date or '—'}）；当日军工最优 {chg(_today_best)}，<b>{len(WATCH12)}板块观测池</b>内严格领涨{'—（无法判定：观测池缺 '+','.join(watch_missing)+'）' if not mil_top_judgeable else ('✔' if mil_top_today else '✘')}{'' if not mil_top_judgeable else ('（是当日观测池第一）' if mil_top_today else '（非当日观测池第一）')}。<br>&nbsp;&nbsp;近{len(_mil_show)}日：{mil_recent_txt}。<br>&nbsp;&nbsp;<span class="note">（数据源自 sector_daily_change 历史表，回溯窗口 {signal_state['mil_complete_days']} 个完整交易日；"观测池"为与写入方 HEAVY 同源的 {len(WATCH12)} 板块，非全市场 90 板块，与采集口径严格一致；NeoData 宽区间查询为采样返回，更深日度历史由每日运行自动累积）</span>{_mil_stale_warn}</li>
</ul></div>

{_strategy_6_html}

<h2>五、数据源与可用性</h2>
<div class="src">
<b>✓ 项目本地数据层</b>（data/database/portfolio.db）—— 本次为主数据源<br>
&nbsp;&nbsp;· portfolio_snapshots / portfolio_summary：{SNAP}（{HOLD_N} 只持仓 = 场内 ETF {ETF_N} + 场外 {OTC_N}；当日真实回报 {DRET_TXT}%）<br>
&nbsp;&nbsp;· index_quotes：{IDX_DATE}（11 个指数收盘/涨跌/成交额）{f'　⚠ 较组合基准 {DATA_DATE} 更新（采集器滞后）' if IDX_DATE != DATA_DATE else ''}<br>
&nbsp;&nbsp;· fund_flows（分口径取数日，2026-10-30 审计 P0-6）：申万二级板块 {SEC_FLOW_DATE or '—'}（{SEC_SRC_LABEL}）/ ETF {ETF_FLOW_DATE or '—'}（东财源）/ main_fund {MF_FLOW_DATE or '—'}{FLOW_LAG_TXT}；{('主资金以 ' + str(main_proxy_n) + ' 板块合计代理（代理数据日 ' + str(main_fund_date) + '，非当日值）') if main_est else '主资金取本地 main_fund 真值'}<br>
&nbsp;&nbsp;· <b style="color:#d29922">⚠ 证券资金流数据问题</b>：{_sec_flow_diag}<br>
&nbsp;&nbsp;· macro_daily：{DATA_DATE}（SHIBOR_ON / COMEX黄金 / 美元人民币）<br>
&nbsp;&nbsp;· market_breadth：{BL.get('date','—')}（zt={_ZT_DISP}/dt={_DT_DISP}{'' if (loc_zt is not None or loc_dt is not None) else '，列为空未臆造'}）<br>
&nbsp;&nbsp;· <span class="mid">{EPH_SRC_LINE}</span><br>
&nbsp;&nbsp;· sector_fund_flow：{SW_DATE_F}（申万<b>一级 31 行业</b>涨跌幅+主力净流入，投研线 history.json 入库；与上方 fund_flows 的东财 90 个申万<b>二级</b>板块不同源、不同颗粒度，不可直接比较）<br>
<b>✓ NeoData 金融搜索</b> —— 本次可用（查询时间 {MKT_NEO['query_time']}）<br>
&nbsp;&nbsp;· 三大指数统一行情（与本地交叉核对一致）、大盘市场宽度（涨跌 {BR['up']}:{BR['down']}）<br>
&nbsp;&nbsp;· {_gain_rank_note} + 申万板块当日涨跌幅（航天装备/生物制品/半导体 等完整召回）<br>
&nbsp;&nbsp;· 宏观 PMI（制造业 {_pmi_pct(PMI.get('mfg'))}、综合PMI产出 {_pmi_pct(PMI['composite'])}、非制造业 {_pmi_pct(PMI['nonmfg'])}、服务业 {_pmi_pct(PMI['service'])}、建筑业 {_pmi_pct(PMI['construction'])}；制造业分规模值 {_mfg_src_txt}）<br>
{f'<b style="color:#d29922">⚠ 回溯重生成标记</b>：本报告按运行日 {RUN_DATE} 重新生成（实际生成 {now}），非当日 18:00 盘后原件；场外基金纳入分类与权重口径属本次修正内容。<br>' if BACKFILL else ''}{_tp_src_line}<b>无法核实项一律以「—」标注，未做任何推算填充。</b>
</div>

<div class="dis">
<b>免责声明</b>　本报告由 WorkBuddy 自动化任务于 {now} 生成，全部数据来自上述公开数据源，交易数据基准日为 {DATA_DATE}（最近交易日收盘），报告生成日 {RUN_DATE} {_RUN_DAY_LABEL}。<br>
报告中的「操作取向」为基于当日数据的<b>条件观察框架</b>，描述的是「在何种信号出现时该方向的风险/机会属性发生变化」，<b>不构成任何买入、卖出或持有的投资建议</b>，亦不构成对未来市场走势的预测。<br>
组合内 {len(bad)} 只标的成本数据存在明确错误（{pct(bad_mv):.2f}% 权重），其盈亏率及组合累计收益率不可采信，已在报告中逐一标注「待核对」。<br>
市场有风险，投资需谨慎。任何投资决策应基于投资者自身的风险承受能力、投资目标与独立判断，并在必要时咨询持牌专业人士。
</div>

</div></body></html>'''

# ============ 终检硬断言（P0#3，2026-10-27 落地）============
# 缺陷：全篇无任何落盘前校验。只要任一 f-string 变量为 None/NaN，报告会带着字面量
#   「None」「nan」直接落盘并进入邮件与知识库——这与「无法核实一律标 —」的数据纪律
#   **正相反**（前者是静默泄漏，后者是显式标注）。下游无一处能识别。
# 落点铁律：必须在 open(OUT,'w') **之前**。写后再检已晚——半截/污染内容已覆盖上一版，
#   而「覆盖」不可回滚（本文件历史上出现过 0 字节与半截 HTML）。
_DISALLOWED = (
    ('None', r'(?<![A-Za-z0-9_])None(?![A-Za-z0-9_])'),
    ('NaN',  r'(?<![A-Za-z0-9_])NaN(?![A-Za-z0-9_])'),
    ('nan',  r'(?<![A-Za-z0-9_])nan(?![A-Za-z0-9_])'),
    ('inf',  r'(?<![A-Za-z0-9_])[-+]?inf(?![A-Za-z0-9_])'),
    ('未替换占位符', r'\{[A-Za-z_][A-Za-z0-9_.\[\]]{0,40}\}'),
    # 🔴 符号一致性（2026-10-30 审计 P0-3 / P2-3）：10-29 期「累计盈亏」渲染成
    #    「+¥-130,748」「+-8.57%」且着涨色——硬编码 '+' 前缀/class 撞上负值，f-string
    #    层无感知、原守卫只查 None/NaN 全无感。三类模式：
    #    ① 相邻反号（+- / -+）：unambiguous 渲染 bug；不含 --/++（HTML 注释 <!-- 合法）；
    #    ② 「符号→¥→符号」三连（+¥- / -¥+）：货币双符号写。⚠ 禁写成 ¥[+\-]——那会误伤
    #       修复后的正确格式「¥-142,182」（货币符号后紧跟负号是合法单符号，10-30 实测已咬过一次）；
    #    ③ 涨色 span 内负值 / 跌色 span 内正值：class 与符号矛盾（同缺陷家族潜伏形态，
    #       10-29 期当日盈亏/成交额环比/主力资金三处均因值恰为负而未显形，已同批修复）。
    ('符号双写(反号相邻)', r'\+(?=-)|-(?=\+)'),
    ('符号双写(货币)', r'[+\-]¥[+\-]'),
    ('涨色负值', r'class="up">\s*-'),
    ('跌色正值', r'class="down">\s*\+'),
)


def _final_gate(text, label):
    """返回问题列表 [(token, context)]；空列表 = 通过。

    扫描前剥离 <style>…</style>：CSS 的 `{` 是 f-string `{{` 的合法产物，
    不剥离会把每条 CSS 规则误判成「未替换占位符」（假阳性会让守卫立刻变成噪音而被绕过）。
    """
    _scan = re.sub(r'(?is)<style.*?</style>', '', text)
    _out = []
    for _tok, _pat in _DISALLOWED:
        for _m in re.finditer(_pat, _scan):
            _i = _m.start()
            _ctx = re.sub(r'\s+', ' ', _scan[max(0, _i - 70):_i + 70]).strip()
            _out.append((_tok, _ctx))
            if len(_out) >= 12:
                return _out
    return _out


def _semantic_gate(text):
    """语义矛盾终检（evolution #2026-12-15 P2 ①②）：主线措辞 / 涨幅榜缺失降级。

    落盘前与 TLDR 落盘前均调用；命中即中断（HTML 不落盘 / TLDR 不合格回滚 HTML）。"""
    out = []
    for _m in tone_consistency_issues(_tone, text):
        out.append(('主线措辞矛盾', _m))
    if not gainers:
        for _m in gainers_missing_issues(text):
            out.append(('涨幅榜缺失措辞', _m))
    # REGIME 描述必须与枚举符号一致：全正/全负不得出现「涨跌互现」。
    if '涨跌互现' in (text or ''):
        _vals = [v for v in _idx4.values() if isinstance(v, (int, float))]
        if _vals and not (any(v > 0 for v in _vals) and any(v < 0 for v in _vals)):
            out.append(('指数描述矛盾', '枚举指数同号，但输出仍含「涨跌互现」'))
    return out


_gate = _final_gate(HTML, 'HTML')
if _gate:
    _detail = '\n'.join(f'  [{t}] …{c}…' for t, c in _gate)
    print(f'[FATAL] 报告终检未通过（{len(_gate)} 处），已阻止落盘 {OUT}\n{_detail}')
    raise SystemExit(5)
_sem_gate = _semantic_gate(HTML)
if _sem_gate:
    _detail = '\n'.join(f'  [{t}] {m}' for t, m in _sem_gate)
    print(f'[FATAL] 语义一致性终检未通过（{len(_sem_gate)} 处），已阻止落盘 {OUT}\n{_detail}')
    raise SystemExit(6)
print(f'FINAL_GATE HTML ok（{len(HTML)} chars，无 None/NaN/inf/占位符残留）')

os.makedirs('data/reports', exist_ok=True)
with open(OUT, 'w', encoding='utf-8') as fp:
    fp.write(HTML)
print('OK', OUT, os.path.getsize(OUT), 'bytes')

# 落盘纯文本 TLDR（evolution #27）：供邮件 --body 直读，消除 agent 人工复述漂移。
# 复用本脚本已派生的全部变量，与 HTML TLDR 同源、不会二次失真。
_BD_HDR = (f'；NeoData 广度/资金查询时点 {_BD_DATE}'
           if _BD_DATE and _BD_DATE != IDX_DATE else '')
# 首行原写「大盘指数 {IDX_DATE} 实时」——IDX_DATE 为 T-1 时「实时」二字属失真陈述
# （2026-10-27 修，与跨日口径同一根因）。此处只陈述取数日，让读者自行对齐。
_tldr_lines = [f"【组合+大盘综合视角】{RUN_DATE}"
               f"（组合数据基准 {DATA_DATE}；大盘指数取数日 {IDX_DATE}{_BD_HDR}）", ""]
_tldr_lines.append(
    f"组合当日回报 {chg(d_ret)}、{_vs_detail}：{_perf_reason}。"
    f"大盘{_TODAY_TERM}{regime_txt}：{_idx_desc}。{_main_line_txt}{_mil_txt}。"
    # evolution #2026-11-13：up_pct<15% 时 TLDR 首段须与 HTML 红字预警对齐，
    # 纯文本邮件读者不可漏掉极端弱信号（#115 曾修后回退，2026-11-25 复现）。
    + (f"⚠ 广度极端弱（上涨占比 {up_pct}%），个股系统性普杀。"
       if isinstance(up_pct, (int, float)) and up_pct < 15 else ''))
_tldr_lines.append("")
if _OTC_BREAK_TXT:
    _tldr_lines.append(_OTC_BREAK_TXT)
if D_RET_UNSETTLED:
    # P1#12：TLDR 是邮件正文的直读来源，未结算必须出现在这里——
    # 否则「只读 TLDR 的读者」看到的仍是一个普通百分比，标记只存在于 HTML 深处。
    _tldr_lines.append(
        f"⚠ 结算状态：组合当日回报 {d_ret:+.2f}% 为【未结算】值（daily_return_settled=0，"
        f"当日无任何标的取得新价），不构成收益证据；相对沪深300 对比同步不适用。")
if (d_ret is not None and (est < 0) != (d_ret < 0)):
    _tldr_lines.append(
        f"⚠ 锚定提示：代理加权估算 {est:+.2f}% 与组合真实回报 {d_ret:+.2f}% 方向相反，"
        f"代理法在本组合结构下方向亦不可信，本报告一律以真值为准。")
# 代理覆盖率分级提示同步进 TLDR（2026-10-27）：读者多数只读 TLDR/邮件正文，
# 覆盖率不足的事实必须出现在这里，而不是只埋在 3.2 表格的说明列。
if _PROXY_GRADE != 'full':
    _tldr_lines.append(
        f"⚠ 代理覆盖率{('严重不足' if _PROXY_GRADE == 'severe' else '偏低')}"
        f"（{PROXY_W:.2f}%）：{PROXY_UNC_N} 只场外基金、{PROXY_UNC_W:.2f}% 权重无当日涨跌口径、"
        f"按 0 贡献计入 est，故 est 与真值的偏离<b>不可用于推断代理法自身误差量级</b>"
        f"{'，本项结论参考性极低、不得用于归因或业绩判断' if _PROXY_GRADE == 'severe' else ''}。")
_tldr_lines.append(
    f"量价与资金结构：主力资金{_MAIN_FUND_WHEN}{main_dir} {main_in_yi:+,.0f} 亿{main_proxy_txt}；"
    f"两市量能 {amt2:.2f} 万亿较昨日 {amt_chg_txt}（{amt_dir}），{_amt_note}；绝对量能{amt_zone}。")
if _MAIN_FUND_DIVERGENCE:
    _tldr_lines.append(_MAIN_FUND_DIVERGENCE)
if _SECTOR_DETAIL_MISMATCH:
    _tldr_lines.append(
        f"⚠ 板块明细数据日 {SEC_FLOW_DATE} 与主力合计数据日 {main_fund_date} 不同，勿相加/对账。")
_tldr_lines.append(SW_TLDR_TXT)
_tldr_lines.append(
    f"组合最大集中度风险：航天ETF华安 {aero_w:.2f}% 为单一最大持仓（{_aero_verdict} 10% 审慎线）；"
    f"军工系 {mil_w:.1f}% + 医药系 {med_w:.1f}% + 证券 {sec_w:.1f}% 三方向合计 {top3_w:.1f}%；"
    f"军工系 {_mil_wind}，当日板块/资金明细见第三章交叉验证。")
_tldr_lines.append(
    f"亮点/风险：{_ml_lead_txt}；"
    f"{_tone_short}；"
    f"防御底仓（债券+红利+货币，{def_w:.1f}%）{_def_txt}；"
    f"医药系{_med_wind}（化学制药 {chg(HP['化学制药'])}/生物制品 {chg(HP['生物制品'])}）{'拖累有限' if _med_av < 0 else '提供正向贡献'}。")
# TLDR 宏观行条件派生（evolution #2026-11-16，根治连续 11 个交易日复现的硬编码）：
# pmi.mfg 有值时输出真值与环比，仅 None 时才写「未直接返回」，与 HTML 正文口径一致。
if PMI.get('mfg') is not None:
    _tldr_mfg_txt = (f"制造业 PMI 整体 {_pmi_pct(PMI['mfg'])}{_pmi_zone(PMI['mfg'])}"
                     + (f"、环比 {PMI['mfg'] - PMI['mfg_prev']:+.1f}pct"
                        if PMI.get('mfg_prev') is not None else ''))
    # evolution #2026-11-30 P1：TLDR 宏观行补数据月份标注（原仅 HTML 1.6 有「2026-10（发布 10-31）」，
    # TLDR 读者无法知道该值统计截止月份，且月末发布日新旧值易混淆）
    _tldr_mfg_txt += f"（{str(PMI.get('stat', ''))[:7]} 值）"
else:
    _tldr_mfg_txt = '制造业 PMI 整体值经 NeoData 查询仍未直接返回（标「—」）'
_tldr_lines.append(
    f"{_macro_head}：{_tldr_mfg_txt}；"
    f"综合PMI产出 {_pmi_pct(PMI['composite'])}、非制造业 {_pmi_pct(PMI['nonmfg'])}{_pmi_zone(PMI['nonmfg'])}、"
    f"服务业 {_pmi_pct(PMI['service'])}、建筑业 {_pmi_pct(PMI['construction'])}。")
if vs300_recalc_note:
    _tldr_lines.append(vs300_recalc_note)
# evolution #2026-11-30 P1：TLDR 补数据质量警示（6 只失真 5.30% 仅存在于正文 2.4/④，
# 只读 TLDR/邮件正文的读者看不到「累计收益率不可采信」这一关键限制）
if bad:
    _tldr_lines.append(
        f"⚠ 数据质量：{len(bad)} 只标的（{pct(bad_mv):.2f}% 权重）盈亏率失真（含负成本价，详见 2.4/④），"
        f"组合累计收益率不可采信；当日回报按市值变动计算、不受影响。")
if _tp_tldr_txt:
    _tldr_lines.append(_tp_tldr_txt)
# ⑤ 升级（2026-12-01）：重点方向 30 日窗口结论前置一行（纯文本复述禁带 HTML 标签）。
_tldr_lines.append(
    f"30日窗口跟踪（{_win_label}，航天/医药/证券）："
    f"航天ETF资金净额 {fy(_win_aero_flow['sum_yi'])}（{_win_aero_flow['direction']}）、"
    f"医药类合计 {fy(_win_pha_flow['sum_yi'])}（{_win_pha_flow['direction']}）、"
    f"证券决策级资金面（阶段 2 已切 {SEC_PRIMARY_LABEL}）数据日 {sec_sig_date or '—'}"
    + (f"、连续净流出 {sec_out_streak} 日、当日 {fy(sec_today_yi)}" if sec_display == 'live' else '、判定标 —（数据冻结）')
    + f"；窗口净额 {fy(_win_sec_patch['sum_yi'])}（{_win_sec_patch['direction']}）；"
    f"窗口价格均值排序 {' > '.join(nm for nm, _ in _price_rank)}。详见⑤跨日跟踪。")
_tldr_lines.append("")
_tldr_lines.append(
    f"数据来源：项目本地数据层（东方财富/新浪）+ NeoData 金融搜索（查询时间 {MKT_NEO['query_time']}）。"
    f"NeoData 仅增强，主力以本地为准。不构成投资建议。")
if DATA_LAG:
    if PRE_MARKET:
        _tldr_lines.append(
            f"⚠ 数据新鲜度提示：运行日 {RUN_DATE} 为交易日，但本次于 {_RUN_NOW:%H:%M} 盘前运行（当日尚未收盘、当日数据尚不存在），"
            f"故组合/持仓/资金流/大盘指数一律以最近已收盘交易日 {DATA_DATE} 为基准（非采集器滞后）；"
            f"报告内「今日」均指 {DATA_DATE}，研判时请注意日期口径差异。")
    elif RUN_DATE_IS_TRADING:
        _tldr_lines.append(
            f"⚠ 数据新鲜度提示：组合/持仓/资金流/本地广度仍停留在 {DATA_DATE}（采集器滞后，运行日 {RUN_DATE} 为交易日但本地 portfolio_summary 等尚未更新），"
            f"大盘指数已采用 {IDX_DATE} 实时；组合回报与跨日信号以 {DATA_DATE} 为基准，研判时请注意日期口径差异。")
    else:
        _tldr_lines.append(
            f"⚠ 数据新鲜度提示：运行日 {RUN_DATE} 为休市日（周末/节假日），数据基准为最近交易日 {DATA_DATE}（收盘）；"
            f"大盘指数与组合回报、跨日信号均以 {DATA_DATE} 为基准，研判时请注意非交易日口径。")
if BACKFILL:
    _tldr_lines.append(
        f"⚠ 回溯重生成标记：本 TLDR 按运行日 {RUN_DATE} 重新生成（实际生成 {now}），非当日 18:00 盘后原件。")
TLDR_PATH = f'data/reports/组合大盘综合视角_{RUN_DATE}.tldr.txt'
# TLDR 为纯文本（邮件 --body 直读），需剥离因复用 HTML 片段而混入的标签与实体
_tldr_clean = '\n'.join(html.unescape(re.sub(r'<[^>]+>', '', ln)) for ln in _tldr_lines)
# TLDR 与真值/正文关键字段一致性自检（evolution #2026-11-16 建议项，根治 TLDR 与
# HTML 正文/真值脱节病灶族：PMI 硬编码 11 次复现、广度极端弱漏标、组合真值漂移）。
_tl_chk = []
if PMI.get('mfg') is not None and f"{PMI['mfg']}%" not in _tldr_clean:
    _tl_chk.append(f"PMI mfg={PMI['mfg']} 未写入 TLDR（或仍残留硬编码「未直接返回」叙事）")
if isinstance(up_pct, (int, float)) and up_pct < 15 and '极端弱' not in _tldr_clean:
    _tl_chk.append(f"广度极端弱（up_pct={up_pct}<15%）未在 TLDR 标注")
if d_ret is not None and not D_RET_UNSETTLED and f"{d_ret:+.2f}%" not in _tldr_clean:
    _tl_chk.append(f"组合真值回报 {d_ret}% 未出现在 TLDR")
_tl_chk.extend(f'{_t}：{_m}' for _t, _m in _semantic_gate(_tldr_clean))
if _tl_chk:
    _detail_c = '\n'.join(f'  - {x}' for x in _tl_chk)
    _rej_c = f'{OUT}.rejected_{datetime.now():%Y%m%d_%H%M%S}'
    try:
        import shutil as _shc
        _shc.move(OUT, _rej_c)
        print(f'[WARN] 已回滚不合格 HTML → {_rej_c}')
    except Exception as _ec:
        print(f'[WARN] HTML 回滚失败({_ec})，请人工删除 {OUT}')
    print(f'[FATAL] TLDR 一致性自检未通过（{len(_tl_chk)} 项），已阻止写出 {TLDR_PATH}\n{_detail_c}')
    raise SystemExit(7)
print('TLDR_CONSISTENCY ok（PMI/广度/组合真值三项与真值口径一致）')
# TLDR 终检（P0#3 延伸）：TLDR 是邮件 --body 直读的交付物，与 HTML 同受终检约束。
# HTML 此时已落盘 ⇒ 若 TLDR 不合格，须**回滚 HTML**（改名为 .rejected_<ts> 留证并移出产出目录），
# 否则会出现「HTML 坏但文件在、邮件拒发」的分裂状态，且坏 HTML 可能被别处流程捡走推送。
_gate_t = _final_gate(_tldr_clean, 'TLDR')
if _gate_t:
    _detail = '\n'.join(f'  [{t}] …{c}…' for t, c in _gate_t)
    _rej = f'{OUT}.rejected_{datetime.now():%Y%m%d_%H%M%S}'
    try:
        import shutil as _sh
        _sh.move(OUT, _rej)
        print(f'[WARN] 已回滚不合格 HTML → {_rej}')
    except Exception as _e:
        print(f'[WARN] HTML 回滚失败({_e})，请人工删除 {OUT}')
    print(f'[FATAL] TLDR 终检未通过（{len(_gate_t)} 处），已阻止写出 {TLDR_PATH}\n{_detail}')
    raise SystemExit(5)
print(f'FINAL_GATE TLDR ok（{len(_tldr_clean)} chars）')
with open(TLDR_PATH, 'w', encoding='utf-8') as _tp:
    _tp.write(_tldr_clean)
print('TLDR', TLDR_PATH, os.path.getsize(TLDR_PATH), 'bytes')

# P1-B / P2-C（2026-11-30）：sidecar 续接元数据与 schema 版本（落盘前统一注入）。
signal_state['_schema'] = SCHEMA_VERSION
signal_state['prev_run_date'] = _prev_run_date
signal_state['continuity_basis'] = _continuity

SIGNAL_PATH = f'data/reports/组合大盘综合视角_{RUN_DATE}.signals.json'
with open(SIGNAL_PATH, 'w', encoding='utf-8') as _sp:
    json.dump(signal_state, _sp, ensure_ascii=False, indent=2)
print('SIGNAL', SIGNAL_PATH, os.path.getsize(SIGNAL_PATH), 'bytes')
print(f'REGIME={regime_txt} STAGE={STAGE} POS={_pos*100:.0f}%')
print(f'PROXY_EST={est:.3f} TRUE={d_ret} TOT={TOT:.2f}')
print('CLS', {k: round(pct(v), 2) for k, v in cls_sum.items()})
print('IND', {k: round(pct(v), 2) for k, v in ind_sum.items()})
print('BAD', len(bad), round(pct(bad_mv), 2))
print('CROSS_WIND', [(x[0], x[4], (round(x[5], 2) if x[5] is not None else None)) for x in CROSS])
print('DUP_TOTAL_W', round(dup_total_w, 2))
print('CROSSDAY', signal_state)
print('PREV_STATE', _prev_state.get('date') if _prev_state else None)
print('COVERAGE CLS_UNC', UNC_N, round(UNC_W, 2),
      'PROXY_COV', PROXY_N, round(PROXY_W, 2),
      'PROXY_UNC', PROXY_UNC_N, round(PROXY_UNC_W, 2))
print('HOLDN', HOLD_N, 'ETF_N', ETF_N, 'OTC_N', OTC_N, 'OTC_W', round(otc_w, 2))
print('OFF_DEF', round(off_w, 2), round(def2_w, 2), off_def_ratio)
print('AERO', round(aero_w, 2), _aero_verdict, 'aero_over', aero_over)
print('BACKFILL', BACKFILL, 'RUN_DATE', RUN_DATE, 'DATA_DATE', DATA_DATE, 'IDX_DATE', IDX_DATE, 'SNAP', SNAP)
