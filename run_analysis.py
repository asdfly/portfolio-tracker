#!/usr/bin/env python3
"""
投资组合智能分析系统 - 定时任务入口
整合四阶段完整功能: 基础优化 + 风险分析 + 自动化部署 + 智能分析
"""
import sys
import os
import json
import time
import argparse
import logging
import logging.handlers
from datetime import datetime, date
from pathlib import Path

# 添加项目路径
PROJECT_DIR = Path(__file__).parent
sys.path.insert(0, str(PROJECT_DIR))

from config.settings import (
    DATA_SOURCES, DATABASE_PATH, MONITOR_CONFIG,
    NOTIFICATION_CONFIG, SMART_ANALYSIS_CONFIG
)
from src.analysis.portfolio import PortfolioAnalyzer
from src.utils.database import DatabaseManager
from src.utils.monitor import Monitor
from src.utils.notification import NotificationManager
from src.utils.run_lock import SingleInstanceLock
import requests
import sqlite3
from src.utils.enhanced_report import EnhancedReportBuilder
from src.utils.news_fetcher import NewsFetcher, save_news_to_db
from src.data_sources.macro_daily import fetch_all_macro_daily, numeric_total
from src.report.smart_report import SmartReportGenerator
from src.data_sources.fund_flow import (
    fetch_sector_fund_flow, fetch_etf_fund_flow,
    fetch_main_fund_flow, fetch_north_flow, save_fund_flows,
    backfill_etf_fund_flow_from_kline, backfill_sector_fund_flow,
    check_push2his_available, fetch_etf_fund_flow_batch,
    collect_sector_fund_flow_em,
)
from src.data_sources.market_events import run_market_events_collection
from src.data_sources.collect_core import (
    run_with_hard_timeout, install_requests_timeout,
    start_watchdog, cancel_watchdog,
    CollectTimeout, RunReporter,
    fetch_run_quality_issues, count_pending_retries,
)
from src.analysis.backtest import StrategyBacktester, RebalanceStrategy
from data_loader import get_db_connection

# ==================== 日志配置 ====================
def setup_logging():
    """配置日志（含轮转: 10MB/文件, 保留5份, 按天切分）"""
    log_dir = PROJECT_DIR / "logs"
    log_dir.mkdir(exist_ok=True)

    today_str = date.today().strftime('%Y%m%d')
    log_file = log_dir / f"portfolio_{today_str}.log"

    fmt = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')

    # 主文件: RotatingFileHandler (10MB, 5份备份)
    file_handler = logging.handlers.RotatingFileHandler(
        log_file, maxBytes=10*1024*1024, backupCount=5, encoding='utf-8'
    )
    file_handler.setFormatter(fmt)

    # 控制台输出
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(fmt)

    root = logging.getLogger()
    root.setLevel(logging.INFO)
    root.handlers.clear()
    root.addHandler(file_handler)
    root.addHandler(console_handler)

    # 阶段心跳（2026-11-11，A 方案）：把「当前阶段 + 最后一条日志」持续落盘到
    # logs/heartbeat.json。11-10 15:33 硬死事故里日志只剩半截、无 interrupt_*.json，
    # TaskScheduler/Operational 又处于禁用态，事后无法回答「死在哪个阶段」。
    # 纯 best-effort：模块缺失/写盘失败都不得影响主分析（install 内部吞异常）。
    try:
        from src.utils.heartbeat import install as _install_heartbeat
        if not _install_heartbeat(root):
            logging.getLogger(__name__).warning("阶段心跳挂载失败（不影响主流程）")
    except Exception as exc:
        logging.getLogger(__name__).warning(f"阶段心跳不可用（不影响主流程）: {exc}")

    return logging.getLogger(__name__)


def _install_interrupt_traps(logger):
    """外部终止的可观测化（P0#5，2026-10-27 落地）。

    背景（2026-10-21/22/23 连续三日中断的取证结论）：
      三天 run_report 全缺 ⇒ `finally` 从未执行，日志只剩半截、**无任何终止原因**。
      事后靠两条旁证才定位：① conhost 在收到控制台事件时写进重定向文件的字面 "^C"
      （实测原文件 0x03 字节数为 0，故非编码假象）；② 系统日志 Kernel-Power 507/566
      （AC↔DC 切换）恰好落在中断前 32~35 秒。真因＝笔记本切电池后计划任务
      `StopIfGoingOnBatteries=True` 触发「停止任务」：先发 CTRL_BREAK（conhost 记 ^C），
      再 TerminateProcess（finally 来不及跑）。任务设置已于 2026-10-27 改为不因电池停止。

    本函数不试图"优雅收尾"——外部硬杀时本就没时间。它只做一件事：
    **在死前留下可归因的痕迹**，把"静默消失"变成"有明确信号名与最后执行位置"。
    写入按「最快最重要」排序：evidence.json(fsync) → 日志 → 运行账本(best-effort)。
    """
    import json as _json
    import signal as _signal

    _names = {}
    for _n in ('SIGINT', 'SIGBREAK', 'SIGTERM'):
        _s = getattr(_signal, _n, None)
        if _s is not None:
            _names[_s] = _n

    def _on_term(signum, frame):
        _sig_name = _names.get(signum, str(signum))
        _ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        _log_file = PROJECT_DIR / "logs" / f"portfolio_{date.today():%Y%m%d}.log"
        _tail = []
        try:
            with open(_log_file, 'r', encoding='utf-8', errors='replace') as _f:
                _tail = [ln.rstrip() for ln in _f.readlines()[-6:]]
        except Exception:
            pass

        # 1) evidence 文件优先：不依赖 logging（handler 可能与主线程抢 logging 锁而死锁）
        _evp = None
        try:
            # 🔴 必须用 datetime.now() 而非 date.today()：date 对象无时分秒，
            #    格式化会静默产出 _000000，同一进程多次中断会互相覆盖（实测过）。
            _evp = PROJECT_DIR / "logs" / (
                f"interrupt_{datetime.now():%Y%m%d_%H%M%S}_{os.getpid()}.json")
            with open(_evp, 'w', encoding='utf-8') as _f:
                _json.dump({
                    'signal': _sig_name, 'at': _ts, 'pid': os.getpid(),
                    'argv': sys.argv,
                    'guess': ('SIGBREAK 多见于 Task Scheduler「停止任务」'
                              '（StopIfGoingOnBatteries / 手动 End / 超时）；'
                              'SIGINT 多见于控制台 Ctrl+C；SIGTERM 多见于 taskkill。'),
                    'last_log_lines': _tail,
                }, _f, ensure_ascii=False, indent=2)
                _f.flush()
                os.fsync(_f.fileno())
        except Exception:
            _evp = None

        # 2) 日志（best-effort）
        try:
            logger.error(f"[INTERRUPT] 收到 {_sig_name}（pid={os.getpid()}），即将退出；"
                         f"evidence={_evp}")
            for _ln in _tail[-3:]:
                logger.error(f"[INTERRUPT] 最后日志: {_ln[:180]}")
        except Exception:
            pass

        # 3) 运行账本（best-effort；不得因账本失败而改变退出）
        try:
            Monitor(str(DATABASE_PATH), MONITOR_CONFIG).log_execution(
                'portfolio_daily_analysis', 'interrupted',
                f"{_sig_name} at {_ts} | evidence={_evp}")
        except Exception:
            pass

        # 4) 以 128+signum 退出（shell 惯例：130=SIGINT / 131=SIGBREAK）
        raise SystemExit(128 + (signum or 0))

    _installed = []
    for _s, _n in _names.items():
        try:
            _signal.signal(_s, _on_term)
            _installed.append(_n)
        except Exception as _e:
            logger.warning(f"注册 {_n} 处理器失败(不影响主流程): {_e}")
    if _installed:
        logger.info(f"[INTERRUPT] 已注册外部终止处理器: {','.join(_installed)}"
                    f"（死前写 evidence 到 logs/interrupt_*.json）")
    return _installed


def run_stage0_otc_nav(date_str=None):
    """阶段0: 场外基金净值采集 —— 必须在阶段一之前跑。

    背景（P0-1 根治）：场外基金不产生交易所行情，日常链路只覆盖场内 ETF，
    导致 13 只场外基金的 portfolio_snapshots 长期停在 2026-07-31（约 45 天），
    合计 571,642.83 元（占组合 37.8%）在用陈旧估值参与再平衡权重计算。
    scripts/fetch_otc_fund_nav.py 此前只是一次性手工脚本，未进日常管线 ——
    不接进来的话，补到 09-14 的净值从次日起又开始空窗，一个月后原样复发。

    为什么排在阶段一之前：run_stage1_basic 会读持仓快照算市值，
    场外净值必须先落库，否则当天日报仍用昨天的场外净值，接了等于白接。

    口径与安全性：
     - 只 INSERT OR IGNORE，靠 UNIQUE(date, code) 兜底，重复运行幂等、绝不覆盖已有行
       （nav_engine 用本表算 TWR，重写历史会改写净值曲线）；
     - 880013（招商资管智远天添利，货币型）无「单位净值」概念：akshare 两个接口都取不到
       （一个 JSEvalException，一个 14 列硬编码不匹配），改为直连东方财富 f10/lsjz 取
       每万份收益，按「净值恒 1.0、收益体现为份额增长」的货币型口径写入。
       若该直连源也失效，则跳过 + warning，绝不硬编码、绝不沿用旧值（届时按成本计价）；
     - 单只抓取失败只记 warning 并继续，只有全部失败才向上抛错。

    Returns:
        dict: run_otc_nav 的结构化结果（ok/failed/skipped/inserted/per_code）。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段0/5] 场外基金净值采集")
    logger.info("-" * 50)

    from scripts.fetch_otc_fund_nav import run_otc_nav
    res = run_otc_nav(start_date=None, apply=True, log=logger.info)
    logger.info(
        f"  场外净值: 成功 {res['ok']} 只, 失败 {res['failed']} 只, "
        f"跳过(无净值源) {res['skipped']} 只, 新增 {res['inserted']} 行")
    if res["error"]:
        raise RuntimeError(res["error"])
    if res["ok"] == 0 and res["skipped"] == 0:
        raise RuntimeError("场外净值采集全部失败")
    return res


def run_stage0b_watchlist(date_str=None):
    """阶段0b: 观察名单标的的行情与技术面补采。

    背景：已清仓标的（当前为 159732）被 is_delisted() 排除出持仓/再平衡/预测底座，
    但用户要求**保持关注**。若只补一次数据而不接进日常管线，次日就重新开始空窗——
    这与 P0-1 场外净值踩的是同一个坑，故"补采"与"接线"必须一起做。

    与阶段0 的关系：两者都只补数据、不产生决策，顺序无强依赖，同在阶段一之前即可。

    安全性：只写 etf_price_history / etf_technical。**不写**
    etf_features / etf_forward_returns —— 预测底座的标的域来自 resolve_target_codes，
    该函数已排除 delisted，故观察名单不会污染任何模型训练与推理。

    Returns:
        dict: run_watchlist 的结构化结果（ok/failed/price_new/tech_new/per_code）。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段0b/5] 观察名单行情补采")
    logger.info("-" * 50)

    from scripts.fetch_watchlist_quotes import run_watchlist
    res = run_watchlist(apply_db=True, log=logger.info)
    logger.info(
        f"  观察名单: 成功 {res['ok']} 只, 失败 {res['failed']} 只, "
        f"行情新增 {res['price_new']} 行(重取 {res['price_refresh']}), "
        f"技术面新增 {res['tech_new']} 行(重取 {res['tech_refresh']})")
    if res["error"]:
        raise RuntimeError(res["error"])
    if res["ok"] == 0 and res["failed"] > 0:
        raise RuntimeError("观察名单行情采集全部失败")
    return res


def run_stage1_basic(analyzer):
    """阶段一: 基础分析 - 持仓数据获取、技术指标计算"""
    logger = logging.getLogger(__name__)
    logger.info("[阶段一/4] 基础分析 - 获取持仓和行情数据")
    logger.info("-" * 50)

    # PortfolioAnalyzer.run_daily_analysis() 已包含:
    # - 读取持仓数据
    # - 获取实时行情 (多数据源自动切换)
    # - 获取指数行情
    # - 计算技术指标 (MA/MACD/RSI/KDJ/布林带/ATR)
    # - 保存到数据库
    results = analyzer.run_daily_analysis()

    positions = results.get('positions', [])
    summary = results.get('summary', {})
    indices = results.get('indices', {})
    technical = results.get('technical', {})

    logger.info(f"持仓数量: {len(positions)}")
    logger.info(f"总市值: {summary.get('total_value', 0):,.2f}")
    logger.info(f"当日收益: {summary.get('daily_return', 0):+.2f}%")

    return results


def run_stage2_risk(analyzer, results):
    """阶段二: 风险分析 - 已在run_daily_analysis中集成，此处提取结果"""
    logger = logging.getLogger(__name__)
    logger.info("[阶段二/4] 风险分析 - 提取风险指标")
    logger.info("-" * 50)

    risk_data = results.get('risk', {})
    summary = results.get('summary', {})

    # 从嵌套结构中正确提取风险指标（与阶段三告警逻辑一致）
    portfolio_metrics = risk_data.get('portfolio_metrics', {})
    risk_adjusted = portfolio_metrics.get('risk_adjusted_metrics', {})
    drawdown = portfolio_metrics.get('drawdown_metrics', {})
    volatility_metrics = portfolio_metrics.get('volatility_metrics', {})
    risk_summary = summary.get('risk_summary', {})

    sharpe = risk_summary.get('sharpe_ratio',
                risk_adjusted.get('sharpe_ratio',
                    summary.get('sharpe_ratio', 'N/A')))
    max_dd = risk_summary.get('max_drawdown',
                drawdown.get('max_drawdown',
                    summary.get('max_drawdown', 'N/A')))
    volatility = risk_summary.get('annual_volatility',
                volatility_metrics.get('annual_volatility',
                    summary.get('volatility', 'N/A')))

    logger.info(f"夏普比率: {sharpe}")
    logger.info(f"最大回撤: {max_dd}%")
    logger.info(f"波动率: {volatility}%")

    return risk_data


def run_stage3_monitor(summary, risk_data):
    """阶段三: 自动化部署 - 告警检测和通知"""
    logger = logging.getLogger(__name__)
    logger.info("[阶段三/4] 监控告警 - 检查异常并通知")
    logger.info("-" * 50)

    monitor = Monitor(str(DATABASE_PATH), MONITOR_CONFIG)
    notifier = NotificationManager(NOTIFICATION_CONFIG)

    # 告警检测 - 从嵌套结构中正确提取风险指标
    portfolio_metrics = risk_data.get('portfolio_metrics', {})
    risk_adjusted = portfolio_metrics.get('risk_adjusted_metrics', {})
    drawdown = portfolio_metrics.get('drawdown_metrics', {})
    volatility = portfolio_metrics.get('volatility_metrics', {})
    concentration = risk_data.get('concentration_risk', {})
    risk_summary = summary.get('risk_summary', {})

    check_data = {
        'daily_return': summary.get('daily_return', 0),
        'max_drawdown': risk_summary.get('max_drawdown',
                    drawdown.get('max_drawdown', 0)),
        'concentration_hhi': concentration.get('hhi', 0),
        'volatility': risk_summary.get('annual_volatility',
                    volatility.get('annual_volatility', 0)),
        'sharpe_ratio': risk_summary.get('sharpe_ratio',
                    risk_adjusted.get('sharpe_ratio',
                        summary.get('sharpe_ratio', 0))),
    }

    # D4: 扩展告警数据源 - 数据新鲜度/数据质量/持仓变化/市值变化
    try:
        import sqlite3 as _sqlite3
        _conn = get_db_connection()
        _cur = _conn.cursor()

        # 1) 数据源陈旧检查: 统计最近N天无更新的数据源数
        _stale_days = MONITOR_CONFIG.get('stale_threshold_days', 7)
        _cur.execute("SELECT COUNT(*) FROM ("             "SELECT 'portfolio_snapshots' AS src, MAX(date) AS last_date FROM portfolio_snapshots "             "UNION ALL SELECT 'fund_flows', MAX(date) FROM fund_flows "             "UNION ALL SELECT 'daily_news', MAX(date) FROM daily_news "             "UNION ALL SELECT 'market_sentiment', MAX(date) FROM market_sentiment "             "UNION ALL SELECT 'macro_daily', MAX(date) FROM macro_daily"             ") WHERE last_date < date('now', ?)", (f'-{_stale_days} days',))
        _stale_count = _cur.fetchone()[0]
        check_data['stale_sources_count'] = _stale_count
        check_data['stale_threshold_days'] = _stale_days

        # 2) 数据质量评分
        check_data['data_quality_score'] = 0
        check_data['data_quality_grade'] = 'N/A'
        _cur.execute("SELECT message FROM execution_logs "             "WHERE task_name = 'data_quality_check' "             "ORDER BY created_at DESC LIMIT 1")
        _dq_row = _cur.fetchone()
        if _dq_row:
            _dq_msg = _dq_row[0] or ''
            import re as _re
            _score_m = _re.search(r'score=([0-9.]+)', _dq_msg)
            _grade_m = _re.search(r'grade=([A-F])', _dq_msg)
            if _score_m:
                check_data['data_quality_score'] = float(_score_m.group(1))
            if _grade_m:
                check_data['data_quality_grade'] = _grade_m.group(1)

        # 3) 持仓数量变化
        _cur.execute("SELECT COUNT(*) FROM ("             "SELECT DISTINCT code FROM portfolio_snapshots "             "WHERE date = (SELECT MAX(date) FROM portfolio_snapshots))")
        _curr_count = _cur.fetchone()[0] or 0
        check_data['position_count_curr'] = _curr_count
        _prev_count = 0
        _cur.execute("SELECT DISTINCT date FROM portfolio_snapshots ORDER BY date DESC LIMIT 2 OFFSET 1")
        _prev_date_row = _cur.fetchone()
        if _prev_date_row:
            _cur.execute("SELECT COUNT(*) FROM ("                 "SELECT DISTINCT code FROM portfolio_snapshots WHERE date = ?)",
                (_prev_date_row[0],))
            _prev_count = _cur.fetchone()[0] or 0
        check_data['position_count_prev'] = _prev_count
        check_data['position_count_change_pct'] = (
            (_curr_count - _prev_count) / _prev_count * 100
        ) if _prev_count > 0 else 0

        # 4) 总市值变化
        _val_change = 0
        _cur.execute("SELECT total_value FROM portfolio_summary ORDER BY date DESC LIMIT 2")
        _value_rows = _cur.fetchall()
        if len(_value_rows) >= 2 and _value_rows[1][0] and _value_rows[1][0] > 0:
            _val_change = (_value_rows[0][0] - _value_rows[1][0]) / _value_rows[1][0] * 100
        check_data['total_value_change_pct'] = _val_change

        _conn.close()
        logger.info(f"D4告警数据扩展: stale={_stale_count}, dq={check_data.get('data_quality_score', 0)}, "
                     f"pos_change={check_data['position_count_change_pct']:+.1f}%, "
                     f"val_change={_val_change:+.1f}%")
    except sqlite3.OperationalError as e:
        logger.warning(f"D4告警数据扩展失败(使用默认值): {e}")

    alerts = monitor.check_alerts(check_data, check_data)

    if alerts:
        logger.warning(f"触发 {len(alerts)} 条告警:")
        for alert in alerts:
            logger.warning(f"  [{alert.level}] {alert.rule_name}: {alert.message}")
            notifier.send_alert(alert.rule_name, alert.message, alert.level)
    else:
        logger.info("无告警触发")

    return alerts



def run_stage_fund_flow(date_str=None):
    """阶段3.2: 资金流数据采集 - 行业/ETF/北向资金
    完全独立容错：任何采集失败均不影响主流程

    Args:
        date_str: 回填模式下的目标日期 YYYY-MM-DD(来自 --date)。
            仅作用于"当日快照"型采集(行业资金流/ETF批量/主力资金同花顺兜底),
            这些数据源只返回当前时点快照、本身不带日期，原先一律落到墙钟当天。
            push2his 逐只ETF与K线回填返回的是带真实日期的历史序列，不做覆盖。
            为 None 时全部沿用 _determine_trading_date()，普通每日运行行为不变。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段3.2/5] 资金流数据采集")
    if date_str:
        logger.info(f"  回填模式: 当日快照类数据落库日期 -> {date_str}")
    logger.info("-" * 50)

    stats = {"sector": 0, "etf": 0, "main_fund": 0, "errors": []}

    # 获取持仓 ETF 列表（从配置中读取，避免依赖阶段一结果）
    from config.settings import ETF_CATEGORIES
    etf_codes = list(ETF_CATEGORIES.keys())

    # 获取数据库连接
    from config.settings import DATABASE_PATH
    import sqlite3
    conn = get_db_connection()

    try:
        # --- 行业资金流 ---
        try:
            sector_df = fetch_sector_fund_flow(date_str)
            if not sector_df.empty:
                n = save_fund_flows(conn, sector_df)
                stats["sector"] = n
                logger.info(f"  行业资金流: {n} 条")
            else:
                logger.warning("  行业资金流: 无数据返回")
        except sqlite3.OperationalError as e:
            stats["errors"].append(f"行业资金流: {e}")
            logger.warning(f"  行业资金流采集失败(不影响主流程): {e}")

        # --- 行业资金流历史回填（基于同花顺多周期排行差值估算） ---
        try:
            bf_sector = backfill_sector_fund_flow(conn)
            if bf_sector > 0:
                logger.info(f"  行业资金流回填: {bf_sector} 条")
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
            logger.warning(f"  行业资金流回填失败(跳过): {e}")

        # --- 东财板块资金流（BK码，方案E1：只补数据不切主线信号） ---
        # ths 断采后板块级资金流的日更供给：证券Ⅱ source='em_bk_push2his'。
        # collect_sector_fund_flow_em 幂等（同日已有任何 source 行则跳过），
        # 写入 name='证券Ⅱ' 不落入主线判据（P0-1 读 name='证券'）；盘中(<15:05)当日行自动丢弃。
        try:
            n_em_bk = collect_sector_fund_flow_em(conn)
            if n_em_bk > 0:
                logger.info(f"  东财板块资金流(BK): {n_em_bk} 条")
                stats["sector_em_bk"] = n_em_bk
            else:
                logger.info("  东财板块资金流(BK): 无缺口（已覆盖或采集失败，见日志）")
        except sqlite3.OperationalError as e:
            stats["errors"].append(f"东财板块资金流: {e}")
            logger.warning(f"  东财板块资金流采集失败(不影响主流程): {e}")

        # --- ETF 资金流 ---
        # 策略：先探测 push2his 可用性，可用则逐只采集（含历史数据）；
        #       不可用时直接走 fund_etf_spot_em 批量方案（单次请求，含完整字段）
        _push2his_ok = check_push2his_available()
        if _push2his_ok:
            # push2his 可用：逐只采集（返回完整历史资金流，含超大单/大单细分）
            logger.info("  ETF资金流: push2his 可用，逐只采集")
            consecutive_failures = 0
            max_consecutive_failures = 5
            etf_success = 0
            etf_skip = 0
            for code in etf_codes:
                try:
                    name = ETF_CATEGORIES[code].get("name", "")
                    df = fetch_etf_fund_flow(code, name)
                    if not df.empty:
                        n = save_fund_flows(conn, df)
                        stats["etf"] += n
                        etf_success += 1
                        consecutive_failures = 0
                    else:
                        consecutive_failures += 1
                        etf_skip += 1
                except Exception as e:
                    consecutive_failures += 1
                    etf_skip += 1
                    logger.warning(f"  ETF {code} 资金流失败(跳过): {e}")
                    stats["errors"].append(f"ETF {code}: {e}")
                time.sleep(0.5)
                if consecutive_failures >= max_consecutive_failures:
                    remaining = len(etf_codes) - etf_success - etf_skip
                    logger.warning(f"  ETF资金流: 连续{consecutive_failures}只失败，"
                                   f"跳过剩余{remaining}只")
                    break
            if stats["etf"] > 0:
                logger.info(f"  ETF资金流(push2his): {stats['etf']} 条 ({etf_success}/{len(etf_codes)} 只)")
        else:
            # push2his 不可用：走批量方案（单次请求，无逐只等待）
            logger.info("  ETF资金流: push2his 不可用，走批量方案")
            batch_df = fetch_etf_fund_flow_batch(etf_codes, date_str)
            if not batch_df.empty:
                n = save_fund_flows(conn, batch_df)
                stats["etf"] = n
                logger.info(f"  ETF资金流(批量): {n} 条 ({len(batch_df)} 只)")
            else:
                logger.warning("  ETF资金流: 批量方案也无数据")
                # 「连接器 + MCP 兜底」可见标记：EM 主源(RST 阻断)全失败时，缺口由每日
                # neodata 自动化维护的 neodata_mcp 缓存行兜底（source='neodata_mcp'）。
                # 此处显式标注，避免「静默丢更新却无人知晓」。不伪造数据，仅让兜底可审计。
                _n = conn.execute(
                    "SELECT MAX(date) FROM fund_flows WHERE category='etf' AND source='neodata_mcp'"
                ).fetchone()
                if _n and _n[0]:
                    logger.warning(
                        f"  [缓存兜底] ETF资金流 EM 全失败，下游回退 neodata_mcp 缓存(最新 {_n[0]})")
                else:
                    logger.warning(
                        "  [无缓存] ETF资金流 EM 全失败且无 neodata_mcp 缓存，缺口将持续——建议检查 neodata 自动化")

        # --- ETF资金流历史回填（基于K线估算，补充push2his封锁缺失的历史） ---
        try:
            etf_name_map = {c: ETF_CATEGORIES[c].get("name", "") for c in etf_codes}
            bf_stats = backfill_etf_fund_flow_from_kline(conn, etf_name_map, target_days=120)
            bf_count = sum(v for v in bf_stats.values() if v > 0)
            if bf_count > 0:
                logger.info(f"  ETF历史回填: {bf_count} 条")
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
            logger.warning(f"  ETF历史回填失败(跳过): {e}")

        # --- 主力资金净流入（替代已停更的北向资金） ---
        try:
            main_df = fetch_main_fund_flow(days=120, date_str=date_str)
            if not main_df.empty:
                n = save_fund_flows(conn, main_df)
                stats["main_fund"] = n
                logger.info(f"  主力资金: {n} 条")
            else:
                logger.warning("  主力资金: 无数据返回")
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
            stats["errors"].append(f"主力资金: {e}")
            logger.warning(f"  主力资金采集失败(不影响主流程): {e}")

        # --- ETF 当日实时资金流补充 ---
        # 仅在 push2his 可用且逐只采集时作为补充；批量方案已包含完整字段无需重复
        if _push2his_ok:
            try:
                batch_df = fetch_etf_fund_flow_batch(etf_codes, date_str)
                if not batch_df.empty:
                    n = save_fund_flows(conn, batch_df)
                    logger.info(f"  ETF实时资金流补充: {n} 条")
            except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
                logger.warning(f"  ETF实时资金流补充失败(跳过): {e}")

        logger.info(f"资金流采集完成: 行业{stats['sector']}条 + ETF{stats['etf']}条 + 主力资金{stats['main_fund']}条")
        if stats["errors"]:
            logger.warning(f"失败项: {len(stats['errors'])} 个")

    except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
        logger.error(f"资金流采集阶段异常(不影响主流程): {e}")
    finally:
        conn.close()

    return stats

def run_stage_prediction_base(date_str=None):
    """阶段3.25: 预测底座三表增量维护（etf_price_history / etf_features / etf_forward_returns）。

    背景：这三张表此前从未接进日常跑批，只能靠手工 `python -m src.analysis.predictor.build_base`
    追平，因此在 P0-5 修复前相对技术面/资金流落后十几个交易日，Tab16 / risk_report 的
    波动率统计基准日（= MAX(etf_features.date)）被拖死在同一个陈旧日期。

    接线口径：
     - 特征/标签按 (date, code) upsert，OHLCV 按每标的 MAX(date) 增量拉取，重复运行幂等，
       可安全天天跑；
     - date_str 为 None（普通每日模式）时截止到最新快照日；为 YYYY-MM-DD（回填模式）时
       只补到该日，不会写入未来数据；
     - 网络不可用时 OHLCV 逐标的降级/跳过，特征与标签仍从 portfolio_snapshots 正常产出。

    Args:
        date_str: 回填模式下的目标日期（来自 --date），None 表示普通每日运行。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段3.25/5] 预测底座增量维护 (OHLCV / 特征 / 前瞻标签)")
    logger.info("-" * 50)

    from src.analysis.predictor.build_base import build_prediction_base
    conn = get_db_connection()
    try:
        summary = build_prediction_base(conn=conn, backfill_ohlcv=True,
                                        as_of=date_str, log=logger.info)
        logger.info(
            f"  底座三表: 特征 {summary['feature_rows']} 行 {summary['feature_date_range']}, "
            f"标签 {summary['label_rows']} 行, OHLCV 补采 {summary['ohlcv_rows']} 行, "
            f"标的域 {len(summary['target_codes'])} 只")
        return summary
    finally:
        conn.close()


def run_stage_news(positions, summary, index_quotes=None, date_str=None):
    """阶段3.5: 行业新闻抓取与分析

    Args:
        date_str: 回填模式下的目标日期 YYYY-MM-DD(来自 --date)。
            为 None 时 save_news_to_db 内部回退到 date.today()，
            普通每日运行行为不变。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段3.5] 行业新闻 - 抓取资讯并分析影响")
    if date_str:
        logger.info(f"  回填模式: 新闻落库日期 -> {date_str}")
    logger.info("-" * 50)

    try:
        fetcher = NewsFetcher()
        news_data = fetcher.fetch_all_news()

        total_news = sum(len(v.get('news', [])) for v in news_data.values())
        logger.info(f"获取新闻: {total_news} 条")

        # 保存到数据库
        save_news_to_db(str(DATABASE_PATH), news_data, date_str=date_str)
        logger.info("新闻数据已保存到数据库")

        # 新闻影响分析
        impacts = fetcher.analyze_news_impact(news_data, positions)
        pos_impacts = [i for i in impacts if i.get('affected_positions')]
        logger.info(f"影响评估: {len(impacts)}条相关, {len(pos_impacts)}条影响持仓")

        # 行业轮动分析
        rotation = fetcher.generate_rotation_analysis(positions, index_quotes or {})
        if rotation.get('leaders'):
            logger.info(f"领涨: {rotation['leaders'][0]['name']} ({rotation['leaders'][0].get('change_pct', 0):+.2f}%)")
        if rotation.get('laggards'):
            logger.info(f"领跌: {rotation['laggards'][0]['name']} ({rotation['laggards'][0].get('change_pct', 0):+.2f}%)")
        logger.info(f"趋势: {rotation.get('trend', 'N/A')}")

        return {
            'news': news_data,
            'impacts': impacts,
            'rotation': rotation
        }

    except Exception as e:
        logger.warning(f"新闻抓取失败(不影响主流程): {e}")
        return {'news': {}, 'impacts': [], 'rotation': {}}


def run_stage4_smart(results, summary, risk_data):
    """阶段四: 智能分析 - 策略回测和建议生成"""
    import pandas as pd
    logger = logging.getLogger(__name__)

    if not SMART_ANALYSIS_CONFIG.get('advice_enabled', True):
        logger.info("[阶段四/4] 智能分析 - 已跳过（配置关闭）")
        return None

    logger.info("[阶段四/4] 智能分析 - 生成建议和报告")
    logger.info("-" * 50)

    try:
        db = DatabaseManager()
        import sqlite3
        conn = get_db_connection()
        smart_report = SmartReportGenerator(conn)

        combined_data = {
            'summary': summary,
            'risk': risk_data,
            'technical': results.get('technical', {}),
            'positions': results.get('positions', [])
        }

        # === 闭环反馈: 扩展数据接入 ===
        try:
            ff_query = "SELECT code, name, category, date as trade_date, net_inflow, " \
                "super_large_inflow, large_inflow, medium_inflow, small_inflow " \
                "FROM fund_flows WHERE date >= date('now','-7 days') " \
                "ORDER BY date DESC, code"
            combined_data['fund_flows'] = pd.read_sql(ff_query, conn)
        except sqlite3.OperationalError as e:
            logger.warning(f'资金流数据获取失败: {e}')
            combined_data['fund_flows'] = pd.DataFrame()

        try:
            ms_query = "SELECT name, value, date as trade_date " \
                "FROM market_sentiment WHERE date >= date('now','-7 days') " \
                "ORDER BY date DESC"
            combined_data['market_sentiment'] = pd.read_sql(ms_query, conn)
        except sqlite3.OperationalError as e:
            logger.warning(f'市场情绪数据获取失败: {e}')
            combined_data['market_sentiment'] = pd.DataFrame()

        try:
            md_query = "SELECT name, value, 'N/A' as unit, date as trade_date " \
                "FROM macro_daily WHERE date >= date('now','-7 days') " \
                "ORDER BY date DESC"
            combined_data['macro_daily'] = pd.read_sql(md_query, conn)
        except sqlite3.OperationalError as e:
            logger.warning(f'宏观数据获取失败: {e}')
            combined_data['macro_daily'] = pd.DataFrame()

        try:
            news_query = "SELECT title, sentiment_score, category, date, source " \
                "FROM daily_news WHERE date >= date('now','-3 days') " \
                "ORDER BY date DESC LIMIT 50"
            combined_data['daily_news'] = pd.read_sql(news_query, conn)
        except sqlite3.OperationalError as e:
            logger.warning(f'新闻数据获取失败: {e}')
            combined_data['daily_news'] = pd.DataFrame()

        # 获取建议摘要
        advice_summary = smart_report.get_advice_summary(combined_data)
        total = advice_summary.get('total', 0)
        high = advice_summary.get('high', 0)

        logger.info(f"生成建议: {total} 条 (高优先级: {high})")

        for advice in advice_summary.get('advices', [])[:5]:
            logger.info(f"  [{advice.priority.value}] {advice.title}")

        # 生成智能报告
        report_dir = PROJECT_DIR / "data" / "reports"
        report_dir.mkdir(parents=True, exist_ok=True)

        # 报告日期取自分析结果(回填模式下 = --date 指定日)，避免回填覆盖当天报告
        _report_date = str(results.get('date') or date.today().strftime('%Y-%m-%d'))
        report_path = report_dir / f"smart_report_{_report_date.replace('-', '')}.md"
        smart_report.generate_full_report(combined_data, str(report_path),
                                          report_date=_report_date)
        logger.info(f"智能报告已保存: {report_path}")

        return advice_summary

    except Exception as e:
        logger.error(f"智能分析失败: {e}")
        return None


def _calc_legs_forward_return(cur, codes, entry_date, exit_date):
    """leg 口径: related_codes 等权均值的前向收益。

    入场价 = 各 code 在 entry_date(含)前最近快照 current_price;
    出场价 = 各 code 在 exit_date(含)前最近快照 current_price。
    等权平均各 code 的 (exit/entry - 1)。无可用数据返回 None(不臆造)。
    """
    if not codes:
        return None
    rets = []
    for code in codes:
        row_e = cur.execute(
            "SELECT current_price FROM portfolio_snapshots "
            "WHERE code=? AND date<=? ORDER BY date DESC LIMIT 1",
            (code, entry_date),
        ).fetchone()
        if not row_e or row_e[0] in (None, 0):
            continue
        row_x = cur.execute(
            "SELECT current_price FROM portfolio_snapshots "
            "WHERE code=? AND date<=? ORDER BY date DESC LIMIT 1",
            (code, exit_date),
        ).fetchone()
        if not row_x or row_x[0] in (None, 0):
            continue
        rets.append(row_x[0] / row_e[0] - 1.0)
    if not rets:
        return None
    return sum(rets) / len(rets)


def _calc_nav_forward_return(cur, entry_date, exit_date):
    """portfolio NAV 口径: 组合总市值(portfolio_summary.total_value)同期变化。

    作为 bench_return 基准对照, 衡量"建议后组合整体表现"。无可用数据返回 None。
    """
    row_e = cur.execute(
        "SELECT total_value FROM portfolio_summary "
        "WHERE date<=? ORDER BY date DESC LIMIT 1", (entry_date,)
    ).fetchone()
    if not row_e or row_e[0] in (None, 0):
        return None
    row_x = cur.execute(
        "SELECT total_value FROM portfolio_summary "
        "WHERE date<=? ORDER BY date DESC LIMIT 1", (exit_date,)
    ).fetchone()
    if not row_x or row_x[0] in (None, 0):
        return None
    return row_x[0] / row_e[0] - 1.0


def run_stage_advice_settle(conn, as_of_date):
    """P1-1 决策闭环: 建议结果归因结算。

    对 advice_history 中尚未归因(或曾因未来函数被 skip)的建议, 按 T+5/10/20
    计算"建议后表现"(forward return), 写入 advice_outcome。

    两条口径:
      - fwd_return_*: related_codes 等权均值(leg 口径, calc_method='equal_weight_legs')
      - bench_return_*: 组合总市值同期变化(portfolio NAV 口径, 基准对照)

    未来函数红线: exit_date(= advice_date 后第 h 个交易日) 若晚于本次运行日 as_of_date,
    则该 horizon 不计算、forward return=NULL, 绝不回看未来价。
    只有全部 horizon 均已过去才置 settle_status='settled'; 否则保持 'skipped' 待下轮重试。

    不伪造执行: 仅记录"建议后组合/标的表现", 不自动置 advice_history.status='executed'。
    口径诚实: 这是"建议后"表现, 不等于"用户实际收益"(用户未必按建议操作)。
    """
    logger = logging.getLogger(__name__)
    try:
        from src.utils.db_schema import (
            ensure_advice_history_action_items_column,
            ensure_advice_outcome_table,
        )
        ensure_advice_history_action_items_column(conn)
        ensure_advice_outcome_table(conn)
        cur = conn.cursor()

        # 1) 为每条尚无归因记录的 advice_history 建 open 归因行(幂等: 已存在则跳过)
        adv_rows = cur.execute(
            "SELECT id, created_at, related_codes, advice_type FROM advice_history"
        ).fetchall()
        for aid, created_at, related_codes, advice_type in adv_rows:
            if cur.execute(
                "SELECT 1 FROM advice_outcome WHERE advice_id=?", (aid,)
            ).fetchone():
                continue
            advice_date = (created_at or "")[:10]
            cur.execute(
                "INSERT INTO advice_outcome "
                "(advice_id, as_of_date, related_codes, advice_type, settle_status) "
                "VALUES (?,?,?,?,'open')",
                (aid, advice_date, related_codes or "", advice_type or ""),
            )
        conn.commit()

        # 2) 结算所有未完成的归因行(open 或曾 skipped)
        HORIZONS = (5, 10, 20)
        open_rows = cur.execute(
            "SELECT id, advice_id, as_of_date, related_codes "
            "FROM advice_outcome WHERE settle_status IN ('open','skipped')"
        ).fetchall()
        settled_n = skipped_n = 0
        for oid, advice_id, advice_date, related_codes in open_rows:
            codes = [c.strip() for c in (related_codes or "").split(',') if c.strip()]
            # 严格晚于 advice_date 的交易日序列(来自 portfolio_snapshots 实际存在的日期)
            fd = [r[0] for r in cur.execute(
                "SELECT DISTINCT date FROM portfolio_snapshots "
                "WHERE date>? ORDER BY date ASC", (advice_date,)
            ).fetchall()]

            fwd, bench = {}, {}
            all_elapsed = True
            for h in HORIZONS:
                exit_date = fd[h - 1] if len(fd) >= h else None
                if exit_date is None or exit_date > as_of_date:
                    # 未来函数红线: 该 horizon 尚未到来, 不回看未来价
                    fwd[h] = None
                    bench[h] = None
                    all_elapsed = False
                    continue
                fwd[h] = _calc_legs_forward_return(cur, codes, advice_date, exit_date)
                bench[h] = _calc_nav_forward_return(cur, advice_date, exit_date)

            settle_status = 'settled' if all_elapsed else 'skipped'
            if all_elapsed:
                settled_n += 1
            else:
                skipped_n += 1
            cur.execute(
                "UPDATE advice_outcome SET "
                "fwd_return_5=?, fwd_return_10=?, fwd_return_20=?, "
                "bench_return_5=?, bench_return_10=?, bench_return_20=?, "
                "settle_status=?, settle_date=?, calc_method=?, notes=? "
                "WHERE id=?",
                (
                    fwd.get(5), fwd.get(10), fwd.get(20),
                    bench.get(5), bench.get(10), bench.get(20),
                    settle_status, as_of_date, 'equal_weight_legs',
                    '建议后表现归因(非实际收益); bench=组合NAV同期变化',
                    oid,
                ),
            )
        conn.commit()
        logger.info(f"[P1-1 归因结算] 待结算 {len(open_rows)} 条: "
                    f"settled={settled_n}, skipped={skipped_n}")
    except Exception as e:
        logger.warning(f"[P1-1 归因结算] 失败(不影响主流程): {e}", exc_info=True)


def send_daily_report(results, alerts, advice_summary, news_result=None):
    """阶段五: 发送HTML邮件报告

    news_result 允许为 None(新闻阶段失败时): 报告照常生成, 只是不含新闻板块。
    """
    logger = logging.getLogger(__name__)
    logger.info("[阶段五/5] 发送通知报告")

    if news_result is None:
        logger.warning("新闻数据缺失(新闻阶段未产出), 报告将不含资讯板块")

    # 报告日期取自分析结果(回填模式下 = --date 指定日)，避免回填覆盖当天报告
    _report_date = str((results or {}).get('date') or date.today().strftime('%Y-%m-%d'))
    _report_stamp = _report_date.replace('-', '')

    try:
        # 始终生成本地增强版HTML报告（含图表）
        logger.info("生成增强版HTML报告...")
        try:
            enh_builder = EnhancedReportBuilder(str(DATABASE_PATH))
            enh_html = enh_builder.build_full_report(news_data=news_result)
            enh_report_name = f"enhanced_report_{_report_stamp}.html"
            enh_builder.save_report(enh_html, enh_report_name, news_data=news_result)
            logger.info(f"增强版报告已保存: {enh_report_name}")
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as enh_err:
            logger.warning(f"增强版报告生成失败: {enh_err}")

        # 检查是否有 notification.json 配置（企业微信通知）
        config_path = PROJECT_DIR / "config" / "notification.json"
        if not config_path.exists():
            logger.info("通知未配置 (缺少 config/notification.json)，跳过企业微信")
            return

        import json
        with open(config_path, 'r', encoding='utf-8') as f:
            notify_cfg = json.load(f)

        # 邮件发送已统一收敛到 scripts/send_report_email.py（单一发送入口，
        # 含 stale 守卫与现场重生），本函数不再发送邮件，避免重复推送。
        # 企业微信轻量摘要仍在此发送（非重复邮件）。

        # 发送企业微信
        wechat_cfg = notify_cfg.get('wechat', {})
        if wechat_cfg.get('enabled', False) and wechat_cfg.get('webhook_url'):
            import requests
            summary = results.get('summary', {})
            wcontent = (
                f"投资组合日报 {date.today().strftime('%Y-%m-%d')}"
                f"\n总市值: {summary.get('total_value', 0):,.0f}"
                f"\n当日收益: {summary.get('daily_return', 0):+.2f}%"
                f"\n夏普比率: {summary.get('sharpe_ratio', 'N/A')}"
                f"\n最大回撤: {summary.get('max_drawdown', 'N/A')}%"
            )
            if alerts:
                wcontent += f"\n告警: {len(alerts)}条"
            if advice_summary:
                wcontent += f"\n建议: {advice_summary.get('total', 0)}条"

            payload = {"msgtype": "text", "text": {"content": wcontent}}
            resp = requests.post(wechat_cfg['webhook_url'], json=payload, timeout=10)
            if resp.json().get('errcode') == 0:
                logger.info("企业微信通知发送成功")
            else:
                logger.warning(f"企业微信发送失败: {resp.json().get('errmsg')}")

    except requests.RequestException as e:
        logger.error(f"通知发送失败: {e}")


def print_summary(results, alerts, advice_summary):
    """打印最终摘要"""
    logger = logging.getLogger(__name__)

    summary = results.get('summary', {})
    risk = results.get('risk', {})

    logger.info("")
    logger.info("=" * 60)
    logger.info("               分析结果摘要")
    logger.info("=" * 60)

    logger.info(f"日期:         {summary.get('date', date.today())}")
    logger.info(f"总市值:       {summary.get('total_value', 0):>12,.2f}")
    logger.info(f"当日盈亏:     {summary.get('daily_pnl', 0):>+12,.2f} ({summary.get('daily_return', 0):+.2f}%)")
    logger.info(f"累计盈亏:     {summary.get('total_pnl', 0):>+12,.2f}")
    logger.info(f"vs 沪深300:   {summary.get('vs_hs300', 0):>+12.2f}%")
    logger.info(f"盈/亏品种:    {summary.get('profit_count', 0)}/{summary.get('loss_count', 0)}")

    # 从嵌套结构中正确提取风险指标
    portfolio_metrics = risk.get('portfolio_metrics', {})
    risk_adjusted = portfolio_metrics.get('risk_adjusted_metrics', {})
    drawdown_metrics = portfolio_metrics.get('drawdown_metrics', {})
    volatility_metrics = portfolio_metrics.get('volatility_metrics', {})
    risk_summary = summary.get('risk_summary', {})

    sharpe = risk_summary.get('sharpe_ratio',
                risk_adjusted.get('sharpe_ratio',
                    summary.get('sharpe_ratio', 'N/A')))
    max_dd = risk_summary.get('max_drawdown',
                drawdown_metrics.get('max_drawdown',
                    summary.get('max_drawdown', 'N/A')))
    vol = risk_summary.get('annual_volatility',
                volatility_metrics.get('annual_volatility',
                    summary.get('volatility', 'N/A')))

    logger.info(f"夏普比率:     {sharpe}")
    logger.info(f"最大回撤:     {max_dd}%")
    logger.info(f"波动率:       {vol}%")

    if alerts:
        logger.info(f"告警:         {len(alerts)} 条")

    if advice_summary:
        logger.info(f"智能建议:     {advice_summary.get('total', 0)} 条 (高优先级: {advice_summary.get('high', 0)})")

    logger.info("=" * 60)


# ==================== 主函数 ====================
def is_trading_day():
    """判断今天是否为交易日（周末跳过，节假日需配合手动关闭）"""
    today = date.today()
    weekday = today.weekday()
    if weekday >= 5:  # 5=周六, 6=周日
        return False
    return True


def parse_args(argv=None):
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        prog='run_analysis.py',
        description='投资组合智能分析系统 - 每日分析唯一入口(含自动数据库备份)'
    )
    parser.add_argument(
        '--date',
        dest='date',
        default=None,
        metavar='YYYY-MM-DD',
        help='指定分析目标日期，用于回填历史交易日。'
             '提供该参数时跳过周末早退判断，并以该日期作为分析日期与报告文件名日期。'
    )
    args = parser.parse_args(argv)

    if args.date:
        try:
            datetime.strptime(args.date, '%Y-%m-%d')
        except ValueError:
            parser.error(f"--date 格式错误: {args.date!r}，要求 YYYY-MM-DD，例如 2026-06-01")

    return args


def run_database_backup(logger):
    """运行数据库备份(复用 scripts/backup_db.py)

    备份失败仅告警，不中断主流程。
    该调用取代了 scheduled_run.bat 里已退休的 Stage 0 内联备份。
    """
    try:
        try:
            # 首选包路径导入(PROJECT_DIR 已在 sys.path 中)
            from scripts.backup_db import (
                backup_database, cleanup_old_backups, cleanup_tag_backups,
            )
        except ImportError:
            # 兜底: 直接把 scripts 目录加入 sys.path
            sys.path.insert(0, str(PROJECT_DIR / 'scripts'))
            from backup_db import (
                backup_database, cleanup_old_backups, cleanup_tag_backups,
            )

        backup_path = backup_database()
        logger.info(f"数据库备份完成: {backup_path}")

        try:
            cleanup_old_backups(max_age_days=7, keep_min=3)
        except Exception as e:
            logger.warning(f"过期备份清理失败(不影响主流程): {e}")

        # B 类 tag 后缀备份治理(docs/handover/22_): 与 A 类清理并列, 随主流程执行。
        # 回收站软删除 + 按 source 分组; 失败仅告警不中断主流程。
        try:
            cleanup_tag_backups()
        except Exception as e:
            logger.warning(f"tag 后缀备份清理失败(不影响主流程): {e}")

        return backup_path
    except Exception as e:
        logger.warning(f"数据库备份失败(不影响主流程): {e}")
        return None


def main(argv=None):
    """主函数 - 整合四阶段完整分析流程"""
    args = parse_args(argv)

    setup_logging()
    logger = logging.getLogger(__name__)

    # 结构性并发互斥：必须在备份、写库、报告与邮件之前拒绝第二实例。
    _lock_path = os.environ.get("RUN_ANALYSIS_LOCK_PATH") or str(
        PROJECT_DIR / "logs" / "run_analysis.lock"
    )
    _lock = SingleInstanceLock(_lock_path)
    if not _lock.acquire():
        holder = _lock.read_holder()
        logger.error(f"[LOCK-REJECT] 已有主分析实例运行中，本次启动拒绝: {holder}")
        try:
            reject_log = PROJECT_DIR / "logs" / "run_lock_rejects.jsonl"
            reject_log.parent.mkdir(parents=True, exist_ok=True)
            with reject_log.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({
                    "at": datetime.now().isoformat(timespec="seconds"),
                    "pid": os.getpid(),
                    "argv": sys.argv,
                    "holder": holder,
                }, ensure_ascii=False) + "\n")
        except Exception as exc:
            logger.warning(f"[LOCK-REJECT] 拒绝留痕失败: {exc}")
        return 75

    # P0#5: 外部终止可观测化。必须在任何重活之前注册——10-22 那次是启动后 35 秒被杀，
    # 若注册得晚，恰好落在"无保护窗口"里就白装了。
    _install_interrupt_traps(logger)

    backfill_date = args.date
    _reporter = None   # P5 运行报告器; 仅在真正开始采集后创建

    # === 阶段零: 数据库备份(每次运行都执行，含周末与回填) ===
    run_database_backup(logger)

    # 交易日判断（回填模式下按指定日期运行，跳过早退）
    if backfill_date:
        logger.info(f"以 {backfill_date} 为分析日期运行(回填模式)")
    elif not is_trading_day():
        logger.info(f"今日为周末，跳过分析: {date.today()}")
        _lock.release()
        return 0

    # === P1 止血: 全局超时补丁 + 看门狗（仅正常/回填运行需要） ===
    # install_requests_timeout 给所有 requests/akshare 调用注入默认 (connect,read)
    # 超时，消除无限挂死；start_watchdog 作为最后兜底，到点强制退出。
    install_requests_timeout(connect=10, read=30)
    # P1 修复: 报告生成保护 —— 预留时间给"日报生成+邮件发送",
    # 避免最重阶段(signal_backtest)跑超全局 watchdog 后被强杀, 导致
    # send_daily_report 永远到不了, 次日 pusher 只得发送 stale 报告。
    _WATCHDOG_MINUTES = 50
    _REPORT_RESERVE_SECONDS = 600  # 预留 10 分钟给日报生成与邮件发送
    _wd = start_watchdog(minutes=_WATCHDOG_MINUTES, logger_=logger)

    # === P5 可观测: 创建运行报告器(贯穿全程增量记录, finally 出报告) ===
    _report_date = backfill_date or datetime.now().strftime("%Y-%m-%d")
    _reporter = RunReporter(_report_date,
                            mode=("backfill" if backfill_date else "daily"))

    start_time = time.time()
    # 软截止时刻: 到点则跳过非必需重分析阶段(智能分析/信号回测/NAV重建),
    # 优先保证 send_daily_report 在 watchdog 强杀前一定能执行。
    _report_soft_deadline = start_time + (_WATCHDOG_MINUTES * 60 - _REPORT_RESERVE_SECONDS)
    task_name = "portfolio_daily_analysis"

    try:
        logger.info("")
        logger.info("=" * 60)
        logger.info("   投资组合智能分析系统 v2.0")
        logger.info(f"   执行时间: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        logger.info("=" * 60)
        logger.info("")

        # 初始化监控
        monitor = Monitor(str(DATABASE_PATH), MONITOR_CONFIG)
        monitor.log_execution(task_name, "running", "开始每日完整分析")

        # 主流程级通知器: 供各阶段(如阶段三.八 市场事件风险预警)复用。
        # 此前该变量缺失, 导致告警分支抛 NameError 并被外层 except 吞成
        # "市场事件信号分析失败" 的 warning, 风险预警静默不发。
        _notifier = NotificationManager(NOTIFICATION_CONFIG)

        # 初始化分析器
        analyzer = PortfolioAnalyzer()

        # 回填模式: 覆盖分析器的目标日期(PortfolioAnalyzer 内部以 self.today 为分析日期)
        if backfill_date:
            logger.info(f"回填模式: 分析日期 {analyzer.today} -> {backfill_date}")
            analyzer.today = backfill_date


        # === 阶段零: 数据源健康检测 ===
        try:
            import akshare as ak
            import time as _time
            health_results = []
            # 临时移除代理以直连东方财富API
            _saved_proxies = {}
            for _k in ['http_proxy','https_proxy','HTTP_PROXY','HTTPS_PROXY','ALL_PROXY','all_proxy']:
                _saved_proxies[_k] = os.environ.pop(_k, None)
            _api_checks = [
                ('AKShare-行情', ak.stock_zh_a_spot_em, {}),
                ('AKShare-板块', ak.stock_board_industry_name_em, {}),
                ('AKShare-北向', ak.stock_hsgt_hist_em, {'symbol': '沪股通'}),
            ]
            for _name, _fn, _kw in _api_checks:
                try:
                    _t0 = _time.time()
                    # 硬超时包裹：单源探测卡死也只损失该探测，不拖垮主流程
                    _df = run_with_hard_timeout(_fn, timeout=30, **_kw)
                    _ms = (_time.time() - _t0) * 1000
                    _status = 'OK' if _df is not None and len(_df) > 0 else 'EMPTY'
                    health_results.append((_name, _status, f'{_ms:.0f}ms'))
                except CollectTimeout as _e:
                    # P1 止血生效: 硬超时已被杀进程恢复 -> P5 记"挂死恢复"告警
                    health_results.append((_name, 'TIMEOUT', str(_e)[:60]))
                    _reporter.mark_hang_recovered()
                except requests.RequestException as _e:
                    _err_str = str(_e)
                    # ProxyError/ConnectionError = 网络不可达，非数据源故障
                    if 'ProxyError' in _err_str or 'ConnectionError' in _err_str or 'Max retries' in _err_str:
                        health_results.append((_name, 'NETWORK', _err_str[:60]))
                    else:
                        health_results.append((_name, 'FAIL', _err_str[:80]))
            # 恢复代理
            for _k, _v in _saved_proxies.items():
                if _v is not None:
                    os.environ[_k] = _v
            _ok_count = sum(1 for _, s, _ in health_results if s == 'OK')
            _fail_count = sum(1 for _, s, _ in health_results if s == 'FAIL')
            _network_count = sum(1 for _, s, _ in health_results if s == 'NETWORK')
            logger.info(f"数据源健康: {_ok_count}/{len(_api_checks)} OK, {_network_count} NETWORK, {_fail_count} FAIL")
            for _n, _s, _d in health_results:
                _icon = 'V' if _s == 'OK' else 'X' if _s == 'FAIL' else '?' if _s == 'NETWORK' else '!'
                logger.info(f"  [{_icon}] {_n}: {_s} ({_d})")
                # P5: 各健康探测源独立计入运行报告
                _reporter.record_source(
                    f"HEALTH_{_n}", ok=1 if _s == 'OK' else 0,
                    fail=1 if _s == 'FAIL' else 0,
                    timeout=1 if _s == 'TIMEOUT' else 0,
                    source_used=_s, detail=_d)
            # 仅当有 FAIL（非 NETWORK）时才告警
            if _fail_count > 0:
                monitor.log_execution('source_health_check', 'warning',
                    f'{_fail_count} source failures + {_network_count} network issues')
            elif _network_count > 0:
                monitor.log_execution('source_health_check', 'success',
                    f'{_ok_count} OK, {_network_count} network issues (bypassed)')
            else:
                monitor.log_execution('source_health_check', 'success',
                    f'{_ok_count}/{len(_api_checks)} sources OK')
        except Exception as e:
            logger.warning(f"数据源健康检测失败(不影响主流程): {e}")
            # P0: 这块整段抛异常时, 上面逐源 record_source 一次都没执行 ⇒
            # run_report 的 "sources" 变成 [] —— "数据源全挂"在报告里零痕迹。
            # 记一条失败源, 让探测本身的失败也可观测。
            _reporter.record_source("HEALTH_CHECK", fail=1,
                                    source_used="exception",
                                    detail=str(e)[:160])


        # === 阶段0: 场外基金净值采集（必须先于阶段一，否则当天日报仍用昨日净值）===
        _otc_res = None
        try:
            _otc_res = run_stage0_otc_nav(backfill_date)
            _reporter.stage("otc_nav", "ok")
        except Exception as e:
            logger.warning(f"场外基金净值采集失败(不影响主流程): {e}")
            _reporter.stage("otc_nav", "error", note=str(e)[:160])

        # === 阶段0b: 观察名单行情补采（已清仓标的保持关注，同样须先于阶段一）===
        try:
            run_stage0b_watchlist(backfill_date)
            _reporter.stage("watchlist", "ok")
        except Exception as e:
            logger.warning(f"观察名单行情补采失败(不影响主流程): {e}")
            _reporter.stage("watchlist", "error", note=str(e)[:160])

        # === 阶段一: 基础分析 ===
        results = run_stage1_basic(analyzer)
        _reporter.stage("basic", "ok")

        # #116 契约2/3: 快照基线闸门拒绝写 summary ⇒ 本次运行**不得**记 ok。
        # 这是"残缺 total_value 已写库并进日报"的最后一道路径闸门：
        # 拒绝只发生在 portfolio.py 的写库前，若不让 run_status 跟着降级，
        # 日报会照旧发出（send_report_email 的 run_status 判据是拦它的唯一手段；
        # 而 09-17 08:59 那种回填运行里，库内当日的 summary 行本就存在，
        # "summary 日期 != 今天" 这道闸门也拦不住它）。
        _gate = (results or {}).get("snapshot_gate") or {}
        if _gate and not _gate.get("ok", True):
            try:
                from src.analysis.snapshot_gate import SUMMARY_REFUSED_KIND
            except Exception:
                SUMMARY_REFUSED_KIND = "summary_refused_snapshot_incomplete"
            _msg = _gate.get("reason") or "快照不覆盖基线标的域"
            logger.error("[快照闸门] %s", _msg)
            _reporter.alert("error", SUMMARY_REFUSED_KIND, _msg[:900])

        # #116 契约1: 场外当日无净值 ⇒ **禁止静默跳过**，必须显式告警。
        # 09-16 的整篮子跳过在日志里只留了 13 行 "待插入 0 行"（INFO 级），
        # 阶段状态仍是 ok、告警为空 —— 这就是"静默"的定义。
        # 但「源只到 D-1」本身是 T+1 披露的结构性常态（周一 lag=3，节后更长），
        # 是否升级为 error 由 check_otc_nav_coverage 按**当日快照是否已覆盖这些 code**
        # 判定，本处只负责按 alert_level 分流：
        #   uncovered(当日快照缺行 ⇒ 整篮子未落库，09-16 事故形态) ⇒ error 级告警；
        #   filled(合并路径已用上一可用净值补位并落行) ⇒ warning，**不写 alerts 表、
        #   不降级 run_status** —— 否则每个交易日都会把日报邮件永久拦死。
        #
        # ⚠️ 评估时刻是这段检查的**语义前提**，不得再挪回阶段一之前：
        # `filled`（常态）只能在同一日的 portfolio_snapshots 行**落库之后**才可观测，
        # 而写当日快照的正是**阶段一**（`run_stage1_basic` → `src/analysis/portfolio.py`
        # 的持仓合并路径，日志留痕 "保存持仓快照: <今天>, <N>条记录"）。
        # 本检查原先紧跟阶段0（`run_stage0_otc_nav` 之后、`run_stage1_basic` 之前），
        # 那一刻当日快照**一行都没有** ⇒ 必然 filled=0 / uncovered=全部
        # ⇒ alert_level='error' ⇒ run_status=degraded ⇒ 日报被拦死，且**每个交易日
        # 都会复现**（实测 2026-09-17 15:30 日频首跑：契约1 于 15:30:43 评估，
        # "保存持仓快照: 2026-09-17, 34条记录" 于 15:30:45 才发生）。
        # 故它与紧随其后的契约2 同属"快照闸门"，必须一并排在阶段一之后。
        if _otc_res:
            try:
                from src.analysis.snapshot_gate import (
                    check_otc_nav_coverage, record_error_alert, OTC_NAV_MISSING_KIND)
                _cov = check_otc_nav_coverage(DATABASE_PATH, analyzer.today,
                                              _otc_res.get("per_code"))
                _level = _cov.get("alert_level") or ""
                if _level == "error":
                    logger.error(_cov["message"])
                    # record_error_alert 把 level 硬编码为 "error"，只应在 error 形态调用
                    record_error_alert(DATABASE_PATH, OTC_NAV_MISSING_KIND,
                                       _cov["message"])
                    _reporter.alert("error", OTC_NAV_MISSING_KIND, _cov["message"])
                elif _level == "warning":
                    logger.warning(_cov["message"])
                    _reporter.alert("warning", OTC_NAV_MISSING_KIND, _cov["message"])
            except Exception as e:
                logger.warning(f"场外净值覆盖度检查失败(不影响主流程): {e}")

        # === 阶段二: 风险分析 ===
        risk_data = run_stage2_risk(analyzer, results)
        _reporter.stage("risk", "ok")

        # === 阶段三: 监控告警 ===
        summary = results.get('summary', {})
        alerts = run_stage3_monitor(summary, risk_data)
        _reporter.stage("monitor", "ok")

        # === 阶段3.2: 资金流数据采集 ===
        try:
            fund_flow_stats = run_stage_fund_flow(backfill_date)
            _reporter.stage("fund_flow", "ok")
        except Exception as e:
            logger.warning(f"资金流数据采集失败(不影响主流程): {e}")
            _reporter.stage("fund_flow", "error", note=str(e)[:160])

        # === 阶段3.25: 预测底座增量维护（Tab16 / risk_report 的波动率基准源）===
        # 排在资金流之后：特征含 ff_net_inflow_*，需先有当日资金流才不会缺列。
        # 报错仅降级为 warning，不阻断日报。
        try:
            _base_summary = run_stage_prediction_base(backfill_date)
            # B: 取数失败/隔离标的留痕（warning 级不降级 run_status——隔离是有意设计，
            #    避免其本身触发邮件闸门误拦；真实断崖由 price_history_gate 的 error 级判定）。
            _ohf = (_base_summary or {}).get("ohlcv_failed") or []
            _ohq = (_base_summary or {}).get("ohlcv_quarantined") or []
            if _ohf or _ohq:
                _msg = (f"[etf_ohlcv_backfill] 取数失败 {len(_ohf)} 只{_ohf}；"
                        f"隔离跳过 {len(_ohq)} 只{_ohq}")
                logger.warning(_msg)
                _reporter.alert("warning", "etf_ohlcv_backfill", _msg)
            _reporter.stage("prediction_base", "ok")
        except Exception as e:
            logger.warning(f"预测底座增量维护失败(不影响主流程): {e}")
            _reporter.stage("prediction_base", "error", note=str(e)[:160])

        # === 阶段3.25b: etf_price_history 缺口防护（#140 收口 / 报告15 §3 数据完整性）===
        # 根因：etf_price_history 曾静默断崖（09-18 整日 0 行、9 只缺 09-15 起），
        # 既无告警也无重试队列。此处刷新后做连续性校验，缺口显式告警；
        # 设环境变量 ETF_GAP_AUTOREPAIR=1 时自动回补增量（不静默、有日志）。
        # warning(1~2 天滞后) 不写 alerts 表、不降级；error(≥3 天) 写 alerts 表并经
        # _reporter.alert 降级 run_status ⇒ 真实断崖时拒发基于陈旧价的日报（与 snapshot_gate 同口径）。
        try:
            import os as _os
            from src.analysis.price_history_gate import check_etf_price_history_gaps
            _auto = _os.environ.get("ETF_GAP_AUTOREPAIR") == "1"
            _gap = check_etf_price_history_gaps(str(DATABASE_PATH), auto_repair=_auto)
            _glevel = _gap.get("alert_level") or ""
            if _glevel:
                if _glevel == "error":
                    logger.error(_gap["message"])
                else:
                    logger.warning(_gap["message"])
                _reporter.alert(_glevel, _gap["kind"], _gap["message"])
            else:
                logger.info(_gap["message"])
            _reporter.stage("etf_price_gap", "ok")
        except Exception as e:
            logger.warning(f"etf_price_history 缺口校验失败(不影响主流程): {e}")
            _reporter.stage("etf_price_gap", "error", note=str(e)[:160])

        # === 阶段三.五: 行业资讯与新闻分析 ===
        # 预置 None: 新闻阶段抛错时该变量仍需可用,
        # 否则后面 send_daily_report(..., news_result) 会 NameError 打断整个日报。
        news_result = None
        try:
            positions = results.get('positions', [])
            news_result = run_stage_news(positions, summary, results.get('indices', {}),
                                         date_str=backfill_date)
            _reporter.stage("news", "ok")
        except Exception as e:
            logger.warning(f"新闻分析失败(不影响主流程): {e}")
            _reporter.stage("news", "error", note=str(e)[:160])


        # === 阶段三.六: 宏观数据采集 ===
        try:
            macro_stats = fetch_all_macro_daily()
            macro_count = numeric_total(macro_stats)
            if macro_stats.get("errors"):
                logger.warning(f"宏观采集部分失败: {macro_stats['errors']}")
            logger.info(f"宏观数据采集完成: {macro_stats}")
            _reporter.stage("macro", "ok")
        except Exception as e:
            logger.warning(f"宏观数据采集失败: {e}")
            _reporter.stage("macro", "error", note=str(e)[:160])

        # === 阶段三.七: 市场事件数据采集（龙虎榜/融资融券/股东增减持/机构调研/大宗交易）===
        try:
            me_stats = run_market_events_collection()
            me_total = sum(v for k, v in me_stats.items() if k != 'errors')
            logger.info(f"市场事件采集完成: {me_total} 条 ({me_stats})")
            _reporter.stage("market_events", "ok")
            for _k in ("margin", "lhb", "holder_change",
                       "institution_research", "block_trade"):
                _n = int(me_stats.get(_k, 0) or 0)
                _reporter.record_source(f"ME_{_k}", ok=_n, source_used="akshare")
        except Exception as e:
            logger.warning(f"市场事件采集失败(不影响主流程): {e}")
            _reporter.stage("market_events", "error", note=str(e)[:160])

        # === 阶段三.七b: ETF基本面数据采集（持仓F10数据）===
        try:
            from src.data_sources.etf_fundamental import run_etf_fundamental_collection
            from config.settings import ETF_CATEGORIES
            etf_codes = list(ETF_CATEGORIES.keys())
            f10_stats = run_etf_fundamental_collection(etf_codes, ETF_CATEGORIES,
                                                       target_date=backfill_date)
            # A1 修复(2026-10-13): f10_stats 含 "warnings": [] 列表键,
            # 原 sum() 会对 int+list 抛 "unsupported operand" => etf_fundamental
            # stage 误判 error。仅对整型值求和, 排除 errors/warnings 列表键。
            f10_total = sum(v for k, v in f10_stats.items()
                            if k != 'errors' and isinstance(v, int))
            logger.info(f"ETF基本面采集完成: {f10_total} 条 ({f10_stats})")
            _reporter.stage("etf_fundamental", "ok")
            _reporter.record_source("ETF_FUNDAMENTAL", ok=f10_total,
                                    source_used="em_spot+sina_fallback")
        except Exception as e:
            logger.warning(f"ETF基本面采集失败(不影响主流程): {e}")
            _reporter.stage("etf_fundamental", "error", note=str(e)[:160])
            _reporter.record_source("ETF_FUNDAMENTAL", fail=1, source_used="error")

        # === 阶段三.七c: 市场广度采集（涨停池/跌停池，支撑情绪温度计）===
        try:
            from src.data_sources.market_breadth import collect_market_breadth
            _mb_date = (_report_date.replace("-", "") if _report_date
                        else datetime.now().strftime("%Y%m%d"))
            _mb_conn = get_db_connection()
            try:
                _mb = collect_market_breadth(_mb_conn, _mb_date)
            finally:
                _mb_conn.close()
            # P1#11 采集侧：休市日 collector 会早退并返回 skipped=True。
            # 必须记 skipped 而非 ok —— 记 ok 等于宣称"当日涨停池采集成功"，
            # 而实际上什么都没采。这正是本项目反复踩的「状态断言失真」。
            if _mb.get('skipped'):
                logger.info("市场广度采集跳过（非交易日 %s，不落库）: %s",
                            _mb_date, _mb.get('skip_reason'))
                _reporter.stage("market_breadth", "skipped",
                                note="非交易日，未采集未落库")
            else:
                logger.info(f"市场广度采集完成: 涨停 {_mb['zt_count']} 跌停 {_mb['dt_count']} "
                            f"最高 {_mb['max_lianban']} 板 主线 {_mb.get('top_industry')}")
                _reporter.stage("market_breadth", "ok")
                _reporter.record_source("MARKET_BREADTH", ok=1, source_used="em_zt_pool")
        except Exception as e:
            logger.warning(f"市场广度采集失败(不影响主流程): {e}")
            _reporter.stage("market_breadth", "error", note=str(e)[:160])

        # === 阶段三.八: 市场事件信号分析 + 告警 ===
        try:
            import sqlite3 as _sqlite3
            from src.analysis.market_event_signals import MarketEventSignalEngine
            _me_conn = get_db_connection()
            _me_engine = MarketEventSignalEngine(_me_conn)
            _me_signals = _me_engine.generate_all_signals(lookback_days=3)
            _me_summary = _me_engine.get_signal_summary(_me_signals)
            _me_conn.close()

            # 持仓关联信号告警
            _positions = results.get('positions', [])
            if _positions:
                _held = [str(p.get('code', '')) for p in _positions if isinstance(p, dict)]
                if _held:
                    _me_conn2 = get_db_connection()
                    _me_engine2 = MarketEventSignalEngine(_me_conn2)
                    _rpt = _me_engine2.get_portfolio_signal_report(_me_signals, _held)
                    _me_conn2.close()
                    if _rpt['portfolio_risk_level'] == 'high':
                        _risk_codes = ", ".join(set(s.code for s in _rpt['related_signals']
                                                     if s.signal_type.value == 'risk'))
                        # 通知发送单独兜底: 发送失败必须以 error 级别显式暴露,
                        # 不能与信号分析失败混为一谈后被降级成 warning。
                        try:
                            _notifier.send_alert(
                                "市场事件风险预警",
                                f"持仓标的触发高风险信号: {_risk_codes}。请及时关注。",
                                "error"
                            )
                        except Exception as _notify_err:
                            logger.error(
                                f"市场事件风险预警发送失败(高风险信号未送达): {_notify_err}",
                                exc_info=True
                            )
                        logger.warning(f"市场事件风险预警: {_rpt['related_count']}条关联信号")
                    elif _rpt['related_count'] > 0:
                        logger.info(f"市场事件信号: {_rpt['related_count']}条关联, "
                                    f"级别={_rpt['portfolio_risk_level']}")
            logger.info(f"市场事件信号: 总计 {_me_summary['total']} 条 "
                        f"(风险 {_me_summary['by_type']['risk']}, "
                        f"机会 {_me_summary['by_type']['opp']})")
            _reporter.stage("market_event_signals", "ok")
        except Exception as e:
            # exc_info 保留堆栈: 便于区分"数据缺失"与"代码缺陷(如 NameError)"
            logger.warning(f"市场事件信号分析失败(不影响主流程): {e}", exc_info=True)
            _reporter.stage("market_event_signals", "error", note=str(e)[:160])

        # === 阶段四: 智能分析 ===
        # 报告保护: 软截止已到则跳过(非必需), 优先保证日报生成
        if time.time() > _report_soft_deadline:
            logger.warning("[报告保护] 软截止已到, 跳过智能分析阶段(非必需)，优先保证日报生成")
            advice_summary = None
            _reporter.stage("smart", "skipped", note="soft deadline protection")
        else:
            advice_summary = run_stage4_smart(results, summary, risk_data)
            _reporter.stage("smart", "ok")

        # === 阶段四b: P1-1 决策闭环 — 建议结果归因结算 ===
        # 独立于阶段四是否生成新建议: 只要库里有 open/skipped 建议就结算历史。
        # 包在 try/except 中, 任何异常仅记 warning, 绝不阻断日报生成。
        try:
            _settle_conn = get_db_connection()
            run_stage_advice_settle(_settle_conn, _report_date)
            _settle_conn.close()
            _reporter.stage("advice_settle", "ok")
        except Exception as e:
            logger.warning(f"[P1-1 归因结算] 阶段异常(不影响主流程): {e}")
            _reporter.stage("advice_settle", "error", note=str(e)[:160])


        # === 阶段六: 数据质量巡检 ===
        try:
            from src.utils.data_quality import DataQualityChecker
            dq = DataQualityChecker(str(DATABASE_PATH))
            score_data = dq.compute_quality_score()
            total_score = score_data['total_score']
            grade = score_data['grade']
            _reporter.set_dq_score(total_score)   # P5: 真实 DQ 评分汇入报告
            freshness_txt = dq.get_freshness_summary()
            logger.info(f"数据质量评分: {total_score}/100 ({grade})")
            if freshness_txt:
                for fl in freshness_txt.split('\n'):
                    logger.info(fl)
            dq_alerts = dq.generate_alerts()
            if dq_alerts:
                logger.warning(f"数据质量告警: {len(dq_alerts)} 条")
                for a in dq_alerts:
                    logger.warning(f"  [{a['severity']}] {a['message']}")
                # 写入execution_logs供后续监控
                try:
                    monitor.log_execution(
                        'data_quality_check', 'warning',
                        f"score={total_score}, alerts={len(dq_alerts)}, grade={grade}"
                    )
                except (ConnectionError, OSError, ValueError) as e:
                    logger.debug(f"Log write skipped: {e}")
            else:
                logger.info("数据质量检查通过，无告警")
                monitor.log_execution('data_quality_check', 'success',
                                   f"score={total_score}, grade={grade}")
            _reporter.stage("dq_check", "ok")
        except Exception as e:
            logger.warning(f"数据质量巡检失败(不影响主流程): {e}")
            _reporter.stage("dq_check", "error", note=str(e)[:160])


        # === 阶段六b: 信号回测 ===
        # P1 修复: 软截止跳过 + 硬超时预算(540s) 双重保护, 杜绝 signal_backtest
        # 跑超全局 watchdog 而截断后续日报生成。
        try:
            from src.analysis.signal_backtest import run_full_backtest_pipeline
            if time.time() > _report_soft_deadline:
                logger.warning("[报告保护] 软截止已到, 跳过信号回测(非必需)，优先保证日报生成")
                _reporter.stage("backtest", "skipped", note="soft deadline protection")
            else:
                bt_result = run_with_hard_timeout(run_full_backtest_pipeline, timeout=540)
                logger.info(f"[阶段六b/6b] 信号回测完成: {bt_result['backtest_rows']} 统计行, {bt_result['confidence_rows']} 置信度行")
                _reporter.stage("backtest", "ok")
        except CollectTimeout:
            logger.warning("[报告保护] 信号回测硬超时(540s), 已跳过, 不影响日报生成")
            _reporter.stage("backtest", "timeout", note="hard timeout 540s")
        except Exception as e:
            logger.warning(f"信号回测失败(不影响主流程): {e}")
            _reporter.stage("backtest", "error", note=str(e)[:160])

        # === 打印摘要 ===
        print_summary(results, alerts, advice_summary)

        # === 阶段五: 发送通知报告 ===
        send_daily_report(results, alerts, advice_summary, news_result)

        # === P0-2: 重建单位净值账本（TWR 时间加权收益）===
        # 挂接在报告发送之后，summary 与 trade_records 此时均已就绪。
        # 异常仅记 warning，不阻断主流程（与资金流/新闻等阶段同级容错）。
        # 报告保护: 软截止已到则跳过(非必需)，优先保证日报生成。
        if time.time() > _report_soft_deadline:
            logger.info("[报告保护] 软截止已到, 跳过 NAV 重建(非必需)")
            _reporter.stage("nav_rebuild", "skipped", note="soft deadline protection")
        else:
            try:
                from src.analysis.nav_engine import rebuild_portfolio_nav
                _nav_rows = rebuild_portfolio_nav()
                logger.info(f"单位净值账本重建完成: {_nav_rows} 行")
                _reporter.stage("nav_rebuild", "ok")
            except Exception as e:
                logger.warning(f"单位净值账本重建失败(不影响主流程): {e}")
                _reporter.stage("nav_rebuild", "error", note=str(e)[:160])

        # 记录执行成功
        duration = time.time() - start_time
        monitor.log_execution(task_name, "success", "每日分析完成", duration)

        logger.info(f"任务执行成功! 耗时: {duration:.2f}秒")
        logger.info("")

        return 0

    except Exception as e:
        duration = time.time() - start_time
        logger.error(f"任务执行失败: {e}", exc_info=True)

        # P0: 显式标记本次运行失败。不能只靠阶段完整性推导 —— 失败可能发生在
        # 全部必需阶段都记录完之后(如 send_daily_report 抛错), 那样 stages 看着
        # 齐全, 兜底报告会写成 run_status="ok", 与 09-15 的"崩溃却 dq_score=100"
        # 属同一类伪装。标记后 run_report 必为 failed 且 dq_score=null。
        if _reporter is not None:
            _reporter.mark_run_failed(f"{type(e).__name__}: {e}")

        # 记录失败
        try:
            monitor = Monitor(str(DATABASE_PATH), MONITOR_CONFIG)
            monitor.log_execution(task_name, "failed", str(e), duration)

            notifier = NotificationManager(NOTIFICATION_CONFIG)
            notifier.send_alert("Daily Analysis Failed", str(e), "error")
        except Exception as e:
            logger.critical(f"Unhandled error in task {task_name}: {e}")

        return 1

    finally:
        # P1 止血: 正常/异常结束都取消看门狗，避免僵尸定时器
        cancel_watchdog()

        # === P5 可观测: 无论成功/异常, 都产出本次运行报告(可观测兜底) ===
        if _reporter is not None:
            try:
                _issues = []
                _pending = 0
                _rep_conn = None
                try:
                    _rep_conn = get_db_connection()
                    _issues = fetch_run_quality_issues(_rep_conn, _reporter.run_date)
                    _pending = count_pending_retries(_rep_conn)
                except Exception as _e:
                    logger.warning(f"[P5] 读取质量/队列数据失败: {_e}")
                finally:
                    if _rep_conn is not None:
                        try:
                            _rep_conn.close()
                        except Exception:
                            pass
                _report, _rpath = _reporter.finalize_and_write(
                    dq_issues=_issues, queue_pending=_pending,
                    reports_dir=str(PROJECT_DIR / "data" / "reports"),
                    dispatch_config=str(PROJECT_DIR / "config" / "notification.json"))
                if _rpath:
                    logger.info(f"[P5] 运行报告已生成: {_rpath} "
                                f"(run_status={_report.get('run_status')}, "
                                f"dq_score={_report.get('dq_score')}, "
                                f"alerts={len(_report.get('alerts', []))})")
            except Exception as _e:
                logger.warning(f"[P5] 报告生成失败(不影响主流程): {_e}")

        # 正常/异常路径都显式释放，避免同一进程内重复调用 main() 时自锁。
        _lock.release()


if __name__ == '__main__':
    sys.exit(main())