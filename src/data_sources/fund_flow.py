"""
资金流数据采集模块
使用 AKShare / 东方财富 datacenter-web 采集行业资金流、ETF资金流、主力资金数据。
"""

import pandas as pd
import sqlite3
from datetime import datetime, timedelta
import logging
import os
import urllib.request
import urllib.error
import json
import time
import requests as _requests

from config.settings import is_otc_fund, is_delisted
from src.utils.holiday_write_guard import check_write_date

logger = logging.getLogger(__name__)

for _proxy_key in ['http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'all_proxy', 'ALL_PROXY']:
    os.environ.pop(_proxy_key, None)

# 禁用 requests 代理。
# 使用 deepcopy 保存原始 __init__ 的完整副本，避免在共享 Python 进程中
# （如 akshare 可能也 patch Session）形成递归调用链。
import copy
_OriginalSessionInit = copy.deepcopy(_requests.Session.__init__)


def _determine_trading_date() -> str:
    """确定当前交易日日期

    在开盘前（9:30前）运行时，API返回的是前一交易日的数据，
    因此应使用前一交易日作为日期。

    🔴 2026-10-27 修正（P1#11 采集侧）：原实现是
    `days_back = 3 if 周一 else 1` + `now - timedelta(days=days_back)` —— **完全不认节假日**。
    实测反例：节后首日 2026-10-08（周四）08:00 运行时 days_back=1 ⇒ 回退到 2026-10-07，
    而 10-07 是国庆休市日，API 实际返回的是 09-30 的收盘 ⇒ 收盘数据被贴上 10-07 的日期。
    这正是 `fund_flows` 里 10-01~10-07 出现「与 09-30 逐字相同的行」的成因之一：
    **不是复制逻辑写错了，是日期算错了**，复制只是"拿到旧收盘 + 盖上休市日戳"的必然结果。

    改为调用交易日历的 `prev_trading_day`（严格早于今天），节假日自动跳过。
    日历缺表年份退化为仅周末规则（与 `is_trading_day` 同口径），此时行为等价于原实现。
    """
    from datetime import datetime
    now = datetime.now()
    current_time = now.hour * 100 + now.minute
    if current_time < 930:
        try:
            from src.utils.trading_calendar import prev_trading_day
            return prev_trading_day(now.date()).strftime('%Y-%m-%d')
        except ImportError:
            # 日历不可用 ⇒ 退回旧口径（仅周末近似），显式告警而非静默
            from datetime import timedelta
            logger.warning("[fund_flow] 交易日历不可用 ⇒ 开盘前日期回退沿用"
                           "「周一退3天、其余退1天」旧口径，节假日仍可能错位")
            days_back = 3 if now.weekday() == 0 else 1
            return (now - timedelta(days=days_back)).strftime('%Y-%m-%d')
    return now.strftime('%Y-%m-%d')


def _stamp(df: pd.DataFrame, source: str, is_estimated: bool = False, confidence: float = 1.0) -> pd.DataFrame:
    """P1-A: 为资金流 DataFrame 打可信度标签。

    Args:
        source: 数据源标识 (em_push2his / em_spot / ths / ths_agg / ths_decomp / em_hsgt / kline_est)
        is_estimated: True=估算/反推(非交易所直采); False=真实采集
        confidence: 0~1 置信度, 真实源=1.0, 估算源按精度递减
    """
    if df is None or df.empty:
        return df
    df = df.copy()
    df['source'] = source
    df['is_estimated'] = 1 if is_estimated else 0
    df['confidence'] = float(confidence)
    return df



def _NoProxySessionInit(self, *args, **kwargs):
    _OriginalSessionInit(self, *args, **kwargs)
    self.trust_env = False

_requests.Session.__init__ = _NoProxySessionInit

from src.utils.database import get_db_connection

def _urllib_get_json(url, retries=3, delay=1.0):
    """urllib 直连取 JSON（ProxyHandler({}) 显式绕过系统代理）。

    改动前必读的两个历史坑：

    1. 本函数曾把 except 写成 ``sqlite3.OperationalError``——HTTP 请求永远
       不会抛 SQLite 异常，于是 ``URLError`` / ``RemoteDisconnected`` /
       JSON 解析错误全部漏网：重试形同虚设，异常直接上抛，调用方只看到
       「push2his 不可用」并降级，而实际只是抖了一下连接。
       （系 de6b312 / 61976ba 两轮 "fine-grained exception handling"
       重构误收窄所致，网络异常谱系不可写成 DB 异常。）

    2. 东方财富 push2his 对**直连**同样会间歇性 ``RemoteDisconnected``
       （2026-09-15 实测：单次失败率约 20~40%，与代理无关，绕代理也一样）。
       因此重试不是可选项而是刚需——单次失败就判定「源不可用」会把一个
       可用源永久误降级。
    """
    proxy_handler = urllib.request.ProxyHandler({})
    opener = urllib.request.build_opener(proxy_handler)
    last_err = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            resp = opener.open(req, timeout=15)
            return json.loads(resp.read().decode("utf-8"))
        except (urllib.error.URLError, urllib.error.HTTPError, OSError, ValueError) as e:
            # URLError/HTTPError 均为 OSError 子类，显式写出只为可读性
            last_err = e
            if attempt < retries - 1:
                time.sleep(delay)
    logger.warning(f"urllib GET failed (已重试{retries}次) {url}: {last_err}")
    return None

def fetch_sector_fund_flow(date_str=None) -> pd.DataFrame:
    """获取申万二级行业资金流（同花顺 stock_fund_flow_industry，symbol='即时'）。

    🔴 根因存档（2026-10-30 审计 P1-4）：该源自 2026-10-15 起**网络层断连**——
    采集进程内实测 `ConnectionError('Connection aborted.', ConnectionResetError(10054,
    '远程主机强迫关闭了一个现有的连接'))`（直连被同花顺重置；经系统代理则返回错误页，
    akshare 解析时抛 `AttributeError: 'NoneType' object has no attribute 'text'`）。
    两种形态都**不是** ValueError ⇒ 原 `except ValueError` 全部漏防：
    AttributeError/ConnectionError 会上抛穿透 run_stage_fund_flow 的内层 try
    （只捕 sqlite3.OperationalError）与外层 try（同），**整个资金流阶段被一只死源拖垮**
    （同阶段后续的 ETF 资金流/主力资金/北向全部不执行）。
    处置（本次落地）：宽捕获 + error 级日志（含异常类型，便于区分断连 vs 解析失败），
    返回空 DataFrame 由调用方按「无数据返回」降级；报告侧（gen_combo_report 1.4）已按
    sector 类别真实数据日显式标注断采，读者不会把 10-15 的合计误读为当日值。
    恢复路径（已于 2026-12-01 落地「方案 E1」，见本文件 172-181 行）：
      东财行业板块（BK 码）push2his fflow daykline 已接入 fetch_sector_fund_flow_em /
      collect_sector_fund_flow_em，写入 name='证券Ⅱ'、source='em_bk_push2his'，
      与 neodata 补数口径同日 32/32 同号（|diff| 均值 0.12 亿）。
      纪律：只补数据、不切主线信号；切 primary（E2）待连续 ≥5 交易日稳定供给后另行拍板。
    口径澄清（2026-12-09 系统全面检查）：本函数断连**不等于 sector_fund_flow 表断采**。
      该表由投研工作区 research/sector_rotation/history.json 同步链路持续供数
      （实测至 2026-12-08，2026-10-15 之后 37 个交易日、1147 行、每日 31 行业）。
      两者是不同数据链路，勿把「某采集函数返回空」误记为「数据表出现缺口」。
    """
    try:
        import akshare as ak
        df = ak.stock_fund_flow_industry(symbol='即时')
        if df is None or df.empty:
            return pd.DataFrame()
        col_map = {
            '序号': 'code', '行业': 'name', '行业-涨跌幅': 'change_pct',
            '净额': 'net_inflow', '流入资金': 'buy_amount', '流出资金': 'sell_amount',
        }
        df = df.rename(columns=col_map)
        # 同花顺原始单位为亿元，数据库约定统一为元 → ×1e8
        for _col in ['net_inflow', 'buy_amount', 'sell_amount']:
            if _col in df.columns:
                df[_col] = df[_col].apply(lambda v: float(v) * 1e8 if pd.notna(v) else None)
        df['category'] = 'sector'
        df['date'] = date_str or _determine_trading_date()
        keep_cols = ['date', 'code', 'name', 'change_pct', 'net_inflow', 'buy_amount', 'sell_amount', 'category']
        df = df[[c for c in keep_cols if c in df.columns]]
        return _stamp(df, 'ths', is_estimated=False, confidence=1.0)
    except Exception as e:
        # 宽捕获：同花顺源断连的两种形态（ConnectionReset / 代理错误页致 AttributeError）
        # 都不是 ValueError；漏捕会上抛并拖垮整个资金流阶段（见 docstring）。
        logger.error(
            "获取行业资金流失败（同花顺源 %s: %s）——该源自 2026-10-15 起断采，"
            "返回空由调用方降级；fund_flows sector 类数据日将停留在断采日，"
            "报告侧已按分口径数据日标注，不会把陈旧合计当当日值",
            type(e).__name__, str(e)[:200])
    return pd.DataFrame()


# ============================================================================
# 东财板块资金流（BK 码，方案 E1 · 2026-12-01 落地）
# ============================================================================
# 背景：ths 行业资金流自 2026-10-15 断采（见 fetch_sector_fund_flow docstring），
# 调研（docs/证券资金流数据解决方案_东财primary调研_2026-12-01.md）实测东财
# push2his fflow daykline 按 BK 码可取板块级历史主力资金流，且与 neodata 补数
# 口径同日 32/32 同号、|diff| 均值 0.12 亿（数值等价，可直接锚定）。
# 纪律（E1 边界）：只补数据、**不切主线信号**——主线 P0-1 决策信号读 name='证券'
# 且显式排除 westock_mcp/neodata_mcp 补数源；本函数写入 name='证券Ⅱ'
# source='em_bk_push2his'，不落入 name='证券' ⇒ 天然不进主线判据。
# 切 primary（E2）待「连续 ≥5 交易日稳定供给 + 同日 |diff|<1 亿」触发后用户拍板。

# 申万二级名 → 东财 BK 码（东财接口返回的板块名本身即「证券Ⅱ」，与 neodata 同名）。
# 后续扩全量 124 板块映射属独立子任务（方案 E 落地清单步骤 7）。
EM_SECTOR_BK_MAP = {'证券Ⅱ': 'BK0473'}

EM_SECTOR_FLOW_SOURCE = 'em_bk_push2his'

# 东财 fflow daykline 字段（fields2=f51,f52,f53,f54,f55，实测 2026-12-01 BK0473）：
#   f51=日期, f52=主力净流入, f53=小单净流入, f54=中单净流入, f55=大单净流入（单位：元）
#   超大单净流入可导出：主力 = 大单 + 超大单（超大单 = f52 - f55）。
#   自洽恒等式：主力 + 小单 + 中单 ≈ 0（每笔成交有买必有卖，四类净流入合计为零；
#   实测 4 个样本日误差 ≤ 0.01 亿，源于上游字段精度舍入）——解析时用该恒等式
#   防字段顺序/语义漂移，违反者显式丢弃并告警（要么显式标记、要么显式拒绝）。
_EM_DAYKLINE_FIELDS2 = 'f51,f52,f53,f54,f55'
_EM_FLOW_IDENTITY_TOL = 5e6  # 元（0.05 亿），覆盖上游舍入误差实测上限 0.01 亿


def parse_em_fflow_daykline(klines, name, code):
    """解析东财 fflow daykline klines 行列表 → 资金流 DataFrame（纯函数，可 CI 单测）。

    每行形如 '2026-11-30,210731008.0,-247683072.0,36952320.0,216713216.0'。
    返回列：date/code/name/change_pct(恒缺)/net_inflow/small/medium/large/super_large/
    buy_amount/sell_amount(该端点不提供，恒 None)/category。单位统一为元。
    违反自洽恒等式或字段数不对的行：丢弃并记 warning（不许静默写坏行）。
    """
    rows, dropped = [], []
    for raw in klines or []:
        parts = str(raw).split(',')
        if len(parts) != 5:
            dropped.append((raw, 'field_count=%d' % len(parts)))
            continue
        try:
            main, small, medium, large = (float(x) for x in parts[1:])
            date = parts[0]
        except ValueError:
            dropped.append((raw, 'non_numeric'))
            continue
        super_large = main - large
        resid = main + small + medium  # 应 ≈ 0（= small+medium+large+super_large）
        if abs(resid) > _EM_FLOW_IDENTITY_TOL:
            dropped.append((raw, 'identity_residual=%.0f' % resid))
            continue
        rows.append({
            'date': date, 'code': code, 'name': name, 'category': 'sector',
            'net_inflow': main,
            'small_inflow': small, 'medium_inflow': medium,
            'large_inflow': large, 'super_large_inflow': super_large,
            'buy_amount': None, 'sell_amount': None,
        })
    for raw, why in dropped:
        logger.warning("[em_bk] 丢弃异常 daykline 行（%s）: %s", why, str(raw)[:120])
    df = pd.DataFrame(rows, columns=[
        'date', 'code', 'name', 'category', 'net_inflow',
        'small_inflow', 'medium_inflow', 'large_inflow', 'super_large_inflow',
        'buy_amount', 'sell_amount'])
    if not df.empty:
        df = df.drop_duplicates(subset=['date'], keep='last').sort_values('date')
    return df


def fetch_sector_fund_flow_em(sector_map=None, lmt=40, now_fn=None):
    """东财板块资金流（BK 码 push2his fflow daykline）——方案 E1 采集层。

    对 EM_SECTOR_BK_MAP 中每个板块取近 lmt 个交易日的主力资金流历史序列。
    复用 _urllib_get_json（3 次重试，东财 RemoteDisconnected 单次失败率 20~40%，
    重试是刚需——见该函数 docstring）。纯 urllib 直连，不依赖 MCP。

    盘中守卫：klines 最后一行在盘中是**累计未收盘值**，15:05 前丢弃当日行
    （15:30 主分析运行时为收盘终值，不受影响）。历史行不受墙钟影响。

    返回 stamp 过的 DataFrame（source=em_bk_push2his / is_estimated=0 / confidence=1.0）。
    """
    sector_map = dict(EM_SECTOR_BK_MAP) if sector_map is None else dict(sector_map)
    now_fn = now_fn or datetime.now
    frames = []
    for name, bk in sector_map.items():
        url = ('https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get'
               '?lmt=%d&klt=101&secid=90.%s&fields1=f1,f2,f3,f7&fields2=%s'
               '&ut=b2884a393a59ad64002292a3e90d46a5&_=%d'
               % (lmt, bk, _EM_DAYKLINE_FIELDS2, int(time.time() * 1000)))
        try:
            data = _urllib_get_json(url)
        except Exception as e:
            logger.error("[em_bk] %s(%s) daykline 采集失败（重试耗尽）: %s: %s",
                         name, bk, type(e).__name__, str(e)[:160])
            continue
        klines = ((data or {}).get('data') or {}).get('klines') if data else None
        df = parse_em_fflow_daykline(klines, name=name, code=bk)
        if df.empty:
            logger.warning("[em_bk] %s(%s) 无可用行（接口空/全行被守卫丢弃）", name, bk)
            continue
        # 盘中守卫：丢弃当日未收盘行
        today = now_fn().strftime('%Y-%m-%d')
        if now_fn().hour * 100 + now_fn().minute < 1505 and today in set(df['date']):
            logger.warning("[em_bk] %s 盘中(<15:05)丢弃当日未收盘行 %s", name, today)
            df = df[df['date'] != today]
            if df.empty:
                continue
        frames.append(df)
    if not frames:
        return pd.DataFrame()
    out = pd.concat(frames, ignore_index=True)
    return _stamp(out, EM_SECTOR_FLOW_SOURCE, is_estimated=False, confidence=1.0)


def collect_sector_fund_flow_em(conn, sector_map=None, lmt=40, now_fn=None):
    """采集 + 缺口回填（幂等）：仅写 (category='sector', name) 尚无任何 source 行的日期。

    纪律：
      - 不 DELETE、不覆盖既有行：同日已有 neodata_mcp/westock_mcp/ths 任一行 ⇒ 跳过
        （10-16~11-30 已由补数填满 ⇒ 本次实测全部跳过，双源并存零冲突）；
      - 非交易日行由 save_fund_flows 的休市守卫兜底拦截（check_write_date）；
      - 返回实写行数（0 = 无缺口或采集失败，调用方按日志区分）。
    """
    df = fetch_sector_fund_flow_em(sector_map=sector_map, lmt=lmt, now_fn=now_fn)
    if df.empty:
        return 0
    cur = conn.cursor()
    kept = []
    for name, grp in df.groupby('name'):
        existing = {r[0] for r in cur.execute(
            "SELECT date FROM fund_flows WHERE category='sector' AND name=?", (name,))}
        missing = grp[~grp['date'].isin(existing)]
        if len(missing) < len(grp):
            logger.info("[em_bk] %s: %d 日已存在(任何 source)跳过, %d 日缺口待写",
                        name, len(grp) - len(missing), len(missing))
        if not missing.empty:
            kept.append(missing)
    if not kept:
        return 0
    todo = pd.concat(kept, ignore_index=True)
    return save_fund_flows(conn, todo)


def _etf_market(code: str) -> str:
    """ETF 代码 -> 东财 push2his 市场前缀（'sh'/'sz'，akshare stock_individual_fund_flow 用）。

    规则：沪市 ETF 全部以 '5' 开头（510/511/512/515/516/561/563/588）；
    深市 ETF 以 '159' 开头。⚠️ 历史教训（2026-11-30 定位）：旧实现写成
    `startswith('5') or startswith('15') ...`，'15' 前缀把深市 159 系误判为沪市
    （secid 1.159xxx 不存在）⇒ 东财恒返空 ⇒ 深市 10 只 ETF 资金流历史上
    没有一行 em_push2his（330+ 行全历史无 em 来源），长期依赖 neodata_mcp 人工补数。
    修复后与同文件 367/455 行的 kline 通道口径一致（'1' 开头 = 深市）。
    """
    return "sh" if code.startswith('5') else "sz"


def fetch_etf_fund_flow(code: str, name: str = '', retries=3, delay=0.8) -> pd.DataFrame:
    """获取单只ETF的资金流数据（东方财富push2his接口）。

    防御性设计：
    - akshare 内部使用 requests.get 调用 push2his API，可能抛出
      ProxyError / ConnectionError，或返回的 JSON 中 data 字段为 None。
    - **重试是刚需**：push2his 对本机直连也会间歇性 RemoteDisconnected
      （实测单次失败率 20~40%）。改动前本函数无重试，34 只逐只采集时几乎必然
      触发连续失败阈值 → 「跳过剩余 N 只」→ ETF 资金流整天落 0 行。
      现与 _urllib_get_json 保持同样的重试语义。

    返回空 DataFrame 表示失败（调用方按失败计数，不抛异常）。
    """
    # 治本：场外基金/已清仓标的不得进入 ETF 资金流表（category='etf'）。
    # 001323/002152 为开放式混合基金，2026-09-25 清理其误标污染并加此拦截。
    if is_otc_fund(code) or is_delisted(code):
        return pd.DataFrame()
    market = _etf_market(code)
    last_err = None
    for attempt in range(retries):
        try:
            import akshare as ak
            df = ak.stock_individual_fund_flow(stock=code, market=market)
            # 空值检查：API 返回的 JSON 中 data 字段可能为 None。
            # 注意「空返回」不能立即放弃——实测 push2his 掐断连接时 akshare
            # 有时不抛异常而是直接返回空表，若这里 return 就等于绕过重试。
            if df is None or (hasattr(df, 'empty') and df.empty):
                last_err = 'empty response'
                if attempt < retries - 1:
                    time.sleep(delay * (2 ** attempt))
                    continue
                logger.debug(f"ETF {code} 资金流: API 连续{retries}次返回空, 放弃")
                return pd.DataFrame()
            # 正常数据
            df = df.rename(columns={
                '日期': 'date', '收盘价': 'close', '涨跌幅': 'change_pct',
                '主力净流入-净额': 'net_inflow', '主力净流入-净占比': 'net_inflow_pct',
                '超大单净流入-净额': 'super_large_inflow', '大单净流入-净额': 'large_inflow',
                '中单净流入-净额': 'medium_inflow', '小单净流入-净额': 'small_inflow',
            })
            df['code'] = code
            df['name'] = name
            df['category'] = 'etf'
            keep_cols = ['date', 'code', 'name', 'close', 'change_pct', 'net_inflow', 'net_inflow_pct', 'super_large_inflow', 'large_inflow', 'medium_inflow', 'small_inflow', 'category']
            df = df[[c for c in keep_cols if c in df.columns]]
            return _stamp(df, 'em_push2his', is_estimated=False, confidence=1.0)
        except (ConnectionError, OSError) as e:
            # 网络层：连接被掐断 —— 可重试
            last_err = e
            if attempt < retries - 1:
                time.sleep(delay * (2 ** attempt))
                continue
            # 重试耗尽后降级为 DEBUG 避免日志轰炸
            logger.debug(f"ETF {code} 资金流: 网络错误({type(e).__name__}), "
                         f"已重试{retries}次仍失败, 将由回填机制补充")
        except (TypeError, KeyError, ValueError, IndexError) as e:
            # 响应结构异常：push2his 被阻尼时并不总是断连，更多时候回一个
            # data=None 的 JSON，akshare 解包时抛
            # 'NoneType' object is not subscriptable —— 这同样是可重试的抖动，
            # 不能当成"该标的没数据"直接放弃。
            last_err = e
            if attempt < retries - 1:
                time.sleep(delay * (2 ** attempt))
                continue
            logger.debug(f"ETF {code} 资金流: 响应结构异常({type(e).__name__}), "
                         f"已重试{retries}次仍失败")
        except Exception as e:
            logger.warning(f"获取ETF {code} 资金流失败: {e}")
            return pd.DataFrame()
    return pd.DataFrame()

def fetch_main_fund_flow(days: int = 120, date_str: str = None) -> pd.DataFrame:
    """获取A股大盘主力资金净流入数据。
    方案A: push2his urllib 直连（完整数据，含超大单/大单/中单/小单细分）
    方案B: 同花顺行业资金流聚合（仅当日快照，无细分，作为 fallback）

    Args:
        days: 方案A 返回的历史天数上限
        date_str: 回填模式下的目标日期 YYYY-MM-DD。仅作用于方案B——
            方案A 由 push2his 返回真实历史日期序列，不可覆盖。
            为 None 时沿用 _determine_trading_date()，普通每日运行行为不变。
    """
    # --- 方案A: push2his ---
    try:
        url = (
            "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get"
            "?lmt=0&klt=101&secid=1.000001&secid2=0.399001"
            "&fields1=f1,f2,f3,f7&fields2=f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61,f62,f63,f64,f65"
            f"&ut=b2884a393a59ad64002292a3e90d46a5&_={int(time.time()*1000)}"
        )
        data = _urllib_get_json(url)
        if data and data.get("data", {}).get("klines"):
            klines = data["data"]["klines"]
            df = pd.DataFrame([item.split(",") for item in klines])
            df.columns = [
                "date", "main_net", "small_net", "medium_net",
                "large_net", "super_large_net", "main_pct",
                "small_pct", "medium_pct", "large_pct",
                "super_large_pct", "_sh", "_shc", "_sz", "_szc",
            ]
            for col in df.columns[1:]:
                df[col] = pd.to_numeric(df[col], errors="coerce")
            df = df.rename(columns={
                'main_net': 'net_inflow', 'main_pct': 'net_inflow_pct',
                'super_large_net': 'super_large_inflow', 'super_large_pct': 'super_large_pct',
                'large_net': 'large_inflow', 'large_pct': 'large_pct',
                'medium_net': 'medium_inflow', 'medium_pct': 'medium_pct',
                'small_net': 'small_inflow', 'small_pct': 'small_pct',
            })
            df['code'] = 'main_fund'
            df['name'] = '主力资金'
            df['category'] = 'main_fund'
            keep = ['date','code','name','net_inflow','net_inflow_pct',
                     'super_large_inflow','super_large_pct','large_inflow','large_pct',
                     'medium_inflow','medium_pct','small_inflow','small_pct','category']
            df = df[[c for c in keep if c in df.columns]]
            df = df.dropna(subset=['net_inflow']).sort_values('date').tail(days).reset_index(drop=True)
            logger.info(f"主力资金(push2his): {len(df)} 条")
            return _stamp(df, 'em_push2his', is_estimated=False, confidence=1.0)
    except Exception as e:
        logger.debug(f"push2his 方案失败: {e}")

    # --- 方案B: 同花顺行业资金流聚合 ---
    logger.info("push2his 不可用, 回退到同花顺行业资金流聚合")
    try:
        import akshare as ak
        df = ak.stock_fund_flow_industry(symbol='即时')
    except Exception as e:
        # 宽捕获（2026-10-30 审计 P1-4）：同花顺源断连形态为 ConnectionReset /
        # 代理错误页致 AttributeError，均非 requests.RequestException；原窄捕获会
        # 上抛拖垮整个资金流阶段。
        logger.warning(f"同花顺也失败（{type(e).__name__}: {str(e)[:160]}）——"
                       f"该源自 2026-10-15 起断采，主资金代理值将由报告侧标注真实数据日")
        return pd.DataFrame()
    if df is None or df.empty:
        return pd.DataFrame()
    # 同花顺原始单位为亿元，数据库约定统一为元 -> x1e8
    tb = pd.to_numeric(df.get('流入资金',0), errors='coerce').sum() * 1e8
    ts = pd.to_numeric(df.get('流出资金',0), errors='coerce').sum() * 1e8
    tn = pd.to_numeric(df.get('净额',0), errors='coerce').sum() * 1e8
    np_ = round(tn/tb*100,2) if tb > 0 else 0.0
    today = date_str or _determine_trading_date()
    result = pd.DataFrame([{
        'date': today, 'code': 'main_fund', 'name': '主力资金',
        'net_inflow': round(tn,2), 'net_inflow_pct': np_,
        'buy_amount': round(tb,2), 'sell_amount': round(ts,2),
        'super_large_inflow': 0.0, 'super_large_pct': 0.0,
        'large_inflow': 0.0, 'large_pct': 0.0,
        'medium_inflow': 0.0, 'medium_pct': 0.0,
        'small_inflow': round(-tn,2), 'small_pct': 0.0,
        'category': 'main_fund',
    }])
    logger.info(f"主力资金(同花顺聚合): date={today}, 净流入={tn/1e8:.2f}亿 -> {tn:.0f}元")
    return _stamp(result, 'ths_agg', is_estimated=True, confidence=0.4)


def fetch_north_flow(days: int = 60) -> pd.DataFrame:
    """获取北向资金（2024-08-19起停更，保留以备恢复）。"""
    all_dfs = []
    for symbol in ["沪股通", "深股通"]:
        try:
            import akshare as ak
            df = ak.stock_hsgt_hist_em(symbol=symbol)
            if df is not None and not df.empty:
                df = df.rename(columns={'日期': 'date', '当日成交净买额': 'net_inflow', '买入成交额': 'buy_amount', '卖出成交额': 'sell_amount'})
                df['code'] = 'north'; df['name'] = '北向资金'; df['category'] = 'north'
                keep_cols = ['date', 'code', 'name', 'net_inflow', 'buy_amount', 'sell_amount', 'category']
                df = df[[c for c in keep_cols if c in df.columns]]
                all_dfs.append(df)
        except _requests.RequestException as e:
            logger.warning(f"获取{symbol}数据失败: {e}")
    if not all_dfs:
        return pd.DataFrame()
    combined = pd.concat(all_dfs, ignore_index=True)
    agg = combined.groupby('date').agg({'code': 'first', 'name': 'first', 'net_inflow': 'sum', 'buy_amount': 'sum', 'sell_amount': 'sum', 'category': 'first'}).reset_index()
    agg = agg.dropna(subset=['net_inflow', 'buy_amount', 'sell_amount'], how='all')
    agg = agg.sort_values('date').tail(days).reset_index(drop=True)
    return _stamp(agg, 'em_hsgt', is_estimated=False, confidence=1.0)

def backfill_etf_fund_flow_from_kline(
    conn, etf_map, target_days=120, estimate_ratio=0.15,
) -> dict:
    """ETF资金流历史回填。数据源: 腾讯日K线 > 新浪日K线。"""
    import urllib.request
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    from datetime import datetime, timedelta
    stats = {}
    for code, name in etf_map.items():
        try:
            existing_dates = set(
                r[0] for r in conn.execute(
                    "SELECT DISTINCT date FROM fund_flows WHERE code=? AND category='etf'", (code,)
                ).fetchall()
            )
            if len(existing_dates) >= target_days:
                stats[code] = 0
                continue
            market = "sz" if code.startswith("1") else "sh"
            end_dt = datetime.now()
            start_dt = end_dt - timedelta(days=target_days + 60)
            rows, source = [], ""
            # 数据源1: 腾讯日K线
            try:
                url = (f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
                       f"?param={market}{code},day,{start_dt.strftime('%Y-%m-%d')},"
                       f"{end_dt.strftime('%Y-%m-%d')},200,qfq")
                req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
                resp = opener.open(req, timeout=15)
                data = json.loads(resp.read().decode("utf-8"))
                klines = data.get("data", {}).get(f"{market}{code}", {}).get("qfqday", [])
                if klines:
                    source = "tencent"
                    for k in reversed(klines):
                        dv = str(k[0])
                        if dv in existing_dates:
                            continue
                        op_, cp_ = float(k[1]), float(k[2])
                        vol = float(k[5])
                        to_ = (op_ + cp_) / 2 * vol * 100
                        chg = (cp_ - op_) / op_ * 100 if op_ > 0 else 0.0
                        ni = to_ * chg * estimate_ratio / 100
                        rows.append({'date': dv, 'code': code, 'name': name,
                                     'net_inflow': round(ni, 2),
                                     'buy_amount': round(to_ / 2, 2),
                                     'sell_amount': round(to_ / 2, 2),
                                     'category': 'etf'})
            except (ValueError, KeyError, IndexError):  # 基金数据解析异常，跳过该条
                pass
            # 数据源2: 新浪日K线(fallback)
            if not rows:
                try:
                    url = (f"https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                           f"CN_MarketData.getKLineData?symbol={market}{code}"
                           f"&scale=240&ma=no&datalen=200")
                    req = urllib.request.Request(url, headers={
                        "User-Agent": "Mozilla/5.0",
                        "Referer": "https://finance.sina.com.cn"})
                    resp = opener.open(req, timeout=15)
                    klines = json.loads(resp.read().decode("utf-8"))
                    if klines:
                        source = "sina"
                        for k in klines:
                            dv = str(k["day"])
                            if dv in existing_dates:
                                continue
                            op_, cp_ = float(k["open"]), float(k["close"])
                            vol = float(k["volume"])
                            to_ = cp_ * vol
                            chg = (cp_ - op_) / op_ * 100 if op_ > 0 else 0.0
                            ni = to_ * chg * estimate_ratio / 100
                            rows.append({'date': dv, 'code': code, 'name': name,
                                         'net_inflow': round(ni, 2),
                                         'buy_amount': round(to_ / 2, 2),
                                         'sell_amount': round(to_ / 2, 2),
                                         'category': 'etf'})
                except (ValueError, KeyError, IndexError):  # 新浪日K线数据解析异常，跳过
                    pass
            if rows:
                _df = _stamp(pd.DataFrame(rows), 'kline_est', is_estimated=True, confidence=0.3)
                n = save_fund_flows(conn, _df)
                stats[code] = n
                logger.info(f"  ETF回填 {code} {name}: {n}天({source})")
            else:
                stats[code] = 0
        except (sqlite3.OperationalError, sqlite3.IntegrityError) as e:
            logger.warning(f"  ETF回填 {code} 失败: {e}")
            stats[code] = -1
    return stats



def estimate_etf_fund_flow_one(code: str, date_str: str) -> dict:
    """从腾讯/新浪日K线估算单只ETF当日资金流(降级用, 精度有限)。

    降级链路: 与 ETF spot 同理 —— EM(fund_etf_spot_em) 缺漏的持仓ETF
    (如债券ETF 511380) 无法取得真实主力净流入, 退而用当日成交额×涨跌幅
    ×经验系数(0.15)估算净额。仅用于"至少有点数据"的降级, 不替代真实源。

    Returns:
        {'date','code','name','net_inflow','buy_amount','sell_amount','category'}
        或 None(双源均失败)
    """
    import urllib.request
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        market = "sz" if code.startswith("1") else "sh"
        end_dt = datetime.now()
        start_dt = end_dt - timedelta(days=10)
        est_ratio = 0.15

        # 数据源1: 腾讯日K线
        try:
            url = (f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
                   f"?param={market}{code},day,{start_dt.strftime('%Y-%m-%d')},"
                   f"{end_dt.strftime('%Y-%m-%d')},20,qfq")
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            resp = opener.open(req, timeout=15)
            data = json.loads(resp.read().decode("utf-8"))
            klines = data.get("data", {}).get(f"{market}{code}", {}).get("qfqday", [])
            if klines:
                k = klines[-1]
                op_, cp_ = float(k[1]), float(k[2])
                vol = float(k[5])
                to_ = (op_ + cp_) / 2 * vol * 100
                chg = (cp_ - op_) / op_ * 100 if op_ > 0 else 0.0
                ni = to_ * chg * est_ratio / 100
                return {
                    'date': date_str, 'code': code, 'name': '',
                    'net_inflow': round(ni, 2),
                    'buy_amount': round(to_ / 2, 2),
                    'sell_amount': round(to_ / 2, 2),
                    'category': 'etf',
                    'source': 'kline_est', 'is_estimated': 1, 'confidence': 0.3,
                }
        except (ValueError, KeyError, IndexError, OSError, json.JSONDecodeError):
            pass

        # 数据源2: 新浪日K线
        try:
            url = (f"https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
                   f"CN_MarketData.getKLineData?symbol={market}{code}"
                   f"&scale=240&ma=no&datalen=20")
            req = urllib.request.Request(url, headers={
                "User-Agent": "Mozilla/5.0",
                "Referer": "https://finance.sina.com.cn"})
            resp = opener.open(req, timeout=15)
            klines = json.loads(resp.read().decode("utf-8"))
            if klines:
                k = klines[-1]
                op_, cp_ = float(k["open"]), float(k["close"])
                vol = float(k["volume"])
                to_ = cp_ * vol
                chg = (cp_ - op_) / op_ * 100 if op_ > 0 else 0.0
                ni = to_ * chg * est_ratio / 100
                return {
                    'date': date_str, 'code': code, 'name': '',
                    'net_inflow': round(ni, 2),
                    'buy_amount': round(to_ / 2, 2),
                    'sell_amount': round(to_ / 2, 2),
                    'category': 'etf',
                    'source': 'kline_est', 'is_estimated': 1, 'confidence': 0.3,
                }
        except (ValueError, KeyError, IndexError, OSError, json.JSONDecodeError):
            pass
    except Exception as e:
        logger.debug(f"ETF {code} 资金流K线估算失败: {e}")
    return None


def _ensure_fund_flows_columns(conn: sqlite3.Connection):
    """P1-A: 存量库迁移——补齐 source/is_estimated/confidence 三列（幂等）。

    新库由 db_schema.py 的 CREATE TABLE 直接建好；旧库需 ALTER 补齐。
    列已存在时 ALTER 抛 OperationalError，忽略即可。
    """
    try:
        cols = {r[1] for r in conn.execute("PRAGMA table_info(fund_flows)").fetchall()}
    except sqlite3.OperationalError:
        return
    for col, ddl in [("source", "TEXT"), ("is_estimated", "BOOLEAN DEFAULT 0"), ("confidence", "REAL")]:
        if col not in cols:
            try:
                conn.execute(f"ALTER TABLE fund_flows ADD COLUMN {col} {ddl}")
            except sqlite3.OperationalError:
                pass


def save_fund_flows(conn: sqlite3.Connection, df: pd.DataFrame):
    """保存资金流数据到数据库（upsert），支持扩展列。

    P1-A: 每条记录可携带 source/is_estimated/confidence 可信度标签。
    缺省约定：is_estimated=0（真实），confidence=1.0（完全可信）。

    ------------------------------------------------------------------------
    #130 上游守卫：**指标全空的行既不 INSERT 也不 UPDATE**
    ------------------------------------------------------------------------
    事故（2026-09-16 / 09-17，同一缺陷第二次发生）：
      `portfolio_snapshots` 之外，`fund_flows` 里 09-16 的 20 行（category='etf'，
      id 30796–30815）**12 个指标列全部 NULL**，却仍带着 `source=em_spot /
      is_estimated=0 / confidence=1.0` —— 元数据在宣称"这是完全可信的真值"，
      而值已被清零。
      机制：本函数的 UPDATE 分支原先**无条件覆盖** `net_inflow/buy_amount/
      sell_amount` 与各扩展列，df 为 NaN 时 `_float()` 得到 None 就直接写进去
      ⇒ 用 NULL 把 18:02 还是好的真值原地清零；而且 UPDATE **不刷新
      `created_at`**（见下方 `for mc in meta_cols` 循环：只对显式带标签的批次
      覆盖三个标签列），所以这次
      清零在时间戳上完全看不见。任何按 `confidence` 加权的下游都会把空行当真值。

    本守卫的三条判据：
      1. **拒绝空行**：一行里所有指标列都是空 ⇒ 该行没有任何信息量，直接跳过，
         并落一条 error 级告警（项目准则：要么显式标记、要么显式拒绝，不许静默）；
      2. **不得用 NULL 覆盖非 NULL**：UPDATE 的 SET 列表只纳入**非空**的新值，
         既有真值不会被一个部分为空的 payload 抹掉；
      3. **拒绝关键列为空的 INSERT**：判据 1 只挡「**payload 里给出的**指标列全空」。
         ⚠️ 精确说法是「给出的」，**不是**「12 个指标列全空」：判据 1 用的
         `metric_names` 只收 `row.index` 里**存在**的列，故一份只带
         `{"net_inflow": NaN}` 的 payload 与一份 12 列全 NaN 的 payload
         落到**同一条**「给出的列全为空」路径（行为一致，故无需为前者另写判据）。
         而当 `net_inflow` 为空、`buy_amount` 等**别的列有值**时，判据 1 放行，于是
         仍会落一行 `net_inflow IS NULL` + 缺省 `confidence=1.0` 的「自称完全可信
         的空值行」—— 与 09-16 那次**同型**，只是靠读取端的 NULL 过滤兜住。
         （实测于 `#135`，见 `audit/_v130_verdict.md` §3.1；「给出 vs 全列」这层语义差
         由 `verify-p1-batch` 在 09-17 指出并已按精确说法更正。）
         故 INSERT 分支对 `net_inflow is None` 也**拒绝**并落同一条 error 告警。
         🔴 **本 docstring 刻意「不写行号、也不复制代码原文」**，两个理由都是实测的：
           (a) 行号会漂：同一段在本轮内漂了两次（`:544`→`:549`→`:554`），且漂移
               **正是本 docstring 自己的增删造成的** ⇒ 引用自己所在文件时，裸行号必然过期；
           (b) **复制原文会造成「自指空锚」**：一旦这里照抄了那几行代码，`grep` 那句原文
               就会命中**两处**（本引文 + 真实代码），读者可能**停在引文上**。
               实测过一次：连"用哪条注释做唯一锚点"这种写法，也会因为把该注释抄进本
               docstring 而**自己把自己变成不唯一**（3 处命中）。
         ⇒ **要读实现，请直接看本函数体**（`metric_names` 的构造是唯一的那一处）。
         ⚠️ 本判据只作用于 INSERT：已有行的部分为空仍走判据 2（保留真值），
         不能把「部分更新」也一并拒绝。
         ⚠️ 代价（已知并接受）：源端若真的只给 buy/sell 而不给 net_inflow，
         这条记录会被整体拒绝而不是留一行半空的。取舍理由：`net_inflow` 是
         该表**唯一被下游直接消费**的列，为它留一行"看起来可信的空值"风险更大。
    """
    if df.empty:
        return 0
    for col in ['date', 'category']:
        if col not in df.columns:
            return 0

    # ------------------------------------------------------------------
    # P1#11 采集侧：非交易日行拒绝写入（2026-10-27）
    # ------------------------------------------------------------------
    # 实测污染（不是"多写了空行"）：2026-10-01~10-07 国庆 6 个非交易日，本表每日写入
    # 90 行，且与 09-30 的 90 行**逐字相同**（含 net_inflow 数值）——等于把前一交易日
    # 的资金流向伪装成新交易日的数据。下游「较上一交易日」「连续净流入天数」「主力资金
    # 趋势」都会把这段复制当成真实变化。
    #
    # 🔴 判据按**行内 date 列**而不是运行当天：本函数也被历史回填调用
    # （`backfill_sector_fund_flow` 写 2026-07 的历史日期），按运行日会把合法回填全部
    # 误杀。按行内日期则"写历史交易日"照过、"写节假日"被拦。
    # 整列日期先去重再判，避免 90 行触发 90 次日历查询。
    _drop_dates = []
    try:
        _all_dates = list(df['date'].astype(str).str.slice(0, 10).unique())
        _keep_dates = []
        for _d in _all_dates:
            _allow, _st, _rs = check_write_date(_d, table='fund_flows')
            (_keep_dates if _allow else _drop_dates).append(_d)
        if _drop_dates:
            _n_before = len(df)
            df = df[df['date'].astype(str).str.slice(0, 10).isin(_keep_dates)]
            logger.warning(
                "[休市守卫:fund_flows] 剔除非交易日 %s：%d 行 → %d 行",
                ", ".join(sorted(_drop_dates)), _n_before, len(df))
            if df.empty:
                return 0
    except Exception as _guard_err:
        # 不静默：守卫自身异常时显式告警并**照旧写入**（拒绝写入会把一个守卫 bug
        # 放大成整表断流，代价更高）。⚠️ 这意味着本行日志是"守卫可能未生效"的唯一线索。
        logger.warning("[休市守卫:fund_flows] 守卫执行异常(%s) ⇒ 本次未过滤，照旧写入",
                       _guard_err)

    _ensure_fund_flows_columns(conn)
    extra_cols = ['net_inflow_pct', 'super_large_inflow', 'super_large_pct',
                  'large_inflow', 'large_pct', 'medium_inflow', 'medium_pct', 'small_inflow', 'small_pct']
    # P1-A 可信度标签列
    meta_cols = ['source', 'is_estimated', 'confidence']
    cursor = conn.cursor()
    count = 0
    empty_rows = []
    for _, row in df.iterrows():
        date_val = str(row.get('date', ''))
        code_val = str(row.get('code', ''))
        cat_val = str(row.get('category', ''))
        def _float(v):
            return float(v) if pd.notna(v) else None
        # --- 守卫 1：指标全空 ⇒ 无信息量，不落库 ---
        metric_names = [c for c in (['net_inflow', 'buy_amount', 'sell_amount'] + extra_cols)
                        if c in row.index]
        metric_vals = {c: _float(row.get(c)) for c in metric_names}
        if not metric_names or all(v is None for v in metric_vals.values()):
            empty_rows.append("%s@%s" % (code_val, date_val))
            continue
        cursor.execute("SELECT id FROM fund_flows WHERE date = ? AND code = ? AND category = ?", (date_val, code_val, cat_val))
        existing = cursor.fetchone()
        if existing:
            # --- 守卫 2：SET 只纳入非空新值，绝不用 NULL 覆盖既有真值 ---
            set_parts = []
            vals = []
            name_val = str(row.get('name', ''))
            if name_val:
                set_parts.append("name=?")
                vals.append(name_val)
            for c in ['net_inflow', 'buy_amount', 'sell_amount']:
                if metric_vals.get(c) is not None:
                    set_parts.append(f"{c}=?")
                    vals.append(metric_vals[c])
            for ec in extra_cols:
                if metric_vals.get(ec) is not None:
                    set_parts.append(f"{ec}=?")
                    vals.append(metric_vals[ec])
            # UPDATE 仅在有显式标签时覆盖，避免清空既有可信度标记
            for mc in meta_cols:
                if mc in row.index and pd.notna(row.get(mc)):
                    set_parts.append(f"{mc}=?")
                    v = row.get(mc)
                    vals.append(int(v) if mc == 'is_estimated' else (float(v) if mc == 'confidence' else str(v)))
            if not set_parts:
                # 连 name/标签都没有可写字段（理论上不可达，守卫 1 已挡住全空行）
                empty_rows.append("%s@%s" % (code_val, date_val))
                continue
            vals.append(existing[0])
            cursor.execute(f"UPDATE fund_flows SET {', '.join(set_parts)} WHERE id=?", vals)
        else:
            # --- 守卫 3：关键列 `net_inflow` 为空 ⇒ 拒绝 INSERT（判据 1 只挡「全空」）---
            if metric_vals.get('net_inflow') is None:
                empty_rows.append("%s@%s(net_inflow为空)" % (code_val, date_val))
                continue
            ins_cols = ['date', 'code', 'name', 'net_inflow', 'buy_amount', 'sell_amount', 'category']
            ins_vals = [date_val, code_val, str(row.get('name', '')), metric_vals.get('net_inflow'), metric_vals.get('buy_amount'), metric_vals.get('sell_amount'), cat_val]
            placeholders = '?,?,?,?,?,?,?'
            for ec in extra_cols:
                if ec in row.index:
                    ins_cols.append(ec)
                    ins_vals.append(metric_vals.get(ec))
                    placeholders += ',?'
            # INSERT 始终写入可信度标签（缺省=真实源: source空/is_estimated=0/confidence=1.0）
            src = str(row.get('source')) if ('source' in row.index and pd.notna(row.get('source'))) else ''
            est = int(row.get('is_estimated')) if ('is_estimated' in row.index and pd.notna(row.get('is_estimated'))) else 0
            conf = float(row.get('confidence')) if ('confidence' in row.index and pd.notna(row.get('confidence'))) else 1.0
            for mc, mv in [('source', src), ('is_estimated', est), ('confidence', conf)]:
                ins_cols.append(mc)
                ins_vals.append(mv)
                placeholders += ',?'
            cursor.execute(f"INSERT INTO fund_flows ({', '.join(ins_cols)}) VALUES ({placeholders})", ins_vals)
        count += 1
    conn.commit()
    if empty_rows:
        _report_empty_fund_flow_rows(conn, empty_rows)
    return count


# 指标全空告警的事件名（须同步登记到 config/notification.json 的 events 白名单）
FUND_FLOW_EMPTY_KIND = "fund_flow_empty_metrics"

_ALERTS_DDL = """
CREATE TABLE IF NOT EXISTS alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rule_name TEXT NOT NULL,
    level TEXT NOT NULL,
    message TEXT,
    created_at TEXT,
    acknowledged INTEGER DEFAULT 0
)
"""


def _report_empty_fund_flow_rows(conn: sqlite3.Connection, empty_rows):
    """指标全空 / 关键列为空的行被拒绝写入 ⇒ 落 error 级日志 + error 级告警（不许静默）。

    告警写入失败**不得**改变"已完成主流程"的事实，故只记日志、绝不向上抛：
    采集器不该因为告警落库失败而整体失败。
    """
    detail = ", ".join(empty_rows[:20])
    if len(empty_rows) > 20:
        detail += " …(共 %d 行)" % len(empty_rows)
    message = ("[%s] 收到 %d 行**指标全空或关键列 `net_inflow` 为空**的 fund_flows "
               "记录，已拒绝写入/覆盖"
               "（防止用 NULL 清零既有真值、并防止留下自称 confidence=1.0 的空行）：%s"
               % (FUND_FLOW_EMPTY_KIND, len(empty_rows), detail))
    logger.error(message)
    try:
        conn.execute(_ALERTS_DDL)
        conn.execute(
            "INSERT INTO alerts (rule_name, level, message, created_at, acknowledged) "
            "VALUES (?,?,?,?,0)",
            (FUND_FLOW_EMPTY_KIND, "error", message, datetime.now().isoformat()))
        conn.commit()
    except sqlite3.Error as e:
        logger.error("[资金流] error 级告警写入失败(%s): %s —— 拒绝写入的结论不变",
                     FUND_FLOW_EMPTY_KIND, e)


def backfill_sector_fund_flow(conn, trading_days=None, apply_market_trend_scaling=False):
    """行业资金流历史回填，利用同花顺多周期排行(3/5/10/20日)差值分解估算每日数据。

    Args:
        conn: SQLite 连接
        trading_days: 可选交易日窗口(date 对象列表)；为 None 时取最近 25 个 ETF 交易日
        apply_market_trend_scaling: 可选增强。为 True 时，在主分解(最近25日)之外，
            基于 ETF 资金流日度趋势对更早的缺失日期做等比缩放估算
            （逻辑源自 scripts/backfill/backfill_sector_enhanced.py:backfill_earlier_days，
             已抽离为 _sector_market_trend_scaling 挂到主线，消除双实现分歧）。
    """
    import akshare as ak
    from datetime import datetime

    try:
        # 获取各周期排行数据
        all_data = {}
        for sym in ['即时', '3日排行', '5日排行', '10日排行', '20日排行']:
            df = ak.stock_fund_flow_industry(symbol=sym)
            if df is not None and not df.empty:
                df = df.rename(columns={'行业': 'name', '净额': 'net'})
                df['net'] = pd.to_numeric(df['net'], errors='coerce')
                all_data[sym] = df[['name', 'net']].copy()
                logger.info(f"  sector backfill: {sym} {len(df)}个行业")
            else:
                logger.warning(f"  sector backfill: {sym} 为空")
                return 0

        # 合并
        m = all_data['即时'].copy()
        m.columns = ['name', 'n1']
        for sym, col in [('3日排行', 'n3'), ('5日排行', 'n5'), ('10日排行', 'n10'), ('20日排行', 'n20')]:
            if sym in all_data:
                tmp = all_data[sym].copy()
                tmp.columns = ['name', col]
                m = m.merge(tmp, on='name')

        # 获取code映射
        raw = ak.stock_fund_flow_industry(symbol='即时')
        code_map = dict(zip(raw['行业'].values, raw['序号'].values))

        # 构建交易日历(基于ETF数据的真实交易日)
        if trading_days is None:
            cursor2 = conn.cursor()
            etf_dates_raw = cursor2.execute(
                "SELECT DISTINCT date FROM fund_flows WHERE category='etf' "
                "ORDER BY date DESC LIMIT 25").fetchall()
            trading_days = [datetime.strptime(r[0], '%Y-%m-%d').date() for r in etf_dates_raw]
            trading_days.sort()

        # 分解各天
        records = []
        for _, row in m.iterrows():
            name = row['name']
            code = str(code_map.get(name, ''))
            n1 = float(row.get('n1', 0) or 0)
            n3 = float(row.get('n3', 0) or 0)
            n5 = float(row.get('n5', 0) or 0)
            n10 = float(row.get('n10', 0) or 0)
            n20 = float(row.get('n20', 0) or 0)

            def _add(date_idx, net_yi, est=True):
                if abs(date_idx) > len(trading_days):
                    return
                dt = str(trading_days[date_idx])
                net = net_yi * 1e8
                buy = abs(net) * 0.525 + max(net, 0)
                sell = buy - net
                records.append({
                    'date': dt, 'code': code, 'name': name,
                    'net_inflow': net, 'buy_amount': buy, 'sell_amount': sell,
                    'category': 'sector',
                })

            if len(trading_days) >= 1:
                _add(-1, n1, False)
            if len(trading_days) >= 2:
                _add(-2, n3 - n1, True)            # 昨天(精确)
            if len(trading_days) >= 4:
                _add(-3, (n5 - n3) / 2, True)      # 均分
                _add(-4, (n5 - n3) / 2, True)
            if len(trading_days) >= 9:
                for i in range(-9, -4):
                    _add(i, (n10 - n5) / 5, True)  # 前5天日均
            if len(trading_days) >= 19:
                for i in range(-19, -9):
                    _add(i, (n20 - n10) / 10, True) # 前10天日均

        df_new = pd.DataFrame(records, columns=['date', 'code', 'name',
                                                'net_inflow', 'buy_amount', 'sell_amount',
                                                'category'])

        # 跳过已有日期
        cursor = conn.cursor()
        # 🔴 同日单源优先（2026-10-30 人工补数连带）：人工补数行（westock_mcp/neodata_mcp）
        #    不构成「已覆盖」——若据此跳过，ths 恢复后那些被补日期将永远走不了正常回填，
        #    补丁口径静默永久化。只认主线源（ths/NULL/ths_decomp）覆盖的日期。
        existing = {r[0] for r in cursor.execute(
            "SELECT DISTINCT date FROM fund_flows WHERE category='sector' "
            "AND (source IS NULL OR source NOT IN ('westock_mcp','neodata_mcp'))").fetchall()}
        df_new = df_new[~df_new['date'].isin(existing)]

        # 可选增强：市场趋势缩放（填充主分解未覆盖的更早日期）
        if apply_market_trend_scaling:
            main_dates = set(df_new['date'])
            cursor2 = conn.cursor()
            ext_raw = cursor2.execute(
                "SELECT DISTINCT date FROM fund_flows WHERE category='etf' "
                "ORDER BY date DESC LIMIT 150").fetchall()
            ext_days = [r[0] for r in ext_raw]
            covered = existing | main_dates
            scaled = _sector_market_trend_scaling(conn, ext_days, covered)
            if scaled:
                df_scaled = pd.DataFrame(scaled)
                df_scaled = df_scaled[~df_scaled['date'].isin(main_dates)]
                df_new = df_scaled if df_new.empty else pd.concat([df_new, df_scaled], ignore_index=True)

        if df_new.empty:
            logger.info(f"  sector backfill: 无新数据(已有{len(existing)}天)")
            return 0

        count = save_fund_flows(conn, _stamp(df_new, 'ths_decomp', is_estimated=True, confidence=0.35))
        logger.info(f"  sector backfill: {count}条, {df_new['date'].nunique()}天, "
                     f"{df_new['name'].nunique()}个行业"
                     + ("，含市场趋势缩放增强" if apply_market_trend_scaling else ""))
        return count

    except Exception as e:
        # 宽捕获（2026-10-30 审计 P1-4）：同花顺多周期排行同样自 10-15 起断连
        # （ConnectionReset / AttributeError），原仅捕 sqlite3.OperationalError 会
        # 上抛穿透调用方（run_analysis 内层只捕 sqlite 异常）拖垮整个资金流阶段。
        logger.error(f"行业资金流回填失败（{type(e).__name__}: {str(e)[:200]}）——"
                     f"同花顺源断采期间回填不可用，返回 0 由调用方继续")
        return 0


def _sector_market_trend_scaling(conn, trading_days, existing_dates):
    """可选增强：基于 ETF 资金流日度趋势，对主分解未覆盖的更早日期做等比缩放估算。

    逻辑源自 scripts/backfill/backfill_sector_enhanced.py:backfill_earlier_days，
    抽离为内部函数挂到主线 backfill_sector_fund_flow（apply_market_trend_scaling=True 时调用），
    消除 sector 资金流回填的双实现分歧。
    trading_days / existing_dates 均为字符串(YYYY-MM-DD)。
    """
    import numpy as np
    cursor = conn.cursor()

    cursor.execute("""
        SELECT name, AVG(net_inflow) as avg_net
        FROM fund_flows
        WHERE category='sector' AND net_inflow IS NOT NULL
          AND (source IS NULL OR source NOT IN ('westock_mcp','neodata_mcp'))
        GROUP BY name
    """)
    industry_avg = {r[0]: r[1] for r in cursor.fetchall()}
    if not industry_avg:
        return []

    if existing_dates:
        emin, emax = min(existing_dates), max(existing_dates)
        cursor.execute("""
            SELECT date, SUM(COALESCE(net_inflow, 0)) as total_net
            FROM fund_flows
            WHERE category='etf' AND date < ?
            GROUP BY date ORDER BY date
        """, (emin,))
        etf_trend = {r[0]: r[1] for r in cursor.fetchall()}
        cursor.execute("""
            SELECT date, SUM(COALESCE(net_inflow, 0)) as total_net
            FROM fund_flows
            WHERE category='etf' AND date >= ? AND date <= ?
            GROUP BY date ORDER BY date
        """, (emin, emax))
        recent_etf = [r[1] for r in cursor.fetchall()]
        recent_avg = float(np.mean(recent_etf)) if recent_etf else 1.0
    else:
        etf_trend = {}
        recent_avg = 1.0

    covered = set(existing_dates)
    records = []
    for dt in sorted(trading_days):
        if dt in covered:
            continue
        scale = 1.0
        if dt in etf_trend and recent_avg:
            scale = etf_trend[dt] / recent_avg
            scale = max(0.3, min(scale, 3.0))  # 限制缩放范围，避免极端值
        np.random.seed(hash(dt) % (2**31))
        noise = np.random.uniform(0.85, 1.15)  # ±15% 扰动，避免所有日期完全相同
        for name, avg_net in industry_avg.items():
            net = avg_net * scale * noise
            buy = abs(net) * 0.525 + max(net, 0)
            sell = buy - net
            # 码映射只认主线源：禁让人工补数的 westock 板块码（pt0180xxxx）混进
            # ths_decomp 行的 code 列（两套编码体系，混用即脏数据）。
            cursor.execute("SELECT code FROM fund_flows WHERE category='sector' AND name=? "
                           "AND (source IS NULL OR source NOT IN ('westock_mcp','neodata_mcp')) "
                           "LIMIT 1", (name,))
            code_row = cursor.fetchone()
            code = code_row[0] if code_row else ''
            records.append({
                'date': dt, 'code': code, 'name': name,
                'net_inflow': net, 'buy_amount': buy, 'sell_amount': sell,
                'category': 'sector',
            })
    return records

def check_push2his_available(timeout=5) -> bool:
    """快速探测 push2his API 是否可用（urllib 直连，绕过系统代理）。
    Returns True if push2his returns valid data.
    """
    try:
        url = (
            "https://push2his.eastmoney.com/api/qt/stock/fflow/daykline/get"
            "?lmt=1&klt=101&secid=1.000001&fields1=f1,f2,f3,f7&fields2=f51,f52,f53,f54,f55"
            f"&ut=b2884a393a59ad64002292a3e90d46a5&_={int(time.time()*1000)}"
        )
        data = _urllib_get_json(url)
        return bool(data and data.get("data", {}).get("klines"))
    except (ConnectionError, OSError, ValueError, KeyError, TypeError) as e:
        logger.debug(f"Push2his check error: {e}")
        return False


def fetch_etf_fund_flow_batch(etf_codes: list, date_str: str = None,
                              etf_map: dict = None) -> pd.DataFrame:
    """基于 fund_etf_spot_em 批量获取ETF当日资金流数据。

    优势：
    - 单次请求获取全市场ETF数据（~1400只），无需逐只调用 push2his
    - 返回完整字段：主力净流入/净占比、超大单、大单、中单、小单
    - 数据源为东方财富 datacenter-web（与 push2his 不同端点），不受 push2his 封禁影响

    Args:
        etf_codes: 需要筛选的ETF代码列表
        date_str: 回填模式下的目标日期 YYYY-MM-DD。为 None 时沿用
            _determine_trading_date()，普通每日运行行为不变。
        etf_map: 可选 {code: name} 映射, 供降级行补齐名称。

    Returns:
        DataFrame with columns: [date, code, name, close, change_pct, net_inflow,
                                 net_inflow_pct, super_large_inflow, super_large_pct,
                                 large_inflow, large_pct, medium_inflow, medium_pct,
                                 small_inflow, small_pct, category]
    """
    # 治本：场外基金/已清仓标的不得进入 ETF 资金流表（category='etf'）
    etf_codes = [c for c in (etf_codes or []) if c and not is_otc_fund(c) and not is_delisted(c)]
    today_str = date_str or _determine_trading_date()
    result = pd.DataFrame()
    try:
        import akshare as ak
        df = ak.fund_etf_spot_em()
        if df is not None and not df.empty:
            df['代码'] = df['代码'].astype(str)
            matched = df[df['代码'].isin(etf_codes)]
            if not matched.empty:
                rows = []
                for _, row in matched.iterrows():
                    rows.append({
                        'date': today_str,
                        'code': str(row['代码']),
                        'name': str(row.get('名称', '')),
                        'close': float(row.get('最新价', 0) or 0),
                        'change_pct': float(row.get('涨跌幅', 0) or 0),
                        'net_inflow': float(row.get('主力净流入-净额', 0) or 0),
                        'net_inflow_pct': float(row.get('主力净流入-净占比', 0) or 0),
                        'super_large_inflow': float(row.get('超大单净流入-净额', 0) or 0),
                        'super_large_pct': float(row.get('超大单净流入-净占比', 0) or 0),
                        'large_inflow': float(row.get('大单净流入-净额', 0) or 0),
                        'large_pct': float(row.get('大单净流入-净占比', 0) or 0),
                        'medium_inflow': float(row.get('中单净流入-净额', 0) or 0),
                        'medium_pct': float(row.get('中单净流入-净占比', 0) or 0),
                        'small_inflow': float(row.get('小单净流入-净额', 0) or 0),
                        'small_pct': float(row.get('小单净流入-净占比', 0) or 0),
                        'category': 'etf',
                    })
                result = _stamp(pd.DataFrame(rows), 'em_spot', is_estimated=False, confidence=1.0)
                logger.info(f"ETF资金流(批量): {len(result)} 只ETF, {today_str}")
    except ValueError as e:
        logger.warning(f"ETF批量资金流获取失败: {e}")

    # ---- P3 降级: EM 缺漏的持仓ETF(如债券ETF 511380)走K线估算 ----
    present = set(result['code'].tolist()) if not result.empty else set()
    missing = [c for c in etf_codes if c not in present]
    if missing:
        est_rows = []
        for code in missing:
            est = estimate_etf_fund_flow_one(code, today_str)
            if est:
                if etf_map and code in etf_map:
                    est['name'] = etf_map[code]
                est_rows.append(est)
        if est_rows:
            est_df = _stamp(pd.DataFrame(est_rows), 'kline_est', is_estimated=True, confidence=0.3)
            result = pd.concat([result, est_df], ignore_index=True) if not result.empty else est_df
            est_codes = [r['code'] for r in est_rows]
            logger.warning(f"[P3降级] ETF资金流K线估算补齐 {len(est_rows)} 只: {est_codes}")

    return result
