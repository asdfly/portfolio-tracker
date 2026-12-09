"""ETF基本面数据采集模块 — 聚焦持仓ETF的F10数据。

采集维度:
  1. fund_etf_spot_em: 实时行情+份额/市值/折价率/资金流
  2. fund_portfolio_industry_allocation_em: 行业配置
  3. stock_zh_index_value_csindex: 追踪指数估值(PE/股息率)
  4. fund_portfolio_hold_em: 前N大重仓股
"""
import logging
import time
from typing import Dict, List, Optional, Any
from datetime import datetime

import pandas as pd
import sqlite3

from config.settings import is_otc_fund, is_delisted
from src.utils.db_schema import validate_industry_alloc_row

logger = logging.getLogger(__name__)


# ETF代码 -> 追踪指数代码映射 (csindex 格式)
ETF_TO_INDEX = {
    # 宽基
    "510300": "000300",  # 沪深300
    "159300": "000300",  # 沪深300
    "510500": "000905",  # 中证500
    "512100": "000852",  # 中证1000
    "159949": "399673",  # 创业板50
    "588000": "000688",  # 科创50
    # 医药
    "512010": "399989",  # 中证医药
    "159992": "931152",  # 中证创新药
    "515120": "931152",  # 中证创新药
    # 科技
    "159732": "931743",  # 中证消费电子
    "159770": "H30590",  # 中证机器人
    "159819": "930713",  # 中证人工智能
    # 军工
    "159267": "399959",  # 中证航天军工
    "512810": "399959",  # 中证军工
    # 新能源
    "159796": "931157",  # 中证电池
    "516160": "399808",  # 中证新能源
    "561910": "931157",  # 中证电池
    # 金融
    "515010": "399975",  # 中证证券
    # 红利
    "159220": "930914",  # 港股通高股息低波
    "563020": "H30269",  # 中证红利低波动
    # 债券 (无追踪指数PE, 不加映射)
}


# 已知"主源(fund_etf_spot_em)结构性不覆盖、永久走新浪 P3 兜底"的持仓代码。
# 分两类: ①债券类ETF(511520政金债/159650国开债/511380可转债)东方财富ETF
#   行情页结构性不覆盖; ②001323/002152 根本不是ETF(开放式混合基金),
#   fund_etf_spot_em 只覆盖交易型ETF。这些走新浪兜底(基金历史K线)属设计性
#   永久行为, 不应作为数据质量异常报警, 列入白名单以消除监控噪声。
SINA_FALLBACK_ALLOWLIST = {"511520", "159650", "511380", "001323", "002152"}


def fetch_etf_spot_batch(codes: List[str]):
    """批量获取ETF实时行情(含份额/折价率/资金流)。

    一次调接口获取全量ETF列表, 再过滤目标代码, 避免逐个请求。
    EM主源缺漏的特殊ETF(如债券ETF 511380)自动降级到新浪历史K线组装行。

    Args:
        codes: ETF代码列表 (6位数字)

    Returns:
        (df, sina_fallback_codes, em_error):
            df: 标准化列名的 DataFrame(已含主源+兜底行)
            sina_fallback_codes: 走新浪兜底补齐的代码列表([]表示无兜底)
            em_error: 主源(fund_etf_spot_em)获取异常信息(str)或 None(成功/部分成功)
    """
    import akshare as ak
    sina_fallback_codes: List[str] = []
    em_error: Optional[str] = None
    try:
        df = ak.fund_etf_spot_em()
    except Exception as e:
        logger.warning(f"ETF实时行情获取失败: {e}")
        df = pd.DataFrame()
        em_error = str(e)[:200]

    # EM 完全失败时不走新浪全量兜底(避免对全部持仓逐个请求的网络风暴),
    # 仅当 EM 返回了数据但缺漏部分持仓ETF时才降级。
    if df is None or df.empty:
        return pd.DataFrame(), sina_fallback_codes, em_error

    col_map = {
        "代码": "code", "名称": "name",
        "最新价": "price", "IOPV实时估值": "iopv",
        "基金折价率": "discount_rate",
        "涨跌额": "change", "涨跌幅": "change_pct",
        "成交量": "volume", "成交额": "amount",
        "开盘价": "open", "最高价": "high",
        "最低价": "low", "昨收": "pre_close",
        "振幅": "amplitude", "换手率": "turnover_rate",
        "量比": "volume_ratio",
        "主力净流入-净额": "main_net_inflow",
        "主力净流入-净占比": "main_net_inflow_pct",
        "超大单净流入-净额": "super_large_net_inflow",
        "超大单净流入-净占比": "super_large_net_pct",
        "大单净流入-净额": "large_net_inflow",
        "大单净流入-净占比": "large_net_pct",
        "最新份额": "shares",
        "流通市值": "float_mv", "总市值": "total_mv",
        "数据日期": "data_date",
    }
    df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
    df = df[df["code"].isin(codes)]
    df = df.reset_index(drop=True)

    # ---- P3 降级: EM 缺漏的持仓ETF(如债券ETF 511380)走新浪历史K线兜底 ----
    present = set(df["code"].tolist())
    missing = [c for c in codes if c not in present]
    if missing:
        fb = fetch_etf_spot_sina_fallback(missing)
        if not fb.empty:
            sina_fallback_codes = fb["code"].tolist()
            df = pd.concat([df, fb], ignore_index=True)
            df = df.reset_index(drop=True)
            logger.info(f"[P3降级] 新浪兜底补齐 {len(sina_fallback_codes)} 只ETF: "
                        f"{sina_fallback_codes}")
    return df, sina_fallback_codes, em_error


def fetch_etf_spot_sina_fallback(codes: List[str]) -> pd.DataFrame:
    """新浪历史K线兜底: 为 fund_etf_spot_em 缺漏的持仓ETF(如债券ETF 511380)组装spot行。

    取最新一日OHLC, iopv 标注为收盘价代理(非真实IOPV), change_pct 诚实留空。
    防御性: 单只失败不影响其它; 列名取不到时降级为 0/None。
    """
    import akshare as ak

    rows = []
    for code in codes:
        try:
            market = "sh" if code.startswith(("51", "56", "58")) else "sz"
            hist = ak.fund_etf_hist_sina(symbol=f"{market}{code}")
            if hist is None or hist.empty:
                logger.debug(f"{code} 新浪历史K线为空, 跳过兜底")
                continue
            latest = hist.iloc[-1]

            def _g(key):
                v = latest.get(key)
                if v is None or (isinstance(v, float) and pd.isna(v)):
                    return None
                return v

            rows.append({
                "code": code,
                "name": "",                       # 名称由 etf_categories 在 run 中补齐
                "price": float(_g("收盘价") or 0),
                "iopv": float(_g("收盘价") or 0),  # 新浪收盘价代理(非真实IOPV)
                "open": float(_g("开盘价") or 0),
                "high": float(_g("最高价") or 0),
                "low": float(_g("最低价") or 0),
                "pre_close": None,
                "volume": float(_g("成交量") or 0),
                "amount": float(_g("成交额") or 0),
                "change_pct": None,               # 诚实留空
                "data_date": str(_g("日期") or ""),
            })
        except Exception as e:
            logger.debug(f"{code} 新浪兜底失败: {e}")

    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    # 对齐主源列(缺的补 None), 保证 concat 后列一致
    for col in ["name", "price", "iopv", "open", "high", "low", "pre_close",
                "volume", "amount", "change_pct", "data_date"]:
        if col not in df.columns:
            df[col] = None
    return df


def fetch_industry_allocation(code: str) -> pd.DataFrame:
    """获取ETF行业配置。

    Args:
        code: ETF代码
    Returns:
        DataFrame with columns: [行业, 占净值比例, 市值]
    """
    import akshare as ak
    year = str(datetime.now().year)
    try:
        df = ak.fund_portfolio_industry_allocation_em(symbol=code, date=year)
    except Exception as e:
        logger.debug(f"{code} 行业配置获取失败: {e}")
        return pd.DataFrame()

    if df is None or df.empty:
        return pd.DataFrame()

    col_map = {
        "序号": "_seq",
        "行业类别": "industry",
        "占净值比例": "weight_pct",
        "市值": "market_value",
        "截止时间": "report_date",
    }
    df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
    if "_seq" in df.columns:
        df = df.drop(columns=["_seq"])
    df["code"] = code
    return df


def fetch_top_holdings(code: str, top_n: int = 10) -> pd.DataFrame:
    """获取ETF前N大重仓股。

    Args:
        code: ETF代码
        top_n: 返回前N大持仓
    Returns:
        DataFrame with columns: [stock_code, stock_name, weight_pct, market_value]
    """
    import akshare as ak
    year = str(datetime.now().year)
    try:
        df = ak.fund_portfolio_hold_em(symbol=code, date=year)
    except Exception as e:
        logger.debug(f"{code} 重仓股获取失败: {e}")
        return pd.DataFrame()

    if df is None or df.empty:
        return pd.DataFrame()

    col_map = {
        "序号": "_seq",
        "股票代码": "stock_code",
        "股票名称": "stock_name",
        "占净值比例": "weight_pct",
        "持股数": "holding_qty",
        "持仓市值": "market_value",
        "季度": "quarter",
    }
    df = df.rename(columns={k: v for k, v in col_map.items() if k in df.columns})
    if "_seq" in df.columns:
        df = df.drop(columns=["_seq"])
    df["code"] = code
    return df.head(top_n)


def fetch_index_valuation(index_code: str, max_retry: int = 2,
                          retry_wait: float = 1.5) -> Dict[str, float]:
    """获取追踪指数估值(PE/股息率), 主源 ak.stock_zh_index_value_csindex。

    盲区#8: 该主源自 2026-09-22 起连续多窗口返回空(源端限流/降级), 经
    2026-10-09 实探**已自愈**(000300/000905/000688/399989 均正常返回)——
    证实为**暂时性限流**而非永久下线。故本函数新增**重试退避**: 主源空/
    全零(限流典型表现)时退避后重试, 通常可恢复单窗口估值, 避免整段缺失。

    akshare 无第二指数 PE 源(`stock_zh_index_spot_sina` 仅含行情不含 PE,
    `index_value_hist_funddb` 等亦不存在), 故**不虚构备用源**; 重试后仍空
    则如实返回 {} 并由调用方告警(见 run_etf_fundamental_collection 的
    #7 盲区修复)。个别指数代码(如创业板50 399673)因 csindex 接口 404 失败
    由 broad except 静默降级为该指数无估值(不阻断其它指数)。

    Args:
        index_code: 指数代码, e.g. "000300"
        max_retry: 主源空时的最大重试次数(不含首次)
        retry_wait: 每次重试前的退避秒数
    Returns:
        Dict with keys: pe1, pe2, div_yield1, div_yield2, date, source
        source == "csindex"; 失败返回 {}
    """
    import akshare as ak
    last_err = None
    for attempt in range(max_retry + 1):
        try:
            df = ak.stock_zh_index_value_csindex(symbol=index_code)
        except Exception as e:
            last_err = e
            logger.debug(f"指数{index_code}估值(csindex)获取失败(尝试{attempt+1}): {e}")
            df = None
        if df is not None and not df.empty:
            row = df.iloc[0]
            pe1 = float(row.get("市盈率1", 0) or 0)
            pe2 = float(row.get("市盈率2", 0) or 0)
            # 全零视为无有效估值(源端空壳行/限流典型表现), 触发重试
            if pe1 == 0 and pe2 == 0:
                last_err = "全零(疑似限流空壳行)"
            else:
                return {
                    "pe1": pe1, "pe2": pe2,
                    "div_yield1": float(row.get("股息率1", 0) or 0),
                    "div_yield2": float(row.get("股息率2", 0) or 0),
                    "date": str(row.get("日期", "")),
                    "source": "csindex",
                }
        if attempt < max_retry:
            time.sleep(retry_wait)
    logger.debug(f"指数{index_code}估值(csindex)重试{max_retry}次仍无效: {last_err}")
    return {}


def save_to_db(conn: sqlite3.Connection, table: str,
               df: pd.DataFrame, unique_cols: List[str]) -> int:
    """INSERT OR REPLACE 通用写入函数."""
    if df is None or df.empty:
        return 0
    df = df.copy()
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].apply(
                lambda x: None if pd.isna(x) or str(x).strip() == "" else str(x))
        else:
            df[col] = df[col].apply(lambda x: None if pd.isna(x) else x)

    cursor = conn.cursor()
    cursor.execute(f"PRAGMA table_info({table})")
    table_cols = {row[1] for row in cursor.fetchall()}
    cols = [c for c in df.columns if c in table_cols]
    if not cols:
        return 0
    df = df[cols]

    count = 0
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    for _, row in df.iterrows():
        values = {col: row[col] for col in cols}
        if "created_at" in cols and not values.get("created_at"):
            values["created_at"] = now_str
        if "updated_at" in cols and not values.get("updated_at"):
            values["updated_at"] = now_str
        # 归因表列语义校验：UNIQUE 约束只保证键唯一，不保证「值放对了列」。
        # 历史上曾写入 industry=报告期、report_date=代码、数值全 NULL 的错位行。
        if table == "etf_industry_alloc":
            reason = validate_industry_alloc_row(values)
            if reason:
                logger.warning("[写入拦截] etf_industry_alloc %s: %s", reason, values)
                continue
        ph = ", ".join(["?"] * len(cols))
        cn = ", ".join(cols)
        try:
            cursor.execute(
                f"INSERT OR REPLACE INTO {table} ({cn}) VALUES ({ph})",
                list(values.values()))
            count += 1
        except sqlite3.OperationalError as e:
            logger.debug(f"写入{table}失败: {e}")
    conn.commit()
    return count


def _ensure_tables(conn: sqlite3.Connection):
    """创建基本面数据表(如不存在)。"""
    cursor = conn.cursor()

    cursor.executescript("""
    CREATE TABLE IF NOT EXISTS etf_fundamental (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        date TEXT NOT NULL,
        code TEXT NOT NULL,
        name TEXT,
        sector TEXT,
        price REAL, iopv REAL, discount_rate REAL,
        change_pct REAL, volume REAL, amount REAL,
        turnover_rate REAL, volume_ratio REAL,
        main_net_inflow REAL, main_net_inflow_pct REAL,
        super_large_net_inflow REAL, super_large_net_pct REAL,
        large_net_inflow REAL, large_net_pct REAL,
        shares REAL, float_mv REAL, total_mv REAL,
        -- 追踪指数估值
        index_code TEXT, index_name TEXT,
        pe1 REAL, pe2 REAL,
        div_yield1 REAL, div_yield2 REAL,
        created_at TEXT,
        UNIQUE(date, code)
    );

    CREATE TABLE IF NOT EXISTS etf_industry_alloc (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        code TEXT NOT NULL,
        industry TEXT NOT NULL,
        weight_pct REAL,
        market_value REAL,
        report_date TEXT,
        updated_at TEXT,
        -- 与 refresh_etf_industry_alloc.py::NEW_SCHEMA 保持一致：多报告期并存。
        -- 旧版 UNIQUE(code, industry) 会让新报告期被旧期反向覆盖（2026-10-14 根因）。
        UNIQUE(code, industry, report_date)
    );

    CREATE TABLE IF NOT EXISTS etf_top_holdings (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        code TEXT NOT NULL,
        stock_code TEXT NOT NULL,
        stock_name TEXT,
        weight_pct REAL,
        holding_qty REAL,
        market_value REAL,
        quarter TEXT,
        updated_at TEXT,
        UNIQUE(code, stock_code, quarter)
    );
    """)
    conn.commit()


def run_etf_fundamental_collection(
    codes: List[str],
    etf_categories: Dict[str, dict],
    target_date: Optional[str] = None,
) -> Dict[str, Any]:
    """采集ETF基本面数据(聚焦持仓)。

    Args:
        codes: 持仓ETF代码列表
        etf_categories: ETF分类配置{code: {name, sector, color}}
        target_date: 目标日期 YYYY-MM-DD

    Returns:
        采集统计
    """
    from src.utils.database import get_db_connection

    if target_date is None:
        target_date = datetime.now().strftime("%Y-%m-%d")

    # 治本：场外基金（is_otc_fund）与已清仓标的（is_delisted）不得进入 ETF 数据表。
    # 001323/002152 为开放式混合基金，曾被误当 ETF 拉 F10 写入 etf_fundamental /
    # etf_industry_alloc / etf_top_holdings，已于 2026-09-25 清理并加此拦截。
    codes = [c for c in (codes or []) if c and not is_otc_fund(c) and not is_delisted(c)]
    logger.info(f"[ETF基本面] 开始采集, {len(codes)}只ETF(已排除场外/清仓), 日期: {target_date}")
    stats = {"spot": 0, "industry": 0, "holdings": 0, "valuation": 0,
              "errors": [], "warnings": []}
    if not codes:
        logger.warning("[ETF基本面] 过滤后无有效 ETF 标的，跳过采集")
        return stats

    conn = get_db_connection()
    try:
        _ensure_tables(conn)

        # 1. ETF实时行情(含份额/折价/资金流)
        try:
            df_spot, sina_codes, em_err = fetch_etf_spot_batch(codes)
            # #7 盲区修复: 主源(fund_etf_spot_em)异常被 fetch 内部吞掉并返回空 df,
            # 导致 spot/估值整段被跳过却零报错。此处如实记入 warnings, 使静默
            # 源失败对运维可见(不阻断采集, 仅观测透明)。
            if em_err:
                stats["warnings"].append(
                    f"ETF实时行情主源获取失败: {em_err} (spot/估值均未采集)")
            if not df_spot.empty:
                # 添加sector信息
                df_spot["sector"] = df_spot["code"].map(
                    lambda c: etf_categories.get(c, {}).get("sector", ""))
                # 新浪兜底行 name 为空, 用 etf_categories 补齐(主源行已有name)
                if sina_codes:
                    sina_set = set(sina_codes)
                    df_spot["name"] = df_spot.apply(
                        lambda r: (etf_categories.get(r["code"], {}).get("name", "") or "")
                        if r["code"] in sina_set else (r.get("name") or ""),
                        axis=1)
                # 添加跟踪指数估值(主源 csindex + 重试退避, 治盲区#8)
                index_valuations = {}
                val_attempted = 0
                for code in codes:
                    idx = ETF_TO_INDEX.get(code)
                    if idx:
                        val_attempted += 1
                        val = fetch_index_valuation(idx)
                        if val:
                            index_valuations[code] = val
                        time.sleep(0.5)
                # #7 盲区修复: fetch_index_valuation 异常被 logger.debug 静默吞掉
                # (返回 {}), 估值连续多窗口=0 却不入 errors。尝试>0 且成功=0 时
                # 显式告警, 避免"报告无失败项"掩盖指数估值源长期不可用。
                if val_attempted > 0 and not index_valuations:
                    stats["warnings"].append(
                        f"指数估值采集失败: 尝试 {val_attempted} 只, 成功 0 只 "
                        f"(csindex 主源限流/不可用, 重试后仍空)")

                df_spot["index_code"] = df_spot["code"].map(
                    lambda c: ETF_TO_INDEX.get(c, ""))
                df_spot["index_name"] = df_spot["index_code"].map(
                    lambda c: ETF_TO_INDEX.get(c, "") if c else "")
                # 将index_code重映射为ETF代码
                for col in ["pe1","pe2","div_yield1","div_yield2","date"]:
                    df_spot[col] = df_spot["code"].map(
                        lambda c: index_valuations.get(c, {}).get(col, None))
                stats["valuation"] = len(index_valuations)

                df_spot["date"] = target_date
                # ---- P2 真实性闸门: 实时快照只能标今天, 历史请求整体拒绝 ----
                from src.data_sources.collect_core import (
                    gate_spot_for_today, flag_spot_stale, record_quality_issue)
                df_spot, _n_rej, _issues = gate_spot_for_today(
                    df_spot, target_date, "etf_fundamental", conn=conn)
                if df_spot is None or df_spot.empty:
                    logger.warning(
                        "[真实性闸门] ETF实时快照: 历史日期请求被拒绝，未落库"
                        "(如需历史净值请走新浪回填路径)")
                    stats["spot"] = 0
                else:
                    # 软校验: 源数据日期(data_date) 滞后提示(仍落库, 仅标记)
                    flag_spot_stale(df_spot, target_date, "etf_fundamental", conn=conn)
                    stats["spot"] = save_to_db(conn, "etf_fundamental", df_spot, ["date","code"])
                    # ---- P3 诚实标注: 新浪兜底行的 iopv 实为收盘价代理 ----
                    # 区分"已知白名单(债券ETF/非ETF, 主源结构性不覆盖, 属预期)"
                    # 与"意外缺失(可能主源临时故障或代码变更, 需关注)"。
                    known_sina = [c for c in sina_codes
                                  if c in SINA_FALLBACK_ALLOWLIST]
                    unexpected_sina = [c for c in sina_codes
                                       if c not in SINA_FALLBACK_ALLOWLIST]
                    stats["sina_fallback_known"] = len(known_sina)
                    stats["sina_fallback_unexpected"] = len(unexpected_sina)
                    if known_sina:
                        logger.info(
                            f"  [P3已知兜底] {len(known_sina)} 只(主源结构性不覆盖, 预期): "
                            f"{known_sina}")
                    if unexpected_sina:
                        record_quality_issue(
                            conn, target_date, target_date, "etf_fundamental", [{
                                "issue_type": "sina_iopv_proxy",
                                "detail": (f"{len(unexpected_sina)} 只ETF EM主源缺漏(非白名单),"
                                           f"iopv采用新浪收盘价代理(非真实IOPV): "
                                           f"{','.join(unexpected_sina)}"),
                                "n_affected": len(unexpected_sina),
                                "action": "stored_as_target",
                                "sample": ",".join(unexpected_sina[:5]),
                            }])
                logger.info(f'  ETF行情: {stats["spot"]}条, 估值: {stats["valuation"]}条')
        except (KeyError, ValueError, TypeError) as e:
            stats["errors"].append(f"ETF行情: {e}")
            logger.warning(f"  ETF行情失败: {e}")

        # 2. 行业配置(逐个请求,控制频率)
        industry_all = []
        for code in codes:
            try:
                df_ind = fetch_industry_allocation(code)
                if not df_ind.empty:
                    industry_all.append(df_ind)
                    time.sleep(0.5)
            except Exception as e:
                stats["errors"].append(f"行业{code}: {e}")
        if industry_all:
            df_ind_all = pd.concat(industry_all, ignore_index=True)
            stats["industry"] = save_to_db(
                conn, "etf_industry_alloc", df_ind_all, ["code","industry"])
            logger.info(f'  行业配置: {stats["industry"]}条')

        # 3. 前N大重仓股
        holdings_all = []
        for code in codes:
            try:
                df_hold = fetch_top_holdings(code, top_n=10)
                if not df_hold.empty:
                    holdings_all.append(df_hold)
                    time.sleep(0.5)
            except Exception as e:
                stats["errors"].append(f"重仓{code}: {e}")
        if holdings_all:
            df_hold_all = pd.concat(holdings_all, ignore_index=True)
            stats["holdings"] = save_to_db(
                conn, "etf_top_holdings", df_hold_all, ["code","stock_code","quarter"])
            logger.info(f'  重仓股: {stats["holdings"]}条')

    finally:
        conn.close()

    # 仅对整型计数字段求和(errors/warnings 为列表, 排除)
    total = sum(v for k, v in stats.items() if isinstance(v, int))
    logger.info(f"[ETF基本面] 采集完成, 合计{total}条")
    return stats