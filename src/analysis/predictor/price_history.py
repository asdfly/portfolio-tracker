"""Phase 0: 补采 ETF 日频 OHLCV 入 etf_price_history。

说明：
 - OHLCV 是"增强项"而非核心依赖：核心技术特征来自 portfolio_snapshots.current_price（收盘），
   KDJ/ATR 在 OHLCV 可用时自动补充。
 - 网络/接口不可用时本模块会逐代码优雅跳过，绝不阻塞主流程 build_feature_matrix / build_labels。
 - **复权口径铁律**：etf_price_history 只允许写入前复权(qfq)价。默认回退链为 em(qfq) -> tx(qfq)，
   sina 源无 adjust 参数（返回未复权价），已从默认链路移除，仅保留以备显式调用。
"""
import datetime as dt
import logging
import math
import sqlite3
import time
from dataclasses import dataclass, field
from typing import Iterable, Optional

import pandas as pd

logger = logging.getLogger(__name__)
SOURCE = "akshare_fund_etf_hist_em"
SOURCE_SINA = "akshare_fund_etf_hist_sina"
# 腾讯行情前复权日线（web.ifzq.gtimg.cn fqkline，param 尾部 qfq）
SOURCE_TX = "akshare_stock_zh_a_hist_tx_qfq"
_TX_URL = "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
_TX_MAX_RETRIES = 6
_TX_BACKOFF_BASE = 0.75
_TX_TIMEOUT = 20
_TX_COUNT = 320   # 请求行数上限（服务端另封顶约 640）
_TX_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}
# 与 EM 主源 fetch_etf_ohlcv_akshare 输出完全一致的口径与列序
_COLUMNS = ["date", "open", "high", "low", "close", "volume", "amount", "adj_close", "code", "source"]
# ⚠️ 量纲/口径约定（跨写入方，勿凭直觉改）：
#   - 本端点每行仅 6 字段 [date,open,close,high,low,volume]，**无成交额**，
#     故经**本函数**写入的行 amount 恒 NULL、不做推算。
#     （成交额确实存在于同厂另一端点 newfqkline 的 index 7，单位万元；如需 amount 应换端点而非推算。）
#   - ⚠️ 「amount 恒 NULL」**只对本函数写入的行成立**：同 source 的历史 7,018 行由 akshare 包装器
#     （走 newfqkline）写入，amount **全部非 NULL**（真实成交额，7018/7018，2026-09-16 全表核验）。
#     勿据上一条判定「amount 对 SOURCE_TX 段是空列」而删改该列数据。
#   - 本函数 volume 单位 = **手**，与 EM 主源「成交量」逐日精确相等（实测 320 重叠日比值恒 1）。
#   - 但 akshare 包装器 stock_zh_a_hist_tx 走的是 newfqkline，且把 volume ×100 成**股**；
#     source 同为 SOURCE_TX 的历史行曾由该包装器写入，故两批行 volume 一度相差 100 倍。
#   - 【已归一】该历史 7,018 行已于 2026-09-16 按 ÷100 归一为**手**（与 EM 段一致），
#     全表 volume 现统一为手。后续任何写入方（含本函数）都不得再产出「股」，
#     否则会在拼接处重新引入 100× 断层，直接污染 volume_zscore_20d 等滚动特征。


def fetch_etf_ohlcv_akshare(code6: str, start: str = "20180101", end: Optional[str] = None) -> pd.DataFrame:
    """用 akshare fund_etf_hist_em 拉取单只 ETF 的日频 OHLCV（前复权）。

    code6 为 6 位代码，如 '512010'。返回列：date,open,high,low,close,volume,amount,adj_close,code,source。
    """
    import akshare as ak

    end = end or dt.date.today().strftime("%Y%m%d")
    df = ak.fund_etf_hist_em(symbol=code6, period="daily", start_date=start, end_date=end, adjust="qfq")
    if df is None or df.empty:
        return pd.DataFrame()
    out = pd.DataFrame()
    out["date"] = pd.to_datetime(df["日期"]).dt.strftime("%Y-%m-%d")
    out["open"] = df["开盘"].astype(float)
    out["high"] = df["最高"].astype(float)
    out["low"] = df["最低"].astype(float)
    out["close"] = df["收盘"].astype(float)
    out["volume"] = df["成交量"].astype(float)
    out["amount"] = df["成交额"].astype(float)
    out["adj_close"] = out["close"]
    out["code"] = code6
    out["source"] = SOURCE
    return out


def _code6_to_symbol(code6: str) -> str:
    """6 位代码 -> 行情 symbol（5 开头=沪市 sh，其余=深市 sz）。sina / 腾讯 通用。"""
    return ("sh" if code6.startswith("5") else "sz") + code6


def fetch_etf_ohlcv_sina(code6: str, start: str = "20180101", end: Optional[str] = None) -> pd.DataFrame:
    """备用源：用 akshare fund_etf_hist_sina 拉取单只 ETF 日频 OHLCV。

    与 EM 主源返回同构（date,open,high,low,close,volume,amount,adj_close,code,source），
    但 source 标记为 SOURCE_SINA。新浪接口不支持 start/end 参数，全量拉取后本地过滤。

    ⚠️ 禁止用于填充行情表：`fund_etf_hist_sina` 接口**没有 adjust 参数**，返回的是**未复权价**。
    未复权序列在基金份额折算日（如 159220 于 2025-11-10 的 1:2 拆分）会表现为单日约 -50% 的
    假收益，污染标签与特征。该函数仅为兼容/人工排查保留，**不得**放回
    backfill_etf_price_history 的默认 sources（默认已改为 em -> tx）。
    """
    import akshare as ak

    df = ak.fund_etf_hist_sina(symbol=_code6_to_symbol(code6))
    if df is None or df.empty:
        return pd.DataFrame()
    out = pd.DataFrame()
    out["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    out["open"] = df["open"].astype(float)
    out["high"] = df["high"].astype(float)
    out["low"] = df["low"].astype(float)
    out["close"] = df["close"].astype(float)
    out["volume"] = df["volume"].astype(float)
    out["amount"] = df["amount"].astype(float)
    out["adj_close"] = out["close"]
    out["code"] = code6
    out["source"] = SOURCE_SINA
    if start:
        s = pd.to_datetime(start).strftime("%Y-%m-%d")
        out = out[out["date"] >= s]
    if end:
        e = pd.to_datetime(end).strftime("%Y-%m-%d")
        out = out[out["date"] <= e]
    return out.reset_index(drop=True)


def fetch_etf_ohlcv_tx(code6: str, start: str = "20180101", end: Optional[str] = None) -> pd.DataFrame:
    """腾讯行情前复权日线（fqkline，param 尾部 qfq）——EM 主源不可用时的默认回退源。

    与 EM 主源返回**完全同构**：date,open,high,low,close,volume,amount,adj_close,code,source，
    其中 adj_close = close（腾讯 qfq 已是前复权价）。

    实现要点（均为实测结论，勿凭直觉改）：
      - 每行字段顺序为 [date, open, close, high, low, volume] —— **close 在 index 2，排在 high/low 之前**，
        不能按 OHLC 顺序解析。
      - 本端点不返回成交额，故本函数输出的 amount 一律置 None（经本函数入库即 NULL）。
        **禁止**用 volume×price 等口径伪造。注意这不代表 SOURCE_TX 段是空列：同 source 的历史行
        由 akshare 包装器写入、amount 全部非 NULL（见上方常量区的口径约定）。
      - volume 单位 = **手**，与 EM 主源一致；**禁止**在此乘/除 100 —— 全表已在 2026-09-16
        统一为手（历史 7018 行 TX 行已 ÷100 归一），任何换算都会重新引入 100× 断层。
      - 响应中 qfqday 缺失时返回空 DataFrame，**绝不**回退取未复权的 `day` 键：宁可该标的今天不更新，
        也不能把未复权价写进 etf_price_history。
      - 该接口有间歇性 RemoteDisconnected，故带 6 次指数退避重试（base 0.75s）。
      - 服务端对返回行数有硬上限（count 参数被封顶，实测 count=2000 也只回 640 行≈2.5 年），
        因此**只适合增量补数**，不能用于全量历史重取（全量请走 EM 或专门的 qfq 重取工具）。
    """
    import requests

    end = end or dt.date.today().strftime("%Y%m%d")
    s = pd.to_datetime(start).strftime("%Y-%m-%d")
    e = pd.to_datetime(end).strftime("%Y-%m-%d")
    symbol = _code6_to_symbol(code6)
    param = f"{symbol},day,{s},{e},{_TX_COUNT},qfq"

    last_err: Optional[Exception] = None
    resp = None
    # trust_env=True：出口依赖系统代理，关掉会直接连不上（注意它是 Session 属性而非请求参数）
    sess = requests.Session()
    sess.trust_env = True
    for attempt in range(_TX_MAX_RETRIES):
        try:
            r = sess.get(_TX_URL, params={"param": param},
                         timeout=_TX_TIMEOUT, headers=_TX_HEADERS)
            r.raise_for_status()
            resp = r.json()
            break
        except Exception as ex:  # 网络抖动 / 非 JSON 响应：退避后重试
            last_err = ex
            if attempt < _TX_MAX_RETRIES - 1:
                time.sleep(_TX_BACKOFF_BASE * (2 ** attempt))
    if resp is None:
        raise last_err if last_err else RuntimeError("tx kline 请求失败")

    node = (resp.get("data") or {}).get(symbol) or {}
    rows = node.get("qfqday")
    if not rows:
        # 缺 qfqday 一律视为无数据，不回退 day（未复权）
        logger.warning("[OHLCV] %s 腾讯接口无 qfqday，返回空（不回退未复权 day）", code6)
        return pd.DataFrame()

    recs = []
    for row in rows:
        if not row or len(row) < 6:
            continue
        recs.append({
            "date": str(row[0]),
            "open": float(row[1]),
            "close": float(row[2]),   # index 2 = close（在 high/low 之前）
            "high": float(row[3]),
            "low": float(row[4]),
            "volume": float(row[5]),
        })
    if not recs:
        return pd.DataFrame()

    out = pd.DataFrame(recs)
    out["amount"] = None          # 腾讯接口不提供成交额 -> NULL，不做任何推算
    out["adj_close"] = out["close"]
    out["code"] = code6
    out["source"] = SOURCE_TX
    # 显式对齐 EM fetcher 的列顺序（腾讯原始行是 close 在前，不重排会与 EM 列序不同）
    out = out[_COLUMNS]
    out = out[(out["date"] >= s) & (out["date"] <= e)]
    if len(rows) >= _TX_COUNT and not out.empty and out["date"].iloc[0] > s:
        # 命中请求行数上限 => 服务端截断：明确告警，避免"静默短历史"
        # （注意：仅"首个交易日 > 起始日"不算截断——起始日可能落在周末/节假日）
        logger.warning("[OHLCV] %s 腾讯接口返回被截断：请求 %s 起，实际最早 %s（命中 %d 行上限）",
                       code6, s, out["date"].iloc[0], _TX_COUNT)
    return out.reset_index(drop=True)


def _f(v) -> Optional[float]:
    """数值安全转换：NaN/Inf/None -> None（sqlite 存 NULL），其余 -> float。"""
    try:
        fv = float(v)
        return fv if math.isfinite(fv) else None
    except (TypeError, ValueError):
        return None


FETCHERS = {
    "em": fetch_etf_ohlcv_akshare,
    "tx": fetch_etf_ohlcv_tx,
    "sina": fetch_etf_ohlcv_sina,   # 未复权源，禁用：见 fetch_etf_ohlcv_sina 文档串
}


@dataclass
class BackfillResult:
    """`backfill_etf_price_history` 的富结果（替代裸 int 返回值）。

    - rows: 本次写入 etf_price_history 的行数（向后兼容原 int 语义，用 .rows 取）。
    - attempted: 实际发起取数的标的数（隔离跳过的未计入）。
    - failed: 本轮回退链全部失败、已计入隔离计数（达阈值则进入隔离）的标的。
    - quarantined: 因处于隔离期被跳过重试的标的（有界重试 + 隔离，见下）。
    """
    rows: int = 0
    attempted: int = 0
    failed: list = field(default_factory=list)
    quarantined: list = field(default_factory=list)


# B: 隔离名单（quarantine）——对持续全源失败的标的做有界重试 + 隔离，
#    避免每轮全量重试拖慢并污染日志；隔离项单独列示、到期自动解除。
# 背景：09-22 起 9 只 ETF 在所有源持续失败，旧逻辑仅 `continue` 静默跳过，
#       既不报错也不告警，缺口跨日累积至永久。隔离机制把"持续失败"显式化：
#       达阈值后进入隔离期，期间跳过重试（省时省日志），到期再试一次。
QUARANTINE_AFTER = 3      # 连续全源失败达到该次数 ⇒ 进入隔离期
QUARANTINE_DAYS = 1       # 隔离期长度（自然日），到期后下一轮再试一次
_QUARANTINE_DDL = """
CREATE TABLE IF NOT EXISTS etf_backfill_quarantine (
    code TEXT PRIMARY KEY,
    fail_count INTEGER NOT NULL DEFAULT 0,
    last_fail TEXT,
    quarantined_until TEXT
)
"""


def _ensure_quarantine_table(conn):
    conn.execute(_QUARANTINE_DDL)
    conn.commit()


def _quarantine_state(conn, code):
    """返回 (fail_count, quarantined_until)；无记录则 (0, None)。"""
    row = conn.execute(
        "SELECT fail_count, quarantined_until FROM etf_backfill_quarantine WHERE code=?",
        (code,)).fetchone()
    if not row:
        return 0, None
    return (row[0] or 0), row[1]


def _record_quarantine_fail(conn, code, today):
    """记录一次全源失败：fail_count+1；达阈值则置 quarantined_until。返回 quarantined_until。"""
    cur = conn.execute(
        "SELECT fail_count FROM etf_backfill_quarantine WHERE code=?", (code,)).fetchone()
    fc = (cur[0] + 1) if cur else 1
    until = None
    if fc >= QUARANTINE_AFTER:
        until = (dt.date.fromisoformat(today)
                 + dt.timedelta(days=QUARANTINE_DAYS)).isoformat()
    conn.execute(
        """INSERT INTO etf_backfill_quarantine(code, fail_count, last_fail, quarantined_until)
           VALUES(?,?,?,?)
           ON CONFLICT(code) DO UPDATE SET
             fail_count=excluded.fail_count,
             last_fail=excluded.last_fail,
             quarantined_until=excluded.quarantined_until""",
        (code, fc, today, until))
    conn.commit()
    return until


def _clear_quarantine(conn, code):
    """标的取数成功 ⇒ 重置其隔离计数（解除隔离）。"""
    conn.execute("DELETE FROM etf_backfill_quarantine WHERE code=?", (code,))
    conn.commit()


def _last_date_for_code(conn, code: str) -> Optional[str]:
    """该标的在 etf_price_history 中已有的最新日期（YYYY-MM-DD），无为 None。"""
    cur = conn.cursor()
    cur.execute("SELECT MAX(date) FROM etf_price_history WHERE code=?", (code,))
    row = cur.fetchone()
    return row[0] if row and row[0] else None


def backfill_etf_price_history(conn, codes: Iterable[str], start: str = "20180101",
                                end: Optional[str] = None, force: bool = False,
                                sources: Iterable[str] = ("em", "tx"), log=print) -> int:
    """把 etf_price_history 增量追到 end（或今日）。返回写入行数。

    增量口径（force=False，默认值）：
      - 标的在库中已有数据 → 从 MAX(date) 当天开始拉取（含当天，以覆盖未收盘的半日行），
        只补缺口部分；
      - 已覆盖到 end 的标的直接跳过，零网络请求；
      - 库中无数据的标的 → 从 start 起全量拉取。
    force=True 时忽略库中进度，按 start 全量重拉并覆盖（用于标签/口径变更后重刷）。

    写入语义（force=False，默认增量）：重叠日(date,code 已存在)只刷新 OHLCV 数值、
    保留既有 source 标签（铁律：勿改已入库行 source 历史标签）；新行才写入 used 源。
    force=True 重刷路径保留 INSERT OR REPLACE（覆盖含 source），用于标签/口径变更后全量重刷。
    sources 依次尝试，第一个成功的源作为该次补数的数据源——source 列逐行记录实际来源。

    ⚠️ 默认 sources=("em","tx") **均为前复权(qfq)源**。**不得**把 "sina" 放回默认链路：
    `fund_etf_hist_sina` 无 adjust 参数、返回未复权价，写入后份额折算日会出现约 -50% 的假收益，
    污染标签与特征（历史事故见 159220 2025-11-10 拆分）。sina fetcher 仅为人工排查保留。

    Returns:
        BackfillResult —— 含写入行数 rows、实际取数标的数 attempted、
        全源失败名单 failed、隔离跳过名单 quarantined（见 BackfillResult 文档串）。
        调用方应以 .rows 取写入行数（向后兼容原 int 语义）。
    """
    today = dt.date.today().strftime("%Y-%m-%d")
    total = 0
    attempted = 0
    failed = []
    quarantined = []
    for code in codes:
        try:
            _ensure_quarantine_table(conn)
            _fc, _until = _quarantine_state(conn, code)
            if _until and _until > today:
                # B: 隔离期内跳过，避免每轮全量重试拖慢并污染日志；隔离项单独列示。
                log(f"[OHLCV] {code} 处于隔离期(至 {_until})，本次跳过重试")
                quarantined.append(code)
                continue
            if force:
                start_i = start
            else:
                last = _last_date_for_code(conn, code)
                if last:
                    end_norm = (pd.to_datetime(end).strftime("%Y-%m-%d")
                                if end else dt.date.today().strftime("%Y-%m-%d"))
                    if last >= end_norm:
                        log(f"[OHLCV] {code} 已覆盖至 {last}，跳过")
                        continue
                    # 含末日重取：抹掉最后一次跑批可能落库的未收盘半日行
                    start_i = last.replace("-", "")
                else:
                    start_i = start
            attempted += 1
            df = None
            used = None
            for src in sources:
                try:
                    cand = FETCHERS[src](code, start=start_i, end=end)
                    if cand is not None and not cand.empty:
                        df, used = cand, src
                        break
                    log(f"[OHLCV] {code} {src} 返回空")
                except Exception as e:  # 该源网络/接口异常：尝试下一个源
                    log(f"[OHLCV] {code} {src} 失败: {type(e).__name__}")
            if df is None or df.empty:
                # B: 所有源失败——不再静默 continue：计入隔离失败并单独列示（达阈值进入隔离）。
                _until = _record_quarantine_fail(conn, code, today)
                log(f"[OHLCV] {code} 所有数据源均失败"
                    + (f"，已达隔离阈值(至 {_until})" if _until else ""))
                failed.append(code)
                # A: 「连接器 + MCP 兜底」可见标记——实时 em/tx 全失败时，下游读 etf_price_history
                #    会命中由兜底自动化维护的缓存行（source IN ('westock_mcp','tdx','akshare_sina')；
                #    此处显式标注，避免「静默丢更新却无人知晓」。（不伪造数据，仅让兜底可审计、可告警。）
                #    改源说明：westock 硬性限频时，6 只行业 ETF 改用 tdx-connector 取数并标 source='tdx'
                #    （见 docs/westock_alt_source_evaluation_20261009.md）；2026-10-15 起每日 OHLCV
                #    兜底巡检走 akshare-Sina 并标 source='akshare_sina'（backfill_etf_price_history_
                #    westock.py --source akshare_sina），故兜底缓存识别三种源。
                _cache = conn.execute(
                    """SELECT source, MAX(date) FROM etf_price_history
                       WHERE code=? AND source IN ('westock_mcp','tdx','akshare_sina')
                       GROUP BY source ORDER BY MAX(date) DESC LIMIT 1""",
                    (code,)).fetchone()
                if _cache and _cache[1]:
                    log(f"[OHLCV][缓存兜底] {code} em/tx 全失败，下游回退 {_cache[0]} 缓存(最新 {_cache[1]})")
                else:
                    log(f"[OHLCV][无缓存] {code} em/tx 全失败且无 westock_mcp/tdx/akshare_sina 缓存，缺口将持续——建议检查兜底自动化")
                continue
            cur = conn.cursor()
            for _, r in df.iterrows():
                _d, _c = r["date"], r["code"]
                _row_vals = (_d, _c, _f(r["open"]), _f(r["high"]), _f(r["low"]),
                             _f(r["close"]), _f(r["volume"]), _f(r["amount"]),
                             _f(r["adj_close"]), r["source"])
                if force:
                    # force 重刷：覆盖（含 source），用于标签/口径变更后全量重刷
                    cur.execute(
                        """INSERT OR REPLACE INTO etf_price_history
                           (date, code, open, high, low, close, volume, amount, adj_close, source)
                           VALUES (?,?,?,?,?,?,?,?,?,?)""",
                        _row_vals,
                    )
                else:
                    # 铁律：勿改已入库行 source 历史标签。重叠日(date,code 已存在)只刷新
                    # OHLCV 数值、保留既有 source；新行才写入 used 源。em/tx 为 qfq、
                    # 巡检 akshare_sina 为同源日线，数值相等，故仅 source 标签差异。
                    _exist = cur.execute(
                        "SELECT 1 FROM etf_price_history WHERE date=? AND code=?",
                        (_d, _c),
                    ).fetchone()
                    if _exist:
                        cur.execute(
                            """UPDATE etf_price_history
                               SET open=?, high=?, low=?, close=?, volume=?, amount=?, adj_close=?
                               WHERE date=? AND code=?""",
                            (_f(r["open"]), _f(r["high"]), _f(r["low"]), _f(r["close"]),
                             _f(r["volume"]), _f(r["amount"]), _f(r["adj_close"]), _d, _c),
                        )
                    else:
                        cur.execute(
                            """INSERT INTO etf_price_history
                               (date, code, open, high, low, close, volume, amount, adj_close, source)
                               VALUES (?,?,?,?,?,?,?,?,?,?)""",
                            _row_vals,
                        )
            conn.commit()
            _clear_quarantine(conn, code)  # 成功即重置隔离计数
            total += len(df)
            log(f"[OHLCV] {code} 补采 {len(df)} 行 (source={used})")
        except Exception as e:  # 兜底：单代码异常不影响其余
            log(f"[OHLCV] {code} 补采失败（已跳过）: {type(e).__name__}: {e}")
            continue
    return BackfillResult(rows=total, attempted=attempted,
                          failed=failed, quarantined=quarantined)


def repair_from_sina(codes, start, end, log=logger.info, sleep=1.5, timeout=900):
    """新鲜 sina 兜底（Plan A / 2026-11-13 落地）：em/tx 全失败时，用已验证的
    akshare-Sina **前复权**路径补当日缺口，使 15:30 主分析当轮自愈，不再等次日 07:20 巡检。

    ⚠️ 铁律护栏：本函数**绝不**走 `fetch_etf_ohlcv_sina`（该函数自注返回未复权价，写入会造
       -50% 假收益，见 :84 注释）。仅复用 `scripts/backfill/_akshare_fetch_westock.py` +
       `backfill_etf_price_history_westock.py --source akshare_sina` 这条经 07:20 巡检
       数周验证、与 westock qfq 逐字节吻合的单一事实源路径（同源日线，数值相等，仅 source 标签差异）。

    实现要点：
      - 单码串行（防限频），不 batch 并行；
      - 写入**隔离临时目录**（--outdir），不污染 07:20 巡检共享的 scripts/backfill/data/ 种子；
      - 取数本身是交易日仲裁者：节假日/未上市自然无节点，不会误补；
      - Sina 返回全历史，加宽窗口零成本（调用方可传较宽 start/end）。

    Args:
        codes: 6 位代码列表（如 ["159220","510300"]），与 etf_price_history.code 同口径。
        start/end: 窗口（含），建议覆盖缺失日前后（默认调用方传 market_last-14d ~ 今日）。
        log: 日志回调（默认 logger.info）。
        sleep: 取数每只间隔秒数。
        timeout: 单次子进程超时（秒）。

    Returns:
        (ok_codes, failed_codes, rows_written)
        ok_codes     —— 经取数+回填实际写入的 6 位代码列表；
        failed_codes —— 取数瞬时失败（SKIP）的 6 位代码列表（确定性 NODATA 不计入，因其本就无数据）；
        rows_written —— 实际 upsert 行数（--safe 拒写不计入）。
    """
    import os as _os
    import sys as _sys
    import subprocess as _sp
    import tempfile as _tf
    import shutil as _sh
    import re as _re

    _ROOT = _os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))))
    _fetch = _os.path.join(_ROOT, "scripts", "backfill", "_akshare_fetch_westock.py")
    _backfill = _os.path.join(_ROOT, "scripts", "backfill", "backfill_etf_price_history_westock.py")
    if not (_os.path.exists(_fetch) and _os.path.exists(_backfill)):
        log("[SINA兜底] 脚本缺失，跳过: %s / %s", _fetch, _backfill)
        return ([], list(codes), 0)

    _syms = ",".join(_code6_to_symbol(c) for c in codes)
    _tmp = _tf.mkdtemp(prefix="sina_repair_")
    try:
        _r1 = _sp.run([_sys.executable, _fetch, "--codes", _syms,
                       "--start", start, "--end", end, "--sleep", str(sleep),
                       "--outdir", _tmp],
                      capture_output=True, text=True, timeout=timeout)
        if _r1.returncode != 0:
            log("[SINA兜底] 取数退出码 %s：%s", _r1.returncode, (_r1.stdout or "")[-400:])
        _r2 = _sp.run([_sys.executable, _backfill, "--dir", _tmp,
                       "--pattern", "etf_westock_*.json", "--verify",
                       "--safe", "--source", "akshare_sina"],
                      capture_output=True, text=True, timeout=timeout)
        # 解析回填 stdout：'[OK] <code>: 写入 N 行（...）source=akshare_sina'
        _ok, _rows = [], 0
        for _line in (_r2.stdout or "").splitlines():
            if _line.startswith("[OK]") and ": 写入" in _line:
                _c = _line.split()[1].rstrip(":").strip()
                _ok.append(_c)
                _m = _re.search(r"写入\s+(\d+)\s+行", _line)
                if _m:
                    _rows += int(_m.group(1))
        # 取数失败码（fetch '[SKIP] <sym>: ...'）：去 sh/sz 前缀还原 6 位码
        _failed = []
        for _line in (_r1.stdout or "").splitlines():
            if _line.startswith("[SKIP]"):
                try:
                    _sym = _line.split()[1].strip()
                    _failed.append(_sym[2:].rstrip(":"))
                except Exception:
                    pass
        log("[SINA兜底] 写入 %s 行 / ok=%s failed=%s", _rows, _ok, _failed)
        return (_ok, _failed, _rows)
    except Exception as _e:  # noqa: BLE001
        log("[SINA兜底] 异常: %s", _e)
        return ([], list(codes), 0)
    finally:
        _sh.rmtree(_tmp, ignore_errors=True)
