#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
SGE 黄金 K 线全量回填脚本（一次性补齐历史深度）。

============================ 背景（2026-12-08 诊断） ============================
`tabs/gold_components/seasonality.py` 的黄金季节性分析走
`gold_utils.fetch_sge_hist()` —— 优先读 DB 表 `gold_sge_hist`，查到即返回，
不再回退 akshare。而每日调度 `fetch_all_macro_daily()` 中 SGE_HIST 硬编码
`{"days": 5}`，只取 `ak.spot_hist_sge()` 最近 5 条增量。

结果：DB 自 2025-01-21 起逐日累积仅 454 行 / 1.88 年，月度收益样本仅 23 个，
每月份只有 1~2 个样本，"上涨概率"出现 100%/0% 全是噪声，无法支撑 5 年以上
的季节性分析。而上游 akshare `spot_hist_sge` 现网实测有 2419 行 / 9.97 年
（Au99.99），足以支撑 5~10 年分析。

============================ 本脚本做什么 ============================
1. 对指定品种调用 `ak.spot_hist_sge(symbol)` **全量**（不 tail(5)）；
2. 规范化列名为 date/symbol/open/high/low/close/volume；
3. 写入前强校验（行数、日期跨度、close 非空率），任一不达标则**拒绝写入该品种**，
   绝不拿异常短数据覆盖已有健康数据；
4. 通过 `save_gold_sge_hist()` 幂等写入（表 UNIQUE(date, symbol)，
   INSERT OR REPLACE，只增不减，不删除任何历史行）；
5. --verify 校验行数/时间跨度/月度收益样本数与各月样本量。

============================ 用法 ============================
    venv313/Scripts/python.exe scripts/backfill/backfill_sge_hist.py --dry-run
    venv313/Scripts/python.exe scripts/backfill/backfill_sge_hist.py
    venv313/Scripts/python.exe scripts/backfill/backfill_sge_hist.py --verify
    # 含 Au99.95（该源偶尔代理失败，可重试）
    venv313/Scripts/python.exe scripts/backfill/backfill_sge_hist.py --symbols Au99.95

注意：
  - 只写 `gold_sge_hist` 一张表，不碰其它任何表。
  - 写入函数会命中与每日增量相同的 `(date, symbol)` 键，属幂等覆盖，无重复行。
  - 上游历史约 10 年，故季节性分析的「15年」档无数据支撑，见 seasonality.py 告警。
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

TABLE = "gold_sge_hist"
DEFAULT_SYMBOLS = ["Au99.99", "Au(T+D)"]
KNOWN_SYMBOLS = ["Au99.99", "Au99.95", "Au(T+D)"]

# 写入前护栏：上游异常缩短时拒绝覆盖
MIN_ROWS = 1200           # 约 5 年日线
MIN_SPAN_DAYS = 4 * 365   # 至少约 4 年跨度
MIN_CLOSE_FILL = 0.95     # close 非空率下限


def _log(msg: str):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _db():
    """与 gold_utils._gold_db 同源，确保写入真实库。"""
    from data_loader import get_db_connection
    return get_db_connection()


def _normalize(raw, symbol: str):
    """把 akshare spot_hist_sge 的原始列规范化为入库 schema。"""
    import pandas as pd
    if raw is None or raw.empty:
        return pd.DataFrame()
    df = raw.copy()
    df.columns = [str(c).strip() for c in df.columns]

    col_map = {}
    for c in df.columns:
        cl = c.lower()
        if "日期" in c or "date" in cl:
            col_map[c] = "date"
        elif "开" in c or "open" in cl:
            col_map[c] = "open"
        elif "高" in c or "high" in cl:
            col_map[c] = "high"
        elif "低" in c or "low" in cl:
            col_map[c] = "low"
        elif "收" in c or "close" in cl:
            col_map[c] = "close"
        elif "量" in c or "volume" in cl or "vol" in cl:
            col_map[c] = "volume"
    df = df.rename(columns=col_map)
    if "date" not in df.columns:
        raise ValueError(f"缺少日期列，实际列={list(raw.columns)}")

    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    df = df.dropna(subset=["date"])
    df["symbol"] = symbol

    keep = ["date", "symbol", "open", "high", "low", "close", "volume"]
    for c in keep:
        if c not in df.columns:
            df[c] = None
    for c in ("open", "high", "low", "close", "volume"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    df = df.sort_values("date").drop_duplicates(subset=["date", "symbol"], keep="last")
    return df[keep].reset_index(drop=True)


def _guard(df, symbol: str) -> str | None:
    """写入前校验，返回 None 表示通过，否则返回拒绝原因。"""
    if df.empty:
        return "上游返回空数据"
    n = len(df)
    if n < MIN_ROWS:
        return f"行数仅 {n} (<{MIN_ROWS})，疑似上游异常缩短"
    fill = df["close"].notna().mean()
    if fill < MIN_CLOSE_FILL:
        return f"close 非空率仅 {fill:.1%} (<{MIN_CLOSE_FILL:.0%})"
    d0, d1 = df["date"].iloc[0], df["date"].iloc[-1]
    span = (datetime.strptime(d1, "%Y-%m-%d") - datetime.strptime(d0, "%Y-%m-%d")).days
    if span < MIN_SPAN_DAYS:
        return f"日期跨度仅 {span} 天 (<{MIN_SPAN_DAYS})，{d0}~{d1}"
    return None


def _before(conn, symbols):
    out = {}
    for s in symbols:
        r = conn.execute(
            "SELECT COUNT(*), MIN(date), MAX(date) FROM " + TABLE + " WHERE symbol=?", (s,)
        ).fetchone()
        out[s] = (r[0], r[1], r[2])
    return out


def _verify(conn, symbols):
    import pandas as pd
    sys.path.insert(0, ROOT)
    from tabs.gold_components.gold_utils import calc_monthly_returns

    print("=" * 72)
    print("=== gold_sge_hist 全量回填验证 ===")
    total = conn.execute("SELECT COUNT(*) FROM " + TABLE).fetchone()[0]
    print(f"全表总行数: {total}")
    print(f"{'品种':<12}{'行数':>7}{'最早':>13}{'最晚':>13}{'跨度(年)':>10}{'月样本':>8}{'每年份':>8}")
    for s in symbols:
        df = pd.read_sql_query(
            "SELECT date, close FROM " + TABLE + " WHERE symbol=? ORDER BY date", conn, params=(s,)
        )
        if df.empty:
            print(f"{s:<12}{0:>7}  (无数据)")
            continue
        df["date"] = pd.to_datetime(df["date"])
        df["close"] = pd.to_numeric(df["close"], errors="coerce")
        span = (df["date"].max() - df["date"].min()).days / 365.25
        m = calc_monthly_returns(df)
        print(
            f"{s:<12}{len(df):>7}{str(df['date'].min().date()):>13}"
            f"{str(df['date'].max().date()):>13}{span:>10.2f}"
            f"{len(m):>8}{m['year'].nunique():>8}"
        )
        if not m.empty:
            per_month = m.groupby("month").size()
            print(f"             每月独立样本: {per_month.min()}~{per_month.max()} 个 (均值 {per_month.mean():.1f})")
    print("=" * 72)


def main():
    ap = argparse.ArgumentParser(description="SGE 黄金 K 线全量回填")
    ap.add_argument("--symbols", default=",".join(DEFAULT_SYMBOLS),
                    help=f"逗号分隔品种，默认 {','.join(DEFAULT_SYMBOLS)}；可选 {','.join(KNOWN_SYMBOLS)}")
    ap.add_argument("--dry-run", action="store_true", help="只抓取与校验，不写库")
    ap.add_argument("--verify", action="store_true", help="仅校验当前 DB 数据深度")
    args = ap.parse_args()

    conn = _db()
    try:
        if args.verify:
            _verify(conn, KNOWN_SYMBOLS)
            return

        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
        bad = [s for s in symbols if s not in KNOWN_SYMBOLS]
        if bad:
            print(f"未知品种: {bad}；可选: {KNOWN_SYMBOLS}")
            sys.exit(2)

        before = _before(conn, symbols)
        for s in symbols:
            n, d0, d1 = before[s]
            print(f"[回填前] {s:<12} {n:>5} 行  {d0} ~ {d1}")

        import akshare as ak
        from src.data_sources.macro_daily import save_gold_sge_hist

        staged = {}
        for s in symbols:
            _log(f"抓取 {s} 全量历史 (ak.spot_hist_sge)...")
            try:
                raw = ak.spot_hist_sge(symbol=s)
            except Exception as e:
                _log(f"  ✗ {s} 抓取失败: {type(e).__name__}: {str(e)[:160]}")
                continue
            try:
                df = _normalize(raw, s)
            except Exception as e:
                _log(f"  ✗ {s} 列规范化失败: {e}")
                continue
            reason = _guard(df, s)
            if reason:
                _log(f"  ✗ {s} 写入前校验未通过: {reason} —— 拒绝写入，保留现有数据")
                continue
            staged[s] = df
            _log(f"  ✓ {s} {len(df)} 行  {df['date'].iloc[0]} ~ {df['date'].iloc[-1]}  "
                 f"close非空率 {df['close'].notna().mean():.1%}")

        if not staged:
            _log("无品种通过校验，未写入任何数据")
            sys.exit(1)

        if args.dry_run:
            _log("dry-run 模式：跳过写库。以下为预演结果：")
            for s, df in staged.items():
                n0 = before[s][0]
                _log(f"  {s}: {n0} -> 预计 {len(df)} 行 (净增约 {len(df) - n0} 行)")
            return

        _log("开始幂等写入 (INSERT OR REPLACE，只增不减)...")
        for s, df in staged.items():
            written = save_gold_sge_hist(conn, df)
            after = conn.execute(
                "SELECT COUNT(*), MIN(date), MAX(date) FROM " + TABLE + " WHERE symbol=?", (s,)
            ).fetchone()
            _log(f"  ✓ {s}: 写入 {written} 行 -> 库内 {after[0]} 行  {after[1]} ~ {after[2]}")

        _verify(conn, KNOWN_SYMBOLS)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
