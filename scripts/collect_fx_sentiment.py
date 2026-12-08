#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
外汇投机情绪（XAUUSD / USDX）采集落库脚本。

============================ 背景（2026-12-08 诊断） ============================
`tabs/gold_components/international_comparison.py` 的
`fetch_fx_sentiment_daily` 从 2025-06-01 起逐工作日串行请求
`ak.macro_fx_sentiment`（约 397 次），但金十 API 现已限制「只能查最近约
一个月历史」：窗口外请求返回 HTTP 200 但 body `status:403`，akshare 解析
抛 KeyError，而原函数把该异常静默吞掉 —— 结果 94.5% 的请求是无效请求，
情绪分析长期近乎空数据，且首刷耗时数分钟。

============================ 本脚本做什么（方案 B+C+A） ============================
- A 收窄：只请求近 `--days` 天（默认 30，覆盖金十近月窗口）的工作日；
- C 并发：ThreadPoolExecutor 并发请求（默认 4 workers，保守避免限流）；
- B 落库：成功取到的值幂等写入 `market_sentiment` 长表，indicator_code 为
  `FX_XAUUSD_SENTIMENT` / `FX_USDX_SENTIMENT`（与 MARGIN_*/PLEDGE_* 不冲突），
  之后渲染层直接读库，一次采集长期复用，彻底摆脱窗口限制；
- 不静默吞异常：逐日记录失败原因与失败数，汇总输出；只有至少
  `--min-success` 天成功才写库（全失败时拒绝写入，不污染库）。

============================ 用法 ============================
    venv313/Scripts/python.exe scripts/collect_fx_sentiment.py --dry-run
    venv313/Scripts/python.exe scripts/collect_fx_sentiment.py
    venv313/Scripts/python.exe scripts/collect_fx_sentiment.py --days 25 --workers 3
    venv313/Scripts/python.exe scripts/collect_fx_sentiment.py --verify

注意：
  - 只写 `market_sentiment` 一张表的两个 FX indicator_code，不碰其它行。
  - 写入走 save_market_sentiment（INSERT OR REPLACE，UNIQUE(date, code)）幂等。
  - 单日接口本身只支持单日查询（start_date == end_date），无法区间批量。
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

TABLE = "market_sentiment"
CODE_XAU = "FX_XAUUSD_SENTIMENT"
CODE_USDX = "FX_USDX_SENTIMENT"
CODES = (CODE_XAU, CODE_USDX)


def _log(msg: str):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def _db():
    from data_loader import get_db_connection
    return get_db_connection()


def _trade_dates(days: int):
    """近 days 天的工作日日期串列表（YYYYMMDD）。"""
    import pandas as pd
    end = pd.Timestamp.now().normalize()
    start = end - pd.Timedelta(days=days - 1)
    return [d.strftime("%Y%m%d") for d in pd.bdate_range(start=start, end=end)]


def fetch_one_day(ds: str) -> dict | None:
    """取单个交易日的 XAUUSD/USDX 情绪均值。失败返回 None（带原因登记）。"""
    import akshare as ak
    try:
        df = ak.macro_fx_sentiment(start_date=ds, end_date=ds)
        if df is None or df.empty:
            return {"date": ds, "error": "empty"}
        out = {"date": ds}
        got = False
        for col, key in (("XAUUSD", "xauusd"), ("USDX", "usdx")):
            if col in df.columns:
                import pandas as pd
                v = pd.to_numeric(df[col], errors="coerce").mean()
                if pd.notna(v):
                    out[key] = round(float(v), 4)
                    got = True
        if not got:
            return {"date": ds, "error": "no_xauusd_usdx_column"}
        return out
    except Exception as e:  # noqa: BLE001 - 逐日隔离，任何异常都登记为失败
        return {"date": ds, "error": f"{type(e).__name__}: {str(e)[:80]}"}


def collect(dates: list, workers: int) -> tuple[list, list]:
    """并发采集，返回 (成功记录列表, 失败记录列表)。"""
    ok, fail = [], []
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futures = {ex.submit(fetch_one_day, ds): ds for ds in dates}
        for fut in as_completed(futures):
            ds = futures[fut]
            try:
                r = fut.result()
            except Exception as e:  # noqa: BLE001
                fail.append({"date": ds, "error": f"future: {type(e).__name__}"})
                continue
            if r is None or "error" in r:
                fail.append(r or {"date": ds, "error": "none"})
            else:
                ok.append(r)
    ok.sort(key=lambda x: x["date"])
    fail.sort(key=lambda x: x["date"])
    return ok, fail


def _to_records(ok: list) -> list:
    """把采集结果转成 market_sentiment 长表记录。"""
    records = []
    for r in ok:
        d = pd_ts(r["date"])
        if "xauusd" in r:
            records.append({
                "date": d, "indicator_code": CODE_XAU, "name": "XAUUSD投机情绪多空比",
                "value": r["xauusd"], "change_value": None, "change_pct": None,
                "source": "JIN10_FX_SENTIMENT",
            })
        if "usdx" in r:
            records.append({
                "date": d, "indicator_code": CODE_USDX, "name": "USDX投机情绪多空比",
                "value": r["usdx"], "change_value": None, "change_pct": None,
                "source": "JIN10_FX_SENTIMENT",
            })
    return records


def pd_ts(ds: str) -> str:
    """YYYYMMDD -> YYYY-MM-DD，与库内其它 indicator 日期格式一致。"""
    return f"{ds[:4]}-{ds[4:6]}-{ds[6:]}"


def _verify(conn):
    import pandas as pd
    print("=" * 70)
    print("=== market_sentiment 外汇情绪数据验证 ===")
    for code in CODES:
        df = pd.read_sql_query(
            "SELECT date, value FROM " + TABLE + " WHERE indicator_code=? ORDER BY date",
            conn, params=(code,),
        )
        if df.empty:
            print(f"  {code:<22} (无数据)")
            continue
        print(f"  {code:<22} {len(df):>4} 行  {df['date'].min()} ~ {df['date'].max()}  "
              f"最新值 {df['value'].iloc[-1]:.2f}")
    print("=" * 70)


def main():
    ap = argparse.ArgumentParser(description="外汇投机情绪采集落库")
    ap.add_argument("--days", type=int, default=30, help="回看自然日数，默认30（覆盖金十近月窗口）")
    ap.add_argument("--workers", type=int, default=4, help="并发线程数，默认4")
    ap.add_argument("--min-success", type=int, default=3, help="至少成功天数才写库，默认3")
    ap.add_argument("--dry-run", action="store_true", help="只采集与汇总，不写库")
    ap.add_argument("--verify", action="store_true", help="仅验证当前库内情绪数据")
    args = ap.parse_args()

    conn = _db()
    try:
        if args.verify:
            _verify(conn)
            return

        dates = _trade_dates(args.days)
        _log(f"采集窗口: 近{args.days}天 -> {len(dates)} 个工作日 "
             f"({dates[0]} ~ {dates[-1]}), 并发={args.workers}")

        t0 = time.time()
        ok, fail = collect(dates, args.workers)
        elapsed = time.time() - t0
        _log(f"采集完成: 成功 {len(ok)} / 失败 {len(fail)} / 总 {len(dates)}, 耗时 {elapsed:.1f}s")
        if fail:
            # 去重失败原因，避免刷屏；明确记录失败数而非静默吞
            reasons = {}
            for f in fail:
                reasons[f.get("error", "?")] = reasons.get(f.get("error", "?"), 0) + 1
            _log(f"  失败明细(去重): {reasons}")
            sample = ", ".join(f["date"] for f in fail[:6])
            _log(f"  失败日期样例: {sample}{' ...' if len(fail) > 6 else ''}")

        if not ok:
            _log("无成功采集，未写入任何数据")
            sys.exit(1)

        records = _to_records(ok)
        if args.dry_run:
            _log(f"dry-run 模式：跳过写库。预演 {len(ok)} 天成功 -> {len(records)} 条记录")
            for r in ok[:5]:
                _log(f"  {pd_ts(r['date'])} XAUUSD={r.get('xauusd')} USDX={r.get('usdx')}")
            return

        if len(ok) < args.min_success:
            _log(f"成功天数 {len(ok)} < 阈值 {args.min_success}，拒绝写入（避免稀疏数据污染）")
            sys.exit(1)

        from src.data_sources.macro_daily import save_market_sentiment
        written = save_market_sentiment(conn, records)
        _log(f"幂等写入 {written} 条 -> {TABLE}")
        _verify(conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
