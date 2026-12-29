# -*- coding: utf-8 -*-
r"""Tier A 期权真实 IV / 单合约日线缓存回填（只读分析缓存表，不改既有业务表）。

两张新表：
  - option_iv_daily      上交所每日期权风险指标（官方 IV + 5 Greeks），来源 ak.option_risk_indicator_sse
  - option_contract_daily 新浪单合约全历史日线（OHLC + 成交量），来源 ak.option_sse_daily_sina

铁律
----
1. 写前备份生产库（scripts/backup_db.backup_database），只写上述两张新表，INSERT OR IGNORE 幂等。
2. 非交易日不发起请求；失败逐日记录，不静默跳过；IV/Greeks 缺失保持 None，禁填 0。
3. CONTRACT_ID 解析 100% 覆盖上交所 ETF 期权（^\d{6}[CP]\d{4}[A-Z]\d{5}$），
   strike = 后 5 位 / 1000（02900 -> 2.900 元）；A 为调整合约标记，M 为标准合约。
4. 合约日线只回填「Tier A 策略实际会选中的认沽合约」，避免全市场逐合约遍历。
"""
from __future__ import annotations

import argparse
import json
import re
import sqlite3
import sys
import time
from datetime import date
from pathlib import Path
from typing import Callable, Dict, Iterable, List, Optional, Tuple

import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import DATABASE_PATH  # noqa: E402
from src.utils.trading_calendar import get_trading_days, is_trading_day, uncovered_years  # noqa: E402

IV_TABLE = "option_iv_daily"
CONTRACT_TABLE = "option_contract_daily"
SOURCE_IV = "option_risk_indicator_sse"
SOURCE_CONTRACT = "option_sse_daily_sina"
CONTRACT_ID_PAT = re.compile(r"^(\d{6})([CP])(\d{4})([A-Z])(\d{5})$")

IV_COLUMNS = [
    "date", "security_id", "contract_id", "contract_symbol",
    "underlying", "cp", "expiry_ym", "contract_flag", "strike",
    "delta", "theta", "gamma", "vega", "rho", "iv", "source",
]
CONTRACT_COLUMNS = [
    "date", "security_id", "contract_id",
    "open", "high", "low", "close", "volume", "source",
]

DDL_IV = f"""
CREATE TABLE IF NOT EXISTS {IV_TABLE} (
    date TEXT NOT NULL,
    security_id TEXT NOT NULL,
    contract_id TEXT NOT NULL,
    contract_symbol TEXT,
    underlying TEXT,
    cp TEXT,
    expiry_ym TEXT,
    contract_flag TEXT,
    strike REAL,
    delta REAL,
    theta REAL,
    gamma REAL,
    vega REAL,
    rho REAL,
    iv REAL,
    source TEXT,
    PRIMARY KEY (date, contract_id)
)
"""
DDL_CONTRACT = f"""
CREATE TABLE IF NOT EXISTS {CONTRACT_TABLE} (
    date TEXT NOT NULL,
    security_id TEXT NOT NULL,
    contract_id TEXT,
    open REAL,
    high REAL,
    low REAL,
    close REAL,
    volume REAL,
    source TEXT,
    PRIMARY KEY (date, security_id)
)
"""


def parse_contract_id(contract_id: str) -> Optional[Dict]:
    """解析上交所 ETF 期权合约代码，失败返回 None（不猜）。"""
    m = CONTRACT_ID_PAT.match(str(contract_id or "").strip().upper())
    if not m:
        return None
    und, cp, ym, flag, k5 = m.groups()
    return {
        "underlying": und,
        "cp": cp,
        "expiry_ym": ym,
        "contract_flag": flag,
        "strike": int(k5) / 1000.0,
    }


def _to_float(v):
    if v is None or (isinstance(v, float) and pd.isna(v)) or str(v).strip() in ("", "None", "nan"):
        return None
    try:
        f = float(v)
        return None if pd.isna(f) else f
    except (TypeError, ValueError):
        return None


def _norm_date(v) -> Optional[str]:
    if v is None:
        return None
    s = str(v).strip()
    if len(s) >= 10 and s[4] == "-":
        return s[:10]
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return None


def normalize_iv_frame(df: pd.DataFrame) -> Tuple[pd.DataFrame, int]:
    """官方风险指标原始 df -> 标准列；返回 (df, 未解析合约代码行数)。"""
    need = {"TRADE_DATE", "SECURITY_ID", "CONTRACT_ID", "CONTRACT_SYMBOL",
            "DELTA_VALUE", "THETA_VALUE", "GAMMA_VALUE", "VEGA_VALUE", "RHO_VALUE",
            "IMPLC_VOLATLTY"}
    if df is None or df.empty or not need.issubset(df.columns):
        return pd.DataFrame(columns=IV_COLUMNS), -1
    out = []
    unparsed = 0
    for r in df.to_dict("records"):
        cid = str(r["CONTRACT_ID"]).strip().upper()
        p = parse_contract_id(cid)
        if p is None:
            unparsed += 1
        out.append({
            "date": _norm_date(r["TRADE_DATE"]),
            "security_id": str(r["SECURITY_ID"]).strip(),
            "contract_id": cid,
            "contract_symbol": str(r["CONTRACT_SYMBOL"]).strip(),
            "underlying": p["underlying"] if p else None,
            "cp": p["cp"] if p else None,
            "expiry_ym": p["expiry_ym"] if p else None,
            "contract_flag": p["contract_flag"] if p else None,
            "strike": p["strike"] if p else None,
            "delta": _to_float(r["DELTA_VALUE"]),
            "theta": _to_float(r["THETA_VALUE"]),
            "gamma": _to_float(r["GAMMA_VALUE"]),
            "vega": _to_float(r["VEGA_VALUE"]),
            "rho": _to_float(r["RHO_VALUE"]),
            "iv": _to_float(r["IMPLC_VOLATLTY"]),
            "source": SOURCE_IV,
        })
    res = pd.DataFrame(out, columns=IV_COLUMNS)
    res = res[res["date"].notna() & res["contract_id"].notna()]
    return res, unparsed


def normalize_contract_frame(df: pd.DataFrame, security_id: str,
                             contract_id: Optional[str] = None) -> pd.DataFrame:
    """新浪单合约日线原始 df -> 标准列。"""
    need = {"日期", "开盘", "最高", "最低", "收盘", "成交量"}
    if df is None or df.empty or not need.issubset(df.columns):
        return pd.DataFrame(columns=CONTRACT_COLUMNS)
    out = []
    for r in df.to_dict("records"):
        d = _norm_date(r["日期"])
        if not d:
            continue
        out.append({
            "date": d,
            "security_id": str(security_id).strip(),
            "contract_id": contract_id,
            "open": _to_float(r["开盘"]),
            "high": _to_float(r["最高"]),
            "low": _to_float(r["最低"]),
            "close": _to_float(r["收盘"]),
            "volume": _to_float(r["成交量"]),
            "source": SOURCE_CONTRACT,
        })
    return pd.DataFrame(out, columns=CONTRACT_COLUMNS)


def create_tables(conn: sqlite3.Connection) -> None:
    conn.execute(DDL_IV)
    conn.execute(DDL_CONTRACT)
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{IV_TABLE}_und ON {IV_TABLE}(date, underlying, cp)")
    conn.execute(f"CREATE INDEX IF NOT EXISTS idx_{CONTRACT_TABLE}_cid ON {CONTRACT_TABLE}(security_id, date)")
    conn.commit()


def insert_frame(conn: sqlite3.Connection, df: pd.DataFrame, table: str) -> int:
    """INSERT OR IGNORE 幂等写入，返回实际新增行数。"""
    if df is None or df.empty:
        return 0
    cols = IV_COLUMNS if table == IV_TABLE else CONTRACT_COLUMNS
    sql = f"INSERT OR IGNORE INTO {table} ({','.join(cols)}) VALUES ({','.join(['?'] * len(cols))})"
    rows = [[None if pd.isna(v) else (float(v) if isinstance(v, (int, float)) else v)
             for v in rec] for rec in df[cols].itertuples(index=False, name=None)]
    before = conn.total_changes
    conn.executemany(sql, rows)
    conn.commit()
    return conn.total_changes - before


def _with_retry(fn: Callable, retries: int = 3, pause: float = 0.8):
    last = None
    for i in range(retries):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001 - 网络异常按重试并记录
            last = e
            if i + 1 < retries:
                time.sleep(pause * (i + 1))
    raise last


def fetch_iv_day(day: str, retries: int = 3) -> pd.DataFrame:
    import akshare as ak
    raw = _with_retry(lambda: ak.option_risk_indicator_sse(date=day.replace("-", "")), retries=retries)
    norm, unparsed = normalize_iv_frame(raw)
    if unparsed < 0:
        raise ValueError(f"official risk indicator schema mismatch on {day}")
    return norm


def fetch_contract_history(security_id: str, contract_id: Optional[str] = None,
                           retries: int = 3) -> pd.DataFrame:
    import akshare as ak
    raw = _with_retry(lambda: ak.option_sse_daily_sina(symbol=str(security_id)), retries=retries)
    return normalize_contract_frame(raw, security_id, contract_id)


def _iv_date_list(start: str, end: str) -> List[str]:
    unc = uncovered_years(start, end)
    if unc:
        raise ValueError(f"交易日历未覆盖年份 {unc}，拒绝静默退化")
    return [str(d) for d in get_trading_days(start, end) if is_trading_day(d)]


def run_iv_backfill(conn: sqlite3.Connection, start: str, end: str,
                    log: Callable[[str], None] = print, retries: int = 3,
                    max_days: Optional[int] = None) -> dict:
    """逐交易日回填官方 IV + Greeks。失败日期显式列出，不静默。"""
    create_tables(conn)
    days = _iv_date_list(start, end)
    if max_days:
        days = days[:max_days]
    stat = {"days_total": len(days), "days_ok": 0, "days_failed": 0,
            "rows_fetched": 0, "rows_inserted": 0, "unparsed_contracts": 0,
            "failed_dates": [], "elapsed_sec": 0.0}
    t0 = time.time()
    for idx, d in enumerate(days, 1):
        try:
            df = fetch_iv_day(d, retries=retries)
        except Exception as e:  # noqa: BLE001
            stat["days_failed"] += 1
            stat["failed_dates"].append({"date": d, "error": f"{type(e).__name__}: {str(e)[:160]}"})
            log(f"[IV FAIL] {d} {type(e).__name__}: {str(e)[:120]}")
            continue
        stat["days_ok"] += 1
        stat["rows_fetched"] += len(df)
        stat["rows_inserted"] += insert_frame(conn, df, IV_TABLE)
        if idx % 100 == 0 or idx == len(days):
            log(f"[IV] {idx}/{len(days)} {d} rows={len(df)} inserted_total={stat['rows_inserted']} "
                f"elapsed={time.time() - t0:.1f}s")
    stat["elapsed_sec"] = round(time.time() - t0, 1)
    return stat


def select_tier_a_contracts(conn: sqlite3.Connection,
                            underlyings: Iterable[str] = ("510300", "510500", "588000"),
                            protection_pcts: Iterable[float] = (3.0, 5.0, 10.0),
                            min_days: int = 7, max_days: int = 45) -> pd.DataFrame:
    """按 Tier A 策略选样规则从 option_iv_daily 挑选合约代码（去重）。

    选样等价 _build_entry_plan：近月到期（min_days~max_days 自然日）、认沽、
    strike 最接近 S*(1-protection_pct/100)，S 取 etf_price_history 当日收盘价。
    """
    from src.analysis.etf_option_backtest import round_strike
    from src.analysis.etf_option_pricing import expiry_from_ym

    u_list = list(underlyings)
    q = f"SELECT DISTINCT date FROM {IV_TABLE}"
    days = [r[0] for r in conn.execute(q).fetchall()]
    px = pd.read_sql_query(
        "SELECT date, code, close FROM etf_price_history WHERE code IN ({})".format(
            ",".join("?" for _ in u_list)), conn, params=u_list)
    if px.empty:
        return pd.DataFrame(columns=["security_id", "contract_id", "underlying", "expiry_ym", "strike", "anchor_date"])
    px["date"] = px["date"].astype(str).str.slice(0, 10)
    px_map = {(str(r["date"]), str(r["code"])): _to_float(r["close"]) for r in px.to_dict("records")}
    iv = pd.read_sql_query(
        f"SELECT date, security_id, contract_id, underlying, cp, expiry_ym, strike, iv "
        f"FROM {IV_TABLE} WHERE cp='P' AND underlying IN ({{}})".format(
            ",".join("?" for _ in u_list)), conn, params=u_list)
    if iv.empty:
        return pd.DataFrame(columns=["security_id", "contract_id", "underlying", "expiry_ym", "strike", "anchor_date"])
    iv = iv[iv["iv"].notna() & (iv["iv"] > 0.01) & (iv["iv"] < 2.0)].copy()
    exp_map = {ym: expiry_from_ym(ym) for ym in iv["expiry_ym"].astype(str).unique()}
    iv["_exp"] = iv["expiry_ym"].astype(str).map(exp_map)
    iv["strike"] = pd.to_numeric(iv["strike"], errors="coerce")
    iv = iv[iv["_exp"].notna() & iv["strike"].notna() & (iv["strike"] > 0)]
    if iv.empty:
        return pd.DataFrame(columns=["security_id", "contract_id", "underlying", "expiry_ym", "strike", "anchor_date"])
    iv["_dt"] = [(e - date.fromisoformat(d)).days for d, e in zip(iv["date"], iv["_exp"])]
    iv = iv[(iv["_dt"] >= min_days) & (iv["_dt"] <= max_days)]
    picks = []
    for (d, u), sub in iv.groupby(["date", "underlying"], sort=True):
        if u not in u_list:
            continue
        S = px_map.get((d, u))
        if not S or S <= 0:
            continue
        tol = 0.25 * max(1.0, S * 0.01)
        strikes = sub["strike"].to_numpy(dtype=float)
        for pct in protection_pcts:
            K = round_strike(S * (1.0 - pct / 100.0), S)
            idx = int(np.argmin(np.abs(strikes - K)))
            if abs(strikes[idx] - K) > tol:
                continue
            r = sub.iloc[idx]
            picks.append({
                "date": d, "security_id": str(r["security_id"]), "contract_id": str(r["contract_id"]),
                "underlying": u, "expiry_ym": str(r["expiry_ym"]), "strike": float(r["strike"]),
                "anchor_date": d,
            })
    res = pd.DataFrame(picks)
    if res.empty:
        return res
    return res.drop_duplicates(subset=["security_id"], keep="first").sort_values(
        ["underlying", "expiry_ym", "strike"]).reset_index(drop=True)


def run_contract_backfill(conn: sqlite3.Connection, picks: pd.DataFrame,
                          log: Callable[[str], None] = print,
                          retries: int = 3, max_contracts: Optional[int] = None) -> dict:
    create_tables(conn)
    if picks is None or picks.empty:
        return {"n_contracts": 0, "ok": 0, "failed": [], "rows_inserted": 0, "elapsed_sec": 0.0}
    if max_contracts:
        picks = picks.head(max_contracts)
    stat = {"n_contracts": len(picks), "ok": 0, "failed": [],
            "rows_inserted": 0, "elapsed_sec": 0.0}
    t0 = time.time()
    for i, r in enumerate(picks.to_dict("records"), 1):
        sid = str(r["security_id"])
        try:
            df = fetch_contract_history(sid, r.get("contract_id"), retries=retries)
        except Exception as e:  # noqa: BLE001
            stat["failed"].append({"security_id": sid, "contract_id": r.get("contract_id"),
                                   "error": f"{type(e).__name__}: {str(e)[:160]}"})
            log(f"[CONTRACT FAIL] {sid} {type(e).__name__}: {str(e)[:120]}")
            continue
        stat["ok"] += 1
        stat["rows_inserted"] += insert_frame(conn, df, CONTRACT_TABLE)
        if i % 100 == 0 or i == len(picks):
            log(f"[CONTRACT] {i}/{len(picks)} sid={sid} rows={len(df)} "
                f"inserted_total={stat['rows_inserted']} elapsed={time.time() - t0:.1f}s")
    stat["elapsed_sec"] = round(time.time() - t0, 1)
    return stat


def verify_cache(conn: sqlite3.Connection) -> dict:
    create_tables(conn)
    out = {"iv_rows": 0, "iv_dates": 0, "contract_rows": 0, "contract_securities": 0,
           "iv_by_underlying": {}, "iv_valid_ratio": None, "year_coverage": {}}
    out["iv_rows"] = conn.execute(f"SELECT COUNT(*) FROM {IV_TABLE}").fetchone()[0]
    out["iv_dates"] = conn.execute(f"SELECT COUNT(DISTINCT date) FROM {IV_TABLE}").fetchone()[0]
    valid = conn.execute(
        f"SELECT SUM(CASE WHEN iv>0 AND iv<2 THEN 1 ELSE 0 END) FROM {IV_TABLE}").fetchone()[0] or 0
    out["iv_valid_ratio"] = round(valid / out["iv_rows"], 4) if out["iv_rows"] else None
    for u, n, mn, mx in conn.execute(
            f"SELECT underlying, COUNT(*), MIN(date), MAX(date) FROM {IV_TABLE} "
            f"WHERE underlying IS NOT NULL GROUP BY underlying ORDER BY underlying").fetchall():
        out["iv_by_underlying"][u] = {"rows": n, "min_date": mn, "max_date": mx}
    for y, n in conn.execute(
            f"SELECT substr(date,1,4), COUNT(DISTINCT date) FROM {IV_TABLE} GROUP BY 1 ORDER BY 1").fetchall():
        out["year_coverage"][y] = n
    out["contract_rows"] = conn.execute(f"SELECT COUNT(*) FROM {CONTRACT_TABLE}").fetchone()[0]
    out["contract_securities"] = conn.execute(
        f"SELECT COUNT(DISTINCT security_id) FROM {CONTRACT_TABLE}").fetchone()[0]
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Tier A 期权 IV/合约日线缓存回填（写前备份）")
    ap.add_argument("--start", default="2019-12-20")
    ap.add_argument("--end", default="2026-12-28")
    ap.add_argument("--db", default=str(DATABASE_PATH))
    ap.add_argument("--apply", action="store_true", help="真正写库；默认只 dry-run")
    ap.add_argument("--no-backup", action="store_true")
    ap.add_argument("--skip-iv", action="store_true")
    ap.add_argument("--contracts", action="store_true", help="从已缓存 IV 挑选并回填单合约日线")
    ap.add_argument("--max-days", type=int, default=None)
    ap.add_argument("--max-contracts", type=int, default=None)
    ap.add_argument("--out", default=None, help="统计 JSON 输出路径")
    args = ap.parse_args()

    conn = sqlite3.connect(args.db)
    result: Dict = {"args": vars(args)}
    if not args.apply:
        result["mode"] = "dry_run"
        if not args.skip_iv:
            days = _iv_date_list(args.start, args.end)
            result["iv_trading_days"] = len(days)
            result["sample_first_day_rows"] = len(fetch_iv_day(days[0])) if days else 0
        if args.contracts:
            result["selected_contracts"] = len(select_tier_a_contracts(conn))
        result["verify"] = verify_cache(conn)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        conn.close()
        return 0

    if not args.no_backup:
        from scripts.backup_db import backup_database
        bp = backup_database()
        result["backup"] = str(bp)
        print(f"[BACKUP] {bp}")

    if not args.skip_iv:
        result["iv"] = run_iv_backfill(conn, args.start, args.end, max_days=args.max_days)
    if args.contracts:
        picks = select_tier_a_contracts(conn)
        result["n_selected_contracts"] = len(picks)
        result["contracts"] = run_contract_backfill(conn, picks, max_contracts=args.max_contracts)
    result["verify"] = verify_cache(conn)
    result["mode"] = "apply"
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if args.out:
        Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
