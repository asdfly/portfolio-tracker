"""2026 年指数 ETF 均线偏离交易策略回测（只读生产库 + 新浪/自选股交叉验证的中证2000 ETF）。

策略口径（主口径）：
- 监测日：每周一、每周四（须为交易日，且当日有行情）
- 参考均线：MA10 / MA20 = 前 10 / 20 个交易日「收盘价」均值（shift(1)，无未来函数）
- 买入信号：当日开盘价 < 0.90 × MA10 ⇒ 买入 10,000 元（按开盘价成交）
- 卖出信号：当日开盘价 > 1.10 × MA20 ⇒ 卖出 10,000 元市值份额（按开盘价成交，不超过持仓）
- 初始状态：现金 100,000 元、持仓 0 份；期末按 2026-12-25 收盘价市值结算
- 不计手续费、滑点、冲击成本与分红再投（主口径）；价格采用前复权口径

数据纪律：生产库只读；中证2000 ETF（563300）来自新浪日线，并以 westock MCP 前复权 K 线交叉核验。
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import akshare as ak
import pandas as pd

ROOT = Path("D:/HuaweiMoveData/Users/HUAWEI/Documents/lingxi-claw/portfolio_tracker")
OUT = ROOT / "deliverables" / "2026_ma_deviation_backtest"
DB = ROOT / "data" / "database" / "portfolio.db"
START = "2026-01-01"
END = "2026-12-25"          # 2026 年最后一个已收盘交易日（12-28 为盘中）
WARMUP = "2025-08-01"       # 保证 2026 首个监测日 MA20 已就绪
INIT_CASH = 100_000.0
TICKET = 10_000.0
MONITOR_WEEKDAYS = (0, 3)   # 周一、周四

TARGETS = [
    ("创业板50ETF", "159949", "sz159949", "本地库(Westen/新浪前复权一致)"),
    ("科创50ETF", "588000", "sh588000", "本地库(新浪一致)"),
    ("沪深300ETF", "510300", "sh510300", "本地库(新浪一致)"),
    ("中证1000ETF", "512100", "sh512100", "本地库(新浪一致)"),
    ("中证2000ETF", "563300", "sh563300", "新浪日线(与 westock qfq 交叉一致)"),
]
SENSITIVITY_EXTRA = [("创业板ETF(易方达)", "159915", "sz159915", "新浪日线(敏感性对照)")]

# westock MCP data_kline(code=sh563300, fq=qfq) 锚点交叉验证
WESTOCK_563300_ANCHORS = {
    "2026-12-22": (1.213, 1.219, 1.189, 1.192),
    "2026-12-23": (1.195, 1.198, 1.159, 1.162),
    "2026-12-24": (1.166, 1.189, 1.161, 1.176),
    "2026-12-25": (1.178, 1.180, 1.136, 1.138),
}


def load_db_etf(code: str) -> pd.DataFrame:
    con = sqlite3.connect(f"file:{DB.as_posix()}?mode=ro", uri=True)
    try:
        df = pd.read_sql_query(
            "SELECT date, open, high, low, close, volume FROM etf_price_history "
            "WHERE code=? AND date>=? AND date<=? ORDER BY date",
            con, params=(code, WARMUP, END),
        )
    finally:
        con.close()
    df["date"] = df["date"].astype(str)
    return df


def load_sina_etf(symbol: str) -> pd.DataFrame:
    df = ak.fund_etf_hist_sina(symbol=symbol)
    df["date"] = df["date"].astype(str)
    df = df[(df["date"] >= WARMUP) & (df["date"] <= END)]
    return df[["date", "open", "high", "low", "close", "volume"]].reset_index(drop=True)


def verify_sina_563300(df: pd.DataFrame) -> dict:
    checks = []
    for d, expected in WESTOCK_563300_ANCHORS.items():
        row = df[df["date"] == d]
        got = tuple(float(row.iloc[0][k]) for k in ("open", "high", "low", "close")) if len(row) else None
        checks.append({"date": d, "westock_qfq": list(expected), "sina": list(got) if got else None,
                       "match": got == expected})
    return {"all_match": all(c["match"] for c in checks), "checks": checks}


def prepare(df: pd.DataFrame, buy_disc: float = 0.10, sell_prem: float = 0.10,
            ma_field: str = "close") -> pd.DataFrame:
    d = df.copy().reset_index(drop=True)
    d["dt"] = pd.to_datetime(d["date"])
    d["ma10"] = d[ma_field].shift(1).rolling(10).mean()
    d["ma20"] = d[ma_field].shift(1).rolling(20).mean()
    d["buy_line"] = d["ma10"] * (1 - buy_disc)
    d["sell_line"] = d["ma20"] * (1 + sell_prem)
    d["weekday"] = d["dt"].dt.weekday
    d["is_monitor"] = d["weekday"].isin(MONITOR_WEEKDAYS) & (d["date"] >= START) & (d["date"] <= END)
    d["buy_sig"] = d["is_monitor"] & (d["open"] < d["buy_line"])
    d["sell_sig"] = d["is_monitor"] & (d["open"] > d["sell_line"])
    return d


def simulate(d: pd.DataFrame, init_cash: float = INIT_CASH, ticket: float = TICKET) -> dict:
    cash, shares = init_cash, 0.0
    trades, equity = [], []
    peak = init_cash
    max_dd = 0.0
    cumulative_invested = 0.0
    rows = d[(d["date"] >= START) & (d["date"] <= END)].reset_index(drop=True)
    for _, r in rows.iterrows():
        action = "HOLD"
        if bool(r["buy_sig"]) and bool(r["sell_sig"]):
            action = "CONFLICT_SKIP"
        elif bool(r["buy_sig"]) and cash >= ticket - 1e-9:
            qty = ticket / r["open"]
            cash -= ticket
            shares += qty
            cumulative_invested += ticket
            action = "BUY"
            trades.append({
                "date": r["date"], "action": action, "open": round(float(r["open"]), 4),
                "ma10": round(float(r["ma10"]), 4), "ma20": round(float(r["ma20"]), 4),
                "dev_vs_ma10_pct": round(float(r["open"] / r["ma10"] - 1) * 100, 2),
                "dev_vs_ma20_pct": round(float(r["open"] / r["ma20"] - 1) * 100, 2),
                "amount": round(ticket, 2), "shares": round(qty, 4), "cash_after": round(cash, 2),
                "shares_after": round(shares, 4),
            })
        elif bool(r["sell_sig"]) and shares > 1e-9:
            qty = min(shares, ticket / r["open"])
            proceeds = qty * r["open"]
            cash += proceeds
            shares -= qty
            cumulative_invested -= proceeds
            action = "SELL"
            trades.append({
                "date": r["date"], "action": action, "open": round(float(r["open"]), 4),
                "ma10": round(float(r["ma10"]), 4), "ma20": round(float(r["ma20"]), 4),
                "dev_vs_ma10_pct": round(float(r["open"] / r["ma10"] - 1) * 100, 2),
                "dev_vs_ma20_pct": round(float(r["open"] / r["ma20"] - 1) * 100, 2),
                "amount": round(proceeds, 2), "shares": round(qty, 4), "cash_after": round(cash, 2),
                "shares_after": round(shares, 4),
            })
        elif bool(r["buy_sig"]) or bool(r["sell_sig"]):
            action = "SKIP_NO_CASH" if bool(r["buy_sig"]) else "SKIP_NO_HOLDING"
        eq = cash + shares * r["close"]
        peak = max(peak, eq)
        max_dd = max(max_dd, (peak - eq) / peak)
        equity.append({"date": r["date"], "equity": round(eq, 2), "close": round(float(r["close"]), 4),
                       "cash": round(cash, 2), "shares": round(shares, 4), "action": action})

    end_eq = equity[-1]["equity"]
    first_open = float(rows.iloc[0]["open"])
    last_close = float(rows.iloc[-1]["close"])
    bh_final = init_cash * last_close / first_open
    buys = [t for t in trades if t["action"] == "BUY"]
    sells = [t for t in trades if t["action"] == "SELL"]
    return {
        "init_cash": init_cash,
        "end_equity": round(end_eq, 2),
        "pnl": round(end_eq - init_cash, 2),
        "return_pct": round((end_eq / init_cash - 1) * 100, 2),
        "buy_hold_final": round(bh_final, 2),
        "buy_hold_return_pct": round((bh_final / init_cash - 1) * 100, 2),
        "excess_vs_bh_pct": round((end_eq - bh_final) / init_cash * 100, 2),
        "max_drawdown_pct": round(max_dd * 100, 2),
        "n_buy": len(buys), "n_sell": len(sells),
        "buy_amount": round(sum(t["amount"] for t in buys), 2),
        "sell_amount": round(sum(t["amount"] for t in sells), 2),
        "net_invested": round(cumulative_invested, 2),
        "end_cash": round(cash, 2),
        "end_shares": round(shares, 4),
        "end_position_value": round(shares * last_close, 2),
        "n_monitor_days": int(d["is_monitor"].sum()),
        "n_buy_signals": int(d["buy_sig"].sum()),
        "n_sell_signals": int(d["sell_sig"].sum()),
        "n_conflicts": int((d["buy_sig"] & d["sell_sig"]).sum()),
        "trades": trades,
        "equity_curve": equity,
    }


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(f"file:{DB.as_posix()}?mode=ro", uri=True)
    sina_check = {}
    results = {}
    frames = {}

    # 一致性校验：本地库 4 只 vs 新浪同期收盘
    consistency = []
    for name, code, symbol, src in TARGETS + SENSITIVITY_EXTRA:
        sina = load_sina_etf(symbol)
        if code in ("159949", "588000", "510300", "512100"):
            local = load_db_etf(code)
            m = local[["date", "close"]].merge(sina[["date", "close"]], on="date", suffixes=("_db", "_sina"))
            diffs = (m["close_db"] - m["close_sina"]).abs()
            consistency.append({"code": code, "overlap": len(m), "max_abs_diff": round(float(diffs.max()), 6),
                                "match": bool((diffs < 1e-6).all())})
            df = local
        else:
            df = sina
            if code == "563300":
                sina_check = verify_sina_563300(df)
        frames[name] = prepare(df)
        results[name] = {"code": code, "source": src, "primary": simulate(frames[name])}
    con.close()

    # 敏感性分析
    sens = {}
    for name, frame in frames.items():
        sens[name] = {
            "ma10_of_open_5pct": simulate(prepare(frame, buy_disc=0.05, sell_prem=0.05, ma_field="open")),
            "close_ma_5pct": simulate(prepare(frame, buy_disc=0.05, sell_prem=0.05, ma_field="close")),
            "close_ma_15pct": simulate(prepare(frame, buy_disc=0.15, sell_prem=0.15, ma_field="close")),
        }

    payload = {
        "meta": {
            "run_date": "2026-12-28", "period": f"{START} ~ {END}", "last_completed_trading_day": END,
            "adjustment": "qfq(前复权)", "init_cash": INIT_CASH, "ticket": TICKET,
            "monitor_weekdays": {"0": "周一", "3": "周四"},
            "ma_definition": "前 N 个交易日收盘价均值(shift(1), 无未来函数)",
            "buy_rule": "open < 0.90 * MA10", "sell_rule": "open > 1.10 * MA20",
            "cost_assumption": "零手续费/滑点/税费，不含分红再投",
            "db_consistency": consistency, "sina_563300_vs_westock": sina_check,
        },
        "primary": results,
        "sensitivity": sens,
    }
    (OUT / "backtest_results.json").write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")

    # 控制台摘要
    print("=== LOCAL DB vs SINA ===", consistency)
    print("=== SINA 563300 vs WESTOCK QFQ ===", sina_check["all_match"])
    print(f"{'标的':<18}{'监测日':>6}{'买信号':>6}{'卖信号':>6}{'买/卖':>8}{'期末资产':>12}{'收益%':>8}{'持有%':>8}{'超额pct':>9}{'回撤%':>8}")
    for name, r in results.items():
        p = r["primary"]
        print(f"{name:<18}{p['n_monitor_days']:>6}{p['n_buy_signals']:>6}{p['n_sell_signals']:>6}"
              f"{str(p['n_buy'])+'/'+str(p['n_sell']):>8}{p['end_equity']:>12.2f}{p['return_pct']:>8.2f}"
              f"{p['buy_hold_return_pct']:>8.2f}{p['excess_vs_bh_pct']:>9.2f}{p['max_drawdown_pct']:>8.2f}")
    print("chain OK")


if __name__ == "__main__":
    main()
