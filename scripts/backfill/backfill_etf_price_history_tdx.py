#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
经 tdx-connector (通达信) 回填 / 维护 etf_price_history（ETF 日频 OHLCV）。

定位：ETF OHLCV 兜底巡检（2c30f907）的【二段兜底腿】。
- 一段腿：akshare-Sina（_akshare_fetch_westock.py + 本目录 westock 版回填），覆盖全 23 只，
  正常日更主力。
- 二段腿（本脚本）：当一段腿后仍有残留缺口（tail_gaps）且存在 tdx 种子文件时，用 tdx 数据
  对【缺口日】做最低优先级兜底——只填空缺、绝不覆盖既有非-tdx 源行（铁律：勿改已入库行
  source 历史标签）。

为什么 tdx 是「最低优先级兜底」：
- tdx 种子由 gen_tdx_cache.py 产出（默认冻结 2026-10-09 基线，可由 tdx-connector MCP 交互刷新），
  其新鲜度天然弱于 akshare-Sina。若一段腿已写入 akshare_sina/em/tx/westock_mcp 任一行，tdx 不
  允许改写其 source（否则破坏溯源、且用陈旧替新鲜）。
- 仅当某 (date,code) 在库中【完全缺失】时，tdx 才写入（source=tdx）补齐缺口。
- 同源（已是 tdx）行：容差内同值跳过（止 CHURN），超容差才刷新（默认）/拒写（--safe）。

字段映射（tdx 前复权日K）：
- date = Data(YYYYMMDD)，生成器已规整为 YYYY-MM-DD
- close = Close，adj_close = Close（tdx 前复权即前复权）
- volume = Volume：单位「手」（tdx 已按 Unit 除好，最终可用值，禁再换算）
- amount = Amount：单位「元」
- source = 'tdx'（由本脚本写入；CLI --source 可覆盖，但默认即 tdx）

与 westock 版对称：下游读 etf_price_history 不按 source 过滤，故 tdx 行写入且日期
更新后即自动成为 em/tx/akshare_sina 失败时的兜底。幂等：重复运行安全。

用法：
  venv313/Scripts/python.exe scripts/backfill/backfill_etf_price_history_tdx.py \
      --dir scripts/backfill/data --pattern "etf_tdx_*.json" --verify --safe
"""
import argparse
import glob
import json
import math
import os
import sqlite3
import datetime
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from config.settings import DATABASE_PATH  # noqa: E402

SOURCE = "tdx"
_COLS = ["date", "code", "open", "high", "low", "close", "volume", "amount", "adj_close", "source"]

# 异源分歧容差（镜像 westock 版 #2，数值口径一致）：
#  - 四价相对差 <= PRICE_REL_TOL(0.01%) 视为同值；
#  - 成交量差 <= VOL_ABS_TOL(1 手) 或相对差 <= VOL_REL_TOL(0.5%) 视为同值。
PRICE_REL_TOL = 1e-4    # 0.01%
VOL_ABS_TOL = 1.0       # 1 手
VOL_REL_TOL = 5e-3      # 0.5%


def _within_tol(e_o, e_h, e_l, e_c, e_v, o, h, l, c, v):
    """异源/同源五行是否落在容差内（同值）。任一超容差即返回 False（分歧）。"""
    for (a, b) in ((e_o, o), (e_h, h), (e_l, l), (e_c, c)):
        denom = max(abs(a or 0), abs(b or 0))
        if denom == 0:
            if (a or 0) != (b or 0):
                return False
        elif abs((a or 0) - (b or 0)) / denom > PRICE_REL_TOL:
            return False
    vd = abs((e_v or 0) - (v or 0))
    vmax = max(abs(e_v or 0), abs(v or 0))
    if vd > VOL_ABS_TOL and (vmax == 0 or vd / vmax > VOL_REL_TOL):
        return False
    return True


def _f(v):
    """数值安全转换：NaN/Inf/None -> None（sqlite 存 NULL），其余 -> float。"""
    try:
        fv = float(v)
        return fv if math.isfinite(fv) else None
    except (TypeError, ValueError):
        return None


def _intraday_drop_date():
    """返回应剔除的「今日未收盘」日期字符串；今日已收盘(>=15:00)返回 None。

    盘中柱防护：防止把当日未收盘的半日 K 线永久写入生产库。本任务调度在 07:20（盘前），
    盘前手动触发时生效。
    """
    now = datetime.datetime.now()
    if now.hour < 15:
        return now.strftime("%Y-%m-%d")
    return None


def _market_last(conn, min_codes=2):
    """库内「最近交易日」：按日聚合 >= min_codes 个不同 code 有行的最大日期。"""
    row = conn.execute(
        """SELECT date FROM etf_price_history
           GROUP BY date HAVING COUNT(DISTINCT code) >= ?
           ORDER BY date DESC LIMIT 1""",
        (min_codes,),
    ).fetchone()
    return row[0] if row else None


def _load_rows(path):
    """读取 tdx JSON，返回统一行列表（date,open,high,low,close,volume,amount）。

    兼容两种生成格式：
      - gen_tdx_cache.py 写的 {"rows":[{date,open,high,low,close,volume,amount}]}
      - 与 westock 同构的 {"data":{"nodes":[{date,open,last,high,low,volume,amount}]}}
    """
    with open(path, encoding="utf-8") as fh:
        j = json.load(fh)
    if isinstance(j, dict) and "rows" in j:
        src = j["rows"]
        out = []
        for n in src:
            try:
                out.append((
                    str(n["date"]), float(n["open"]), float(n["high"]),
                    float(n["low"]), float(n["close"]), float(n.get("volume") or 0),
                    _f(n.get("amount")),
                ))
            except (KeyError, TypeError, ValueError) as e:
                print(f"[SKIP] {os.path.basename(path)} {n}: {e}")
        return out
    nodes = (j.get("data") or {}).get("nodes") or []
    out = []
    for n in nodes:
        try:
            out.append((
                str(n["date"]), float(n["open"]), float(n["high"]),
                float(n["low"]), float(n["last"]), float(n.get("volume") or 0),
                _f(n.get("amount")),
            ))
        except (KeyError, TypeError, ValueError) as e:
            print(f"[SKIP] {os.path.basename(path)} {n}: {e}")
    return out


def upsert_from_file(path, code, conn, verify=False, safe=False, source=SOURCE):
    """读取一支 ETF 的 tdx JSON，按保 source / 只填空缺语义幂等 upsert。返回写入行数。

    写入语义（铁律友好）：
    - (date,code) 已存在且现有 source == source(tdx) -> 同源刷新：容差内同值跳过（止 CHURN），
      超容差才刷新（默认）/ 拒写（--safe）。
    - (date,code) 已存在且现有 source != tdx           -> 跳过，保留既有更高优先级源（绝不覆盖）。
    - (date,code) 不存在                              -> 插入（gap fill），source=tdx。
    """
    rows_src = _load_rows(path)
    if not rows_src:
        print(f"[WARN] {code}: 空数据，跳过")
        return 0

    # verify/safe：预读现有重叠日完整 OHLCV，用于交叉校验与容差判定
    pre = {}
    if verify or safe:
        for r in conn.execute(
            "SELECT date,source,open,high,low,close,volume FROM etf_price_history WHERE code=?", (code,)
        ).fetchall():
            pre[r[0]] = (r[1], r[2], r[3], r[4], r[5], r[6])

    # 组装完整 10 列元组（adj_close == close，tdx 前复权）
    rows = [(d, code, o, h, l, c, v, a, c, source) for (d, o, h, l, c, v, a) in rows_src]

    # 盘中柱防护
    drop_today = _intraday_drop_date()
    if drop_today:
        kept = []
        dropped = 0
        for r in rows:
            if r[0] == drop_today:
                dropped += 1
                continue
            kept.append(r)
        rows = kept
        if dropped:
            print(f"[INTRADAY][DROP] {code}: 剔除 {dropped} 行今日未收盘节点(date={drop_today})")

    if not rows:
        print(f"[WARN] {code}: 无有效行（剔除盘中柱后），跳过")
        return 0

    skipped_preserve = 0   # 保留既有非-tdx 源（不覆盖）
    skipped_same = 0       # 同源同值（止 CHURN）
    refreshed = 0          # 同源超容差刷新
    inserted = 0           # 缺口插入
    for row in rows:
        d, _c, o, h, l, c, v, a, ac, src = row
        exist = conn.execute(
            "SELECT source, open, high, low, close, volume, amount, adj_close "
            "FROM etf_price_history WHERE date=? AND code=?", (d, _c)
        ).fetchone()
        if exist:
            e_src, e_o, e_h, e_l, e_c, e_v, e_a, e_ac = exist
            if e_src != src:
                # 既有更高优先级源（akshare_sina/em/tx/westock_mcp）→ 兜底源 tdx 绝不覆盖
                skipped_preserve += 1
                continue
            # 同源（tdx）：容差内同值跳过，超容差刷新（或 --safe 拒写）
            if _within_tol(e_o, e_h, e_l, e_c, e_v, o, h, l, c, v):
                skipped_same += 1
                continue
            if safe:
                print(f"[SAFE][SKIP] {code} {d}: 同源(tdx)超容差但 --safe 拒改"
                      f"（db_close={e_c} new_close={c}）")
                skipped_same += 1
                continue
            refreshed += 1
            conn.execute(
                """UPDATE etf_price_history
                   SET open=?, high=?, low=?, close=?, volume=?, amount=?, adj_close=?
                   WHERE date=? AND code=?""",
                (o, h, l, c, v, a, ac, d, _c),
            )
        else:
            inserted += 1
            conn.execute(
                """INSERT INTO etf_price_history
                   (date, code, open, high, low, close, volume, amount, adj_close, source)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                row,
            )
    conn.commit()

    if pre:
        mism = []
        for (d, _c2, _o, _h, _l, c, v, _a, _ac, _s) in rows:
            if d in pre:
                e_src, e_o, e_h, e_l, e_c, e_v = pre[d]
                if e_src != src:
                    if not _within_tol(e_o, e_h, e_l, e_c, e_v, _o, _h, _l, c, v):
                        mism.append((d, e_src, e_c, c, e_v, v))
        if mism:
            print(f"[VERIFY][WARN] {code}: {len(mism)} 行与现有 DB 重叠日异源分歧"
                  f"（tdx 未覆盖、保留 {mism[0][1]}）：")
            for m in mism[:5]:
                print(f"    {m[0]} db({m[1]})_close={m[2]} tdx_close={m[3]} db_vol={m[4]} tdx_vol={m[5]}")
        else:
            print(f"[VERIFY][OK] {code}: 重叠日与现有 DB 一致（或均为缺口待填）")

    written = refreshed + inserted
    tail = ""
    if skipped_preserve:
        tail += f"；跳过 {skipped_preserve} 非-tdx 源行(保溯源)"
    if skipped_same:
        tail += f"；跳过 {skipped_same} 同源同值(止CHURN)"
    if refreshed:
        tail += f"；刷新 {refreshed} 同源分歧"
    if inserted:
        tail += f"；缺口插入 {inserted}"
    print(f"[OK] {code}: 写入 {written} 行（{rows[0][0]}~{rows[-1][0]}）source={source}{tail}")
    return written


def _code_from_filename(base):
    """etf_tdx_159949.json -> 159949 （兼容 etf_tdx_159949_latest.json -> 159949）"""
    name = base
    if name.startswith("etf_tdx_"):
        name = name[len("etf_tdx_"):]
    if name.endswith(".json"):
        name = name[:-len(".json")]
    if name.endswith("_latest"):
        name = name[:-len("_latest")]
    return name


def main():
    p = argparse.ArgumentParser(description="经 tdx 种子回填 etf_price_history（二段兜底，保 source）")
    p.add_argument("--dir", required=True, help="含 etf_tdx_*.json 的目录")
    p.add_argument("--pattern", default="etf_tdx_*.json", help="文件名通配（默认 etf_tdx_*.json）")
    p.add_argument("--verify", action="store_true", help="交叉校验重叠日 + 缺口回填校验")
    p.add_argument("--safe", action="store_true",
                   help="同源超容差时拒改（默认关闭=刷新）；非-tdx 源始终保留不覆盖")
    p.add_argument("--source", default=SOURCE, help=f"写入 source 标签（默认 {SOURCE}）")
    p.add_argument("--expect-max", default=None,
                   help="缺口校验期望的 max(date) 下限；默认自动取 market_last")
    args = p.parse_args()

    files = sorted(glob.glob(os.path.join(args.dir, args.pattern)))
    if not files:
        print(f"[ERROR] 在 {args.dir} 下未找到匹配 {args.pattern} 的文件")
        sys.exit(1)

    entries = []
    for fp in files:
        code = _code_from_filename(os.path.basename(fp))
        entries.append((code, fp))
    entries.sort(key=lambda t: (t[0], t[1]))
    codes = list(dict.fromkeys(c for c, _ in entries))

    conn = sqlite3.connect(str(DATABASE_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    try:
        total = 0
        for code, fp in entries:
            total += upsert_from_file(fp, code, conn, args.verify, args.safe, args.source)

        expect_max = args.expect_max or _market_last(conn) or ""
        print(f"\n=== 缺口回填校验（期望 max(date) >= {expect_max or 'NONE'}）===")
        all_ok = True
        for code in codes:
            r = conn.execute(
                "SELECT MAX(date), COUNT(*) FROM etf_price_history WHERE code=?", (code,)
            ).fetchone()
            maxd = r[0] or ""
            ok = bool(expect_max) and maxd >= expect_max
            if not ok:
                all_ok = False
            print(f"  {code}: max={maxd} rows={r[1]} [{'OK' if ok else 'GAP'}]")
        print(f"\n[DONE] 共 upsert {total} 行，{len(codes)} 只"
              + ("；全部缺口已补齐 ✅" if all_ok else "；仍有缺口 ⚠️"))
    finally:
        conn.close()


if __name__ == "__main__":
    main()
