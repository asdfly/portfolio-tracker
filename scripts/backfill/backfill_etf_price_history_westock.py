#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
经 westock-mcp data_kline / akshare-Sina JSON 回填 / 维护 etf_price_history（ETF 日频 OHLCV）。

背景：
- portfolio 主取数（em/tx via 东财 push2his）在本机被 host 级 RST，实时增量补数因同一
  RST 失败、缺口跨日累积。
- 兜底数据源两条，均落成本脚本消费的 JSON（字段与 westock data_kline 字节兼容）：
  1) westock-mcp（腾讯自选股 data_kline，收盘字段名 last）——夜链覆盖 9 只行业 ETF；
  2) akshare `fund_etf_hist_sina`（`_akshare_fetch_westock.py` 拉取，volume=股已 ÷100 成手）
     ——每日兜底巡检对缺口/全量 23 只拉取。经实测与库内既有数据逐日精确吻合
     （10-14 全量回填 336 行，重叠日 close/volume 零偏差）。
- em/tx 双源自 2026-09-18 起完全停写，westock/akshare 是现写者。

本脚本与 backfill_index_quotes_westock.py 同构：只读 JSON 并幂等 upsert，不负责取数。

用法：
  venv313/Scripts/python.exe scripts/backfill/backfill_etf_price_history_westock.py \
      --dir scripts/backfill/data --pattern "etf_westock_*.json" --verify \
      --source akshare_sina --safe
  （--source 默认 westock_mcp；akshare-Sina 数据必须显式传 akshare_sina，见
   docs/westock_alt_source_evaluation_20261009.md 对「源标签造假」的判定。
   --pattern 传 "etf_westock_[0-9]*.json" 可排除 _latest 变体只处理 base 文件。
   --safe：分歧重叠日逐日隔离（保留 DB 原值、不覆盖），同码新缺口日照常写入；
   2026-11-21 起由「整码拒写」改为「逐日隔离」，根治单一历史分歧日挡住当日缺口。
   默认关闭=覆盖+warn。）

每支 ETF 的数据文件命名 etf_westock_<CODE6>.json，内容为 data_kline 兼容响应：
  {"ok":true,"data":{"nodes":[{"date","open","last","high","low","volume","amount"},...]}}
字段映射：close=last，adj_close=last（qfq 前复权），source 由 --source 指定。
volume 单位=手（与 etf_price_history 现有数据一致，禁止换算）。
幂等：INSERT OR REPLACE，重复运行安全；同码多文件按节点日期排序，更新者后写（precedence 显式）。
缺口校验阈值默认取库内 market_last（>=2 码覆盖的最近交易日），不写死日期。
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

SOURCE = "westock_mcp"
_COLS = ["date", "code", "open", "high", "low", "close", "volume", "amount", "adj_close", "source"]

# 异源分歧容差（2026-11-12 新增，阈值待丹哥拍板）：
#  - 四价相对差 <= PRICE_REL_TOL(0.01%) 视为同值；
#  - 成交量差 <= VOL_ABS_TOL(1 手) 或相对差 <= VOL_REL_TOL(0.5%) 视为同值。
# 同值  ⇒ 跳过不覆盖、保留原 source（消除 CHURN 反复改写噪音）；
# 超容差 ⇒ --safe 逐日隔离该重叠日（跳过分歧日、保留 DB 原值，单列告警），
#          同码其余新缺口日照常写入（2026-11-21 倾向②，根治「补昨天、挡今天」）；
#          非 --safe 则覆盖 + CHURN 告警。
PRICE_REL_TOL = 1e-4    # 0.01%
VOL_ABS_TOL = 1.0       # 1 手
VOL_REL_TOL = 5e-3      # 0.5%


def _within_tol(e_o, e_h, e_l, e_c, e_v, o, h, l, c, v):
    """异源五行是否落在容差内（同值）。任一超容差即返回 False（分歧）。"""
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

    盘中柱防护：防止把当日未收盘的半日 K 线永久写入生产库（一旦写入且后续调度未跑，
    会留下一条永久「盘中柱」污染 etf_price_history）。本任务调度在 16:00（已收盘），
    正常不触发；盘前/盘中手动触发时生效。
    """
    now = datetime.datetime.now()
    if now.hour < 15:
        return now.strftime("%Y-%m-%d")
    return None


def _market_last(conn, min_codes=2):
    """库内「最近交易日」：按日聚合 >= min_codes 个不同 code 有行的最大日期。

    与 check_etf_price_gaps.py 同判据：节假日两源都不写行 ⇒ 不会把节假日当期望日。
    """
    row = conn.execute(
        """SELECT date FROM etf_price_history
           GROUP BY date HAVING COUNT(DISTINCT code) >= ?
           ORDER BY date DESC LIMIT 1""",
        (min_codes,),
    ).fetchone()
    return row[0] if row else None


def upsert_from_file(path, code, conn, verify=False, safe=False, source=SOURCE):
    """读取一支 ETF 的 JSON，幂等 upsert 入 etf_price_history。返回实际写入行数。

    --safe：重叠日分歧超容差时仅隔离该日（保留 DB 原值/source），同码新缺口日照常写入，
    不再整码拒写（2026-11-21 倾向②；根治 159220 历史分歧挡当日缺口的结构性残留）。
    """
    with open(path, encoding="utf-8") as fh:
        j = json.load(fh)
    nodes = (j.get("data") or {}).get("nodes") or []
    if not nodes:
        print(f"[WARN] {code}: 空数据，跳过")
        return 0

    # verify/safe：upsert 前先抓现有重叠日的完整 OHLCV，用于交叉校验与容差判定
    pre = {}
    if verify or safe:
        for r in conn.execute(
            "SELECT date,open,high,low,close,volume FROM etf_price_history WHERE code=?", (code,)
        ).fetchall():
            pre[r[0]] = (r[1], r[2], r[3], r[4], r[5])

    rows = []
    for n in nodes:
        try:
            d = str(n["date"])
            o = float(n["open"])
            c = float(n["last"])
            h = float(n["high"])
            l = float(n["low"])
            v = float(n.get("volume") or 0)
            a = _f(n.get("amount"))
        except (KeyError, TypeError, ValueError) as e:
            print(f"[SKIP] {code} {n}: {e}")
            continue
        rows.append((d, code, o, h, l, c, v, a, c, source))

    # 盘中柱防护：剔除「今日且未收盘(<15:00)」的节点，避免把半日柱永久写入生产库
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
            print(f"[INTRADAY][DROP] {code}: 剔除 {dropped} 行今日未收盘节点"
                  f"(date={drop_today}，当前<15:00)")

    if not rows:
        print(f"[WARN] {code}: 无有效行（剔除盘中柱后），跳过")
        return 0

    # 重叠日分歧清单（verify 报告 / safe 逐日隔离共用）：超出容差即记为分歧。
    # 记录按日期索引，供逐行 upsert 时「只跳过分歧日、不挡新缺口日」使用（倾向②）。
    mism = []
    mismatch_dates = set()
    if pre:
        for (d, _c, _o, _h, _l, c, v, _a, _ac, _s) in rows:
            if d in pre:
                e_o, e_h, e_l, e_c, e_v = pre[d]
                if not _within_tol(e_o, e_h, e_l, e_c, e_v, _o, _h, _l, c, v):
                    mism.append((d, e_c, c, e_v, v))
                    mismatch_dates.add(d)

    if safe and mism:
        print(f"[SAFE][ISOLATE] {code}: 逐日隔离 {len(mism)} 个分歧重叠日"
              f"（仅跳过这些日、保留 DB 原值；同码其余新缺口日照常写入）:")
        for m in mism[:5]:
            print(f"    {m[0]} db_close={m[1]} new_close={m[2]} db_vol={m[3]} new_vol={m[4]}")

    # 逐行条件 upsert：阻断多源 (date,code) 互刷 churn（PK 不含 source 的权宜缓解，
    # 根治需 schema 演进为 (date,code,source) 复合主键，见优化分析）
    # - 同源              -> OR REPLACE（正常刷新）
    # - 异源且 OHLCV 一致 -> 跳过（保留原 source 标签，消除溯源噪音）
    # - 异源且 OHLCV 分歧 -> 覆盖（保新鲜）+ WARNING（数据质量分歧，需关注）
    skipped_same = 0
    skipped_safe_divergent = 0
    overwritten_diff = 0
    for row in rows:
        d, _c, o, h, l, c, v, a, ac, src = row
        # --safe 逐日隔离：分歧重叠日整行跳过（不 INSERT OR REPLACE、不改 source），
        # 但同码新缺口日照常写入 —— 根治「一个历史分歧日挡住当日缺口」的结构性残留。
        if safe and d in mismatch_dates:
            skipped_safe_divergent += 1
            continue
        exist = conn.execute(
            "SELECT source, open, high, low, close, volume, amount, adj_close "
            "FROM etf_price_history WHERE date=? AND code=?", (d, _c)
        ).fetchone()
        if exist and exist[0] != src:
            e_src, e_o, e_h, e_l, e_c, e_v, e_a, e_ac = exist
            if _within_tol(e_o, e_h, e_l, e_c, e_v, o, h, l, c, v):
                skipped_same += 1
                continue
            overwritten_diff += 1
            print(f"[CHURN][WARN] {code} {d}: 异源({e_src}->{src})且 OHLCV 分歧超容差，覆盖保新鲜")
        conn.execute(
            """INSERT OR REPLACE INTO etf_price_history
               (date, code, open, high, low, close, volume, amount, adj_close, source)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            row,
        )
    conn.commit()

    if pre:
        if mism:
            if safe:
                print(f"[VERIFY][WARN] {code}: {len(mism)} 行与现有 DB 重叠日不一致"
                      f"（--safe 逐日隔离跳过，保留 DB 原值）:")
            else:
                print(f"[VERIFY][WARN] {code}: {len(mism)} 行与现有 DB 重叠日不一致"
                      f"（可能为陈旧/错误行，已用新数据覆盖）:")
            for m in mism[:5]:
                print(f"    {m[0]} db_close={m[1]} new_close={m[2]} db_vol={m[3]} new_vol={m[4]}")
        else:
            print(f"[VERIFY][OK] {code}: 重叠日与现有 DB 完全一致")

    written = len(rows) - skipped_same - skipped_safe_divergent
    tail = ""
    if skipped_same:
        tail += f"；跳过 {skipped_same} 异源同值(保溯源)"
    if skipped_safe_divergent:
        tail += f"；隔离 {skipped_safe_divergent} 分歧日(保原值)"
    if overwritten_diff:
        tail += f"；覆盖 {overwritten_diff} 异源分歧(保新鲜)"
    print(f"[OK] {code}: 写入 {written} 行（{rows[0][0]}~{rows[-1][0]}）source={source}{tail}")
    return written


def _code_from_filename(base):
    """etf_westock_159949.json -> 159949 （兼容 etf_westock_159949_latest.json -> 159949）"""
    name = base
    if name.startswith("etf_westock_"):
        name = name[len("etf_westock_"):]
    if name.endswith(".json"):
        name = name[:-len(".json")]
    if name.endswith("_latest"):
        name = name[:-len("_latest")]
    return name


def main():
    p = argparse.ArgumentParser(description="经 westock/akshare JSON 回填 etf_price_history（ETF OHLCV）")
    p.add_argument("--dir", required=True, help="含 etf_westock_*.json 的目录")
    p.add_argument("--pattern", default="etf_westock_*.json", help="文件名通配（默认 etf_westock_*.json）")
    p.add_argument("--verify", action="store_true", help="交叉校验重叠日 + 缺口回填校验")
    p.add_argument("--safe", action="store_true",
                   help="分歧重叠日逐日隔离（跳过该日、保留 DB 原值；同码新缺口日照常补入），"
                        "防源侧脏数据覆盖；默认关闭=覆盖+warn")
    p.add_argument("--source", default=SOURCE,
                   help=f"写入 source 标签（默认 {SOURCE}；akshare-Sina 数据传 akshare_sina）")
    p.add_argument("--expect-max", default=None,
                   help="缺口校验期望的 max(date) 下限；默认自动取 market_last（>=2 码覆盖的最近交易日）")
    p.add_argument("--no-rebuild-features", action="store_true",
                   help="行情写入后不重算 etf_features（默认重算，修复「补行情后特征尾部错配」）")
    args = p.parse_args()

    files = sorted(glob.glob(os.path.join(args.dir, args.pattern)))
    if not files:
        print(f"[ERROR] 在 {args.dir} 下未找到匹配 {args.pattern} 的文件")
        sys.exit(1)

    # 预读每文件最大节点日期：同码多文件（base 与 _latest）时更旧者先写、更新者后写，
    # 覆盖 precedence 显式化（不再依赖 glob 字典序巧合）。
    entries = []  # (code, max_node_date, path)
    for fp in files:
        code = _code_from_filename(os.path.basename(fp))
        try:
            with open(fp, encoding="utf-8") as fh:
                j = json.load(fh)
            nodes = (j.get("data") or {}).get("nodes") or []
            mx = max((str(n["date"]) for n in nodes), default="")
        except Exception as e:  # 预读失败不阻塞：按空日期排最前，upsert 时再报
            print(f"[WARN] {fp}: 预读失败（{type(e).__name__}），按原样处理")
            mx = ""
        entries.append((code, mx, fp))
    entries.sort(key=lambda t: (t[0], t[1], t[2]))
    codes = list(dict.fromkeys(c for c, _, _ in entries))  # 去重（_latest 变体曾致重复列码）

    conn = sqlite3.connect(str(DATABASE_PATH))
    conn.execute("PRAGMA journal_mode=WAL")
    try:
        total = 0
        for code, _mx, fp in entries:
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

        # 行情补齐后重算特征：根治「18:00 主链降级缺当日行情 → 21:05 / 次日 7:20
        # 兜底补齐行情 → etf_features 尾部行按『少最后一根收益』入库、与现算错配」
        # （2026-12-09 系统全面检查 Gate1 根因）。仅在确有写入时触发；重算失败
        # 不回滚已写入的行情（行情本身正确，重算属附加自愈步骤）。
        if total > 0 and not args.no_rebuild_features:
            try:
                from src.analysis.predictor.build_base import rebuild_features_after_ohlcv
                res = rebuild_features_after_ohlcv(
                    conn, log=lambda m: print(f"[REBUILD] {m}"))
                print(f"[REBUILD][OK] 特征重算完成：{res['feature_rows']} 行"
                      f"（截止 {res['as_of']}，{res['codes']} 只）")
            except Exception as e:
                print(f"[REBUILD][WARN] 特征重算失败（行情已写入，不影响本次回填）："
                      f"{type(e).__name__}: {e}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
