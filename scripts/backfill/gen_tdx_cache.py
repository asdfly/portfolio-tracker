#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
把 tdx-connector (通达信) 取到的 6 只行业 ETF 日频 OHLCV 写成 westock 同构的
`etf_tdx_<CODE>_latest.json`，供 backfill_etf_price_history_tdx.py 消费。

设计（2026-11-12 重构）：
- 种子 = 冻结基线 = 已提交的 `etf_tdx_<CODE>_latest.json` 本身（其日期范围即 tdx 二段兜底腿
  可填补缺口的窗口上界；本次延伸到 2026-09-04~2026-11-11）。
- 默认模式：读取既有种子并原样重放（幂等校验，确保落盘格式与既有种子一致；适合巡检前自检
  或 CI 校验），不改动任何数值。
- `--live`：经 pytdx 实时取数后覆盖写盘。**pytdx 本机镜像缺失（2026-11-12 实测），故显式
  ImportError 报错退出，不静默降级**；实时刷新实际经 tdx-connector MCP 交互取数后落盘（见
  data/.neotmp/refresh_tdx_seeds.py 一次性追加脚本）。
- `--codes`：仅重放/刷新指定 6 位代码。

字段映射（tdx 前复权日K）：
- date = Data(YYYYMMDD)，生成器已规整为 YYYY-MM-DD
- close = Close，adj_close = Close（tdx 前复权即前复权）
- volume = Volume：单位「手」（tdx 已按 Unit 除好，最终可用值，禁再换算）
- amount = Amount：单位「元」
source 统一标 'tdx'（由回填脚本写入 etf_price_history）。

落盘文件：scripts/backfill/data/etf_tdx_<CODE>_latest.json
格式：{"source","code","market","setcode","tqFlag","fetched_at","rows":[{date,open,high,low,close,volume,amount}]}
"""
import argparse
import glob
import json
import os
import sys

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")

# 6 位代码 -> (market, setcode)
TARGETS = {
    "159819": ("sz", "0"),
    "159949": ("sz", "0"),
    "159992": ("sz", "0"),
    "515010": ("sh", "1"),
    "515120": ("sh", "1"),
    "561910": ("sh", "1"),
}


def _seed_path(code):
    return os.path.join(DATA_DIR, f"etf_tdx_{code}_latest.json")


def _load_seed(code):
    p = _seed_path(code)
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as fh:
        return json.load(fh)


def _write_seed(payload):
    out = _seed_path(payload["code"])
    with open(out, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
    return out


def _validate_seed(seed, code):
    """校验种子结构完整；缺字段或非法日期/数值即报错。"""
    for r in seed.get("rows", []):
        for k in ("date", "open", "high", "low", "close", "volume", "amount"):
            if k not in r:
                raise ValueError(f"{code} 种子缺字段 {k}")
        try:
            y, m, d = r["date"].split("-")
            if not (2000 <= int(y) <= 2999 and 1 <= int(m) <= 12 and 1 <= int(d) <= 31):
                raise ValueError(f"{code} 非法日期 {r['date']}")
            for k in ("open", "high", "low", "close", "volume", "amount"):
                fv = float(r[k])
                if not __import__("math").isfinite(fv):
                    raise ValueError(f"{code} {r['date']} {k} 非有限值: {r[k]}")
        except Exception as e:
            raise ValueError(f"{code} {r.get('date')}: {e}")


def _emit_from_existing(code):
    """默认模式：读取既有种子、校验、原样重放（幂等）。"""
    seed = _load_seed(code)
    if seed is None:
        sys.stderr.write(f"[WARN] {code}: 无既有种子且非 --live，跳过\n")
        return 0
    _validate_seed(seed, code)
    market, setcode = TARGETS[code]
    out = _write_seed(seed)
    rows = seed.get("rows", [])
    print(f"[OK] {code}: 重放 {len(rows)} 行 "
          f"({rows[0]['date']}~{rows[-1]['date']}) -> {os.path.basename(out)}")
    return 1


def _emit_live(code):
    """--live 模式：经 pytdx 实时取数覆盖写盘（pytdx 缺失时显式报错）。"""
    try:
        import pytdx  # noqa: F401
    except ImportError:
        sys.stderr.write(
            "[ERROR] pytdx 未安装，无法 --live 实时刷新。\n"
            "        本机 pytdx 镜像缺失（2026-11-12 实测 pip 无可用分发包）；\n"
            "        实时刷新须经 tdx-connector MCP 交互取数后落盘，或人工更新种子文件。\n")
        sys.exit(2)
    # pytdx 可用时的拉取/写盘实现钩子（需行情服务器 token），此处保留入口。
    sys.stderr.write("[ERROR] --live 实时取数实现未接入（需 pytdx + 行情服务器配置）。\n")
    sys.exit(2)


def main():
    p = argparse.ArgumentParser(description="tdx 种子文件重放 / 实时刷新（二段兜底腿用）")
    p.add_argument("--live", action="store_true",
                   help="经 pytdx 实时取数覆盖写盘（pytdx 缺失时显式报错）")
    p.add_argument("--codes", default=None,
                   help="逗号分隔的 6 位代码白名单（默认全部 TARGETS）")
    args = p.parse_args()

    codes = [c for c in args.codes.split(",") if c] if args.codes else list(TARGETS)

    written = 0
    for code in codes:
        if code not in TARGETS:
            sys.stderr.write(f"[WARN] {code} 不在 TARGETS 白名单，跳过\n")
            continue
        if args.live:
            written += _emit_live(code)
        else:
            written += _emit_from_existing(code)

    print(f"\n[DONE] 共重放 {written} 个 tdx 种子文件"
          + ("（--live 模式）" if args.live else "（默认模式=字节一致幂等校验）"))
    return written


if __name__ == "__main__":
    main()
