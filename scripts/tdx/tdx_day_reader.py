# -*- coding: utf-8 -*-
"""通达信 .day 原始日线只读解析器（P0）。

数据纪律：
- 全程只读，绝不写生产库（本模块不含任何 sqlite3.connect 写连接）。
- 每条记录定长 32 字节，struct '<IIIIIfII' =
  (date YYYYMMDD, open, high, low, close, amount(float), volume(int), reserved)。
- 价格字段为整数（ETF 放大 1000 倍、指数 100 倍，见方案 §2.1）；本模块
  只解析 raw 值并做 G1/G2 门控，不做价格缩放/单位换算（那属 P1 校验与 P2 门控）。
- 数字要么显式标记、要么显式拒绝，不许静默：空文件/非 32 整除/未来日期/
  OHLC 违规/日期倒序全部落入 issues，计数可核。
- 状态断言依赖传入的 asof_date，不硬编码"今天"。

验收基线（2026-12-14 只读实测）：12,276 文件 / 30,060,318 记录 /
422 OHLC 异常 / 2 空文件 / 1 日期倒序（sh000833）。
"""
from __future__ import annotations

import os
import struct
from dataclasses import dataclass, field
from typing import Dict, Iterator, List, Optional, Tuple

# 定长记录：< = 小端；I=uint32×4 (date,o,h,l,c) ... 注意 close 也是 I
# 实际格式为 date,open,high,low,close (5×I), amount(f), volume(I), reserved(I) = 32B
RECORD = struct.Struct('<IIIIIfII')
REC_SIZE = RECORD.size  # 32

DEFAULT_BASE = r'C:\Users\HUAWEI\Downloads\hsjday'
MARKETS = ('sh', 'sz', 'bj')
# OHLC 校验允许的最小单位舍入误差（方案 §4.1 / 原检查报告）
OHLC_TOL = 1


@dataclass
class RecordIssue:
    """单条 OHLC 违规记录。"""
    date: int
    open: int
    high: int
    low: int
    close: int
    reason: str


@dataclass
class FileReport:
    """单个 .day 文件的解析报告。"""
    path: str
    market: str
    code: str
    size: int = 0
    record_count: int = 0
    is_empty: bool = False
    bad_size: bool = False
    future_dates: List[int] = field(default_factory=list)
    ohlc_issues: List[RecordIssue] = field(default_factory=list)
    date_descents: List[Tuple[int, int]] = field(default_factory=list)   # (prev, cur)
    date_duplicates: List[int] = field(default_factory=list)
    min_date: Optional[int] = None
    max_date: Optional[int] = None
    has_target_date: bool = False  # 是否含 asof_date 当日记录

    @property
    def is_clean(self) -> bool:
        return not (self.is_empty or self.bad_size or self.future_dates
                    or self.ohlc_issues or self.date_descents or self.date_duplicates)


@dataclass
class PackReport:
    """整个数据包的汇总报告。"""
    asof_date: int
    files: int = 0
    empty_files: List[str] = field(default_factory=list)
    bad_size_files: List[str] = field(default_factory=list)
    total_records: int = 0
    total_bytes: int = 0
    by_market: Dict[str, Dict[str, int]] = field(default_factory=dict)
    ohlc_issue_count: int = 0
    ohlc_issue_files: Dict[str, int] = field(default_factory=dict)
    ohlc_latest_bad_date: Dict[str, int] = field(default_factory=dict)
    descent_files: Dict[str, List[Tuple[int, int]]] = field(default_factory=dict)
    duplicate_files: Dict[str, List[int]] = field(default_factory=dict)
    future_date_hits: int = 0
    target_date_files: Dict[str, int] = field(default_factory=dict)


def yyyymmdd_to_iso(d: int) -> str:
    """20261211 -> '2026-12-11'；非法日期抛 ValueError（不静默）。"""
    s = str(int(d))
    if len(s) != 8:
        raise ValueError(f'非法 YYYYMMDD: {d}')
    return f'{s[0:4]}-{s[4:6]}-{s[6:8]}'


def ohlc_violation(open_p: int, high_p: int, low_p: int, close_p: int,
                   tol: int = OHLC_TOL) -> Optional[str]:
    """G2 OHLC 规则：返回违规原因，合规返回 None。

    判据（方案 §4.1 / 原检查报告）：
      open>0, close>0, high >= max(o,c,l) - tol, low <= min(o,c,h) + tol
    价格均为 raw 整数；tol 以最小单位计（默认 1）。
    """
    if open_p <= 0:
        return 'open<=0'
    if close_p <= 0:
        return 'close<=0'
    if high_p < max(open_p, close_p, low_p) - tol:
        return 'high<max(o,c,l)-tol'
    if low_p > min(open_p, close_p, high_p) + tol:
        return 'low>min(o,c,h)+tol'
    return None


def parse_day_file(path: str, market: str, code: str, asof_date: int,
                   collect_records: bool = False) -> Tuple[FileReport, List[tuple]]:
    """解析单个 .day 文件，返回 (FileReport, 记录列表)。

    - asof_date: 用于「未来日期」判定的基准（YYYYMMDD int），由调用方当轮传入。
    - collect_records: 为 True 时返回全部记录（供 P1 指数比对）；P0 全量扫描
      默认 False 以节省内存，仅保留统计与 issues。
    """
    rep = FileReport(path=path, market=market, code=code)
    size = os.path.getsize(path)
    rep.size = size
    if size == 0:
        rep.is_empty = True
        return rep, []
    if size % REC_SIZE != 0:
        rep.bad_size = True
        return rep, []

    raw = open(path, 'rb').read()
    records: List[tuple] = []
    prev_date: Optional[int] = None
    seen_dates = set()
    for (d, o, h, l, c, amt, vol, res) in RECORD.iter_unpack(raw):
        rep.record_count += 1
        if collect_records:
            records.append((d, o, h, l, c, amt, vol, res))
        # G1 未来日期
        if d > asof_date:
            rep.future_dates.append(d)
        # 日期单调性
        if prev_date is not None and d < prev_date:
            rep.date_descents.append((prev_date, d))
        if d in seen_dates:
            rep.date_duplicates.append(d)
        seen_dates.add(d)
        prev_date = d
        # 日期范围 / 目标日覆盖
        if rep.min_date is None or d < rep.min_date:
            rep.min_date = d
        if rep.max_date is None or d > rep.max_date:
            rep.max_date = d
        if d == asof_date:
            rep.has_target_date = True
        # G2 OHLC
        reason = ohlc_violation(o, h, l, c)
        if reason:
            rep.ohlc_issues.append(RecordIssue(d, o, h, l, c, reason))
    return rep, records


def iter_day_files(base: str = DEFAULT_BASE) -> Iterator[Tuple[str, str, str]]:
    """遍历数据包下全部 .day，产出 (path, market, code)。只读。"""
    for market in MARKETS:
        lday = os.path.join(base, market, 'lday')
        if not os.path.isdir(lday):
            continue
        for fn in sorted(os.listdir(lday)):
            if fn.lower().endswith('.day'):
                yield os.path.join(lday, fn), market, fn[:-4]


def scan_pack(base: str = DEFAULT_BASE, asof_date: int = 20261211,
              collect_codes: Optional[set] = None) -> Tuple[PackReport, Dict[str, List[tuple]]]:
    """全量只读扫描数据包，返回 (PackReport, 目标 code 的记录字典)。

    collect_codes: 需要保留全部记录的 code 集合（如 12 指数），其余仅统计。
    """
    pack = PackReport(asof_date=asof_date)
    collected: Dict[str, List[tuple]] = {}
    for path, market, code in iter_day_files(base):
        want = bool(collect_codes and code in collect_codes)
        rep, recs = parse_day_file(path, market, code, asof_date, collect_records=want)
        if want:
            collected[code] = recs
        pack.files += 1
        pack.total_bytes += rep.size
        pack.total_records += rep.record_count
        m = pack.by_market.setdefault(market, {'files': 0, 'records': 0, 'bytes': 0,
                                               'target_files': 0})
        m['files'] += 1
        m['records'] += rep.record_count
        m['bytes'] += rep.size
        if rep.has_target_date:
            m['target_files'] += 1
            pack.target_date_files[market] = pack.target_date_files.get(market, 0) + 1
        if rep.is_empty:
            pack.empty_files.append(path)
        if rep.bad_size:
            pack.bad_size_files.append(path)
        if rep.future_dates:
            pack.future_date_hits += len(rep.future_dates)
        if rep.ohlc_issues:
            pack.ohlc_issue_count += len(rep.ohlc_issues)
            pack.ohlc_issue_files[code] = len(rep.ohlc_issues)
            pack.ohlc_latest_bad_date[code] = max(i.date for i in rep.ohlc_issues)
        if rep.date_descents:
            pack.descent_files[code] = rep.date_descents
        if rep.date_duplicates:
            pack.duplicate_files[code] = rep.date_duplicates
    return pack, collected
