# -*- coding: utf-8 -*-
"""P2 单位判定（G4）+ 身份门控（G3）——纯函数，零 DB 依赖。

对应《通达信沪深京日线数据包_导入与应用方案_2026-12-14.md》§2.2 / §2.3 / §5 G3/G4。

设计纪律（与 E2-a `sec_supply_readiness` 同构）：
- 纯函数：不 import sqlite3、不读 C 盘大包、不写生产库；输入全部由调用方传入。
- 数字要么显式标记、要么显式拒绝，不许静默：无法判定的单位/身份一律 status=REJECT_*，
  绝不回退默认值；跨期切换显式 switched + 限制回填窗口。
- 不硬编码"今天"：所有日期由样本 / 调用方传入。
- 白名单绑定「资产类型 + 价格量级」双重校验，防 6 位代码碰撞（§2.3）。

判据来源（2026-12-14 生产库只读实测，见 outputs/tdx_identity_unit_gate_20261211.md）：
- 22 只 ETF `day_vol/db_vol≈100`（.day 股 / 库手）⇒ scale=100，导入 `raw/100`。
- 588000 跨期切换：2026-09-10 及以前 ratio=100，2026-12-10 起 ratio=1（库近期存股）
  ⇒ 最近窗口 scale=1，但 switched=True，禁止用单一样本回填全历史。
- 3 例碰撞：001323/002152/880013 为场外混合/货币基金，不在 ETF 白名单；
  即便强行按 ETF scale=1000 算，量级偏离 53%~78% ⇒ 双重拒写。
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Sequence, Set, Tuple

# ---------- 常量（判据参数，非硬编码结论） ----------
VOL_SCALE_CANDIDATES: Tuple[int, ...] = (1, 100)   # day_vol/db_vol 的合法档位
VOL_RATIO_TOL = 0.05          # ratio 相对容差：|ratio-cand|/cand ≤ tol
RECENT_WINDOW_N = 3           # 用最近 N 个重叠交易日推断写入 scale
PRICE_SCALE_ETF = 1000.0      # ETF .day 价格 raw/1000 得元（§2.1）
PRICE_SCALE_INDEX = 100.0     # 指数 .day 价格 raw/100 得点
PRICE_DIFF_TOL = 0.20         # 身份量级校验：|day−ref|/ref > 该值即拒写

# ---------- 白名单（可导入候选；场外基金/货币基金一律不在其中） ----------
# 交易所 ETF（6 位无市场前缀），来自 §2.3 清单 ∪ etf_price_history 12-11 实测 23 只。
ETF_WHITELIST: Set[str] = {
    '159220', '159267', '159300', '159650', '159732', '159770', '159796',
    '159819', '159949', '159992', '510300', '510500', '511380', '511520',
    '512010', '512100', '512810', '515010', '515120', '516160', '561910',
    '563020', '588000',
}
# 指数（带 sh/sz 前缀），来自 INDEX_MAP 11 个启用项；sh932000 碰撞拒配不在其中。
INDEX_WHITELIST: Set[str] = {
    'sh000001', 'sh000015', 'sh000300', 'sh000688', 'sh000852', 'sh000905',
    'sz399001', 'sz399006', 'sz399673', 'sz399987', 'sz399989',
}
# 场外/货币基金特征词（用于 classify_asset，非白名单依据，仅辅助诊断）。
OTC_KEYWORDS: Tuple[str, ...] = (
    '混合', '灵活配置', '股票', '债券', '指数增强', '货币', '天添利',
    '优选', '回报', '新趋势', '产业趋势',
)


# ---------- G4 单位判定 ----------
@dataclass
class VolSample:
    """单日成交量重叠样本。day_vol/db_vol 均为原始值，date 为 ISO 字符串。"""
    date: str
    day_vol: Optional[float]
    db_vol: Optional[float]


@dataclass
class ScaleDecision:
    code: str
    status: str                       # OK / OK_WINDOW_ONLY / REJECT_*
    scale: Optional[int]              # 1 或 100；拒写为 None
    overlap_days: int
    recent_ratio: Optional[float]
    recent_scales: List[int] = field(default_factory=list)
    switched: bool = False            # 全历史是否出现与最近窗口不同的档位
    switch_detail: List[Tuple[str, int]] = field(default_factory=list)  # (date, scale)
    reason: str = ''

    @property
    def writable(self) -> bool:
        return self.status in ('OK', 'OK_WINDOW_ONLY')


def _classify_ratio(ratio: float, tol: float = VOL_RATIO_TOL) -> Optional[int]:
    """把 day_vol/db_vol 比值归入 {1,100}，无法归类返回 None（显式拒绝）。"""
    for cand in VOL_SCALE_CANDIDATES:
        if abs(ratio - cand) / cand <= tol:
            return cand
    return None


def infer_volume_scale(code: str, samples: Sequence[VolSample],
                       *, tol: float = VOL_RATIO_TOL,
                       recent_n: int = RECENT_WINDOW_N,
                       full_history: bool = False) -> ScaleDecision:
    """G4：逐 code 从重叠日推断写入 scale（volume = day_vol / scale）。

    采用「尾部连续同档段（trailing run）+ 最少 2 日稳定」语义：
    - 以**最新**重叠日的档位为当前写入 scale；从最新日往前收集连续同档样本。
    - 若存在更早的异档样本 ⇒ 判定为跨期切换（switched=True）：
      · trailing run ≥ 2 日：切换已稳定 ⇒ 就近可写（OK_WINDOW_ONLY）；
      · trailing run 仅 1 日：切换恰发生在最新日、未稳定 ⇒ REJECT_INCONSISTENT（显式拒绝）。
      原因：固定取「最近 N 个样本」在稀疏样本下会跨越切换点（588000 即 9-10→12-10
      隔 3 个月），误把单档误判为混杂；trailing run 只对「连续同档」计数，稳健且可核。
    - 最新日比值非 {1,100} ⇒ REJECT_NONSTANDARD；无有效重叠 ⇒ REJECT_NO_OVERLAP。
    - full_history=True：任一跨期档位不一致 ⇒ REJECT_SWITCH_FULL_HISTORY
      （禁止用单一 scale 回填全历史，§2.2 硬约束）。
    """
    valid = sorted(
        (s for s in samples if s.day_vol and s.db_vol and s.day_vol > 0 and s.db_vol > 0),
        key=lambda x: x.date,
    )
    dec = ScaleDecision(code=code, status='REJECT_NO_OVERLAP', scale=None,
                        overlap_days=len(valid), recent_ratio=None,
                        reason='无有效重叠交易日，无法判定单位（显式拒绝）')
    if not valid:
        return dec

    scaled: List[Tuple[str, float, Optional[int]]] = []
    for s in valid:
        ratio = s.day_vol / s.db_vol
        scaled.append((s.date, ratio, _classify_ratio(ratio, tol)))

    latest_date, latest_ratio, latest_scale = scaled[-1]
    dec.recent_ratio = latest_ratio
    if latest_scale is None:
        dec.status = 'REJECT_NONSTANDARD'
        dec.reason = '最新交易日成交量比值 %.3f 非 {1,100} 档位（显式拒绝）' % latest_ratio
        return dec

    standard = [(d, r, sc) for d, r, sc in scaled if sc is not None]
    # 尾部连续同档段
    trailing: List[Tuple[str, float]] = []
    for d, r, sc in reversed(standard):
        if sc == latest_scale:
            trailing.append((d, r))
        else:
            break
    dec.recent_scales = [latest_scale]
    switches = [(d, sc) for d, _, sc in standard if sc != latest_scale]
    dec.switched = bool(switches)
    dec.switch_detail = switches
    min_stable = min(recent_n, 2)  # 切换后至少 2 个连续交易日稳定，才允许就近写入

    # 全历史回填请求优先级最高：任何跨期切换一律拒（§2.2 硬约束），与稳定度无关。
    if full_history and switches:
        dec.status = 'REJECT_SWITCH_FULL_HISTORY'
        dec.reason = ('跨期成交量档位切换（%s），禁止用单一 scale=%d 回填全历史'
                      % (','.join('%s:%d' % x for x in switches[:3]), latest_scale))
        return dec
    if switches and len(trailing) < min_stable:
        dec.status = 'REJECT_INCONSISTENT'
        dec.reason = ('档位切换仅见于最新 %d 日（未稳定 %d 日），疑似异常/脏数据，显式拒绝'
                      % (len(trailing), min_stable))
        return dec

    dec.scale = latest_scale
    dec.status = 'OK_WINDOW_ONLY' if dec.switched else 'OK'
    dec.reason = ('最近窗口 scale=%d（连续 %d 日稳定）；%s'
                  % (latest_scale, len(trailing),
                     '检测到跨期切换，仅限最近窗口' if dec.switched else '档位一致'))
    return dec


# ---------- G3 身份门控 ----------
def classify_asset(code: str, name: str = '') -> str:
    """资产类型分类：ETF / INDEX / OTC_FUND / MONEY_FUND / UNKNOWN。"""
    if code in ETF_WHITELIST:
        return 'ETF'
    if code in INDEX_WHITELIST:
        return 'INDEX'
    if '货币' in name or code == '880013' or '天添利' in name:
        return 'MONEY_FUND'
    if any(k in name for k in OTC_KEYWORDS):
        return 'OTC_FUND'
    return 'UNKNOWN'


@dataclass
class IdentityDecision:
    code: str
    name: str
    asset_type: str
    status: str                       # OK / REJECT_*
    day_close_raw: Optional[float]
    day_price: Optional[float]        # 按 price_scale 缩放后
    ref_price: Optional[float]
    rel_diff: Optional[float]
    reason: str = ''

    @property
    def writable(self) -> bool:
        return self.status == 'OK'


def identity_gate(code: str, name: str, day_close_raw: Optional[float],
                  ref_price: Optional[float],
                  *, price_scale: float = PRICE_SCALE_ETF,
                  price_tol: float = PRICE_DIFF_TOL,
                  whitelist: Optional[Set[str]] = None) -> IdentityDecision:
    """G3：白名单（资产类型）+ 价格量级双重校验，防 6 位代码碰撞。

    - 第一道：仅 ETF_WHITELIST / INDEX_WHITELIST（或显式 whitelist）内可导入；
      场外混合/货币基金一律 REJECT_NOT_IN_WHITELIST。
    - 第二道：day_close_raw/price_scale 与 ref_price 相对偏离 > price_tol ⇒
      REJECT_PRICE_MISMATCH（即便代码命中白名单也拒，防同号异券）。
    - ref_price 缺失/非法 ⇒ REJECT_MISSING_REF（不静默跳过）。
    """
    asset = classify_asset(code, name)
    wl = whitelist if whitelist is not None else (ETF_WHITELIST | INDEX_WHITELIST)
    dec = IdentityDecision(code=code, name=name, asset_type=asset,
                           status='REJECT_NOT_IN_WHITELIST', day_close_raw=day_close_raw,
                           day_price=None, ref_price=ref_price, rel_diff=None,
                           reason='资产类型=%s 不在可导入白名单（场外基金/货币基金禁入）' % asset)
    if code not in wl or asset not in ('ETF', 'INDEX'):
        return dec

    if ref_price is None or ref_price <= 0:
        dec.status = 'REJECT_MISSING_REF'
        dec.reason = '缺少有效参考价（库内 current_price/close），无法做量级校验'
        return dec
    if day_close_raw is None:
        dec.status = 'REJECT_MISSING_REF'
        dec.reason = '缺少 .day 收盘价，无法做量级校验'
        return dec

    day_price = day_close_raw / price_scale
    rel = abs(day_price - ref_price) / ref_price
    dec.day_price = day_price
    dec.rel_diff = rel
    if rel > price_tol:
        dec.status = 'REJECT_PRICE_MISMATCH'
        dec.reason = ('价格量级不符：day=%.4f ref=%.4f 相对偏离=%.1f%% > %.0f%%'
                      % (day_price, ref_price, rel * 100, price_tol * 100))
        return dec
    dec.status = 'OK'
    dec.reason = '白名单命中 + 量级一致（相对偏离 %.2f%%）' % (rel * 100)
    return dec
