# -*- coding: utf-8 -*-
"""P2 单位判定（G4）+ 身份门控（G3）CI 测试。

覆盖：
- 22 只 ratio=100 → scale=100；588000 跨期 100→1 切换拒全历史、仅最近窗口可写；
  无重叠拒写、非标准比值拒写、最近窗口档位不一拒写、容差边界。
- 3 例代码碰撞（001323/002152/880013）按白名单 + 量级双重拒写；
  正常 ETF 命中；参考价缺失拒写；自定义 whitelist 覆盖。
- 全部纯函数，不依赖 C 盘大包、不读写生产库。
"""
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.tdx.tdx_identity_unit_gate import (  # noqa: E402
    ETF_WHITELIST, INDEX_WHITELIST, VolSample, ScaleDecision, IdentityDecision,
    infer_volume_scale, classify_asset, identity_gate,
    _classify_ratio, VOL_RATIO_TOL, PRICE_SCALE_ETF, PRICE_DIFF_TOL,
)


def _samples(ratios):
    """ratios: [(date, day_vol, db_vol), ...]"""
    return [VolSample(date=d, day_vol=dv, db_vol=bv) for d, dv, bv in ratios]


class TestRatioClassification:
    def test_scale_100(self):
        assert _classify_ratio(100.0) == 100
        assert _classify_ratio(100.02) == 100
        assert _classify_ratio(97.0) == 100  # |100-97|/100=0.03 ≤ 0.05

    def test_scale_1(self):
        assert _classify_ratio(1.0) == 1
        assert _classify_ratio(1.03) == 1

    def test_nonstandard_rejected(self):
        assert _classify_ratio(2.0) is None
        assert _classify_ratio(50.0) is None
        assert _classify_ratio(0.0) is None

    def test_tolerance_boundary(self):
        # 100*(1+0.05)=105 恰边界；105.1 越界
        assert _classify_ratio(105.0) == 100
        assert _classify_ratio(105.5) is None


class TestVolumeScaleInference:
    def test_22_etfs_ratio_100(self):
        # 22 只 ETF day_vol/db_vol=100 ⇒ scale=100（库内手）
        for i in range(22):
            code = 'ETF%02d' % i
            samples = _samples([
                ('2026-12-09', 10000.0 * 100, 10000.0),
                ('2026-12-10', 12000.0 * 100, 12000.0),
                ('2026-12-11', 15000.0 * 100, 15000.0),
            ])
            dec = infer_volume_scale(code, samples)
            assert dec.status == 'OK', (code, dec)
            assert dec.scale == 100
            assert dec.writable is True
            assert dec.switched is False

    def test_588000_switch_recent_scale_1_window_only(self):
        # 跨期：早期 ratio=100，近期 ratio=1（库近期存股）
        samples = _samples([
            ('2026-01-15', 3492194661.0, 34921947.0),   # ratio=100
            ('2026-06-10', 3317234966.0, 33172350.0),   # ratio=100
            ('2026-09-10', 2211917710.0, 22119177.0),   # ratio=100
            ('2026-12-10', 95205300.0, 95205300.0),     # ratio=1
            ('2026-12-11', 72075693.0, 72075693.0),     # ratio=1
        ])
        dec = infer_volume_scale('588000', samples)
        assert dec.status == 'OK_WINDOW_ONLY', dec
        assert dec.scale == 1
        assert dec.switched is True
        assert len(dec.switch_detail) == 3
        assert dec.writable is True  # 仅最近窗口可写

    def test_588000_full_history_rejected(self):
        samples = _samples([
            ('2026-09-10', 2211917710.0, 22119177.0),
            ('2026-12-11', 72075693.0, 72075693.0),
        ])
        dec = infer_volume_scale('588000', samples, full_history=True)
        assert dec.status == 'REJECT_SWITCH_FULL_HISTORY'
        assert dec.scale is None
        assert dec.writable is False
        assert '跨期' in dec.reason

    def test_no_overlap_rejected(self):
        samples = _samples([
            ('2026-12-11', 1000.0, None),
            ('2026-12-10', None, 500.0),
        ])
        dec = infer_volume_scale('X', samples)
        assert dec.status == 'REJECT_NO_OVERLAP'
        assert dec.overlap_days == 0
        assert dec.scale is None
        assert dec.writable is False

    def test_nonstandard_ratio_rejected(self):
        # 最近窗口比值=2.0（非 1/100 档位）⇒ 拒写
        samples = _samples([
            ('2026-12-09', 2000.0, 1000.0),
            ('2026-12-10', 2400.0, 1200.0),
            ('2026-12-11', 3000.0, 1500.0),
        ])
        dec = infer_volume_scale('X', samples)
        assert dec.status == 'REJECT_NONSTANDARD'
        assert dec.writable is False

    def test_recent_window_inconsistent_rejected(self):
        # 最近窗口内出现 100 与 1 混杂 ⇒ 档位不唯一拒写
        samples = _samples([
            ('2026-12-09', 100000.0, 1000.0),   # 100
            ('2026-12-10', 120000.0, 1200.0),   # 100
            ('2026-12-11', 1500.0, 1500.0),     # 1
        ])
        dec = infer_volume_scale('X', samples)
        assert dec.status == 'REJECT_INCONSISTENT'
        assert dec.writable is False

    def test_scale_1_clean(self):
        samples = _samples([
            ('2026-12-09', 1000.0, 1000.0),
            ('2026-12-10', 1200.0, 1200.0),
            ('2026-12-11', 1500.0, 1500.0),
        ])
        dec = infer_volume_scale('X', samples)
        assert dec.status == 'OK'
        assert dec.scale == 1
        assert dec.switched is False


class TestAssetClassification:
    def test_etf_whitelist(self):
        assert classify_asset('510300', '沪深300ETF华泰柏瑞') == 'ETF'
        assert classify_asset('588000', '科创50ETF华夏') == 'ETF'
        assert len(ETF_WHITELIST) == 23

    def test_index_whitelist(self):
        assert classify_asset('sh000001', '上证指数') == 'INDEX'
        assert len(INDEX_WHITELIST) == 11

    def test_collision_assets(self):
        assert classify_asset('001323', '东吴移动互联混合A') == 'OTC_FUND'
        assert classify_asset('002152', '华宝核心优势混合') == 'OTC_FUND'
        assert classify_asset('880013', '天添利') == 'MONEY_FUND'

    def test_unknown(self):
        assert classify_asset('999999', '未知') == 'UNKNOWN'


class TestIdentityGate:
    def test_normal_etf_ok(self):
        # 510300 day raw close=4067 → /1000=4.067，ref=4.07 → 偏离 0.07%
        dec = identity_gate('510300', '沪深300ETF华泰柏瑞', 4067.0, 4.07)
        assert dec.status == 'OK'
        assert dec.writable is True
        assert dec.rel_diff < PRICE_DIFF_TOL

    def test_collision_001323_rejected_by_whitelist(self):
        # 东吴移动互联混合A：场外混合基金，不入白名单
        dec = identity_gate('001323', '东吴移动互联混合A', 1681.0, 4.0323)
        assert dec.status == 'REJECT_NOT_IN_WHITELIST'
        assert dec.writable is False
        assert dec.asset_type == 'OTC_FUND'

    def test_collision_002152_rejected_by_whitelist(self):
        dec = identity_gate('002152', '华宝核心优势混合', 882.0, 4.076)
        assert dec.status == 'REJECT_NOT_IN_WHITELIST'
        assert dec.writable is False

    def test_collision_880013_rejected_by_whitelist(self):
        dec = identity_gate('880013', '天添利', 1539.0, 1.0)
        assert dec.status == 'REJECT_NOT_IN_WHITELIST'
        assert dec.writable is False
        assert dec.asset_type == 'MONEY_FUND'

    def test_magnitude_check_even_if_code_in_whitelist(self):
        # 即使代码在白名单，量级偏离 > 20% 也要拒（防同号异券）
        # 强制自定义 whitelist 纳入 001323，但价格量级仍不符
        dec = identity_gate('001323', '东吴移动互联混合A', 1681.0, 4.0323,
                            whitelist={'001323'})
        # classify_asset 仍判 OTC_FUND ⇒ 白名单关未过
        assert dec.status in ('REJECT_NOT_IN_WHITELIST', 'REJECT_PRICE_MISMATCH')
        assert dec.writable is False

    def test_price_mismatch_in_whitelist(self):
        # 白名单 ETF 但 day 收盘量级错（如错配其他证券）⇒ 拒写
        dec = identity_gate('510300', '沪深300ETF华泰柏瑞', 16810.0, 4.07)
        assert dec.status == 'REJECT_PRICE_MISMATCH'
        assert dec.writable is False
        assert dec.rel_diff > PRICE_DIFF_TOL

    def test_missing_ref_price_rejected(self):
        dec = identity_gate('510300', '沪深300ETF华泰柏瑞', 4067.0, None)
        assert dec.status == 'REJECT_MISSING_REF'
        assert dec.writable is False

    def test_missing_day_close_rejected(self):
        dec = identity_gate('510300', '沪深300ETF华泰柏瑞', None, 4.07)
        assert dec.status == 'REJECT_MISSING_REF'
        assert dec.writable is False

    def test_index_price_scale(self):
        # 指数 raw/100：sh000001 raw=362910 → 3629.10，ref=3629.0
        dec = identity_gate('sh000001', '上证指数', 362910.0, 3629.0,
                            price_scale=100.0)
        assert dec.status == 'OK'
        assert round(dec.day_price, 2) == 3629.10

    def test_decision_dataclasses(self):
        sv = ScaleDecision(code='X', status='OK', scale=100, overlap_days=1,
                           recent_ratio=100.0)
        assert sv.writable is True
        iv = IdentityDecision(code='X', name='n', asset_type='ETF', status='OK',
                              day_close_raw=1.0, day_price=1.0, ref_price=1.0, rel_diff=0.0)
        assert iv.writable is True
