# -*- coding: utf-8 -*-
"""P0/P1 通达信 .day 只读解析器 CI 测试。

覆盖：记录格式/OHLC 规则/日期单调/未来日期/价格缩放/代码碰撞拒配。
全部用合成记录，不依赖 C 盘大包、不读写生产库。
"""
import struct
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.tdx.tdx_day_reader import (  # noqa: E402
    RECORD, REC_SIZE, OHLC_TOL, ohlc_violation, yyyymmdd_to_iso, parse_day_file,
)
from scripts.tdx import tdx_index_crosscheck as cc  # noqa: E402


class TestRecordFormat:
    def test_record_is_32_bytes(self):
        assert REC_SIZE == 32

    def test_pack_unpack_roundtrip(self):
        row = (20261211, 36167, 36340, 36044, 36291, 851878477824.0, 558403534, 64816397)
        raw = RECORD.pack(*row)
        assert len(raw) == 32
        assert RECORD.unpack(raw) == row


class TestDateConversion:
    def test_iso(self):
        assert yyyymmdd_to_iso(20261211) == '2026-12-11'
        assert yyyymmdd_to_iso(19901219) == '1990-12-19'

    @pytest.mark.parametrize('bad', [2026121, 202612111, 0])
    def test_invalid_date_raises(self, bad):
        with pytest.raises(ValueError):
            yyyymmdd_to_iso(bad)


class TestOHLCViolation:
    def test_clean_record(self):
        assert ohlc_violation(100, 110, 95, 105) is None

    @pytest.mark.parametrize('o,h,l,c,reason', [
        (0, 110, 95, 105, 'open<=0'),
        (100, 110, 95, 0, 'close<=0'),
        (100, 100, 95, 105, 'high<max(o,c,l)-tol'),
        (100, 110, 108, 105, 'low>min(o,c,h)+tol'),
    ])
    def test_violations(self, o, h, l, c, reason):
        assert ohlc_violation(o, h, l, c) == reason

    def test_tolerance_one_unit(self):
        # high=104 比 max(o,c,l)=105 低 1，容 1 最小单位 ⇒ 合规
        assert ohlc_violation(100, 104, 95, 105) is None
        # 低 2 ⇒ 违规
        assert ohlc_violation(100, 103, 95, 105) == 'high<max(o,c,l)-tol'


class TestParseDayFile:
    def _write(self, tmp_path, rows, name='sh999999.day'):
        p = tmp_path / name
        p.write_bytes(b''.join(RECORD.pack(*r) for r in rows))
        return str(p)

    def test_empty_file(self, tmp_path):
        p = tmp_path / 'empty.day'
        p.write_bytes(b'')
        rep, recs = parse_day_file(str(p), 'sh', 'empty', 20261211, collect_records=True)
        assert rep.is_empty is True
        assert rep.record_count == 0
        assert recs == []

    def test_bad_size(self, tmp_path):
        p = tmp_path / 'bad.day'
        p.write_bytes(b'\x00' * 33)
        rep, _ = parse_day_file(str(p), 'sh', 'bad', 20261211)
        assert rep.bad_size is True

    def test_future_date_rejected(self, tmp_path):
        # 记录日期晚于 asof ⇒ 落 future_dates（显式标记，不静默）
        rows = [(20261212, 100, 110, 95, 105, 1.0, 100, 0),
                (20261211, 100, 110, 95, 105, 1.0, 100, 0)]
        rep, _ = parse_day_file(self._write(tmp_path, rows), 'sh', 'x', 20261211)
        assert rep.future_dates == [20261212]

    def test_ohlc_issue_counted(self, tmp_path):
        rows = [(20261211, 0, 110, 95, 105, 1.0, 100, 0),  # open<=0
                (20261210, 100, 110, 95, 105, 1.0, 100, 0)]  # clean
        rep, _ = parse_day_file(self._write(tmp_path, rows), 'sh', 'x', 20261211)
        assert len(rep.ohlc_issues) == 1
        assert rep.ohlc_issues[0].reason == 'open<=0'

    def test_date_descent_and_duplicate(self, tmp_path):
        rows = [(20261211, 100, 110, 95, 105, 1.0, 100, 0),
                (20261209, 100, 110, 95, 105, 1.0, 100, 0),  # descent
                (20261209, 100, 110, 95, 105, 1.0, 100, 0)]  # duplicate
        rep, _ = parse_day_file(self._write(tmp_path, rows), 'sh', 'x', 20261211)
        assert rep.date_descents == [(20261211, 20261209)]
        assert rep.date_duplicates == [20261209]

    def test_target_date_flag(self, tmp_path):
        rows = [(20261211, 100, 110, 95, 105, 1.0, 100, 0)]
        rep, _ = parse_day_file(self._write(tmp_path, rows), 'sh', 'x', 20261211)
        assert rep.has_target_date is True
        assert rep.min_date == 20261211 and rep.max_date == 20261211


class TestIndexCrosscheckMapping:
    def test_sh932000_rejected(self):
        # 代码碰撞：库 sh932000 在数据包无同身份文件 ⇒ 显式拒配
        rule = cc.INDEX_MAP['sh932000']
        assert rule[1] is False
        assert '碰撞' in rule[2]

    def test_eleven_indices_enabled(self):
        enabled = [c for c, v in cc.INDEX_MAP.items() if v[1]]
        assert len(enabled) == 11

    def test_price_scale(self):
        # 指数 raw/100 得点数
        assert cc.INDEX_PRICE_SCALE == 100.0
        assert 36291 / cc.INDEX_PRICE_SCALE == 362.91
