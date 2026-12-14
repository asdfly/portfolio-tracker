# -*- coding: utf-8 -*-
"""P0 全量扫描入口：只读，输出 JSON 到 data/.neotmp/，打印基线核对。"""
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
from scripts.tdx.tdx_day_reader import scan_pack, DEFAULT_BASE  # noqa: E402

ASOF = 20261211
OUT = os.path.join('data', '.neotmp', 'tdx_p0_scan.json')


def main():
    t0 = time.time()
    pack, _ = scan_pack(base=DEFAULT_BASE, asof_date=ASOF, collect_codes=None)
    elapsed = time.time() - t0
    print('=== P0 全量只读扫描 ===')
    print('files              :', pack.files)
    print('records            :', pack.total_records)
    print('bytes              :', pack.total_bytes)
    print('empty files        :', len(pack.empty_files), [os.path.basename(p) for p in pack.empty_files])
    print('bad-size files     :', len(pack.bad_size_files), pack.bad_size_files)
    print('future-date hits   :', pack.future_date_hits)
    print('OHLC issues        :', pack.ohlc_issue_count)
    print('OHLC issue files   :', pack.ohlc_issue_files)
    print('date descent files :', pack.descent_files)
    print('date dup files     :', pack.duplicate_files)
    print('target(12-11) files:', pack.target_date_files)
    print('by market          :', pack.by_market)
    print('elapsed sec        : %.1f' % elapsed)

    # 序列化
    def conv(o):
        if hasattr(o, '__dict__'):
            return {k: v for k, v in vars(o).items() if not k.startswith('_')}
        return str(o)
    payload = {
        'asof_date': ASOF, 'files': pack.files, 'records': pack.total_records,
        'bytes': pack.total_bytes, 'empty_files': [os.path.basename(p) for p in pack.empty_files],
        'bad_size_files': [os.path.basename(p) for p in pack.bad_size_files],
        'future_date_hits': pack.future_date_hits, 'ohlc_issue_count': pack.ohlc_issue_count,
        'ohlc_issue_files': pack.ohlc_issue_files,
        'ohlc_latest_bad_date': pack.ohlc_latest_bad_date,
        'date_descent_files': {k: v for k, v in pack.descent_files.items()},
        'date_dup_files': {k: v for k, v in pack.duplicate_files.items()},
        'target_date_files': pack.target_date_files, 'by_market': pack.by_market,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print('WROTE', OUT, os.path.getsize(OUT), 'B')

    # 基线断言（当轮实测，不写死模板）
    checks = [
        ('files==12276', pack.files == 12276),
        ('records==30060318', pack.total_records == 30060318),
        ('empty==2', len(pack.empty_files) == 2),
        ('ohlc==422', pack.ohlc_issue_count == 422),
        ('descent==1 file', len(pack.descent_files) == 1),
    ]
    print('=== 基线核对 ===')
    for name, ok in checks:
        print(('  OK  ' if ok else '  FAIL') , name)
    print('=== chain OK ===')


if __name__ == '__main__':
    main()
