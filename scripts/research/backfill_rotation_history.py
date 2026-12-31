#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P1 idempotent northbound history backfill. Only null cells are filled."""
import argparse
import datetime as dt
import json
import os
import re
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HIST = ROOT / 'outputs/history.json'
HTML = ROOT / 'outputs/A股行业轮动与资金流向监控仪表盘.html'
API = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
HOLIDAYS = {'2026-10-19': '香港重阳节', '2026-12-25': '香港圣诞节'}


def fetch(report, filter_, columns):
    is_top = report == 'RPT_MUTUAL_TOP10DEAL'
    params = {'reportName': report, 'columns': columns, 'filter': filter_, 'pageSize': '500',
              'sortColumns': 'TRADE_DATE,MUTUAL_TYPE,RANK' if is_top else 'TRADE_DATE',
              'sortTypes': '1,1,1' if is_top else '1', 'source': 'WEB', 'client': 'WEB'}
    req = urllib.request.Request(API + '?' + urllib.parse.urlencode(params), headers={
        'User-Agent': 'Mozilla/5.0', 'Referer': 'https://data.eastmoney.com/'})
    with urllib.request.urlopen(req, timeout=45) as r:
        obj = json.load(r)
    if not obj.get('success'):
        raise RuntimeError(str(obj.get('message') or obj))
    return (obj.get('result') or {}).get('data') or []


def update_snaps(h):
    text = HTML.read_text(encoding='utf-8')
    m = re.search(r'const\s+SNAPS\s*=\s*', text)
    if not m:
        raise RuntimeError('SNAPS anchor missing')
    snaps, _ = json.JSONDecoder().raw_decode(text[m.end():])
    for s in h['snapshots']:
        if s['date'] not in snaps:
            continue
        # Current dates use lowercase; legacy uppercase keys remain untouched.
        target = snaps[s['date']]
        if 'SECTORS' in target:
            continue
        target['NB'] = s['northbound']
        target['NBTOP'] = s['nbTop']
        target['nbWarn'] = s.get('nbWarn') or target.get('nbWarn', '')
        if isinstance(s.get('sources'), dict):
            target['nbSrc'] = s['sources'].get('北向', target.get('nbSrc', ''))
        target['nbTopDate'] = s['date'][5:]
    text = text[:m.end()] + json.dumps(snaps, ensure_ascii=False, indent=2) + text[m.end()+len(json.dumps(snaps, ensure_ascii=False, indent=2)):]
    # Recompute exact consumed span (formatting may differ from original).
    original = json.JSONDecoder().raw_decode(text[m.end():])[0]
    consumed = json.JSONDecoder().raw_decode(text[m.end():])[1]
    replacement = json.dumps(original, ensure_ascii=False, indent=2)
    text = text[:m.end()] + replacement + text[m.end()+consumed:]
    HTML.write_text(text, encoding='utf-8')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--apply', action='store_true')
    args = ap.parse_args()
    h = json.loads(HIST.read_text(encoding='utf-8'))
    snaps = h['snapshots']
    targets = [s for s in snaps if s.get('northbound_today') is None and s['date'] not in HOLIDAYS]
    top_targets = [s for s in snaps if len([x for x in s.get('nbTop', []) if x.get('n') not in (None, '', '待披露', '—')]) < 10 and s['date'] not in HOLIDAYS]
    print('north targets', len(targets), [s['date'] for s in targets])
    print('top targets', len(top_targets), [s['date'] for s in top_targets])
    if not args.apply:
        return
    if targets:
        lo, hi = min(s['date'] for s in targets), max(s['date'] for s in targets)
        f = f"(TRADE_DATE>='{lo}')(TRADE_DATE<='{hi}')(MUTUAL_TYPE='005')"
        rows = fetch('RPT_MUTUAL_DEAL_HISTORY', f, 'TRADE_DATE,MUTUAL_TYPE,DEAL_AMT')
        values = {r['TRADE_DATE'][:10]: round(r['DEAL_AMT'] / 10000, 2) for r in rows}
        print('north fetched', len(values))
        for s in targets:
            if s['date'] not in values:
                print('MISSING north', s['date']); continue
            val = values[s['date']]
            s['northbound_today'] = val
            s['northbound'] = [x for x in s['northbound'] if x['d'] != s['date'][5:]] + [{'d': s['date'][5:], 'v': val}]
            s['northbound'].sort(key=lambda x: x['d'])
            s.setdefault('note', '')
            s['note'] += f'｜P1北向历史回填：{val:.2f}亿元（东财datacenter终值，只补原空值）。'
            src = '东方财富datacenter RPT_MUTUAL_DEAL_HISTORY历史回填；仅成交额，净买入停披。'
            if isinstance(s['sources'], dict):
                s['sources']['北向'] = src
            else:
                s['sources'].append(src)
            s['revision'] = int(s.get('revision', 0)) + 1
            s['fetchedAt'] = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')
    for date, reason in HOLIDAYS.items():
        s = next((x for x in snaps if x['date'] == date), None)
        if s and '休市，不填数' not in s.get('note', ''):
            s.setdefault('note', '')
            s['note'] += f'｜北向{reason}休市，null为真值，不填数。'
            s['revision'] = int(s.get('revision', 0)) + 1
    for s in top_targets:
        d = s['date']
        f = f"(TRADE_DATE='{d}')"
        rows = fetch('RPT_MUTUAL_TOP10DEAL', f, 'TRADE_DATE,MUTUAL_TYPE,SECURITY_CODE,SECURITY_NAME,DEAL_AMT,CHANGE_RATE,RANK')
        rows = [r for r in rows if r['MUTUAL_TYPE'] in ('001', '003')]
        merged = sorted(rows, key=lambda r: r['DEAL_AMT'], reverse=True)[:10]
        if len(merged) != 10:
            print('MISSING top10', d, len(merged)); continue
        s['nbTop'] = [{'m': '沪' if r['MUTUAL_TYPE'] == '001' else '深', 'n': r['SECURITY_NAME'],
                       'a': round(r['DEAL_AMT'] / 10000, 2), 'c': r['CHANGE_RATE']} for r in merged]
        s.setdefault('note', '')
        s['note'] += '｜P1北向十大历史回填：沪深各10条合并Top10。'
        src = '东方财富datacenter RPT_MUTUAL_TOP10DEAL历史回填，沪深合并Top10。'
        if isinstance(s['sources'], dict):
            s['sources']['北向十大成交股'] = src
        else:
            s['sources'].append(src)
        s['revision'] = int(s.get('revision', 0)) + 1
        s['fetchedAt'] = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')
    tmp = HIST.with_suffix('.json.tmp'); tmp.write_text(json.dumps(h, ensure_ascii=False, indent=2), encoding='utf-8'); os.replace(tmp, HIST)
    update_snaps(h)
    print('written')


if __name__ == '__main__':
    main()
