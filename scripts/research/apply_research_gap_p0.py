#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""P0 research-gap corrections. Idempotent; explicit targets only."""
import datetime as dt
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HIST = ROOT / 'outputs/history.json'
HTML = ROOT / 'outputs/A股行业轮动与资金流向监控仪表盘.html'
EXT = ROOT / 'outputs/external_history.json'
NOW = dt.datetime.now(dt.timezone(dt.timedelta(hours=8))).isoformat(timespec='seconds')


def load(path):
    return json.loads(path.read_text(encoding='utf-8'))


def save(path, obj):
    tmp = path.with_suffix(path.suffix + '.tmp')
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding='utf-8')
    os.replace(tmp, path)


def prov(source, tool, instrument, field, date, note):
    return {'value': None, 'source': source, 'tool': tool, 'instrument': instrument,
            'field': field, 'trade_date': date, 'fetched_at': NOW, 'note': note}


h = load(HIST)
s = next(x for x in h['snapshots'] if x['date'] == '2026-12-24')
marker = 'NeoData申万一级全量复核确认8正23负、合计-12.38亿元'
if marker not in s.get('note', ''):
    s['note'] += '｜P0销账：' + marker + '；数据宝叙事稿10家净流入与分项表冲突，以分项表及独立源复核为准。'
    s['sources']['申万31行业f复核'] = 'NeoData capital_flow 2026-12-24 申万一级31行业全量，单位元转亿元，逐项与库内一致。'
    s['revision'] = int(s.get('revision', 0)) + 1
    s['fetchedAt'] = NOW
    save(HIST, h)

# HTML SNAPS 不承载快照 note，须独立同步可见来源说明（幂等）
p0_html = ('P0销账：NeoData申万一级31行业全量复核确认8正23负、合计-12.38亿元；'
           '数据宝叙事稿10家净流入与分项表冲突，以分项表及独立源复核为准。')
text = HTML.read_text(encoding='utf-8')
if p0_html not in text:
    needle = '小额行业2个符号差异已显式标注、待次日修订'
    if needle not in text:
        raise RuntimeError('HTML 12-24 争议说明锚点未命中，拒绝静默跳过')
    text = text.replace(needle, needle + '；' + p0_html, 1)
    HTML.write_text(text, encoding='utf-8')
    print('HTML 12-24 P0 销账说明已同步')

ext = load(EXT)
for var, values, instrument, tool, field in [
    ('gold_cn', {'2026-12-28': 777.54, '2026-12-29': 779.14}, 'AU2702.SHF', 'neodata futures_quote_and_kline', 'close'),
    ('cn10y', {'2026-12-23': 1.5211000443, '2026-12-29': 1.5312999487}, '中债国债到期收益率:10年:日', 'neodata interest_rate', 'value'),
]:
    item = ext['vars'][var]
    item.setdefault('provenance', {})
    for date, value in values.items():
        changed = item['data'].get(date) != value
        item['data'][date] = value
        note = 'P0日期归属纠错：777.54属于2026-12-28' if var == 'gold_cn' and date == '2026-12-28' else 'P0核验入库'
        item['provenance'][date] = prov('neodata', tool, instrument, field, date, note)
        item['provenance'][date]['value'] = value
        print(var, date, value, 'corrected' if changed else 'unchanged')
assert '2026-12-30' not in ext['vars']['gold_cn']['data'] or ext['vars']['gold_cn']['data']['2026-12-30'] is None
ext.setdefault('meta', {})['updated'] = dt.date.today().isoformat()
save(EXT, ext)
print('P0 OK; revision(2026-12-24)=', s['revision'])
