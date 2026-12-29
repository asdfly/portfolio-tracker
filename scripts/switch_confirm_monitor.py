# -*- coding: utf-8 -*-
"""仪表盘每日「四项切换确认监测」机器验证模块。

四条判据全部由本仪表盘每日数据（outputs/history.json）与生产库 etf_price_history 只读计算：
  ① 两市成交额连续 2 日回升至 1.3 万亿以上
  ② 31 行业主力资金合计连续 2 日转正，且电子/计算机净流出收窄至 -10 亿以内
  ③ 风格罗盘 x 坐标从 33.8 回升至 >60（小盘端回归）
  ④ 目标 ETF 20 日涨幅收窄至 -3% 以内且连续 2 日收红（默认 ≥50% 达标）

用法：
  venv313/Scripts/python.exe scripts/switch_confirm_monitor.py
  venv313/Scripts/python.exe scripts/switch_confirm_monitor.py --date 2026-12-28 --json outputs/switch_confirm_20261228.json
"""
import argparse
import json
import os
import re
import sqlite3
import sys

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HIST = os.path.join(BASE, 'outputs', 'history.json')
DB = os.path.join(BASE, 'data', 'database', 'portfolio.db')

# 目标 ETF：2026-12-29 减亏体检中确认的深套进攻型持仓（可用 --target-etfs 覆盖）
DEFAULT_TARGET_ETFS = ['159267', '159796', '561910', '516160', '159949', '588000', '159819', '512810']
BASELINE_X = 33.8          # 2026-12-28 风格罗盘 x 基线
AMT_THRESHOLD = 13000.0    # 亿元 = 1.3 万亿
FLOW_LIMIT = -10.0         # 电子/计算机单行业净流出下限（亿元）
R20_THRESHOLD = -3.0       # 20 日涨幅下限（%）
DEFAULT_MIN_RATIO = 0.5    # 目标 ETF 池达标比例


def parse_amt(snap):
    """从 strip[0].v 解析两市成交额（亿元）；兼容历史多种文案。"""
    strip = snap.get('strip') or []
    for item in strip:
        if item.get('k') == '两市成交额':
            m = re.search(r'([\d,.]+)\s*亿', str(item.get('v', '')))
            if m:
                return float(m.group(1).replace(',', ''))
    # 兜底：indices 中上证+深证成交额相加
    idx = snap.get('indices') or []
    part = {}
    for x in idx:
        if x.get('n') in ('上证指数', '深证成指'):
            m = re.search(r'([\d.]+)\s*亿', str(x.get('amt', '')))
            if m:
                part[x['n']] = float(m.group(1))
    if len(part) == 2:
        return round(sum(part.values()), 2)
    return None


def sector_flow(snap):
    """返回 (31行业f合计, 电子f, 计算机f, f非空数量, 行业数)。"""
    secs = snap.get('sectors') or []
    vals = [x.get('f') for x in secs]
    non_null = [v for v in vals if v is not None]
    ec = {x.get('n'): x.get('f') for x in secs if x.get('n') in ('电子', '计算机')}
    return (round(sum(non_null), 2) if non_null else None,
            ec.get('电子'), ec.get('计算机'), len(non_null), len(secs))


def etf_check(conn, code, date):
    """用截止 date 的 etf_price_history 计算 20 日涨幅与连续 2 日收红。"""
    rows = conn.execute(
        'select date,close from etf_price_history where code=? and date<=? and close is not null order by date desc limit 21',
        (code, date)).fetchall()
    if len(rows) < 21:
        return dict(code=code, ok=False, reason='价格序列不足21日(%d)' % len(rows))
    cur, p1, p2, p20 = rows[0][1], rows[1][1], rows[2][1], rows[20][1]
    if not all(isinstance(v, (int, float)) and v > 0 for v in (cur, p1, p2, p20)):
        return dict(code=code, ok=False, reason='收盘价非正值')
    r20 = round((cur / p20 - 1) * 100, 2)
    up2 = (cur > p1) and (p1 > p2)
    nm = conn.execute('select name from portfolio_snapshots where code=? and date=? limit 1', (code, date)).fetchone()
    return dict(code=code, name=(nm[0][:12] if nm else ''), r20=r20, up2=up2,
                ok=(r20 >= R20_THRESHOLD and up2),
                dates=[rows[0][0], rows[1][0], rows[2][0], rows[20][0]])


def evaluate(date=None, targets=None, min_ratio=DEFAULT_MIN_RATIO):
    hist = json.load(open(HIST, encoding='utf-8'))
    snaps = hist['snapshots']
    if date is None:
        date = snaps[-1]['date']
    idx = next((i for i, s in enumerate(snaps) if s['date'] == date), None)
    if idx is None:
        raise ValueError('history.json 无日期 %s' % date)
    need = [snaps[i] for i in range(max(0, idx - 2), idx + 1)]
    cur, prev1, prev2 = need[-1], (need[-2] if len(need) >= 2 else None), (need[-3] if len(need) >= 3 else None)
    targets = targets or DEFAULT_TARGET_ETFS
    conditions = []

    # ① 两市成交额连续 2 日回升至 1.3 万亿以上
    amts = [parse_amt(s) for s in (prev2, prev1, cur)]
    c1 = (len(amts) == 3 and all(a is not None for a in amts)
          and amts[1] > AMT_THRESHOLD and amts[2] > AMT_THRESHOLD
          and amts[1] > amts[0] and amts[2] > amts[1])
    if all(a is not None for a in amts):
        d1 = 'T-2 %.2f亿 → T-1 %.2f亿 → T %.2f亿（阈值 >13000亿且连续2日回升）' % tuple(amts)
    else:
        d1 = '成交额数据缺口：%s' % amts
    conditions.append(dict(id=1, title='两市成交额连续2日回升至1.3万亿以上', passed=c1,
                           detail=d1, metrics=dict(amt_t2=amts[0], amt_t1=amts[1], amt_t0=amts[2])))

    # ② 31 行业主力资金合计连续 2 日转正且电子/计算机净流出收窄至 -10 亿以内
    f0, e0, c0, nn0, n0 = sector_flow(cur)
    f1, e1, c1v, nn1, n1 = sector_flow(prev1) if prev1 else (None, None, None, 0, 0)
    ec_ok = (e0 is not None and c0 is not None and e0 >= FLOW_LIMIT and c0 >= FLOW_LIMIT)
    c2 = (nn0 == 31 and nn1 == 31 and f0 is not None and f1 is not None and f0 > 0 and f1 > 0 and ec_ok)
    d2 = ('T-1合计 %+.2f亿 → T合计 %+.2f亿；电子 %+.2f亿 / 计算机 %+.2f亿（阈值 ≥-10亿；f覆盖 T %d/31、T-1 %d/31）'
          % (f1 if f1 is not None else 0, f0 if f0 is not None else 0,
             e0 if e0 is not None else 0, c0 if c0 is not None else 0, nn0, nn1))
    if f0 is None or f1 is None:
        d2 = '行业资金数据缺口：' + d2
    conditions.append(dict(id=2, title='31行业主力资金合计连续2日转正，电子/计算机净流出收窄至-10亿以内', passed=c2,
                           detail=d2, metrics=dict(f_t1=f1, f_t0=f0, electronic=e0, computer=c0,
                                                   f_cov_t0=nn0, f_cov_t1=nn1)))

    # ③ 风格罗盘 x 从 33.8 回升至 >60
    x = (cur.get('compass') or {}).get('today', {}).get('x')
    c3 = isinstance(x, (int, float)) and x > 60
    d3 = ('x=%s（基线 %.1f，阈值 >60，小盘端回归%s）'
          % (('%.1f' % x) if isinstance(x, (int, float)) else '缺失',
             BASELINE_X, '达标' if c3 else '未达标'))
    conditions.append(dict(id=3, title='风格罗盘x坐标从33.8回升至>60（小盘端回归）', passed=c3,
                           detail=d3, metrics=dict(x=x, baseline_x=BASELINE_X)))

    # ④ 目标 ETF 20 日涨幅收窄至 -3% 以内且连续 2 日收红
    conn = sqlite3.connect('file:' + DB.replace('\\', '/') + '?mode=ro', uri=True)
    etfs = [etf_check(conn, t, date) for t in targets]
    conn.close()
    ok_cnt = sum(1 for e in etfs if e.get('ok'))
    ratio = ok_cnt / len(etfs) if etfs else 0
    c4 = (len(etfs) > 0 and ratio >= min_ratio)
    poor = ['%s(%+.2f%%,连红=%s)' % (e['code'], e['r20'], '是' if e['up2'] else '否')
            for e in etfs if not e.get('ok') and 'r20' in e]
    d4 = ('达标 %d/%d（%.0f%%，阈值 ≥%.0f%%）；未达标：%s'
          % (ok_cnt, len(etfs), ratio * 100, min_ratio * 100, '、'.join(poor) if poor else '无'))
    conditions.append(dict(id=4, title='目标ETF 20日涨幅收窄至-3%以内且连续2日收红', passed=c4,
                           detail=d4, metrics=dict(ok=ok_cnt, total=len(etfs), ratio=round(ratio, 4),
                                                   targets=targets, list=etfs)))

    pass_count = sum(1 for c in conditions if c['passed'])
    decision = '切换确认（进攻型回补可启动）' if pass_count >= 3 else '维持观察（仅执行去重与低相关迁移，不回补进攻型）'
    marks = [('①' if conditions[0]['passed'] else '①×'),
             ('②' if conditions[1]['passed'] else '②×'),
             ('③' if conditions[2]['passed'] else '③×'),
             ('④' if conditions[3]['passed'] else '④×')]
    note = ('切换确认监测 %s：满足 %d/4 项 [%s] → %s'
            % (date, pass_count, ' '.join(marks), decision))
    return dict(date=date, required=3, pass_count=pass_count, decision=decision, note=note,
                conditions=conditions, source='outputs/history.json + data/database/portfolio.db(etf_price_history,只读)')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--date', default=None)
    ap.add_argument('--target-etfs', default=None, help='逗号分隔的目标ETF代码')
    ap.add_argument('--min-ratio', type=float, default=DEFAULT_MIN_RATIO)
    ap.add_argument('--json', default=None, help='可选：落盘 JSON 路径')
    args = ap.parse_args()
    targets = [x.strip() for x in args.target_etfs.split(',') if x.strip()] if args.target_etfs else DEFAULT_TARGET_ETFS
    res = evaluate(args.date, targets, args.min_ratio)
    if args.json:
        p = args.json if os.path.isabs(args.json) else os.path.join(BASE, args.json)
        os.makedirs(os.path.dirname(p), exist_ok=True)
        json.dump(res, open(p, 'w', encoding='utf-8'), ensure_ascii=False, indent=2)
    print(res['note'])
    for c in res['conditions']:
        print('  %s %s: %s' % ('[PASS]' if c['passed'] else '[FAIL]', c['title'], c['detail']))
    return 0

if __name__ == '__main__':
    sys.exit(main())
