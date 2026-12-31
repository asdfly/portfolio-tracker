#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""结算引擎：用 history.json 的 T+n 真值，比对 calls_ledger.json 中 frozen 判据，
对往期配置研判（CALLS）做三态结算：证实 / 证伪 / 矛盾 / 待观察 / 数据缺口(pending) / 未到期。

设计（守「绝不编造」+「判据发布时冻结」红线）：
  - 只结算 status=frozen 且 clause.machine_complete=true 的判据；needs_review 一律不结算。
  - 判据取自发布日 falsify 原文（已冻结），事后不改判据。
  - 窗口语义：clause.window=W 表示该条件须在发布后连续 W 个交易日（T+1..T+W）成立；
    任一日数据缺失 → 该 clause 记 data_missing（无法确认连续性），不臆造。
  - horizon H = 该 CALLS 所有 machine clause 的最大 window；T+H 尚未入库 → 未到期(pending)。
  - 判定：falsify clause 触发 & confirm 未触发 → 证伪；confirm 触发 & falsify 未触发 → 证实；
    两者同时触发 → 矛盾；都未触发 → 待观察；全部 machine clause 数据缺失 → 数据缺口(pending)。
  - 确定性幂等：同一 (frozen rules + history) 重跑结果一致；每次全量重算并覆盖 settlements。

单位约定：total_amt 折成亿；sector_f/market_flow 为亿；index_chg/sector_p 为 %；count 为家数。
"""
import json, re, os

ROOT = os.path.dirname(os.path.abspath(__file__))
HIST = os.path.join(ROOT, "history.json")
LEDGER = os.path.join(ROOT, "calls_ledger.json")
EXT_HIST = os.path.join(ROOT, "external_history.json")

# 外部变量（自库无、须查 external_history.json；缺失返回 None，不插值不编造）
EXT_VARS = ('cn10y', 'gold_cn', 'copper_cn', 'usdcny_fix')
_EXT_CACHE = {}


def load_ext():
    """懒加载外部变量历史库；不存在则视为全空（判据自动降级为数据缺失，不结算）。"""
    if 'db' not in _EXT_CACHE:
        try:
            with open(EXT_HIST, encoding="utf-8") as f:
                _EXT_CACHE['db'] = json.load(f).get('vars', {})
        except Exception:
            _EXT_CACHE['db'] = {}
    return _EXT_CACHE['db']


def ext_val(date, var):
    """取某交易日外部变量值；该日无数据返回 None（不向前沿用、不插值）。"""
    if not date:
        return None
    v = load_ext().get(var, {}).get('data', {}).get(date)
    return v if isinstance(v, (int, float)) else None


# ---------- 真值解析：给定快照 + 指标 + 标的 → 数值或 None ----------
def parse_amt(v):
    if not isinstance(v, str):
        return None
    m = re.search(r'(\d+\.?\d*)\s*亿', v)
    return float(m.group(1)) if m else None

def parse_count(v):
    if not isinstance(v, str):
        return None
    m = re.search(r'(\d+)', v)
    return float(m.group(1)) if m else None

def strip_val(snap, key):
    for x in snap.get('strip', []):
        if x.get('k') == key:
            return x.get('v')
    return None

def resolve(snap, metric, target):
    """返回该快照下 metric(target) 的数值；不可得返回 None。"""
    if snap is None:
        return None
    if metric in EXT_VARS:
        return ext_val(snap.get('date'), metric)
    if metric == 'sector_f':
        for s in snap.get('sectors', []):
            if s.get('n') == target:
                return s.get('f')
        return None
    if metric == 'sector_p':
        for s in snap.get('sectors', []):
            if s.get('n') == target:
                return s.get('p')
        return None
    if metric == 'market_flow':
        fs = [s.get('f') for s in snap.get('sectors', []) if isinstance(s.get('f'), (int, float))]
        if not fs:
            return None
        if any(s.get('f') is None for s in snap.get('sectors', [])):
            return None  # 有行业缺失则不全量，宁缺毋滥
        return round(sum(fs), 2)
    if metric == 'total_amt':
        return parse_amt(strip_val(snap, '两市成交额'))
    if metric == 'northbound_amount':
        return snap.get('northbound_today')
    if metric == 'up_count':
        return parse_count(strip_val(snap, '上涨家数'))
    if metric == 'limit_up' or metric == 'limit_down':
        v = strip_val(snap, '涨停 / 跌停')
        if not isinstance(v, str) or '/' not in v:
            return None
        a, b = v.split('/', 1)
        return parse_count(a) if metric == 'limit_up' else parse_count(b)
    if metric == 'index_chg':
        for i in snap.get('indices', []):
            if i.get('n') == target:
                return i.get('chg')
        for l in snap.get('ladder', []):
            if l.get('n') == target:
                return l.get('v')
        for g in snap.get('gv', []):
            if target == g.get('g'):
                return g.get('gv')
            if target == g.get('v'):
                return g.get('vv')
        return None
    return None

def cmp_op(val, op, thr):
    if val is None or thr is None:
        return None
    if op == '<':
        return val < thr
    if op == '<=':
        return val <= thr
    if op == '>':
        return val > thr
    if op == '>=':
        return val >= thr
    if op == '==':
        return val == thr
    return None

def eval_clause(clause, snaps_after):
    """snaps_after: 发布后第1..W 个交易日的快照列表（按序）。
    返回 (triggered:bool|None, detail:dict)。triggered=None 表示数据缺失无法判定。"""
    W = clause['window']
    window_snaps = snaps_after[:W]
    if len(window_snaps) < W:
        return None, {'reason': '窗口不足', 'have': len(window_snaps), 'need': W}
    cond_results = []
    all_present = True
    for cond in clause['conds']:
        # 该子条件须在窗口内每一日都满足（连续 W 日）
        day_vals, day_oks = [], []
        for sn in window_snaps:
            v = resolve(sn, cond['metric'], cond['target'])
            ok = cmp_op(v, cond['op'], cond['threshold'])
            day_vals.append(v)
            day_oks.append(ok)
            if ok is None:
                all_present = False
        if not all_present:
            cond_results.append({'cond': cond, 'present': False, 'vals': day_vals})
        else:
            cond_results.append({'cond': cond, 'present': True,
                                 'all_ok': all(day_oks), 'vals': day_vals})
    if not all_present:
        return None, {'reason': '数据缺失', 'conds': cond_results}
    triggered = all(cr['all_ok'] for cr in cond_results)
    return triggered, {'conds': cond_results}

def settle_one(rule, snaps, date_index):
    pub = rule['date']
    machine_clauses = [cl for cl in rule['clauses'] if cl['machine_complete'] and cl['conds']]
    if not machine_clauses:
        return {'verdict': 'needs_review', 'reason': '无可机器验证判据'}
    H = max(cl['window'] for cl in machine_clauses)
    after = snaps[date_index + 1: date_index + 1 + H]  # T+1..T+H
    if len(after) < H:
        return {'verdict': 'pending', 'reason': f'未到期(H={H},已有{len(after)}日)',
                'horizon': H, 'pub': pub}
    fals_hit = confirm_hit = False
    data_missing_all = True
    details = []
    for cl in machine_clauses:
        trig, det = eval_clause(cl, after)
        det['kind'] = cl['kind']
        det['window'] = cl['window']
        det['text'] = cl['text']
        details.append(det)
        if trig is None:
            continue
        data_missing_all = False
        if trig:
            if cl['kind'] == 'falsify':
                fals_hit = True
            else:
                confirm_hit = True
    if data_missing_all:
        return {'verdict': 'pending', 'reason': '数据缺口(T+n 真值缺失/待披露)',
                'horizon': H, 'pub': pub, 'details': details}
    if fals_hit and not confirm_hit:
        verdict = '证伪'
    elif confirm_hit and not fals_hit:
        verdict = '证实'
    elif fals_hit and confirm_hit:
        verdict = '矛盾'
    else:
        verdict = '待观察'
    return {'verdict': verdict, 'horizon': H, 'pub': pub,
            'falsify_hit': fals_hit, 'confirm_hit': confirm_hit, 'details': details}

def compute_layered_stats(settlements, verdict_count=None):
    """分层口径：仅显式给出各层分子/分母，不改任何 verdict 判定逻辑。"""
    vc = verdict_count or {v: sum(1 for s in settlements if s['verdict'] == v)
                           for v in ('证实', '证伪', '矛盾', '待观察', 'pending', 'needs_review')}
    final = vc['证实'] + vc['证伪'] + vc['矛盾']
    frozen = final + vc['待观察'] + vc['pending']
    matured = final + vc['待观察']
    def pct(n, d):
        return round(100.0 * n / d, 2) if d else None
    return {
        'frozen_total': frozen,
        'matured_total': matured,
        'terminal_total': final,
        'unfalsified_total': vc['待观察'],
        'due_rate': pct(matured, frozen),
        'terminal_rate': pct(final, matured),
        'unfalsified_rate': pct(vc['待观察'], matured),
        'terminal_share_of_frozen': pct(final, frozen),
        'denominator_note': (
            '到期率=(终态+待观察)/frozen；终态率=终态/到期可评；未证伪率=待观察/到期可评；'
            '证实率/证伪率/矛盾率仍以终态为分母。待观察=证伪与证实条件均未触发（未证伪≠证实），'
            '不进入准确率分子；needs_review 与 pending 不纳入到期可评分母。'
        ),
    }


def main():
    h = json.load(open(HIST, encoding='utf-8'))
    L = json.load(open(LEDGER, encoding='utf-8'))
    snaps = h['snapshots']
    date_idx = {s['date']: i for i, s in enumerate(snaps)}
    dates_sorted = [s['date'] for s in snaps]

    settlements = []
    for rule in L['rules']:
        di = date_idx.get(rule['date'])
        if rule['status'] != 'frozen':
            # 记录不可机器验证的判据，供记账本展示为「待人工复核」（不纳入准确率统计）
            dropped = []
            for cl in rule['clauses']:
                dropped.extend(cl.get('dropped', []))
            settlements.append({'call_id': rule['call_id'], 'date': rule['date'],
                                'no': rule['no'], 'direction': rule['direction'],
                                'title': rule['title'], 'verdict': 'needs_review',
                                'reason': '含不可机器验证判据(国债/净息差/医保/20日线/北向换榜/龙虎榜/商品价等)',
                                'unverifiable': dropped[:6]})
            continue
        if di is None:
            settlements.append({'call_id': rule['call_id'], 'date': rule['date'],
                                'no': rule['no'], 'direction': rule['direction'],
                                'title': rule['title'], 'verdict': 'pending',
                                'reason': '发布日不在 history'})
            continue
        res = settle_one(rule, snaps, di)
        settlements.append({
            'call_id': rule['call_id'], 'date': rule['date'], 'no': rule['no'],
            'direction': rule['direction'], 'title': rule['title'],
            'verdict': res['verdict'], 'reason': res.get('reason'),
            'horizon': res.get('horizon'),
            'falsify_hit': res.get('falsify_hit'), 'confirm_hit': res.get('confirm_hit'),
            'details': res.get('details'),
        })

    # 统计（只对终态：证实/证伪/矛盾）
    final = [s for s in settlements if s['verdict'] in ('证实', '证伪', '矛盾')]
    def rate(v):
        return round(100.0 * sum(1 for s in final if s['verdict'] == v) / len(final), 1) if final else None
    by_dir = {}
    for s in final:
        d = s['direction']
        by_dir.setdefault(d, {'证实': 0, '证伪': 0, '矛盾': 0})
        by_dir[d][s['verdict']] += 1
    verdict_count = {v: sum(1 for s in settlements if s['verdict'] == v)
                     for v in ['证实', '证伪', '矛盾', '待观察', 'pending', 'needs_review']}

    layered = compute_layered_stats(settlements, verdict_count)
    stats = {
        'settled_final': len(final),
        '证实率': rate('证实'), '证伪率': rate('证伪'), '矛盾率': rate('矛盾'),
        'verdict_count': verdict_count,
        'by_direction': by_dir,
        'layered': layered,
        'note': '样本量小时命中率仅供参考，须带样本数解读；needs_review 含不可机器验证判据，不纳入统计；'
                '证实率/证伪率仅以终态为分母，须与 layered 分层口径并列解读。',
    }
    L['settlements'] = settlements
    L['settle_stats'] = stats
    json.dump(L, open(LEDGER, 'w', encoding='utf-8'), ensure_ascii=False, indent=2)

    print("== 结算结果汇总 ==")
    print("  verdict 分布:", verdict_count)
    print(f"  终态样本={len(final)} | 证实率={stats['证实率']}% 证伪率={stats['证伪率']}% 矛盾率={stats['矛盾率']}%")
    print(f"  分层口径 | frozen={layered['frozen_total']} 到期可评={layered['matured_total']} | "
          f"到期率={layered['due_rate']}% 终态率={layered['terminal_rate']}% 未证伪率={layered['unfalsified_rate']}%")
    print("  分方向(终态):", json.dumps(by_dir, ensure_ascii=False))

if __name__ == '__main__':
    main()
