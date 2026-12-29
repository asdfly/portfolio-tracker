# -*- coding: utf-8 -*-
"""资金主线属性 → 措辞派生（evolution #2026-12-15 P2 ①，纯函数，可单测）。

背景：gen_combo_report.py 原先三处（亮点/风险、②催化段、TLDR 亮点/风险行）用
`'风险偏好回升' if (REGIME=='普涨' and main_in_yi and main_in_yi>0) else '主线偏防御/事件驱动'`
二选一静态 else —— 凡非「普涨且主力净流入」一律扣「防御/事件驱动」帽子。2026-12-15/16
连续两日资金主线为通信设备/消费电子（科技成长），TLDR/HTML 仍写「主线偏防御/事件驱动」，
读者得到「主线是半导体却判定防御」的自相矛盾结论。

修复：措辞由当日**资金主线 top1 板块所属属性**派生（数据驱动，单一函数）：
  - 普涨 且 主力净流入 ⇒ 风险偏好回升（保留原口径）；
  - top1 为科技成长类 ⇒ 科技成长主线；
  - top1 为防御类 ⇒ 主线偏防御/事件驱动；
  - top1 净流入 < 10 亿（无显著净流入） ⇒ 主线不显著；
  - 其余（军工/医药/周期/新能源等） ⇒ 结构轮动主线；
  - 本地无板块资金明细 ⇒ 资金主线数据缺失。
配套 `tone_consistency_issues` 断言：成长主线时输出若仍含「主线偏防御/偏防御/事件驱动」
或缺少「科技成长主线」即判矛盾（gen 终检中断，防复发）。
"""
import math

GROWTH_SECTORS = frozenset({
    '半导体', '消费电子', '元件', '光学光电子', '电子化学品Ⅱ', '其他电子Ⅱ',
    '通信设备', '计算机设备', 'IT服务Ⅱ', '软件开发', '游戏Ⅱ', '数字媒体',
    '互联网电商',
})

DEFENSIVE_SECTORS = frozenset({
    '国有大型银行Ⅱ', '股份制银行Ⅱ', '城商行Ⅱ', '农商行Ⅱ', '保险Ⅱ',
    '电力', '燃气Ⅱ', '煤炭开采', '焦炭Ⅱ', '炼化及贸易',
    '白酒Ⅱ', '食品加工', '饮料乳品', '调味发酵品Ⅱ', '休闲食品', '非白酒',
    '铁路公路',
})

# 无显著净流入判定线（亿元）：top1 净流入低于该值不冠任何方向主线
SIGNIFICANT_INFLOW_YI = 10.0

# 科技成长主线成立时禁止出现的「防御主线」措辞（注意：防御底仓 属合法表述，不在此列）
CONTRADICTORY_DEFENSIVE_TOKENS = ('主线偏防御', '偏防御/事件驱动')

# gainers 缺失时的禁止措辞（evolution #2026-12-15 P2 ②）
GAIN_MISSING_BANNED = ('两口径不同', '（涨幅榜接口返回空）（')


def _num(v):
    if isinstance(v, bool) or v is None:
        return None
    if isinstance(v, (int, float)):
        value = float(v)
        return value if math.isfinite(value) else None
    return None


def derive_mainline_tone(regime, main_in_yi, sec_in):
    """按 REGIME/主力净流入/板块净流入 top 列表派生主线措辞。

    sec_in: [(板块名, 净流入亿元), ...] 按净流入降序（gen 的 sec_in[:3]）。
    返回 dict(short, mid, kind, top_sector, top_yi)。
    """
    if regime == '普涨' and _num(main_in_yi) is not None and _num(main_in_yi) > 0:
        return {'short': '风险偏好回升', 'mid': '资金净流入、广度扩散，风险偏好回升',
                'kind': 'risk_on', 'top_sector': None, 'top_yi': None}
    rows = [(n, _num(v)) for n, v in (sec_in or []) if _num(v) is not None]
    if not rows:
        return {'short': '资金主线数据缺失', 'mid': '资金主线数据缺失，广度有限',
                'kind': 'missing', 'top_sector': None, 'top_yi': None}
    top_name, top_yi = rows[0]
    if top_yi < SIGNIFICANT_INFLOW_YI:
        return {'short': '主线不显著', 'mid': '主线不显著，广度有限',
                'kind': 'weak', 'top_sector': top_name, 'top_yi': top_yi}
    if top_name in GROWTH_SECTORS:
        return {'short': '科技成长主线', 'mid': '科技成长主线领涨，广度有限',
                'kind': 'growth', 'top_sector': top_name, 'top_yi': top_yi}
    if top_name in DEFENSIVE_SECTORS:
        return {'short': '主线偏防御/事件驱动', 'mid': '偏防御/事件驱动，广度有限',
                'kind': 'defensive', 'top_sector': top_name, 'top_yi': top_yi}
    return {'short': '结构轮动主线', 'mid': '结构轮动主线，广度有限',
            'kind': 'rotation', 'top_sector': top_name, 'top_yi': top_yi}


def tone_consistency_issues(tone, text):
    """扫描生成文本，返回主线措辞矛盾列表（空 = 通过）。

    - 成长主线（kind=growth）：必须出现「科技成长主线」，且不得出现防御主线措辞；
    - 其他属性：不做反向推断（「防御底仓」等表述合法，不误伤）。
    """
    out = []
    if not isinstance(tone, dict):
        return out
    if tone.get('kind') == 'growth':
        if '科技成长主线' not in (text or ''):
            out.append(f"成长主线（top1={tone.get('top_sector')}）输出缺「科技成长主线」")
        for tok in CONTRADICTORY_DEFENSIVE_TOKENS:
            if tok in (text or ''):
                out.append(f"成长主线（top1={tone.get('top_sector')}）输出仍含矛盾措辞「{tok}」")
    return out


def gainers_missing_issues(text):
    """gainers 缺失模式下扫描生成文本：禁「两口径不同」及「（涨幅榜接口返回空）（」连缀。"""
    out = []
    for tok in GAIN_MISSING_BANNED:
        if tok in (text or ''):
            out.append(f"gainers 缺失但输出仍含「{tok}」")
    return out


def derive_index_phrase(values):
    """由指数涨跌幅符号派生描述，杜绝「枚举全正却写涨跌互现」。

    values: 可迭代数值（百分数，0 为平盘）；None/NaN 不参与符号判定。
    返回：「宽基普涨」/「宽基普跌」/「涨跌互现」/「宽基本平」/「指数数据不足」。
    """
    vals = [_num(v) for v in (values or [])]
    vals = [v for v in vals if v is not None]
    if not vals:
        return '指数数据不足'
    has_up = any(v > 0 for v in vals)
    has_down = any(v < 0 for v in vals)
    if has_up and has_down:
        return '涨跌互现'
    if has_up:
        return '宽基普涨'
    if has_down:
        return '宽基普跌'
    return '宽基本平'


def main_fund_divergence_note(local_yi, proxy_yi, local_date=None, proxy_date=None):
    """本地真值与 NeoData 代理符号相反时返回并排警示；同号/缺失返回空串。"""
    local_v, proxy_v = _num(local_yi), _num(proxy_yi)
    if local_v is None or proxy_v is None or local_v == 0 or proxy_v == 0:
        return ''
    if (local_v > 0) == (proxy_v > 0):
        return ''
    local_dir = '净流入' if local_v > 0 else '净流出'
    proxy_dir = '净流入' if proxy_v > 0 else '净流出'
    dates = []
    if local_date:
        dates.append(f'本地 {local_date}')
    if proxy_date:
        dates.append(f'代理 {proxy_date}')
    date_txt = f'（{"、".join(dates)}）' if dates else ''
    return (f'⚠ 主力资金口径背离{date_txt}：代理口径 {proxy_v:+.1f} 亿（{proxy_dir}）'
            f'与本地真值 {local_v:+.1f} 亿（{local_dir}）方向相反，不可互相替代。')


def gainers_wording(gainers_present, gain_txt_short, top_ind):
    """涨幅榜有值/缺失两套互斥模板（evolution #2026-12-15 P2 ②）。

    缺值分支独立成句，不沿用「（两口径不同）」限定（无第二口径可比），且不产生
    「（涨幅榜接口返回空）（…）」连续括号。返回 dict(cmp, inline_ctx, top3_line, rank_note)。
    """
    if gainers_present:
        return {
            'cmp': f"价格涨幅取 {gain_txt_short}（两口径不同）",
            'inline_ctx': gain_txt_short,
            'top3_line': f"{gain_txt_short}（本地广度 top 行业：{top_ind}）。",
            'rank_note': f"板块涨跌排行（{gain_txt_short} 等）",
        }
    return {
        'cmp': "价格涨幅榜本轮缺失（NeoData 涨幅榜接口返回空），不作双口径比较",
        'inline_ctx': '涨幅榜接口返回空，以资金口径为准',
        'top3_line': f"本轮缺失（NeoData 涨幅榜接口返回空）；本地广度 top 行业：{top_ind}。",
        'rank_note': "板块涨跌排行本轮缺失（NeoData 涨幅榜接口返回空）",
    }
