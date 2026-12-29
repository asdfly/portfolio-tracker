# -*- coding: utf-8 -*-
"""gen_combo_report.py 叙事措辞派生回归（evolution #2026-12-15 P2 ①②，2026-12-17 落地）。

① 资金主线措辞：原按「REGIME=='普涨' 且 main_in_yi>0」二选一静态 else「主线偏防御/事件驱动」，
   2026-12-15/16 连续两日资金主线为通信设备/消费电子（科技成长）却标防御 ⇒ 自相矛盾。
   修复：`src.analysis.narrative_tone.derive_mainline_tone` 按资金主线 top1 板块属性派生。
② gainers 缺失降级：原把「—（涨幅榜接口返回空）」再拼接「（两口径不同）」⇒ 连续双括号 +
   失效限定；修复：`gainers_wording` 有值/缺失两套互斥模板 + 终检 `_semantic_gate`。
"""
from pathlib import Path

from src.analysis.narrative_tone import (
    DEFENSIVE_SECTORS, GROWTH_SECTORS, SIGNIFICANT_INFLOW_YI,
    derive_mainline_tone, gainers_missing_issues, gainers_wording,
    tone_consistency_issues,
)

ROOT = Path(__file__).resolve().parent.parent
SRC = (ROOT / 'scripts' / 'gen_combo_report.py').read_text(encoding='utf-8')


# ---------------- ① 资金主线措辞派生 ----------------

def test_growth_default_never_labelled_defensive():
    # 2026-12-16 实测：通信设备+59.4 亿、消费电子+22.7 亿（科技成长）领衔流入
    t = derive_mainline_tone('震荡分化', -46.47, [('通信设备', 59.4), ('消费电子', 22.7), ('元件', 22.3)])
    assert t['kind'] == 'growth'
    assert t['short'] == '科技成长主线'
    assert '防御' not in t['short'] and '防御' not in t['mid']
    assert '科技成长主线' in t['mid']


def test_defensive_top_is_defensive():
    t = derive_mainline_tone('震荡分化', -10.0, [('国有大型银行Ⅱ', 35.0), ('电力', 12.0)])
    assert t['kind'] == 'defensive'
    assert '偏防御' in t['short'] and '事件驱动' in t['short']


def test_weak_inflow_is_not_significant():
    assert SIGNIFICANT_INFLOW_YI == 10.0
    t = derive_mainline_tone('震荡分化', -5.0, [('半导体', 9.99)])
    assert t['kind'] == 'weak' and t['short'] == '主线不显著'
    # 边界：恰好 10 亿算显著（归入成长主线）
    t2 = derive_mainline_tone('震荡分化', -5.0, [('半导体', 10.0)])
    assert t2['kind'] == 'growth'


def test_all_sectors_outflow_is_weak_not_defensive():
    # 全市场板块净流出时 top1 仍为负 ⇒ 无显著净流入主线，不得扣防御帽子
    t = derive_mainline_tone('普跌回调', -300.0, [('半导体', -12.0), ('通信设备', -20.0)])
    assert t['kind'] == 'weak' and t['short'] == '主线不显著'


def test_rotation_sector_is_neutral_not_defensive():
    t = derive_mainline_tone('震荡分化', 5.0, [('化学制药', 25.0), ('电池', 18.0)])
    assert t['kind'] == 'rotation'
    assert '防御' not in t['short'] and '科技成长' not in t['short']


def test_risk_on_keeps_legacy_condition():
    t = derive_mainline_tone('普涨', 120.0, [('证券Ⅱ', 30.0)])
    assert t['kind'] == 'risk_on' and t['short'] == '风险偏好回升'
    # 非普涨、或主力净流出 ⇒ 不落 risk_on
    assert derive_mainline_tone('震荡分化', 120.0, [('证券Ⅱ', 30.0)])['kind'] != 'risk_on'
    assert derive_mainline_tone('普涨', -1.0, [('证券Ⅱ', 30.0)])['kind'] != 'risk_on'


def test_missing_sector_flow():
    t = derive_mainline_tone('震荡分化', None, [])
    assert t['kind'] == 'missing' and t['short'] == '资金主线数据缺失'


def test_tone_consistency_assertion():
    growth = derive_mainline_tone('震荡分化', -46.0, [('通信设备', 59.4)])
    # 成长主线 + 旧静态防御措辞 ⇒ 命中矛盾
    issues = tone_consistency_issues(growth, '资金主线为通信设备；主线偏防御/事件驱动；防御底仓（债券+红利）小幅走弱')
    assert any('主线偏防御' in x for x in issues)
    issues2 = tone_consistency_issues(growth, '资金主线为通信设备；偏防御/事件驱动，广度有限')
    assert any('偏防御/事件驱动' in x for x in issues2)
    # 必须出现「科技成长主线」
    assert any('缺' in x for x in tone_consistency_issues(growth, '资金主线为通信设备；结构轮动主线'))
    # 合法句（含防御底仓、但主线标注正确）不误伤
    ok = tone_consistency_issues(growth, '资金主线为通信设备；科技成长主线；防御底仓（债券+红利+货币）小幅走弱')
    assert ok == []


def test_sector_classification_sets_match_observed_names():
    # 集合成员必须取自 124 申万二级实际板块名（防错字/虚构名）
    assert {'半导体', '消费电子', '通信设备', 'IT服务Ⅱ', '软件开发'} <= GROWTH_SECTORS
    assert {'国有大型银行Ⅱ', '股份制银行Ⅱ', '电力', '白酒Ⅱ', '炼化及贸易'} <= DEFENSIVE_SECTORS
    assert not (GROWTH_SECTORS & DEFENSIVE_SECTORS)


# ---------------- ② gainers 缺失降级模板 ----------------

def _all_wording_text(w):
    return ' | '.join(w.values())


def test_gainers_missing_templates_forbid_double_paren_and_dead_phrase():
    w = gainers_wording(False, '—（涨幅榜接口返回空）', '通信设备')
    txt = _all_wording_text(w)
    assert '两口径不同' not in txt
    assert '（涨幅榜接口返回空）（' not in txt
    assert '—（涨幅榜接口返回空）' not in txt
    assert '通信设备' in w['top3_line']  # 本地广度 top 行业仍显式保留
    assert gainers_missing_issues(txt) == []


def test_gainers_present_templates_keep_dual_caliber_note():
    w = gainers_wording(True, '通信设备+3.44%', '通信设备')
    assert '（两口径不同）' in w['cmp']
    assert w['inline_ctx'] == '通信设备+3.44%'
    assert '涨幅榜前 3' not in w['top3_line']  # 前缀由 HTML 模板出，模板内不得重复
    assert w['rank_note'] == '板块涨跌排行（通信设备+3.44% 等）'


def test_gainers_missing_scan_catches_old_rendering():
    old = '价格涨幅取 —（涨幅榜接口返回空）（两口径不同），但组合科技系权重仅 1.4%'
    issues = gainers_missing_issues(old)
    assert len(issues) == 2
    assert gainers_missing_issues('价格涨幅榜本轮缺失（NeoData 涨幅榜接口返回空），不作双口径比较') == []


# ---------------- gen 生产代码接入（静态断言） ----------------

def test_gen_uses_narrative_tone_and_semantic_gate():
    assert 'from src.analysis.narrative_tone import (' in SRC
    assert 'derive_mainline_tone(REGIME, main_in_yi, sec_in)' in SRC
    assert 'gainers_wording(bool(gainers), _gain_txt_short, top_ind)' in SRC
    # 旧静态二选一措辞不得残留于输出分支（注释不计：定位表达式本身）
    assert "'风险偏好回升' if (REGIME=='普涨' and main_in_yi and main_in_yi>0) else '主线偏防御/事件驱动'" not in SRC
    assert "'资金净流入、广度扩散，风险偏好回升' if (REGIME=='普涨' and main_in_yi and main_in_yi>0) else '偏防御/事件驱动，广度有限'" not in SRC
    # 三处主线措辞已切到派生变量（HTML 亮点/风险、②催化、TLDR 亮点/风险）
    assert SRC.count('{_tone_short}') == 2
    assert SRC.count('{_tone_mid}') == 1
    # 终检门同时覆盖 HTML 与 TLDR
    assert '_semantic_gate(HTML)' in SRC
    assert '_semantic_gate(_tldr_clean)' in SRC
    # 原始 _gain_txt_short 不再直接插值（全部经 gainers_wording 模板派生）；
    # 避免「（{_gain_txt_short}）」式模板嵌套出连续括号
    assert '{_gain_txt_short}' not in SRC
    assert '（{_gain_txt_short}）' not in SRC
    # words 模板变量引用面收敛（落盘文本仅由派生变量拼装）
    for _v in ('_gain_cmp_txt', '_gain_inline_ctx', '_gain_top3_line', '_gain_rank_note'):
        assert SRC.count('{' + _v + '}') >= 1, f'派生模板变量未接入：{_v}'
