# -*- coding: utf-8 -*-
"""gen_combo_report.py · gainers 空值降级回归测试（evolution #2026-12-02 ②）。

背景：NeoData 涨幅榜接口 2026-12-02 起长期间歇返回空（连续 13 次，含 8 个连续交易日），
原实现把 `top_gain_names`（空串）直接插值 ⇒ 渲染出「价格涨幅居前为 （NeoData 申万价格口径）」
空白句，读者易误判为渲染故障/数据损坏。修复：gainers 为空时改为显式缺失声明，
并在 HTML 表格类短句位置统一回落到 `_gain_txt_short`。

约束（数据纪律）：接口空属「数据缺失」，只能显式声明，不得留白、不得用其他口径
（如本地 top_industry / 重仓板块涨跌幅）冒充涨幅榜排序。
"""
from pathlib import Path

GEN = Path(__file__).resolve().parent.parent / 'scripts' / 'gen_combo_report.py'
SRC = GEN.read_text(encoding='utf-8')


def test_declares_missing_phrase_constant():
    assert '_GAIN_MISSING_TXT' in SRC
    assert '本轮缺失（NeoData 涨幅榜接口返回空）' in SRC


def test_short_fallback_never_empty_string():
    # 空列表时不得回落为空串（空串即「留白句」根因）
    assert "_gain_txt_short = top_gain_names if gainers else '—（涨幅榜接口返回空）'" in SRC


def test_main_line_has_gainers_empty_branch():
    # 「而价格涨幅」句必须走条件分支：有值走居前句，空值走显式缺失声明
    assert '而<b>价格涨幅榜</b>{_GAIN_MISSING_TXT}' in SRC, '涨幅榜空值分支缺失或回退'
    assert SRC.count('居前为 {top_gain_names}') == 1, '有值分支应仅一处'
    head = SRC.split('居前为 {top_gain_names}')[0]
    assert 'if gainers:' in head[-400:], 'top_gain_names 插值未被 if gainers 守卫'


def test_no_blank_interpolation_sites_left():
    # 直接插值点只允许 1 处（if gainers 守卫分支内），其余一律走 _gain_txt_short
    direct = [ln.strip() for ln in SRC.splitlines() if '{top_gain_names}' in ln]
    assert len(direct) == 1, f'top_gain_names 直接插值点应为 1，实际 {len(direct)}：{direct}'


def test_html_sites_use_safe_variable():
    # 2026-12-17：空值/有值两套模板收敛到 narrative_tone.gainers_wording（纯函数可单测，
    # 见 tests/test_gen_combo_narrative_tone.py），HTML 侧统一引用派生安全变量。
    anchors = (
        '涨幅榜前 3：{_gain_top3_line}',
        '主线广度</td><td>{_main_line_sectors}（{_gain_inline_ctx}）',
        '· {_gain_rank_note} + 申万板块当日涨跌幅',
        '→ 主线 {_main_line_sectors}（{_gain_inline_ctx}），{_tone_mid}',
    )
    for a in anchors:
        assert a in SRC, f'HTML 侧未改用安全变量：{a}'
