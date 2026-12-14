# -*- coding: utf-8 -*-
"""gen_combo_report.py 操作取向⑥「重点持仓行业中长期策略取向」回归测试。

对应 2026-12-14 需求：在「四、操作取向」中补充重点持仓方向的中长期策略取向及理由。
纪律：所有取向/理由必须由已派生变量（权重、30 交易日窗口统计、数据可用性、路径判定）
     数据驱动生成，禁写死某日数字或结论；冻结/缺失维度显式标 —；不构成投资建议。

同时覆盖证券资金流数据问题的根因与根治路径说明（数据源可用性，非买卖指令）。
"""
from pathlib import Path

GEN = Path(__file__).resolve().parent.parent / 'scripts' / 'gen_combo_report.py'
SRC = GEN.read_text(encoding='utf-8')


# ---------- ⑥ 策略块结构 ----------

def test_midlong_strategy_block_present_and_positioned():
    assert '⑥ 重点持仓行业中长期策略取向（条件框架·非买卖指令）' in SRC
    assert '_strategy_6_html' in SRC
    # 块须插在第五部分之前（操作取向归属第四节）
    assert SRC.index('_strategy_6_html') < SRC.index('<h2>五、数据源与可用性</h2>')
    # 模板中确有引用（非仅定义）
    assert '{_strategy_6_html}' in SRC


def test_all_key_sectors_covered():
    for anchor in ('军工 / 航天（战术超配）', '医药（第一大行业）',
                   '证券（资金维度冻结）', '防御底仓（债券+红利+货币）',
                   '宽基核心（结构性缺口）', '数据前置约束', '口径纪律'):
        assert anchor in SRC, f'策略块缺方向：{anchor}'


# ---------- 数据驱动（禁硬编码） ----------

def test_stance_reasons_data_driven():
    # 各方向理由须引用派生变量，不得写死数值
    assert 'mil_w:.1f' in SRC and 'aero_w:.2f' in SRC          # 军工/航天
    assert 'med_w:.1f' in SRC and 'innov_w:.2f' in SRC          # 医药
    assert 'sec_w:.1f' in SRC and 'sec_sig_date' in SRC         # 证券
    assert 'def_w:.1f' in SRC and 'ratebond_w:.2f' in SRC       # 防御底仓
    assert 'core300_w:.2f' in SRC                               # 宽基
    assert 'pct(bad_mv):.2f' in SRC and 'len(bad)' in SRC       # 数据前置约束


def test_window_stats_reused_not_fabricated():
    assert '_win_chg[\'combined\'][\'mean\']' in SRC
    assert '_win_pha_flow[\'sum_yi\']' in SRC
    assert '_win_sec_patch' in SRC and '_wdir(' in SRC
    assert '_win_label' in SRC


def test_sec_dimension_status_adaptive_and_switch_annotated():
    # 阶段 2：证券维度状态自适应（live 给净流出/阈值、frozen 标 —），切换点显式标注
    assert 'sec_sig_stale_days' in SRC
    assert '_sec_fund_txt' in SRC
    assert "if sec_display == 'live'" in SRC   # live/frozen 双分支
    assert 'sec_switch_note(data_date=DATA_DATE)' in SRC
    assert '不得拼接' in SRC                    # 历史 ths 段不与新段拼 streak
    assert 'SEC_PRIMARY_LABEL' in SRC


def test_no_investment_advice_disclaimer():
    assert '非买卖指令' in SRC
    assert '不构成投资建议' in SRC
    assert '亦非收益预测' in SRC
    assert '无法核实维度一律标「—」' in SRC


# ---------- 证券资金流根因/根治说明 ----------

def test_sec_flow_diagnosis_present_and_data_driven():
    assert '_sec_flow_diag' in SRC
    assert '同花顺行业资金流接口网络层断采' in SRC
    assert 'em_bk_push2his' in SRC and 'BK0473' in SRC
    assert '连续 ≥5 交易日稳定供给' in SRC
    assert '32/32 同号' in SRC
    # 根因行数据日须来自库查询，禁写死
    assert "MAX(date) FROM fund_flows WHERE category='sector' AND name='证券Ⅱ' AND source='em_bk_push2his'" in SRC
    assert '_sec_flow_diag}<br>' in SRC  # 第五部分确有引用


def test_no_circled_digit_identifier():
    # 回归：⑥ 曾被误用为 Python 标识符导致 SyntaxError
    assert '_strategy_⑥' not in SRC
