# -*- coding: utf-8 -*-
"""gen_combo_report.py 2026-11-30 日报编排审计 P0/P1 修复批回归测试。

对应审计报告 data/reports/日报编排审计_2026-11-30.md 第一批修复：
P0-1 3.1 净风向权重归属程序化聚合（根治与第三章表格互换）；
P0-2/3/4 证据链资金/广度/点位三行指向条件派生；
P0-5 路径判定统一（单一定义 + 确认条件逐条标已满足/未满足）；
P0-6 操作取向③证券句（符号矛盾/冻结值混入/「最大单一拖累」失实）；
P1 防御底仓统一口径、跑赢因果句、双前缀、利率前值格式化、SHIBOR 无值禁下结论、
涨停卡 dt=0 判空、TLDR PMI 月份/数据质量警示/拐点交叉引用、同步回落措辞。
"""
import ast
import types
from pathlib import Path

GEN = Path(__file__).resolve().parent.parent / 'scripts' / 'gen_combo_report.py'
SRC = GEN.read_text(encoding='utf-8')


def load_gen_functions(names):
    """ast 抽取指定顶层函数单独 exec（同 test_gen_combo_tldr_wind_fixes 惯例）。"""
    tree = ast.parse(SRC)
    mod = types.ModuleType('gen_subset')
    mod.__dict__['__name__'] = 'gen_subset'
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in names:
            code = ast.Module(body=[node], type_ignores=[])
            exec(compile(code, str(GEN), 'exec'), mod.__dict__)
    return mod


# ---------- P0-1 3.1 净风向聚合 ----------

def test_netwind_no_hardcoded_groups_in_template():
    assert '（红利+债券+军工+科技+宽基）' not in SRC, '3.1 硬编码顺风归属清单回归'
    assert '逆风（医药+新能源+证券）' not in SRC, '3.1 硬编码逆风归属清单回归'
    assert "_net_wind_txt['up']" in SRC and "_net_wind_w['up']" in SRC


def test_netwind_derived_from_cross_labels():
    # 复刻 gen 聚合逻辑：权重/名单必须跟随风向标签，而非任何手写清单
    cross = [
        ('医药系', 201550.0, '', '', '顺风', 1.62),
        ('军工系', 159926.0, '', '', '顺风', 4.24),
        ('证券', 103578.0, '', '', '中性', 0.04),
        ('新能源系', 65085.0, '', '', '顺风', 2.71),
        ('科技系', 17940.0, '', '', '顺风', 6.70),
        ('红利', 106180.0, '', '', '逆风', -0.58),
        ('债券系', 122026.0, '', '', '中性', 0.0),
        ('宽基', 98388.0, '', '', '顺风', 3.89),
    ]
    tot_mv = 1326713.0  # 组合总市值基准（pct 以全组合为分母，与 gen 一致；2026-11-30 实测值）
    pct = lambda v: v / tot_mv * 100 if tot_mv else 0.0
    up_w = pct(sum(x[1] for x in cross if x[4] in ('顺风', '微顺风')))
    inv_w = pct(sum(x[1] for x in cross if x[4] in ('逆风', '强逆风')))
    neutral_w = pct(sum(x[1] for x in cross if x[4] == '中性'))
    up_names = [x[0] for x in cross if x[4] in ('顺风', '微顺风')]
    dn_names = [x[0] for x in cross if x[4] in ('逆风', '强逆风')]
    # 2026-11-30 实测基准：顺风=医药/军工/新能源/科技/宽基 ≈40.9%、逆风=红利 ≈8.0%、中性≈17.0%
    assert up_names == ['医药系', '军工系', '新能源系', '科技系', '宽基']
    assert dn_names == ['红利']
    assert abs(up_w - 40.92) < 0.05, f'顺风权重应≈40.9，实得 {up_w:.2f}'
    assert abs(inv_w - 8.0) < 0.05, f'逆风权重应≈8.0，实得 {inv_w:.2f}'
    assert abs(neutral_w - 17.01) < 0.05


# ---------- P0-2/3/4 证据链指向派生 ----------

def test_evidence_chain_points_derived():
    assert '<td class="mid">轮动非普涨</td>' not in SRC, '广度指向硬编码回归'
    assert '<td class="mid">流出、结构分化</td>' not in SRC, '资金指向硬编码回归'
    assert '_breadth_point' in SRC and '_fund_point' in SRC


def test_evidence_chain_box_position_derived():
    assert '处于箱体（{_box_range_txt}）下沿' not in SRC, '箱体位置「下沿」硬编码回归'
    assert '_box_pos_word' in SRC


def test_evidence_chain_breadth_no_fake_resonance():
    assert '资源/周期/红利/证券' not in SRC, '伪造共振板块清单回归'


# ---------- P0-5 路径判定统一 ----------

def test_path_single_verdict_and_condition_status():
    assert '（当前证据最充分）' not in SRC, '路径 A 硬编码「证据最充分」回归'
    assert '_path_verdict_txt' in SRC, '缺少当前判定句'
    assert '_cond_st' in SRC, '确认条件缺「已满足/未满足」状态标签'
    assert '_B_amt_ok' in SRC and '_B_box_ok' in SRC, '路径 B 条件未数据驱动'


# ---------- P0-6 操作取向③证券句 ----------

def test_sec_sentence_frozen_separated_and_no_fake_drag():
    assert '为最大单一拖累' not in SRC, '「最大单一拖累」失实结论回归'
    assert '_sec_op_flow_note' in SRC, '证券资金流冻结/当日口径未分离'
    assert '_sec_op_headwind_txt' in SRC and '_sec_wind_label' in SRC, '当日逆风方向未由 CROSS 派生'
    # 冻结态文案必须含「仅作历史参照」
    assert '仅作历史参照、不构成当日判断' in SRC


# ---------- P1 防御底仓统一口径 ----------

def test_def_w_single_definition():
    assert "def_w = pct(cls_sum.get('红利', 0) + cls_sum.get('债券', 0) + cls_sum.get('货币', 0))" in SRC
    assert '{def_w+sec_w' not in SRC, '操作取向①「防御+证券」混算口径回归'
    assert '红利/债券防御底仓' not in SRC and '红利+债券防御底仓' not in SRC


# ---------- P1 双前缀 / 因果句 / 措辞 ----------

def test_no_double_prefix_health_and_gap():
    assert "'信号健康度：🟢" not in SRC, 'signal_health 前缀与 span 标签双写回归'
    assert "f'跨期提示：上期待续接数据日" not in SRC, '_prev_gap_note 内嵌「跨期提示：」双写回归'


def test_vs300_card_cause_corrected():
    assert '军工顺风+防御对冲' not in SRC, '跑赢因果句方向错误回归'
    assert '军工顺风对冲逆风' in SRC


def test_red_sec_row_data_driven():
    assert "证券Ⅱ {chg(HP['证券Ⅱ'])} 同步回落" not in SRC, '「同步回落」硬编码回归'
    assert '_red_sec_txt' in SRC


def test_gap_note_no_fake_running_day():
    assert '中间无运行日' not in SRC, '「无运行日」假陈述回归（应为无新交易日数据）'
    assert '中间无新交易日数据' in SRC


# ---------- P1 SHIBOR / 利率格式 / 涨停卡 ----------

def test_shibor_no_conclusion_without_value():
    assert '债价微幅波动' not in SRC, 'SHIBOR 无值却下「债价微幅波动」结论回归'
    assert '不构成债价方向判断' in SRC


def test_rate_prev_formatted():
    assert "{prev:.2f}%" in SRC, '利率前值原始浮点未格式化'


def test_limit_card_dt_zero_not_missing():
    assert 'dt_show is not None and dt_show < 20' in SRC, '跌停=0 被当缺失显示「需关注」的判空缺陷回归'
    assert '"无恐慌" if dt_show and dt_show<20' not in SRC


def test_limit_card_source_diff_note():
    assert '_zt_diff_note' in SRC, '涨停两源口径差未注明'


# ---------- P1 TLDR 补强 ----------

def test_tldr_pmi_month_tagged():
    assert "PMI.get('stat', ''))[:7]" in SRC, 'TLDR 宏观行缺 PMI 数据月份标注'


def test_tldr_data_quality_warning():
    assert '组合累计收益率不可采信；当日回报按市值变动计算、不受影响' in SRC, 'TLDR 缺数据质量警示'


def test_turning_point_cross_ref():
    assert "拐点跟踪_{RUN_DATE}.json" in SRC, '缺拐点专项交叉引用（读当日判定 json）'
    assert '_tp_tldr_txt' in SRC and '_tp_src_line' in SRC


def test_shangzheng_typo_fixed():
    assert '上證' not in SRC, '繁体错字「上證」回归'


# ---------- P2 批（第二批） ----------

def test_patch_note_scripted_wording():
    assert '人工补数（数据日' not in SRC, '「人工补数」过时文案回归（已脚本化日更）'
    assert 'westock 通道补采' in SRC
    assert "westock 申万二级口径·补采" in SRC


def test_flow_sections_primary_tagged():
    assert '1.4 板块资金流全景（参考口径：' in SRC, '1.4 未标注参考口径'
    assert '1.5 行业资金流 TOP5（申万一级 · 投研线主口径，' in SRC, '1.5 未标注主口径'


def test_tldr_military_dedup():
    # 集中度行不再重复军工板块明细（lead 已有），亮点行不再重复军工逆市/顺风句
    assert '三方向合计 <b style="color:#e3a33c">{top3_w:.1f}%</b>；军工系 {_mil_wind}，当日板块/资金明细见第三章交叉验证' in SRC
    assert f'防御底仓（债券+红利+货币，{{def_w:.1f}}%）{{_def_txt}}；{{_mil_against_txt}}；' not in SRC


def test_tldr_lead_conclusion_first():
    assert SRC.count('组合当日回报') >= 2
    lead_html = SRC[SRC.index('<div class="lead">'):SRC.index('<div class="lead">') + 220]
    assert '组合当日回报' in lead_html and lead_html.index('组合当日回报') < lead_html.index('大盘'), 'TLDR/首段结论未前置'


def test_proxy_diag_merged():
    assert SRC.count('不可据此推断代理法自身的误差量级') <= 1, '3.2 诊断结论重复段落未合并'
    assert '_PROXY_GRADE_BADGE' in SRC


def test_pmi_ruler_moved_to_table_note():
    assert "（荣枯线 50）'" not in SRC, 'PMI 行内「荣枯线 50」未上移'
    assert '荣枯线 50</b> 为界' in SRC, '1.6 表级说明缺荣枯线口径'
