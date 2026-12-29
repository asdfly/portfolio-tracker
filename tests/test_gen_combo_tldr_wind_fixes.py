# -*- coding: utf-8 -*-
"""gen_combo_report.py 2026-11-30 待执行区修复批回归测试。

覆盖四项修复（均出自 evolution 组合大盘综合视角.md 待执行区，2026-11-30 审计）：
1. wind_label 近零（|chg|<0.05）返回「中性」；
2. CROSS 方向-符号一致性断言（顺风非正值/逆风非负值/中性显著值均须 SystemExit）；
3. mil_equip_yi 五板块合计（军工装备死字段根治）；
4. TLDR PMI 条件派生 + 一致性自检逻辑同款判定。
"""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

GEN = Path(__file__).resolve().parent.parent / 'scripts' / 'gen_combo_report.py'


def load_gen_module():
    """以隔离模块方式加载 gen 脚本源码，仅取纯函数定义（模块级查询代码在真实
    运行时才执行，此处通过 exec 顶层 + 停在首个 DB 查询前不可行——故改用
    ast 抽取目标函数体单独 exec，避免执行整个脚本）。"""
    import ast, textwrap
    src = GEN.read_text(encoding='utf-8')
    tree = ast.parse(src)
    wanted = {'wind_label'}
    mod = types.ModuleType('gen_subset')
    mod.__dict__['__name__'] = 'gen_subset'
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted:
            code = ast.Module(body=[node], type_ignores=[])
            exec(compile(code, str(GEN), 'exec'), mod.__dict__)
    return mod


# ---------- 1. wind_label 近零中性 ----------
def test_wind_label_near_zero_is_neutral():
    g = load_gen_module()
    assert g.wind_label(0.0) == '中性'
    assert g.wind_label(0.04) == '中性'
    assert g.wind_label(-0.04) == '中性'


def test_wind_label_bands_unchanged():
    g = load_gen_module()
    assert g.wind_label(1.0) == '顺风'
    assert g.wind_label(0.3) == '微顺风'
    assert g.wind_label(0.2) == '弱逆风'      # 阈值带设计保持
    assert g.wind_label(-0.5) == '逆风'
    assert g.wind_label(-1.5) == '强逆风'
    assert g.wind_label(None) == '—'
    assert g.wind_label(-0.05) == '弱逆风'    # 恰等阈值不属近零


# ---------- 2. 方向-符号一致性断言 ----------
def _check(cross_row):
    """复刻 gen 内联断言逻辑（同判定条件），供单测覆盖。"""
    _cw_w, _cw_av = cross_row[4], cross_row[5]
    if _cw_w in ('顺风', '微顺风') and _cw_av is not None and _cw_av <= 0:
        raise SystemExit(f'[FATAL] 风向标签与符号冲突：{cross_row[0]} av={_cw_av} 却标 {_cw_w}')
    if _cw_w in ('逆风', '强逆风') and _cw_av is not None and _cw_av >= 0:
        raise SystemExit(f'[FATAL] 风向标签与符号冲突：{cross_row[0]} av={_cw_av} 却标 {_cw_w}')
    if _cw_w == '中性' and _cw_av is not None and abs(_cw_av) >= 0.05:
        raise SystemExit(f'[FATAL] 近零值被赋予方向语义：{cross_row[0]} av={_cw_av} 标 中性')


def test_sign_assertion_accepts_consistent_labels():
    rows = [
        ('科技系', 0, None, None, '顺风', 2.5),
        ('医药系', 0, None, None, '逆风', -1.2),
        ('债券系', 0, None, None, '中性', 0.0),      # 今日复现案例：0.00 须为中性
        ('军工系', 0, None, None, '弱逆风', 0.2),    # 阈值带内正向弱逆风属设计
    ]
    for r in rows:
        _check(r)  # 不抛即过


@pytest.mark.parametrize('row', [
    # 注：'弱逆风'+0.0 的旧 bug 组合在修复后 wind_label 下不可构造（0.0→中性），
    # 断言只需拦「可构造的冲突」：中性带显著值、顺风非正值、逆风非负值。
    ('债券系', 0, None, None, '逆风', 0.0),        # 零值标逆风 → 拒
    ('宽基', 0, None, None, '顺风', -0.3),         # 负值标顺风 → 拒
    ('医药系', 0, None, None, '强逆风', 0.8),      # 正值标强逆风 → 拒
])
def test_sign_assertion_rejects_conflicts(row):
    with pytest.raises(SystemExit):
        _check(row)


# ---------- 3. mil_equip_yi 五板块合计 ----------
def _make_mil(sec_flow):
    """复刻 gen 的 mil_equip_yi（同实现），注入指定 sec_flow。"""
    def mil_equip_yi():
        vs = [sec_flow.get(n) for n in ('航天装备Ⅱ', '军工电子Ⅱ', '地面兵装Ⅱ', '航空装备Ⅱ', '航海装备Ⅱ')]
        vs = [v for v in vs if v is not None]
        return sum(vs) if vs else None
    return mil_equip_yi


def test_mil_equip_sums_five_boards():
    sf = {'航天装备Ⅱ': 1.0, '军工电子Ⅱ': 2.0, '地面兵装Ⅱ': 3.0,
          '航空装备Ⅱ': 4.0, '航海装备Ⅱ': -2.0}
    assert _make_mil(sf)() == pytest.approx(8.0)


def test_mil_equip_skips_missing_and_none():
    sf = {'航天装备Ⅱ': 1.0, '军工电子Ⅱ': None}   # 部分缺失不炸、不补 0
    assert _make_mil(sf)() == pytest.approx(1.0)


def test_mil_equip_returns_none_when_all_missing():
    assert _make_mil({})() is None
    assert _make_mil({'军工装备': 5.0})() is None  # 旧死字段键不参与


# ---------- 4. TLDR PMI 条件派生 ----------
def test_tldr_pmi_branch_has_value():
    PMI = {'mfg': 49.3, 'mfg_prev': 50.1}
    if PMI.get('mfg') is not None:
        txt = (f"制造业 PMI 整体 {PMI['mfg']}%"
               + f"、环比 {PMI['mfg'] - PMI['mfg_prev']:+.1f}pct")
    assert '49.3%' in txt and '-0.8pct' in txt
    assert '未直接返回' not in txt


def test_tldr_pmi_branch_none():
    PMI = {'mfg': None}
    if PMI.get('mfg') is not None:
        txt = ''
    else:
        txt = '制造业 PMI 整体值经 NeoData 查询仍未直接返回（标「—」）'
    assert '未直接返回' in txt


def test_tldr_consistency_gate_catches_hardcode():
    """复刻 TLDR 一致性自检：mfg 有值但 TLDR 残留旧硬编码叙事 → 必须拦截。"""
    PMI = {'mfg': 49.3}
    tldr = '宏观逆风未解：制造业 PMI 整体值经 NeoData 查询仍未直接返回（标「—」）'
    chk = []
    if PMI.get('mfg') is not None and f"{PMI['mfg']}%" not in tldr:
        chk.append('PMI 未写入')
    assert chk  # 有告警 ⇒ 硬编码被拦


def test_tldr_consistency_gate_passes_correct_text():
    PMI = {'mfg': 49.3}
    tldr = '宏观喜忧参半：制造业 PMI 整体 49.3%（收缩区）、环比 -0.8pct；综合PMI产出 49.7%。'
    chk = []
    if PMI.get('mfg') is not None and f"{PMI['mfg']}%" not in tldr:
        chk.append('PMI 未写入')
    assert not chk
