# -*- coding: utf-8 -*-
"""gen_combo_report.py 证券Ⅱ补数口径纳入 30 日窗口跟踪的回归测试。

对应 2026-12-01 需求：证券Ⅱ资金流补全（10-16~11-30 共 32 行，单码 01801193）
后，跨日跟踪第⑤块须新增补数口径窗口统计，与 ths 冻结序列并列、显式标注口径、
禁拼接；P0-1 主线决策信号（连续净流出）保持冻结，不被本改动解冻。
"""
from pathlib import Path

GEN = Path(__file__).resolve().parent.parent / 'scripts' / 'gen_combo_report.py'
SRC = GEN.read_text(encoding='utf-8')


def test_sec_patch_imported_and_fallback_defined():
    assert 'sec_patch_window_text' in SRC
    assert 'SEC_PATCH_NAME, SEC_PATCH_SOURCES, SEC_PATCH_LABEL' in SRC
    # 回退路径也须定义，避免模块加载失败时 NameError
    assert SRC.count('def sec_patch_window_text(') >= 1


def test_sec_patch_query_uses_name_and_sources():
    """取数：name='证券Ⅱ' + source∈补数源 + 真实交易日窗口起点，禁漏 source 过滤。"""
    assert "AND name=? AND source IN ({_src_ph})" in SRC
    assert "[SEC_PATCH_NAME] + list(SEC_PATCH_SOURCES)" in SRC
    assert '_win_sec_patch = window_flow_stats(_win_sec_patch_raw, _win_dates, DATA_DATE)' in SRC


def test_sec_patch_rendered_in_focus_block():
    """补数口径一行须出现在⑤块 _focus_html，且 TLDR 同步。"""
    assert '_sec_patch_line' in SRC
    assert '{_sec_patch_line}' in SRC
    assert "证券Ⅱ补数口径窗口净额" in SRC


def test_p0_decision_signal_still_frozen():
    """P0-1 闸门不被本改动解冻：主线仍读 name='证券' 且排除补数源。"""
    assert "AND name='证券' " in SRC
    assert "source NOT IN ('westock_mcp','neodata_mcp')" in SRC
    assert '_sec_state = sec_signal_state(_sec_raw, DATA_DATE, threshold=3)' in SRC


def test_no_streak_splicing():
    """补数序列禁拼进连续净流出决策：sec_raw 的 SQL 可执行行不含 证券Ⅱ / 补数源。"""
    import re
    m = re.search(
        r"_sec_raw = \[\](.*?)_sec_state = sec_signal_state",
        SRC, re.S)
    assert m is not None
    block = m.group(1)
    # 只看可执行代码行（去注释）；注释里提及「证券Ⅱ」是隔离设计说明，属预期
    code_lines = [ln for ln in block.splitlines() if not ln.strip().startswith('#')]
    code = '\n'.join(code_lines)
    assert '证券Ⅱ' not in code
    assert 'SEC_PATCH' not in code
    assert "name='证券'" in code
    assert "NOT IN ('westock_mcp','neodata_mcp')" in code
