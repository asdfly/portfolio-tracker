# -*- coding: utf-8 -*-
"""gen_combo_report.py 证券口径相关回归测试。

2026-12-01：证券Ⅱ补数口径纳入 30 日窗口跟踪（与主线并列、显式标注、禁拼接）。
2026-12-14 阶段 2：E2-a 判据达标后用户拍板，决策级 primary 已由 ths「证券」切至
「证券Ⅱ」多源合并视图；本测试同步更新「P0-1 不解冻」断言为「已解冻但口径隔离纪律保持」：
  - 决策信号读 name='证券Ⅱ' + 三源，同日按交易日合并（防 streak 虚增）；
  - 历史 ths 段不拼 streak；
  - 切换点显式标注；
  - 冻结值不得充当当前值的纪律仍由 sec_signal_state 保证（未来断供仍标 —）。
"""
import re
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
    """补数口径一行须出现在⑤块 _focus_html，且 TLDR 同步。

    阶段 2 后 TLDR 措辞改为「窗口净额」，但仍引用 _win_sec_patch 同一序列（口径同步）。
    """
    assert '_sec_patch_line' in SRC
    assert '{_sec_patch_line}' in SRC
    assert "_win_sec_patch['sum_yi']" in SRC   # TLDR 与 HTML 共用同一窗口净额真值


def test_stage2_primary_switched_to_sec_patch():
    """阶段 2：决策信号读证券Ⅱ三源（不再是 ths），且 SEC_PATCH_SOURCES 参与。"""
    assert "AND name=? AND source IN ({_src_ph_sec})" in SRC
    assert "[SEC_PATCH_NAME] + list(SEC_PATCH_SOURCES))" in SRC
    assert '_sec_state = sec_signal_state(_sec_raw, DATA_DATE, threshold=3)' in SRC


def test_stage2_same_day_sources_merged_before_streak():
    """🔴 切源后最易静默出错处：同日多源须先按交易日合并再判 streak。"""
    assert 'merge_sources_by_day(_sec_multisrc_rows' in SRC
    # 取数块（_sec_raw 之前）须含 source 列，供按日聚合
    m = re.search(r"_sec_multisrc_rows = \[\](.*?)_sec_raw = merge_sources_by_day", SRC, re.S)
    assert m is not None
    block = m.group(1)
    assert 'SELECT date,net_inflow,source' in block
    assert "_src_ph_sec" in block


def test_stage2_switch_point_annotated():
    """切换点必须显式标注（禁静默切源），且在报告中引用。"""
    assert 'SEC_PRIMARY_SWITCH_DATE' in SRC
    assert 'sec_switch_note(data_date=DATA_DATE)' in SRC


def test_stage2_no_ths_streak_splicing():
    """历史 ths 段禁拼进新口径 streak：决策取数不含 name='证券' 主线查询。"""
    m = re.search(r"_sec_multisrc_rows = \[\](.*?)_sec_state = sec_signal_state", SRC, re.S)
    assert m is not None
    code_lines = [ln for ln in m.group(1).splitlines() if not ln.strip().startswith('#')]
    code = '\n'.join(code_lines)
    assert "name='证券'" not in code          # 旧主线名不进决策取数
    assert '证券Ⅱ' not in code or 'SEC_PATCH_NAME' in code  # 新口径经常量引用
    assert "NOT IN ('westock_mcp','neodata_mcp')" not in code  # 不再排除补数源
