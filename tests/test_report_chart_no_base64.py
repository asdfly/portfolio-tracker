# -*- coding: utf-8 -*-
"""报告图表「无内嵌 base64 图片」回归测试。

背景（2026-12-09 系统全面检查 4.4）：报告 HTML 曾把 matplotlib PNG 以
``<img src="data:image/png;base64,...">`` 直接塞进正文，与「邮件正文不含
内嵌 base64 图片」的约定冲突。现改为：HTML 用带数据日期的相对文件名引用
同目录 PNG，邮件发送时替换为 cid: 并以 multipart/related 内嵌。

本测试同时做反向验证：相对路径找不到图时必须保留原 src，不许静默丢图。
"""
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.utils.enhanced_report import (  # noqa: E402
    EnhancedReportBuilder,
    chart_filenames,
    inline_charts_for_mail,
)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
NAV = "nav_chart_20261208.png"
DD = "drawdown_chart_20261208.png"


def _html():
    return (
        '<html><body><img src="%s"><img src="%s"></body></html>' % (NAV, DD)
    )


def _load_send_module():
    """以文件路径加载脚本（scripts/ 非包，避免改动 sys.path 语义）。"""
    path = ROOT / "scripts" / "send_report_email.py"
    spec = importlib.util.spec_from_file_location("_send_report_email_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# ---------------------------------------------------------------- chart_filenames

def test_chart_filenames_uses_data_date_not_today():
    assert chart_filenames("2026-12-08") == {"nav": NAV, "dd": DD}
    # 不得回退到 datetime.now()：无数据日期时用显式 unknown 标记
    assert chart_filenames(None) == {
        "nav": "nav_chart_unknown.png",
        "dd": "drawdown_chart_unknown.png",
    }
    assert chart_filenames("bad-date")["nav"] == "nav_chart_unknown.png"


def test_chart_filenames_distinct_across_dates():
    """防止历史报告附件串用到最新图表（跨日口径错配）。"""
    assert chart_filenames("2026-12-07")["nav"] != chart_filenames("2026-12-08")["nav"]


# ------------------------------------------------------- inline_charts_for_mail

def test_inline_charts_replaces_relative_src_with_cid():
    images = {NAV: PNG_MAGIC + b"nav", DD: PNG_MAGIC + b"dd"}
    out, inline = inline_charts_for_mail(_html(), images=images)
    assert "data:image" not in out
    assert 'src="cid:nav_chart_20261208"' in out
    assert 'src="cid:drawdown_chart_20261208"' in out
    assert dict(inline) == {
        "nav_chart_20261208": PNG_MAGIC + b"nav",
        "drawdown_chart_20261208": PNG_MAGIC + b"dd",
    }


def test_inline_charts_falls_back_to_report_dir(tmp_path):
    (tmp_path / NAV).write_bytes(PNG_MAGIC + b"nav")
    (tmp_path / DD).write_bytes(PNG_MAGIC + b"dd")
    out, inline = inline_charts_for_mail(_html(), images={}, fallback_dir=str(tmp_path))
    assert 'src="cid:nav_chart_20261208"' in out
    assert len(inline) == 2


def test_inline_charts_missing_image_keeps_relative_src():
    """找不到图时保留原 src —— 不静默丢图、不伪造图片。"""
    out, inline = inline_charts_for_mail(_html(), images={})
    assert 'src="%s"' % NAV in out
    assert inline == []


def test_inline_charts_dedupes_repeated_cid():
    html = '<img src="%s"><img src="%s">' % (NAV, NAV)
    out, inline = inline_charts_for_mail(html, images={NAV: PNG_MAGIC})
    assert out.count('src="cid:nav_chart_20261208"') == 2
    assert len(inline) == 1


def test_inline_charts_ignores_legacy_base64_html():
    """退回存量报告（仍含 base64）时不动它，避免误改历史产物。"""
    legacy = '<img src="data:image/png;base64,AAAA">'
    out, inline = inline_charts_for_mail(legacy, images={})
    assert out == legacy
    assert inline == []


# ------------------------------------------------------------------- save_report

def test_save_report_writes_charts_beside_html(tmp_path):
    # Path(db_path).parent x3 / data / reports 必须落在 tmp 目录下
    db_path = tmp_path / "a" / "b" / "c" / "portfolio.db"
    builder = EnhancedReportBuilder(str(db_path), theme="light")
    images = {NAV: PNG_MAGIC + b"nav", DD: PNG_MAGIC + b"dd"}
    builder.chart_images = dict(images)
    html = _html()

    saved = builder.save_report(html, "unit_test_report.html")

    report_dir = tmp_path / "a" / "data" / "reports"
    assert Path(saved) == report_dir / "unit_test_report.html"
    assert (report_dir / NAV).read_bytes() == images[NAV]
    assert (report_dir / DD).read_bytes() == images[DD]
    assert "data:image" not in Path(saved).read_text(encoding="utf-8")
    # latest_report.html 与报告同目录，相对路径可解析
    assert 'src="%s"' % NAV in (report_dir / "latest_report.html").read_text(encoding="utf-8")


def test_save_report_does_not_write_unreferenced_charts(tmp_path):
    db_path = tmp_path / "a" / "b" / "c" / "portfolio.db"
    builder = EnhancedReportBuilder(str(db_path))
    builder.chart_images = {NAV: PNG_MAGIC, DD: PNG_MAGIC}
    builder.save_report('<html><body>no charts</body></html>', "plain.html")
    report_dir = tmp_path / "a" / "data" / "reports"
    assert not (report_dir / NAV).exists()
    assert not (report_dir / DD).exists()


# --------------------------------------------------------------- mail MIME 结构

def test_attach_mail_body_uses_related_with_content_id():
    from email.mime.multipart import MIMEMultipart

    mod = _load_send_module()
    msg = MIMEMultipart("mixed")
    html = '<img src="cid:nav_chart_20261208">'
    mod.attach_mail_body(msg, "plain", html,
                         [("nav_chart_20261208", PNG_MAGIC + b"nav")])
    raw = msg.as_string()
    assert "multipart/related" in raw
    assert "Content-ID: <nav_chart_20261208>" in raw
    assert "data:image" not in raw
    assert "base64," not in html  # 正文 HTML 自身不带 base64


def test_attach_mail_body_without_images_keeps_alternative():
    from email.mime.multipart import MIMEMultipart

    mod = _load_send_module()
    msg = MIMEMultipart("mixed")
    mod.attach_mail_body(msg, "plain", "<p>hi</p>", [])
    raw = msg.as_string()
    assert "multipart/alternative" in raw
    assert "Content-ID:" not in raw


# ---------------------------------------------------- 真实 builder 端到端（只读库）

def test_real_builder_html_has_no_base64_and_charts_are_png():
    """用当前数据库（只读）生成一份报告，确认主链路产出无 base64。"""
    from config.settings import DATABASE_PATH

    builder = EnhancedReportBuilder(str(DATABASE_PATH), theme="light")
    html = builder.build_full_report(news_data=None, strict=False)
    assert "data:image" not in html
    assert "base64," not in html
    for name, data in builder.chart_images.items():
        assert data.startswith(PNG_MAGIC), "图表不是合法 PNG: %s" % name
        assert 'src="%s"' % name in html, "HTML 未引用图表: %s" % name
