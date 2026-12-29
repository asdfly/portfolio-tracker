#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""将本报告 Markdown 转成浅色自包含 HTML（无第三方依赖）"""
import html
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
NAME = "ETF认沽对冲_P1执行保真度与条件触发_AB报告"
src = (HERE / f"{NAME}.md").read_text(encoding="utf-8")


def inline(s: str) -> str:
    s = html.escape(s)
    s = re.sub(r"`([^`]+)`", r"<code>\1</code>", s)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
    return s


def render(md: str) -> str:
    out, lines, i = [], md.splitlines(), 0
    while i < len(lines):
        ln = lines[i].rstrip()
        if not ln.strip():
            i += 1
            continue
        if ln.startswith("|"):
            hdr = [c.strip() for c in ln.strip("|").split("|")]
            i += 1
            while i < len(lines) and re.match(r"^\|[\s:|\-]+\|$", lines[i].strip()):
                i += 1
            body = []
            while i < len(lines) and lines[i].strip().startswith("|"):
                body.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
                i += 1
            out.append("<table><thead><tr>" + "".join(f"<th>{inline(c)}</th>" for c in hdr)
                       + "</tr></thead><tbody>")
            for row in body:
                if len(row) != len(hdr):
                    raise ValueError(f"表格列数不一致：表头 {len(hdr)} 列，数据行 {len(row)} 列 {row}")
                out.append("<tr>" + "".join(f"<td>{inline(c)}</td>" for c in row) + "</tr>")
            out.append("</tbody></table>")
            continue
        if ln.strip() == "---":
            out.append("<hr>")
            i += 1
            continue
        m = re.match(r"^(#{1,4})\s+(.*)", ln)
        if m:
            lvl = len(m.group(1))
            out.append(f"<h{lvl}>{inline(m.group(2))}</h{lvl}>")
            i += 1
            continue
        if ln.startswith("> "):
            out.append(f"<blockquote>{inline(ln[2:])}</blockquote>")
            i += 1
            continue
        if re.match(r"^\d+\.\s+", ln) or ln.startswith("- "):
            ordered = bool(re.match(r"^\d+\.\s+", ln))
            tag = "ol" if ordered else "ul"
            items = []
            while i < len(lines) and (re.match(r"^\d+\.\s+", lines[i]) or lines[i].startswith("- ")):
                txt = re.sub(r"^(?:\d+\.\s+|-\s+)", "", lines[i].strip())
                items.append(f"<li>{inline(txt)}</li>")
                i += 1
            out.append(f"<{tag}>" + "".join(items) + f"</{tag}>")
            continue
        out.append(f"<p>{inline(ln)}</p>")
        i += 1
    return "\n".join(out)


css = """
body{font-family:-apple-system,'Segoe UI','Microsoft YaHei',sans-serif;color:#1f2328;
 background:#f6f8fa;margin:0;padding:32px 16px;line-height:1.65}
.wrap{max-width:1080px;margin:0 auto;background:#fff;border:1px solid #d0d7de;
 border-radius:10px;padding:36px 44px;box-shadow:0 2px 12px rgba(31,35,40,.06)}
h1{font-size:26px;color:#0969da;border-bottom:2px solid #d0d7de;padding-bottom:12px}
h2{font-size:20px;color:#1f2328;margin-top:32px;border-left:4px solid #0969da;padding-left:10px}
h3{font-size:16px;color:#24292f;margin-top:24px}
blockquote{background:#ddf4ff;border-left:4px solid #0969da;margin:16px 0;padding:10px 16px;color:#0550ae}
table{border-collapse:collapse;width:100%;margin:16px 0;font-size:13.5px}
th,td{border:1px solid #d0d7de;padding:8px 10px;text-align:left;vertical-align:top}
th{background:#f6f8fa;font-weight:600;color:#24292f}
tr:nth-child(even) td{background:#fafbfc}
code{background:#f6f8fa;border:1px solid #d0d7de;border-radius:4px;padding:1px 5px;font-size:12.5px;color:#953800}
ul,ol{padding-left:24px}li{margin:5px 0}
p{margin:8px 0}
hr{border:none;border-top:1px solid #d0d7de;margin:24px 0}
"""
out_html = f"""<!DOCTYPE html><html lang="zh-CN"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>{NAME}</title><style>{css}</style></head>
<body><div class="wrap">{render(src)}</div></body></html>"""
(HERE / f"{NAME}.html").write_text(out_html, encoding="utf-8")
print("HTML_OK", len(out_html))
