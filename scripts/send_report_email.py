#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""收盘日报邮件推送（挂接到定时链，复用现有 15:30 触发）。

读取 .env 的 SMTP 配置（config.NOTIFICATION_CONFIG['email']），
找到最新 enhanced_report HTML + smart_report MD，发送带 HTML 正文的邮件，
并把两份报告作为附件。未启用 (EMAIL_ENABLED != true) 时静默跳过。

数据就绪闸门（2026-09-16 P0 修复）:
  2026-09-15 15:30 管线在阶段一崩溃(rc=1)，portfolio_summary 未能写入 09-15
  （停在 09-14），但本脚本的 stale 守卫仍然"现场重生"了一份今日报告并推送成功。
  那份报告的页头指标逐项等于 09-14、持仓表却是 09-15 快照，两者相差 6,735 元，
  而页头日期用的是 datetime.now() —— 用户肉眼完全看不出这是拼接报告。
  因此现在在【重生之前】先过数据就绪闸门：
    a) portfolio_summary 的数据日期必须 == 今天，否则不重生、不发送、rc≠0；
    b) data/reports/run_report_<今天>.json 的 run_status 若为 partial/failed，
       同样拒绝（旧文件没有该字段时视为"未知"，不因此拒绝）；
    c) 正文若被 EnhancedReportBuilder 标记为降级(DEGRADED_MARKER)，一律拒绝发送。
  原则：**宁可当天不发，也不要发错日期的报告。**
  注意：管线失败时的 [ERROR] 投资组合告警邮件由 run_analysis.py 经
  src/utils/notification.py:send_alert 独立发出，与本脚本无耦合，不受上述改动影响。

监控账本（2026-09-16 裁定 3 取证后补）:
  上面那条 [ERROR] 告警覆盖不到"进程被硬杀"：src/data_sources/collect_core.py:167 的
  看门狗用 os._exit(1) 强退，except 与 finally 都不执行 ⇒ 既没有失败告警、
  portfolio_summary 又停在昨日 ⇒ 本脚本拒绝发送 ⇒ 用户当天收不到任何信号。
  这是唯一残留的静默窗口。按裁定"不新增邮件路径"，改为在每次"日报没送达"时
  往 execution_logs 监控账本写一条 daily_report_not_sent，让静默留下痕迹。

时效守卫(P1 修复): 若取到的最新 enhanced_report 不是"今日"，且数据就绪闸门已放行，
则现场调用 EnhancedReportBuilder 重生今日报告再发，杜绝"旧 HTML + 新摘要"的日期错配推送。

盘前补跑 D-1 分支（2026-11-11，丹哥裁定）:
  15:30 主分析被硬杀后的次日盘前补跑（如 2026-11-11 08:10）不带 --date，
  由 src.analysis.portfolio._determine_trading_date() 自动以「前一交易日」
  为分析目标日，报告文件也写成 enhanced_report_<D-1>.html，但 run_report
  仍按运行日命名、旧闸门却硬性要求 summary == 今天 ⇒ 08:25:08 拒发日报
  （execution_logs #715 daily_report_not_sent failed）。
  现按裁定：检出「盘前补跑且目标日 = 前一交易日」时，**按 D-1 生成并发送日报**，
  不再要求 summary == 今天。判定必须同时满足三条正信号，缺一即退回原闸门：
    1) run_report_<运行日>.json 的 generated_at 在 09:30 之前且 run_status=ok；
    2) portfolio_summary 的 MAX(date) 恰等于「前一交易日」（周一→上周五，其余→昨天，
       与采集侧 _determine_trading_date 同口径）；
    3) 数据就绪闸门按 D-1 复核通过，且 run_status 复核的是**本次补跑**的运行报告。
  邮件主题标注「盘前补发」，正文/报告日期一律用 D-1，杜绝错配推送。
  盘前补跑生成的 smart_report 曾把「报告周期」写成运行日（与 D-1 不一致）；
  2026-11-11 已由源头 generate_full_report(report_date=...) 校正为 D-1。
  校验把「数据日期（文件名 + 报告周期）」与「生成时刻」分开判定，档位由
  resolve_report_date 的三正信号显式给出、逐层下传，不从摘要文本猜测：
  摘要有效则「口径说明 + 全文」附带，不通过则显式兜底说明，绝不静默夹带错配内容。

免确认：走项目内 SMTP（config.NOTIFICATION_CONFIG），不经过任何需要
人工二次确认的外部连接器。
"""
from __future__ import annotations

import datetime
import glob
import json
import os
import smtplib
import sys

from email.header import Header
from email.mime.application import MIMEApplication
from email.mime.image import MIMEImage
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formataddr

# 项目根目录（脚本位于 portfolio_tracker/scripts/）
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from config.settings import NOTIFICATION_CONFIG  # noqa: E402

# 报告若被降级标记（数据源日期不一致），邮件一律不发送。
# inline_charts_for_mail：HTML 里的相对图表路径 → cid:，图表作为 related 部件内嵌，
# 避免在邮件正文中夹带 base64 图片（同时保留附件 HTML 的可直接打开性）。
from src.utils.enhanced_report import DEGRADED_MARKER, inline_charts_for_mail  # noqa: E402

def attach_mail_body(msg, text_body, html_body, inline_images=None):
    """把纯文本/HTML 正文与 CID 内嵌图表挂到 msg（multipart/mixed）上。

    related 层承载图表；``inline_images`` 为空时退化为只有 alternative 层，
    与原实现等价。图表以 MIMEImage 附带 Content-ID，HTML 用 ``cid:`` 引用，
    因此邮件正文中不含任何 base64 图片数据。
    """
    related = MIMEMultipart("related")
    alt = MIMEMultipart("alternative")
    alt.attach(MIMEText(text_body, "plain", "utf-8"))
    alt.attach(MIMEText(html_body, "html", "utf-8"))
    related.attach(alt)
    for cid, data in inline_images or []:
        img = MIMEImage(data, _subtype="png")
        img.add_header("Content-ID", "<%s>" % cid)
        img.add_header("Content-Disposition", "inline", filename="%s.png" % cid)
        related.attach(img)
    msg.attach(related)
    return msg


# 收盘时刻：smart_report 生成时间早于该时刻的视为盘中稿，不得当作收盘稿发送。
CLOSE_HOUR = 15

# run_status 取值（与 src/data_sources/collect_core.py 的 RUN_STATUS_* 常量同义）。
# "degraded"（#116 契约3）：阶段齐全但本次运行产出过 error 级告警
# （如快照基线闸门拒绝写 portfolio_summary、场外当日无净值）。
# 这种运行"跑完了但结果不可信"，日报必须和 partial/failed 一样拒发 ——
# 09-16 的 933,195.10（少 38.1%）正是以 run_status="ok" 发出去的。
_RUN_STATUS_BLOCKING = ("partial", "failed", "degraded")

# 监控账本任务名：日报"没送达用户"（被闸门拒绝 / 正文降级 / 与数据日期不符 / SMTP 失败）
# 时写入 execution_logs。与 portfolio_daily_analysis 同表，便于按时间对齐排查。
_NOT_SENT_LEDGER_TASK = "daily_report_not_sent"


def _log(msg: str) -> None:
    """统一日志行格式（stdout 会被 scheduled_run.bat 重定向到 logs/scheduled_run.log）。"""
    print(f"[{datetime.datetime.now():%Y-%m-%d %H:%M:%S}] [EMAIL] {msg}")


def _record_not_sent(reason: str) -> None:
    """把"今日日报没有送达用户"记进监控账本(execution_logs)。

    为什么需要（裁定 3）：管线失败时的 [ERROR] 告警邮件由 run_analysis.py 的顶层
    except 发出，而 os._exit 强退（看门狗超时 / 断电 / 任务计划程序终止）不会执行
    except 与 finally ⇒ 无告警 + summary 停更 ⇒ 本脚本静默拒发。本函数让这种"完全
    静默"在账本里至少留下一条记录，供次日巡检发现。

    裁定 3 明确要求**不新增邮件路径**：这里只记账，绝不发信。
    只读承诺的例外说明：_ro_connect 保证不写业务表；execution_logs 是运维账本，
    是本脚本唯一的写入目标（且 best-effort，失败只告警，绝不影响拒绝判定）。
    """
    try:
        from config.settings import DATABASE_PATH
        from src.utils.monitor import Monitor

        Monitor(str(DATABASE_PATH), {}).log_execution(
            _NOT_SENT_LEDGER_TASK, "failed", reason)
    except Exception as exc:  # 账本不可用不得改变"拒发"这个结论
        _log(f"监控账本记录失败(不影响拒绝判定): {exc}")


def _reports_dir() -> str:
    return os.path.join(ROOT, "data", "reports")


def read_run_status(today_str: str, reports_dir=None):
    """读取 data/reports/run_report_<today>.json 的 run_status。

    兼容性（硬要求）：旧报告在 2026-09-15 及以前没有 run_status 字段，此时
    返回 None 表示"未知"，调用方**不得**因此拒绝发送；文件缺失/损坏同样返回 None。
    """
    path = os.path.join(reports_dir or _reports_dir(), f"run_report_{today_str}.json")
    if not os.path.exists(path):
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            report = json.load(f)
    except (OSError, ValueError) as exc:
        _log(f"run_report 读取失败({exc})，run_status 视为未知")
        return None
    if not isinstance(report, dict):
        return None
    value = report.get("run_status")
    if value is None:
        return None
    return str(value).strip().lower()


def _ro_connect(db_path):
    """以只读模式打开 SQLite（file: URI + mode=ro）—— 业务表一律只读。

    注：唯一的写入目标是运维账本 execution_logs（见 _record_not_sent），
    它不经本函数、也不改任何业务表。
    """
    import sqlite3

    from pathlib import Path as _Path
    uri = _Path(os.path.abspath(str(db_path))).as_uri() + "?mode=ro"
    return sqlite3.connect(uri, uri=True)


def data_readiness_gate(db_path, today_str: str, reports_dir=None,
                        run_status_date: str | None = None):
    """数据就绪闸门：判断目标日的数据是否足以生成并推送收盘日报。

    Returns:
        (ok: bool, reason: str, summary_date: str | None)

    判定项：
      1) portfolio_summary 的 MAX(date) 必须等于 today_str（= 报告目标日）；
      2) run_report_<run_status_date or today_str>.json 的 run_status 不得为
         partial/failed/degraded（缺字段/缺文件 = 未知，放行）。

    run_status_date 是 2026-11-11 盘前补跑分支引入的：报告目标日是 D-1，
    但**产出这批数据的那次运行**其运行报告按运行日 D 命名，故闸门需复核 D 的
    run_status，而不是 D-1 的（D-1 可能压根没有 run_report，或残留昨夜失败的 degraded）。
    正常收盘档传 None，行为与历史完全一致。
    """
    import sqlite3

    if not os.path.exists(str(db_path)):
        return False, f"数据库文件不存在: {db_path}", None

    try:
        conn = _ro_connect(db_path)
    except (sqlite3.Error, ValueError) as exc:
        return False, f"只读打开数据库失败({exc})，无法确认数据就绪", None

    summary_date = None
    try:
        cur = conn.cursor()
        cur.execute("SELECT MAX(date) FROM portfolio_summary")
        row = cur.fetchone()
        summary_date = row[0] if row else None
    except sqlite3.Error as exc:
        return False, f"读取 portfolio_summary 失败({exc})，无法确认数据就绪", None
    finally:
        conn.close()

    if summary_date is None:
        return False, "portfolio_summary 无任何数据行", None
    if str(summary_date)[:10] != today_str:
        return False, (f"portfolio_summary 最新数据日期 {summary_date} != 今天 {today_str}"
                       f"（本次管线未成功写入今日汇总）"), summary_date

    _status_date = run_status_date or today_str
    run_status = read_run_status(_status_date, reports_dir)
    if run_status in _RUN_STATUS_BLOCKING:
        return False, (f"run_report_{_status_date}.json 的 run_status={run_status}"
                       f"（本次运行不完整）"), summary_date

    return True, f"数据就绪（summary={summary_date}, run_status={run_status or '未知/缺字段'}）", summary_date


def _read_run_meta(today_str: str, reports_dir=None) -> dict:
    """读 run_report_<today>.json 的元数据；缺文件/损坏一律返回 {}（不臆造）。"""
    path = os.path.join(reports_dir or _reports_dir(), f"run_report_{today_str}.json")
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _previous_trading_day(today_str: str) -> str:
    """前一交易日，口径与 src.analysis.portfolio._determine_trading_date 一致：
    周一 → 上周五（-3 天），其余 → 昨天（-1 天）。法定节假日不在此硬编码，
    由 portfolio_summary 的数据日期与取数结果自然仲裁（对不上就退回原闸门）。
    """
    d = datetime.datetime.strptime(today_str, "%Y-%m-%d").date()
    delta = 3 if d.weekday() == 0 else 1
    return (d - datetime.timedelta(days=delta)).strftime("%Y-%m-%d")


def resolve_report_date(today_str: str, db_path, reports_dir=None):
    """决定本次日报的报告目标日。

    Returns:
        (report_date: str, is_premarket: bool, reason: str)

    正常 15:30 收盘档恒返回 (今天, False, ...)；只有当「盘前补跑且数据落在
    前一交易日」三条正信号全部成立时才返回 (D-1, True, ...)。
    任何证据缺失/口径对不上都**退回今日闸门**，绝不放松原防错配约束。
    """
    meta = _read_run_meta(today_str, reports_dir)
    gen = str(meta.get("generated_at") or "")
    status = str(meta.get("run_status") or "").strip().lower()
    premarket = False
    if gen:
        try:
            t = datetime.datetime.strptime(gen[:16], "%Y-%m-%d %H:%M")
            premarket = (t.strftime("%Y-%m-%d") == today_str
                         and (t.hour * 100 + t.minute) < 930)
        except ValueError:
            premarket = False
    if not premarket or status != "ok":
        return today_str, False, (
            f"正常收盘档（盘前证据: generated_at={gen or 'NONE'}, "
            f"run_status={status or 'NONE'}）")

    try:
        conn = _ro_connect(db_path)
        try:
            row = conn.cursor().execute(
                "SELECT MAX(date) FROM portfolio_summary").fetchone()
        finally:
            conn.close()
    except Exception as exc:
        return today_str, False, f"盘前分支读取 portfolio_summary 失败({exc})，退回今日闸门"

    summary_date = str(row[0])[:10] if row and row[0] else None
    expected = _previous_trading_day(today_str)
    if summary_date != expected or summary_date == today_str:
        return today_str, False, (
            f"盘前证据成立但 summary={summary_date} != 前一交易日 {expected}，"
            f"退回今日闸门（不臆造 D-1）")

    return expected, True, (
        f"盘前补跑：run_report_{today_str}.json generated_at={gen} "
        f"run_status={status}，portfolio_summary={summary_date} = 前一交易日 "
        f"⇒ 按 D-1 生成日报")


def validate_summary_md(md_path, report_date: str, premarket: bool = False):
    """校验 smart_report md 能否作为 report_date 的报告摘要/附件。

    Returns:
        (ok: bool, reason: str)

    日期语义（2026-11-11 修正）：
      - 「数据日期」= 文件名日期 + 正文「报告周期」，必须 == report_date；
      - 「生成时间」= 实际运行时刻。盘前补跑于运行日 D 的早上生成 D-1 数据的报告，
        其日期不等于 report_date 且早于收盘时刻，属正常形态，不应据此拒稿。

    校验项：
      1) 文件名日期 == 报告日期；
      2) 正文「报告周期」== 报告日期（字段存在时；盘前档缺字段直接拒）；
      3) 正常档：生成时间日期 == 报告日期 且 不早于收盘时刻；
         盘前档：生成时间日期 > 报告日期（须为次日或更晚），不检查收盘时刻。
      4) 生成时刻不可解析时，正常档沿用原逻辑仅按文件名放行；盘前档仍要求
         「报告周期」字段一致（数据日期双证）才放行。

    premarket 必须由调用链显式传入（源头是 main 的 resolve_report_date 三正信号），
    缺省 False = 按正常收盘档严格校验。2026-11-11 审查裁定 B 删除了原先
    「生成日 > 数据日 ⇒ 自动判为盘前」的文本推断：该推断会让正常档稿因跨零点/
    改稿被误判盘前从而跳过收盘时段校验（安全阀放宽），也会让真盘前稿因生成日
    恰等于数据日被误判正常档而拒附（本次修复目标复发）。档位不靠猜。
    """
    if not md_path:
        return False, "无 smart_report 摘要文件"

    mbase = os.path.basename(md_path).replace("smart_report_", "").replace(".md", "")
    try:
        mdate = datetime.datetime.strptime(mbase, "%Y%m%d").strftime("%Y-%m-%d")
    except ValueError:
        mdate = mbase
    if mdate != report_date:
        return False, f"摘要日期 {mdate} 与报告日期 {report_date} 不一致"

    try:
        with open(md_path, "r", encoding="utf-8") as f:
            head = f.read(2000)
    except OSError as exc:
        return False, f"摘要读取失败({exc})"

    import re
    p = re.search(r"\*\*报告周期\*\*:\s*(\d{4}-\d{2}-\d{2})", head)
    m = re.search(r"\*\*生成时间\*\*:\s*(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})", head)
    gen_date = f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None

    # 档位一律由调用链显式下传；此处只执行校验，不再根据摘要正文反推档位。
    # gen_date > report_date 仍作为盘前档**内部**的日期双证，不用于判定档位。

    if p and p.group(1) != report_date:
        return False, f"摘要正文报告周期 {p.group(1)} 与报告日期 {report_date} 不一致"
    if premarket and not p:
        return False, "盘前补发摘要缺少「报告周期」字段，无法确认数据日期"

    if premarket:
        if not m:
            return True, "盘前补发：文件名 + 报告周期一致（生成时刻不可解析，不据此拒稿）"
        if gen_date <= report_date:
            return False, (f"盘前补发生成日 {gen_date} 未晚于数据日期 {report_date}，"
                           f"疑似旧稿，拒绝附带")
        return True, (f"盘前补发校验通过（数据日期={report_date}，生成于 "
                      f"{gen_date} {m.group(4)}:{m.group(5)}；早于收盘属正常）")

    if not m:
        return True, "生成时间不可解析，仅按文件名日期校验通过"
    gen_hour = int(m.group(4))
    if gen_date != report_date:
        return False, f"摘要正文生成时间 {gen_date} 与报告日期 {report_date} 不一致"
    if gen_hour < CLOSE_HOUR:
        return False, (f"摘要为盘中稿（生成时间 {gen_date} {m.group(4)}:{m.group(5)}"
                       f" 早于 {CLOSE_HOUR}:00 收盘时刻）")
    return True, "摘要日期与生成时段校验通过"


def find_latest(pattern: str):
    """在 data/reports 下按文件名排序取最新一份。"""
    files = glob.glob(os.path.join(_reports_dir(), pattern))
    if not files:
        return None
    files.sort(key=lambda p: os.path.basename(p))
    return files[-1]


def build_summary(md_path: str, fallback: str | None = None,
                   prefix: str | None = None) -> str:
    """取 smart_report 全文作为纯文本正文（客户端不支持 HTML 时的兜底）。

    原仅取前 40 行，导致纯文本客户端只看到「执行摘要 + 第 1 条建议」，观感"内容太少"。
    改为全文，确保任何客户端都能看到完整建议、策略表现与市场分析。

    prefix（2026-11-11 盘前补发）：摘要有效时前置一段口径说明，讲清数据日期 D-1
    与运行日 D 的区别；有效摘要照常全文附带，不再用空洞说明替代。
    fallback：当摘要因日期错配被拒附带时，用显式说明替代「（无文字摘要）」。
    """
    if not md_path or not os.path.exists(md_path):
        return fallback or "（无文字摘要）"
    try:
        with open(md_path, "r", encoding="utf-8") as f:
            body = f.read()
    except Exception as exc:  # 兜底，绝不让推送因摘要读取失败而崩
        return f"（摘要读取失败：{exc}）"
    return (prefix or "") + body


def _resolve_report(today_str: str, premarket: bool = False):
    """解析待发送的报告文件，处理时效守卫与现场重生。

    Returns:
        {"html_path", "md_path", "report_date"}  —— 可发送；
        None  —— 拒绝发送(stale 且重生失败)。

    守卫逻辑:
      - 若最新 enhanced_report 日期 == 今日: 直接使用(正常路径)。
      - 若 != 今日(缺失/过期): 现场调用 EnhancedReportBuilder 重生今日报告，
        写 enhanced_report_<today>.html + latest_report.html；重生失败则拒绝。
      - 文字摘要(smart_report)必须逐项通过 validate_summary_md（数据日期 == 报告日期）。
        premarket 由 main 的 resolve_report_date 三正信号显式传入并继续下传：
        盘前档允许生成时刻早于收盘，但要求生成日晚于数据日期且「报告周期」
        字段一致，否则不附带(md_path=None)。正常档绝不因文本形态被放宽。

    前置条件：调用方必须先通过 data_readiness_gate —— 本函数不含数据就绪判定，
    不负责"该不该发"，只负责"发哪一份"。
    """
    html_path = find_latest("enhanced_report_*.html")
    md_path = find_latest("smart_report_*.md")
    if not html_path:
        _log("未找到 enhanced_report_*.html，尝试现场重生目标日报告")
        html_path = None

    report_date = today_str
    if html_path:
        base = os.path.basename(html_path)
        date_str = base.replace("enhanced_report_", "").replace(".html", "")
        try:
            found_date = datetime.datetime.strptime(date_str, "%Y%m%d").strftime("%Y-%m-%d")
        except ValueError:
            found_date = date_str

        if found_date == today_str:
            # 正常: 目标日报告已存在, 直接使用
            _log(f"命中目标日报告: {base}")
        else:
            # stale: 目标日报告缺失/过期, 现场重生
            _log(f"检测到报告日期 {found_date} 非目标日 {today_str}，"
                 f"尝试现场重生目标日报告(避免错配推送)")
            html_path = None
    else:
        found_date = None

    if html_path is None:
        # 现场重生今日报告
        try:
            from config.settings import DATABASE_PATH
            from src.utils.enhanced_report import EnhancedReportBuilder
            builder = EnhancedReportBuilder(str(DATABASE_PATH))
            # strict=True: 数据源日期不一致时直接抛错，绝不再产出拼接报告。
            fresh_html = builder.build_full_report(news_data=None, strict=True)
            stamp = today_str.replace("-", "")
            fresh_name = f"enhanced_report_{stamp}.html"
            saved = builder.save_report(fresh_html, fresh_name, news_data=None)
            html_path = saved
            report_date = today_str
            _log(f"已重生目标日报告: {os.path.basename(saved)}")
        except Exception as exc:
            # 重生失败: 绝不发送错日期的旧报告, 大声报错并拒绝
            stale_base = "N/A" if found_date is None else f"enhanced_report_{found_date.replace('-','')}.html"
            _log(f"[CRITICAL] 目标日报告重生失败({exc})，拒绝发送 stale 报告 {stale_base}")
            return None

    # 文字摘要必须是数据日期一致的有效稿；盘前补发档放宽生成时段、收紧日期双证
    ok, reason = validate_summary_md(md_path, report_date, premarket=premarket)
    if not ok:
        _log(f"不附带文字摘要：{reason}")
        md_path = None

    return {"html_path": html_path, "md_path": md_path, "report_date": report_date}


def main() -> int:
    theme = "light"
    args = sys.argv[1:]
    if args:
        a0 = args[0].lower()
        if a0.startswith("--theme"):
            if "=" in a0:
                theme = a0.split("=", 1)[1]
            elif len(args) > 1:
                theme = args[1]
        elif a0 in ("--dark", "dark"):
            theme = "dark"
        elif a0 in ("--light", "light"):
            theme = "light"
    theme = theme.lower()

    cfg = NOTIFICATION_CONFIG.get("email", {})
    if not cfg.get("enabled"):
        _log("未启用 (EMAIL_ENABLED != true)，跳过推送")
        return 0

    today_str = datetime.datetime.now().strftime("%Y-%m-%d")

    # --- 报告目标日判定（2026-11-11 盘前补跑 D-1 分支，丹哥裁定）---
    from config.settings import DATABASE_PATH
    report_date, is_premarket, mode_reason = resolve_report_date(
        today_str, str(DATABASE_PATH))
    _log(f"报告目标日判定: {report_date}（盘前补跑={is_premarket}）| {mode_reason}")
    if is_premarket:
        _log(f"[盘前补发] 运行日={today_str} 目标日={report_date}：按 D-1 生成日报；"
             f"闸门以目标日复核 summary、以运行日复核本次补跑的 run_status")

    # --- 数据就绪闸门：必须早于"现场重生"，否则会像 09-15 那样重生出一份拼接报告 ---
    ok, reason, _summary_date = data_readiness_gate(
        str(DATABASE_PATH), report_date, run_status_date=today_str)
    if not ok:
        _log(f"[CRITICAL] 数据未就绪，拒绝生成/发送 {report_date} 日报：{reason}。"
             f"原则：宁可当天不发，也不要发错日期的报告。")
        _record_not_sent(f"数据未就绪，拒绝发送 {report_date} 日报：{reason}")
        return 1

    resolved = _resolve_report(report_date, is_premarket)
    if resolved is None:
        # stale 且重生失败: 拒绝发送, 由操作员介入(调度日志可见失败)
        _record_not_sent(f"报告与数据日期不符且现场重生失败，{report_date} 日报未发送")
        return 1

    html_path = resolved["html_path"]
    md_path = resolved["md_path"]
    report_date = resolved["report_date"]

    username = (cfg.get("username") or "").strip()
    recipients = [r.strip() for r in (cfg.get("recipients") or []) if r.strip()]
    if not username or not recipients:
        _log("发件人/收件人未配置，跳过")
        return 0
    if not (cfg.get("password") or "").strip():
        _log("授权码(EMAIL_PASSWORD)未填，跳过推送")
        return 0

    # 邮件正文现场生成（默认浅色，贴合邮件客户端白底；--theme dark 可发深色版），不覆盖 dashboard 的 latest_report
    theme_label = "浅色" if theme == "light" else "深色"
    _chart_images = {}  # 现场生成时由 builder 填充；退回已有报告时保持空
    try:
        from src.utils.enhanced_report import EnhancedReportBuilder, ReportDataInconsistentError
        builder = EnhancedReportBuilder(str(DATABASE_PATH), theme=theme)
        # strict=True: 数据源日期不一致时抛错，而不是悄悄给出一份拼接报告
        html_body = builder.build_full_report(news_data=None, strict=True)
        _chart_images = dict(getattr(builder, "chart_images", {}) or {})
        # 邮件版用 email_report_ 前缀，避免干扰 find_latest("enhanced_report_*.html") 的日期解析
        mail_name = f"email_report_{report_date.replace('-', '')}_{theme}.html"
        from pathlib import Path as _Path
        mail_path = _Path(ROOT) / "data" / "reports" / mail_name
        mail_path.write_text(html_body, encoding="utf-8")
        html_path = str(mail_path)
        _log(f"已生成{theme_label}邮件正文: {mail_name}")
    except ReportDataInconsistentError as exc:
        _log(f"[CRITICAL] 报告数据日期不一致，拒绝发送：{exc}")
        _record_not_sent(f"报告数据日期不一致，今日({today_str})日报未发送：{exc}")
        return 1
    except Exception as exc:
        _log(f"{theme_label}正文生成失败({exc})，退回已有报告")
        with open(html_path, "r", encoding="utf-8") as f:
            html_body = f.read()

    # 兜底：无论正文来自现场生成还是退回的已有文件，只要带降级标记就一律不发。
    # 这堵死了"静默降级"这条路 —— 没有 [降级] 前缀的旁路，也没有直接发的旁路。
    if DEGRADED_MARKER in html_body:
        _log(f"[CRITICAL] 待发正文含降级标记({DEGRADED_MARKER})，数据不完整，拒绝发送 {report_date} 日报")
        _record_not_sent(f"待发正文含降级标记({DEGRADED_MARKER})，{report_date} 日报未发送")
        return 1

    # 图表以独立 PNG 落盘 + 邮件 CID 内嵌：正文 HTML 不含 base64 图片，
    # 附件 HTML 仍可用相对路径在同目录直接打开。文件名带数据日期，不与历史报告串图。
    _report_dir = os.path.dirname(os.path.abspath(html_path))
    for _name, _data in _chart_images.items():
        if 'src="%s"' % _name in html_body:
            with open(os.path.join(_report_dir, _name), "wb") as _f:
                _f.write(_data)
    html_body_mail, inline_images = inline_charts_for_mail(
        html_body, images=_chart_images, fallback_dir=_report_dir)
    if inline_images:
        _log(f"图表以 CID 内嵌：{len(inline_images)} 张，正文无 base64 图片")

    _prefix = None
    _fallback = None
    if is_premarket:
        # 摘要有效时：口径说明 + 全文摘要（周期已由源头修正为 report_date）
        _prefix = (
            f"【D-1 盘前补发日报】\n"
            f"报告日期（数据日期）：{report_date}\n"
            f"运行日期：{today_str}（盘前补跑）\n"
            f"判定依据：{mode_reason}\n\n"
            f"以下文字摘要按 {report_date} 收盘数据生成；「生成时间」为盘前补跑的"
            f"实际运行时刻，非数据日期。HTML 可视化报告见正文与附件。\n\n"
        )
        # 摘要被拒时：仍保留显式兜底，绝不静默夹带错配内容
        _fallback = (
            f"【D-1 盘前补发日报】\n"
            f"报告日期（数据日期）：{report_date}\n"
            f"运行日期：{today_str}（盘前补跑）\n\n"
            f"判定依据：{mode_reason}\n\n"
            f"说明：文字摘要未通过日期/时段校验，按防日期错配原则未附带；"
            f"本次日报的 HTML 可视化报告按 {report_date} 收盘数据生成，见正文与附件。\n"
        )
    text_body = build_summary(md_path, fallback=_fallback, prefix=_prefix)

    msg = MIMEMultipart("mixed")
    msg["From"] = formataddr((str(Header("投资组合分析系统", "utf-8")), username))
    msg["To"] = ", ".join(recipients)
    _suffix = "（收盘日报·盘前补发）" if is_premarket else "（收盘日报）"
    msg["Subject"] = Header(f"投资组合智能分析报告 · {report_date}{_suffix}", "utf-8")

    # 正文：纯文本兜底 + HTML 可视化；图表以 CID 内嵌到 related 层
    attach_mail_body(msg, text_body, html_body_mail, inline_images)

    # 附件：HTML 可视化报告 + MD 文字摘要（满足"可视化报告作为附件"）
    for p in (html_path, md_path):
        if p and os.path.exists(p):
            with open(p, "rb") as f:
                part = MIMEApplication(f.read(), Name=os.path.basename(p))
            part["Content-Disposition"] = f'attachment; filename="{os.path.basename(p)}"'
            msg.attach(part)

    server = (cfg.get("smtp_server") or "smtp.qq.com").strip()
    port = int(cfg.get("smtp_port") or 587)
    try:
        if port == 465:
            smtp = smtplib.SMTP_SSL(server, port, timeout=30)
        else:
            smtp = smtplib.SMTP(server, port, timeout=30)
            smtp.starttls()
        smtp.login(username, cfg.get("password") or "")
        smtp.sendmail(username, recipients, msg.as_string())
        smtp.quit()
        attach_note = ", ".join(
            os.path.basename(p) for p in (html_path, md_path) if p and os.path.exists(p)
        )
        _log(
            f"已推送日报 {report_date} 至 {', '.join(recipients)}（附件: {attach_note}）"
        )
        return 0
    except Exception as exc:
        _log(f"发送失败: {exc}")
        _record_not_sent(f"SMTP 发送失败，{report_date} 日报未送达：{exc}")
        return 1


if __name__ == "__main__":
    sys.exit(main())
