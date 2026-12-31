#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""预测账户（Prediction Ledger）一键维护入口。
串联：抽取 SNAPS 全量 CALLS → 回补 history.json → 判据抽取 → 到期结算 → 记账报告 →
每日研究缺口只读审计与门禁 → 外部变量 provenance 写入守卫。
供每日自动化第 4.5 步调用；全流程幂等；node 路径动态解析（防「邮件脚本 node 路径漂移」类坑）。

用法： python outputs/_run_settlement.py
退出码：0 全部成功 / 1 存在失败步骤。
"""
import subprocess, sys, os, glob, re

ROOT = os.path.dirname(os.path.abspath(__file__))   # outputs/
WS = os.path.dirname(ROOT)                           # workspace 根
PY = sys.executable
HTML = os.path.join(ROOT, "A股行业轮动与资金流向监控仪表盘.html")
ALLCALLS = os.path.join(ROOT, "_all_calls.json")

def find_node():
    base = os.path.expanduser("~/.workbuddy/binaries/node/versions")
    cands = []
    cur = os.path.join(base, "current", "node.exe")
    if os.path.exists(cur):
        cands.append(cur)
    for p in glob.glob(os.path.join(base, "*", "node.exe")):
        cands.append(p)
    def vkey(p):
        m = re.search(r'versions[/\\]([\d.]+)', p)
        return [int(x) for x in m.group(1).split('.')] if m else [0]
    return sorted(set(cands), key=vkey, reverse=True)[0] if cands else None

def run(cmd, desc):
    print(f"\n=== {desc} ===")
    r = subprocess.run(cmd, capture_output=True, text=True, encoding='utf-8')
    if r.stdout and r.stdout.strip():
        print(r.stdout.strip())
    if r.returncode != 0:
        print(f"[FAIL] {desc} exit={r.returncode}")
        if r.stderr and r.stderr.strip():
            print(r.stderr.strip()[:600])
        return False
    return True

def main():
    node = find_node()
    if not node:
        print("[FAIL] 未找到 node.exe（~/.workbuddy/binaries/node/versions/*/node.exe）")
        return 1
    print(f"[node] {node}\n[py] {PY}")
    dump_js = os.path.join(WS, "_dump_all_calls.js")
    steps = [
        ([node, dump_js, HTML, ALLCALLS], "① 抽取 SNAPS 全量 CALLS"),
        ([PY, os.path.join(ROOT, "_backfill_calls.py")], "② 回补 CALLS 到 history.json"),
        ([PY, os.path.join(ROOT, "_extract_calls_rules.py")], "③ 判据抽取"),
        ([PY, os.path.join(ROOT, "_settle_calls.py")], "④ 到期结算"),
        ([PY, os.path.join(ROOT, "_backtest_direction.py")], "⑤ 方向命中回测（T+1/3/5）"),
        ([PY, os.path.join(ROOT, "_calls_lint.py")], "⑥ CALLS 判据质量门禁（4 条改进动作机检）"),
        ([PY, os.path.join(ROOT, "_gen_settlement_report.py")], "⑦ 生成记账报告"),
        ([PY, os.path.join(ROOT, "_gen_ledger_js.py")], "⑧ 生成观点记账本 JS（注入仪表盘）"),
        ([PY, os.path.join(WS, "scripts", "research", "audit_research_gaps.py"), "--fail-on-gate"],
         "⑨ 每日研究缺口只读审计与门禁"),
        ([PY, os.path.join(ROOT, "_external_manage.py"), "--guard"],
         "⑩ 外部变量 provenance 写入守卫"),
    ]
    ok = True
    for cmd, desc in steps:
        ok &= run(cmd, desc)
    print("\n[SUMMARY]", "全部成功" if ok else "存在失败步骤（详见上方 [FAIL]）")
    return 0 if ok else 1

if __name__ == "__main__":
    sys.exit(main())
