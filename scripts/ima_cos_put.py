#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""ima 预签名 URL 直传 COS（生产入口）。

用法：venv313/Scripts/python.exe scripts/ima_cos_put.py <config.json>
config: {"url": "...", "auth_headers": {...}, "path": "D:/.../report.html"}

纪律：auth_headers 原样发送；Content-Length 必须等于文件字节数；非 200 即失败。
"""
import os

# 沙箱残留代理曾导致 COS/Pip 走 127.0.0.1:10808 死代理；直传必须在任何网络库导入前清理。
for _key in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
    os.environ.pop(_key, None)
os.environ["NO_PROXY"] = "*"
os.environ["no_proxy"] = "*"

import http.client
import json
import sys
from urllib.parse import urlparse


def put_file(presigned_url, auth_headers, file_path):
    with open(file_path, "rb") as fp:
        data = fp.read()
    parsed = urlparse(presigned_url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError("presigned_url 必须是合法 HTTPS URL")
    conn = http.client.HTTPSConnection(parsed.hostname, parsed.port or 443, timeout=120)
    headers = {str(k).lower(): str(v) for k, v in (auth_headers or {}).items()}
    headers["content-length"] = str(len(data))
    target = parsed.path + (("?" + parsed.query) if parsed.query else "")
    conn.request("PUT", target, body=data, headers=headers)
    resp = conn.getresponse()
    body = resp.read()
    return resp.status, dict(resp.getheaders()), body[:500], len(data)


def main(argv=None):
    argv = argv or sys.argv[1:]
    if len(argv) != 1:
        print("usage: ima_cos_put.py <config.json>", file=sys.stderr)
        return 2
    with open(argv[0], "r", encoding="utf-8") as fp:
        cfg = json.load(fp)
    status, headers, body, size = put_file(cfg["url"], cfg.get("auth_headers", {}), cfg["path"])
    print("STATUS", status)
    print("SIZE", size)
    print("ETAG", headers.get("etag") or headers.get("ETag"))
    if status != 200:
        print("BODY", body)
        return 1
    print("PUT_OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
