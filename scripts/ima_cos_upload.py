#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
ima 知识库文件上传辅助脚本（腾讯云 COS）。

支持两种上传模式（与 ima create_media 实际返回对齐，2026-11-05 固化 #117）：
  1) upload_mode == 1  →  预签名直传（presigned_url + auth_headers），用 requests PUT，
                          绕过代理（进化 #129 代理死路）；
  2) 含 cos_credential →  官方 cos-python-sdk-v5 上传（原模式）。

用法:
  # 模式 A：吃 create_media 完整响应 JSON，自动路由（推荐）
  python ima_cos_upload.py --response-json <create_media_resp.json> --file <path> --content-type text/html

  # 模式 B：仅凭证模式（兼容旧调用）
  python ima_cos_upload.py --credential <cos_credential.json> --file <path> --content-type text/html

说明:
  - 仅做 HTTP PUT 上传文件字节到 COS；create_media / add_knowledge 由调用方（Agent/MCP）完成。
  - 预签名分支依赖 requests（venv313 已装）；SDK 分支依赖 qcloud_cos（托管 venv 装）。
  - 输出统一 JSON：{"ok": bool, "status": int, "etag": str, "bytes": int, "mode": str}
"""
import argparse
import json
import os
import sys

try:
    import requests
except ImportError:  # noqa: F401
    requests = None


def _bypass_proxy():
    """进化 #129：COS 走代理是死路，上传前剥离所有代理环境变量。"""
    for k in ["http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
              "all_proxy", "ALL_PROXY", "ftp_proxy", "FTP_PROXY"]:
        os.environ.pop(k, None)
    os.environ["NO_PROXY"] = "*"
    os.environ["no_proxy"] = "*"


def _emit(ok, **kw):
    kw["ok"] = ok
    print(json.dumps(kw, ensure_ascii=False))
    sys.exit(0 if ok else 2)


def upload_presigned(resp, file_path, content_type):
    """upload_mode == 1：对 presigned_url 做 HTTP PUT（带 auth_headers）。

    create_media 实际返回把 presigned_url / auth_headers 嵌套在 upload_url 子对象内，
    但历史上也曾出现过顶层扁平结构；两者都兼容读取（2026-11-06 实测修复）。
    """
    if requests is None:
        _emit(False, stage="import", error="requests 未安装（venv313 需 pip install requests）")
    uw = resp.get("upload_url") or {}
    url = resp.get("presigned_url") or uw.get("presigned_url")
    headers = resp.get("auth_headers") or uw.get("auth_headers") or {}
    if not url:
        _emit(False, stage="presigned", error="upload_mode=1 但缺少 presigned_url")
    # 统一 Content-Type，避免服务端校验不一致
    headers = dict(headers)
    if content_type:
        headers["Content-Type"] = content_type
    _bypass_proxy()
    with open(file_path, "rb") as f:
        body = f.read()
    try:
        r = requests.put(url, data=body, headers=headers, timeout=60)
    except Exception as e:  # noqa: BLE001
        _emit(False, stage="put", error=str(e))
    if r.status_code >= 400:
        _emit(False, stage="put", status=r.status_code, error=r.text[:300])
    etag = r.headers.get("ETag")
    _emit(True, status=r.status_code, etag=etag, bytes=len(body), mode="presigned")


def upload_credential(cred, file_path, content_type):
    """原凭证模式：cos-python-sdk-v5。"""
    try:
        from qcloud_cos import CosConfig, CosS3Client
    except ImportError:
        _emit(False, stage="import", error="qcloud_cos 未安装（托管 venv 需 pip install cos-python-sdk-v5）")
    try:
        config = CosConfig(
            Region=cred["region"],
            SecretId=cred["secret_id"],
            SecretKey=cred["secret_key"],
            Token=cred["token"],
            Scheme="https",
        )
        client = CosS3Client(config)
        resp = client.put_object(
            Bucket=cred["bucket_name"],
            Body=open(file_path, "rb").read(),
            Key=cred["cos_key"],
            ContentType=content_type,
        )
    except Exception as e:  # noqa: BLE001
        _emit(False, stage="put", error=str(e))
    etag = resp.get("ETag")
    _emit(True, status=200, etag=etag, bytes=os.path.getsize(file_path), mode="credential")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--response-json", help="create_media 完整响应 JSON（含 upload_mode/presigned_url 或 cos_credential）")
    ap.add_argument("--credential", help="cos_credential JSON 文件路径（仅凭证模式）")
    ap.add_argument("--file", required=True, help="待上传的本地文件路径")
    ap.add_argument("--content-type", default="text/html")
    args = ap.parse_args()

    if args.response_json:
        with open(args.response_json, "r", encoding="utf-8") as f:
            resp = json.load(f)
        mode = resp.get("upload_mode")
        # 预签名直传优先（mode==1 或显式含 presigned_url）
        if mode == 1 or (mode is None and resp.get("presigned_url")):
            upload_presigned(resp, args.file, args.content_type)
        # 凭证模式（mode==2 或含 cos_credential）
        cred = resp.get("cos_credential")
        if mode == 2 or (mode is None and cred):
            if cred is None:
                _emit(False, stage="route", error="upload_mode=2 但缺少 cos_credential")
            upload_credential(cred, args.file, args.content_type)
        _emit(False, stage="route", error=f"无法从 response-json 判定上传模式（upload_mode={mode}）")
    elif args.credential:
        with open(args.credential, "r", encoding="utf-8") as f:
            cred = json.load(f)
        upload_credential(cred, args.file, args.content_type)
    else:
        _emit(False, stage="arg", error="必须提供 --response-json 或 --credential")


if __name__ == "__main__":
    main()
