#!/usr/bin/env python3
"""labstore 参考客户端：可恢复上传 + 可恢复下载（仅标准库）。

用法：
  python3 examples/client_demo.py upload   <base_url> <object> <file> <idempotency_key>
  python3 examples/client_demo.py download <base_url> <object> <out_file>

任何一步中断后重跑同一条命令即可从服务端已确认的位置继续，
不会重复追加字节，也不会丢掉已确认的下载前缀。
"""

from __future__ import annotations

import http.client
import json
import sys
from urllib.parse import quote

CHUNK = 1 << 20  # 1 MiB


class Client:
    def __init__(self, base_url: str):
        host, _, port = base_url.removeprefix("http://").partition(":")
        self.host = host or "127.0.0.1"
        self.port = int(port or 80)

    def _request(self, method: str, path: str, headers: dict | None = None,
                 body: bytes | None = None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=60)
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        conn.close()
        payload = json.loads(data.decode()) if data else {}
        if resp.status >= 400:
            raise RuntimeError(f"{method} {path} -> {resp.status}: {payload}")
        return resp.status, hdrs, payload

    # ------------------------------------------------------------ 上传

    def resumable_upload(self, name: str, path: str, key: str) -> str:
        st, _, info = self._request(
            "POST", f"/objects/{quote(name)}/uploads",
            {"Idempotency-Key": key})
        uid = info["uid"]

        # 以服务端已确认偏移为准（可能是上次中断留下的进度）。
        _, hdrs, _ = self._request("HEAD", f"/uploads/{uid}")
        offset = int(hdrs["upload-offset"])

        with open(path, "rb") as fh:
            fh.seek(offset)
            while True:
                chunk = fh.read(CHUNK)
                if not chunk:
                    break
                # 偏移必须等于服务端已确认值；409 时重新 HEAD 对齐再续。
                try:
                    _, hdrs, _ = self._request(
                        "PATCH", f"/uploads/{uid}",
                        {"Upload-Offset": str(offset)}, chunk)
                except RuntimeError as exc:
                    if "409" not in str(exc):
                        raise
                    _, hdrs, _ = self._request("HEAD", f"/uploads/{uid}")
                    offset = int(hdrs["upload-offset"])
                    fh.seek(offset)
                    continue
                offset = int(hdrs["upload-offset"])

        _, _, ver = self._request("POST", f"/uploads/{uid}/complete")
        return ver["version"]

    # ------------------------------------------------------------ 下载

    def resumable_download(self, name: str, out_path: str) -> None:
        # 每次运行开新会话；真实长时间续传场景应持久化 sid 后复用它，
        # 这样退役与回收都以该会话的确认进度为界。
        st, hdrs, sess = self._request(
            "GET", f"/objects/{quote(name)}")
        sid = hdrs["session-id"]
        size = sess["size"]

        # 已落盘的连续前缀长度即本地确认点（用文件大小表达，可换更稳的校验方式）。
        have = 0
        mode = "wb"
        try:
            with open(out_path, "rb") as fh:
                fh.seek(0, 2)
                have = fh.tell()
                mode = "ab"
        except FileNotFoundError:
            pass

        if have:
            self._request("POST", f"/sessions/{sid}/confirm",
                          {"Confirm-Offset": str(have)})

        with open(out_path, mode) as out:
            pos = have
            while pos < size:
                end = min(pos + CHUNK, size) - 1
                conn = http.client.HTTPConnection(self.host, self.port, timeout=60)
                conn.request("GET", f"/sessions/{sid}",
                             headers={"Range": f"bytes={pos}-{end}"})
                resp = conn.getresponse()
                if resp.status != 206:
                    raise RuntimeError(f"read -> {resp.status}: {resp.read()!r}")
                out.write(resp.read())
                conn.close()
                pos = end + 1
                # 确认只向前，重复确认无害。
                self._request("POST", f"/sessions/{sid}/confirm",
                              {"Confirm-Offset": str(pos)})
        print(f"downloaded {size} bytes of {name!r} -> {out_path}")


def main() -> int:
    if len(sys.argv) < 2:
        print(__doc__)
        return 2
    cmd = sys.argv[1]
    client = Client(sys.argv[2])
    if cmd == "upload":
        name, file_path, key = sys.argv[3:6]
        vid = client.resumable_upload(name, file_path, key)
        print(f"published {name!r} as version {vid}")
    elif cmd == "download":
        name, out_path = sys.argv[3:5]
        client.resumable_download(name, out_path)
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
