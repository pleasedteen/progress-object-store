"""labstore.server -- LocalStore 的 HTTP 接口（仅标准库）。

接口一览（全部绑定 127.0.0.1）::

    POST   /objects/<name>/uploads
             Header: Idempotency-Key: <同一次发布的固定令牌>
             -> 201 {uid, offset}
    HEAD   /uploads/<uid>                       查已确认进度
    PATCH  /uploads/<uid>
             Header: Upload-Offset: <本次字节流起始偏移，须等于已确认偏移>
             Body: 原始字节                      -> 204 + Upload-Offset
    POST   /uploads/<uid>/complete              原子发布为新版本
    GET    /objects/<name>                      打开下载会话（?version=vid 可绑定）
             退役版本 -> 410
    HEAD   /sessions/<sid>                      会话状态
    GET    /sessions/<sid>                      读字节（Range: bytes=start-end）
    POST   /sessions/<sid>/confirm
             Header: Confirm-Offset: <已连续收到的总长度>
    DELETE /sessions/<sid>                      关闭会话
    POST   /versions/<vid>/retire               退役旧版本
    POST   /gc?delay=<每块秒数>                 跑一轮回收
    GET    /admin/usage                         实际磁盘占用
    GET    /admin/state                         状态摘要
    GET    /healthz
"""

from __future__ import annotations

import json
import os
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs, unquote

from .storage import LocalStore, StoreError, BLOCK_SIZE


class _Handler(BaseHTTPRequestHandler):
    server_version = "labstore/1.0"
    protocol_version = "HTTP/1.1"

    # 让 quiet 一点，错误仍由 send_error 体现。
    def log_message(self, fmt, *args):  # noqa: A003
        if self.server.verbose:
            super().log_message(fmt, *args)

    # ------------------------------------------------------------ 基础工具

    @property
    def store(self) -> LocalStore:
        return self.server.store

    def _json_response(self, status: int, payload: dict,
                       extra_headers: dict | None = None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, str(v))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _empty_response(self, status: int, extra_headers: dict | None = None):
        self.send_response(status)
        self.send_header("Content-Length", "0")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, str(v))
        self.end_headers()

    def _error(self, exc: StoreError):
        # 请求体可能已经部分读取、连接上还有未同步的剩余字节，
        # 出错后强制关闭该连接，避免下一请求的解析状态被污染。
        self.close_connection = True
        self._json_response(exc.status, {"error": str(exc)},
                            {"Connection": "close"})

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return b""
        return self.rfile.read(length)

    def _body_reader(self, length: int, block: int = 64 * 1024):
        """按小块惰性产出请求体，整个 64 MiB 请求的驻留增量只与块大小有关。

        客户端提前断流时生成器自然耗尽（StopIteration），
        存储层据此识别为「请求体收短」并回滚未确认尾巴。
        """
        remaining = length
        while remaining > 0:
            chunk = self.rfile.read(min(block, remaining))
            if not chunk:
                return
            remaining -= len(chunk)
            yield chunk

    def _header_int(self, name: str, required: bool = True):
        raw = self.headers.get(name)
        if raw is None:
            if required:
                raise StoreError(f"缺少请求头 {name}", 400)
            return None
        try:
            value = int(raw)
        except ValueError:
            raise StoreError(f"请求头 {name} 必须是整数", 400)
        if value < 0:
            raise StoreError(f"请求头 {name} 不能为负", 400)
        return value

    def _parse_range(self, size: int):
        rng = self.headers.get("Range")
        if not rng:
            return 0, size - 1
        m = re.fullmatch(r"bytes=(\d+)-(\d*)", rng.strip())
        if not m:
            raise StoreError("仅支持 bytes=start-end 形式的 Range", 400)
        start = int(m.group(1))
        end = int(m.group(2)) if m.group(2) else size - 1
        if end < start:
            raise StoreError("Range 结束小于起始", 416)
        return start, end

    # ------------------------------------------------------------ 路由

    def do_GET(self):
        self._dispatch("GET")

    def do_HEAD(self):
        self._dispatch("HEAD")

    def do_POST(self):
        self._dispatch("POST")

    def do_PATCH(self):
        self._dispatch("PATCH")

    def do_DELETE(self):
        self._dispatch("DELETE")

    def _dispatch(self, method: str):
        try:
            parsed = urlparse(self.path)
            path = parsed.path.rstrip("/") or "/"
            qs = parse_qs(parsed.query)
            parts = [unquote(p) for p in path.split("/") if p]

            if method == "GET" and path == "/healthz":
                return self._json_response(200, {"ok": True})

            if method == "GET" and path == "/admin/usage":
                return self._json_response(200, self.store.disk_usage())

            if method == "GET" and path == "/admin/state":
                return self._json_response(200, self.store.snapshot())

            if method == "POST" and path == "/admin/faults":
                return self._set_fault()

            # 对象名允许含 "/"，因此用前缀/后缀匹配而不是固定段数。
            if method == "POST" and parts and parts[0] == "objects" \
                    and parts[-1] == "uploads" and len(parts) >= 3:
                name = "/".join(parts[1:-1])
                return self._create_upload(name)

            if method == "GET" and len(parts) >= 2 and parts[0] == "objects":
                return self._open_session("/".join(parts[1:]), qs)

            if len(parts) == 2 and parts[0] == "uploads":
                uid = parts[1]
                if method == "HEAD":
                    return self._upload_head(uid)
                if method == "PATCH":
                    return self._patch_upload(uid)

            if (method == "POST" and len(parts) == 3
                    and parts[0] == "uploads" and parts[2] == "complete"):
                return self._complete_upload(parts[1])

            if (method == "POST" and len(parts) == 3
                    and parts[0] == "sessions" and parts[2] == "confirm"):
                return self._confirm_session(parts[1])

            if (method == "POST" and len(parts) == 3
                    and parts[0] == "versions" and parts[2] == "retire"):
                return self._json_response(200, self.store.retire_version(parts[1]))

            if len(parts) == 2 and parts[0] == "sessions":
                sid = parts[1]
                if method == "HEAD":
                    return self._session_head(sid)
                if method == "GET":
                    return self._session_read(sid)
                if method == "DELETE":
                    self.store.close_session(sid)
                    return self._empty_response(204)

            if method == "POST" and path == "/gc":
                return self._run_gc(qs)

            raise StoreError(f"无此路由: {method} {path}", 404)
        except StoreError as exc:
            try:
                self._error(exc)
            except BrokenPipeError:
                pass
        except Exception as exc:  # 最后防线，保证客户端拿到 JSON 而不是断连
            try:
                self._json_response(500, {"error": f"内部错误: {exc}"})
            except BrokenPipeError:
                pass

    # ------------------------------------------------------------ 各接口

    def _create_upload(self, name: str):
        token = self.headers.get("Idempotency-Key")
        if not token:
            raise StoreError("缺少 Idempotency-Key 请求头", 400)
        info = self.store.create_upload(name, token)
        self._json_response(201, info)

    def _upload_head(self, uid: str):
        info = self.store.upload_status(uid)
        headers = {"Upload-Offset": info["offset"],
                   "Upload-Done": "true" if info.get("done") else "false"}
        if info.get("version"):
            headers["Version-Id"] = info["version"]
        if self.command == "HEAD":
            return self._empty_response(200, headers)
        return self._json_response(200, info, headers)

    def _patch_upload(self, uid: str):
        offset = self._header_int("Upload-Offset")
        length = int(self.headers.get("Content-Length") or 0)
        # 流式写入：64 MiB 的请求体也只按 64 KiB 块经过内存，
        # 服务进程峰值驻留内存不会随请求体大小线性增长。
        info = self.store.patch_stream(
            uid, offset, self._body_reader(length), length)
        self._empty_response(204, {"Upload-Offset": info["offset"]})

    def _complete_upload(self, uid: str):
        info = self.store.complete_upload(uid)
        self._json_response(200, info)

    def _open_session(self, name: str, qs: dict):
        vid = qs.get("version", [None])[0]
        info = self.store.open_session(name, vid)
        self._json_response(201, info, {"Session-Id": info["sid"]})

    def _session_head(self, sid: str):
        info = self.store.session_status(sid)
        headers = {"Confirm-Offset": info["confirmed"],
                   "Version-Id": info["vid"],
                   "Content-Length-Object": info["size"]}
        if self.command == "HEAD":
            return self._empty_response(200, headers)
        return self._json_response(200, info, headers)

    def _session_read(self, sid: str):
        info = self.store.session_status(sid)
        start, end = self._parse_range(info["size"])
        stream, length = self.store.read_session(sid, start, end)
        self.send_response(206)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(length))
        self.send_header("Content-Range",
                         f"bytes {start}-{end}/{info['size']}")
        self.send_header("Version-Id", info["vid"])
        self.send_header("Confirm-Offset", info["confirmed"])
        self.end_headers()
        try:
            for chunk in stream():
                self.wfile.write(chunk)
        except (BrokenPipeError, ConnectionResetError):
            # 客户端断线：已读字节是否确认由客户端决定，服务端状态不受影响。
            pass

    def _confirm_session(self, sid: str):
        offset = self._header_int("Confirm-Offset")
        info = self.store.confirm_session(sid, offset)
        self._json_response(200, info)

    def _set_fault(self):
        """本地可控故障注入，仅用于离线演练，状态只在内存、重启即失效。

        body: {"patch_fail_after": <字节数|null>}
        下一次 PATCH 写入达到该字节数后模拟写盘失败（507），触发一次后自动清除。
        """
        raw = self._read_body()
        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            raise StoreError("故障配置必须是 JSON 对象", 400)
        value = payload.get("patch_fail_after")
        if value is not None:
            if not isinstance(value, int) or isinstance(value, bool) or value < 0:
                raise StoreError("patch_fail_after 必须是非负整数或 null", 400)
        return self._json_response(200, self.store.set_fault(value))

    def _run_gc(self, qs: dict):
        delay = 0.0
        if "delay" in qs:
            try:
                delay = float(qs["delay"][0])
            except ValueError:
                raise StoreError("delay 必须是数字", 400)
            delay = max(0.0, min(delay, 5.0))
        info = self.store.run_gc(per_block_delay=delay)
        info["usage"] = self.store.disk_usage()
        self._json_response(200, info)


class LabHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, addr, store: LocalStore, verbose: bool = False):
        super().__init__(addr, _Handler)
        self.store = store
        self.verbose = verbose


def serve(data_dir: str, host: str, port: int, verbose: bool = False) -> int:
    store = LocalStore.open(data_dir)
    httpd = LabHTTPServer((host, port), store, verbose=verbose)
    if port == 0:
        port = httpd.server_address[1]
    print(f"labstore listening on http://{host}:{port}  data={os.path.abspath(data_dir)}",
          flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()
    return port
