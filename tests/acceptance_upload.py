#!/usr/bin/env python3
"""labstore 上传侧验收测试（仅标准库，80 秒内完成，一条命令跑完全部场景）。

覆盖需求：
  1. 单个 PATCH 承载 64 MiB 正常提交；服务进程峰值驻留内存相对空闲增量 <= 16 MiB
  2. 请求体收短：偏移不动，客户端可从原偏移重传整段，已确认内容不变
  3. 本地可控写盘故障（部分写盘失败）：未确认尾巴丢弃，偏移不动，重试成功
  4. 接收期间 HEAD 只报已确认偏移；同一上传结果未定前不能发布（409），
     其他对象仍可完成发布
  5. 发布原子可见；重复完成返回原版本；提交后响应丢失，按旧偏移重传也不能改动
  6. 进程中断（SIGKILL）：重启按已确认偏移续传，part 截断到已确认偏移
  7. 最终版本长度与全部字节逐字节核对（SHA-256 + 分块 GET 全量比对）

用法：python3 tests/acceptance_upload.py
退出码 0 表示全部通过；失败时保留数据目录并打印路径。
"""

from __future__ import annotations

from urllib.parse import quote
import hashlib
import http.client
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

MIB = 1 << 20
BIG = 64 * MIB
MEM_LIMIT = 16 * MIB
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

failures: list[str] = []
checks = 0


def check(cond: bool, msg: str) -> None:
    global checks
    checks += 1
    if cond:
        print(f"    [PASS] {msg}")
    else:
        failures.append(msg)
        print(f"    [FAIL] {msg}")


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# ---------------------------------------------------------------- 进程与客户端

class ServerProc:
    def __init__(self, data_dir: str, port: int):
        self.data_dir = data_dir
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.log = open(os.path.join(data_dir, "server.log"), "a", encoding="utf-8")

    def start(self) -> None:
        # -P：数据目录永远不进 sys.path，植入的 json.py 等不会被 import。
        env = dict(os.environ, PYTHONPATH=REPO_ROOT)
        cmd = [sys.executable, "-P", "-m", "labstore",
               "--data-dir", self.data_dir,
               "--host", "127.0.0.1", "--port", str(self.port)]
        self.proc = subprocess.Popen(cmd, cwd=REPO_ROOT, env=env,
                                     stdout=self.log, stderr=subprocess.STDOUT)
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                st, _, _ = self.http("GET", "/healthz")
                if st == 200:
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError("服务启动超时")

    def stop(self, sig: int = subprocess.signal.SIGTERM) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(sig)
            self.proc.wait(timeout=15)
        self.proc = None

    def restart(self, sig: int = subprocess.signal.SIGTERM) -> None:
        self.stop(sig)
        self.start()

    def http(self, method: str, path: str, headers: dict | None = None,
             body: bytes | None = None, timeout: float = 60):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        conn.close()
        return resp.status, hdrs, data

    def json(self, method: str, path: str, headers: dict | None = None,
             body: bytes | None = None):
        st, hdrs, data = self.http(method, path, headers, body)
        payload = json.loads(data.decode("utf-8")) if data else {}
        return st, hdrs, payload

    def raw_request(self, method: str, path: str, headers: dict,
                    body: bytes, read_response: bool = True,
                    timeout: float = 30):
        """原始 socket 请求：允许只发送部分 body 后断连，或不读响应。"""
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=timeout)
        try:
            lines = [f"{method} {path} HTTP/1.1",
                     f"Host: 127.0.0.1:{self.port}"]
            for k, v in headers.items():
                lines.append(f"{k}: {v}")
            lines.append("Connection: close")
            lines.append("")
            lines.append("")
            sock.sendall("\r\n".join(lines).encode("ascii"))
            if body:
                sock.sendall(body)
            # 半关闭写端：服务端随后 recv 立即得到 EOF，从而识别请求体收短。
            sock.shutdown(socket.SHUT_WR)
            if not read_response:
                return None, None, b""
            buf = bytearray()
            sock.settimeout(10)
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                buf.extend(chunk)
        finally:
            sock.close()
        if not read_response or not buf:
            return None, {}, bytes(buf)
        head, _, payload = bytes(buf).partition(b"\r\n\r\n")
        status_line = head.split(b"\r\n", 1)[0].decode("ascii", "replace")
        parts = status_line.split()
        status = int(parts[1]) if len(parts) > 1 else 0
        hdrs = {}
        for line in head.split(b"\r\n")[1:]:
            if b":" in line:
                k, _, v = line.partition(b":")
                hdrs[k.decode().strip().lower()] = v.decode().strip()
        return status, hdrs, payload

    def head_offset(self, uid: str) -> int:
        st, hdrs, _ = self.http("HEAD", f"/uploads/{uid}")
        assert st == 200, st
        return int(hdrs["upload-offset"])


# ---------------------------------------------------------------- RSS 采样

class RssSampler:
    """后台高频采样服务进程 VmRSS（/proc/<pid>/status），报告峰值与基线差。"""

    def __init__(self, pid: int):
        self.pid = pid
        self.samples: list[int] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    @staticmethod
    def read_rss(pid: int) -> int:
        with open(f"/proc/{pid}/status", encoding="ascii") as fh:
            for line in fh:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) * 1024
        raise RuntimeError("无法读取 VmRSS")

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self.samples.append(self.read_rss(self.pid))
            except (FileNotFoundError, ProcessLookupError):
                return
            self._stop.wait(0.02)  # 50 Hz，足以覆盖 64 MiB 流式传输全过程

    def __enter__(self) -> "RssSampler":
        self._thread.start()
        return self

    def __exit__(self, *exc) -> None:
        self._stop.set()
        self._thread.join(timeout=5)


def create_upload(srv: ServerProc, name: str, token: str) -> str:
    st, _, info = srv.json("POST", f"/objects/{quote(name)}/uploads",
                           {"Idempotency-Key": token})
    assert st == 201, info
    return info["uid"]


def fetch_all(srv: ServerProc, name: str, size: int) -> bytes:
    """通过下载会话分块读全量字节，模拟真实客户端，不依赖服务端文件。"""
    st, hdrs, _ = srv.http("GET", f"/objects/{quote(name)}")
    assert st == 201, st
    sid = hdrs["session-id"]
    out = bytearray()
    pos = 0
    while pos < size:
        end = min(pos + 4 * MIB, size) - 1
        st, _, chunk = srv.http(
            "GET", f"/sessions/{sid}",
            {"Range": f"bytes={pos}-{end}"})
        assert st == 206, st
        out.extend(chunk)
        pos = end + 1
    return bytes(out)


# ---------------------------------------------------------------- 主流程

def main() -> int:
    t0 = time.time()
    work = tempfile.mkdtemp(prefix="labstore-accept-")
    data_dir = os.path.join(work, "data")
    os.makedirs(data_dir, exist_ok=True)
    port = free_port()
    srv = ServerProc(data_dir, port)

    rnd = random.Random(20261203)
    data_a = rnd.randbytes(BIG)          # 不可压缩伪随机 64 MiB
    sha_a = hashlib.sha256(data_a).hexdigest()
    data_b = random.Random(31203).randbytes(BIG)
    sha_b = hashlib.sha256(data_b).hexdigest()
    small = random.Random(55).randbytes(MIB)
    name_a, name_b, name_c = "probe/run-A", "probe/run-B", "probe/concurrent"

    print(f"工作目录: {work}")
    rss_baseline = rss_peak = 0
    try:
        srv.start()
        time.sleep(0.5)  # 等空闲 RSS 稳定
        rss_baseline = RssSampler.read_rss(srv.proc.pid)
        print(f"[1/7] 空闲基线 RSS = {rss_baseline / MIB:.2f} MiB，开始内存采样")

        with RssSampler(srv.proc.pid) as sampler:
            print("[2/7] 接收期间的可见性：HEAD 只报已确认偏移，"
                  "本上传禁发布、其他对象可发布")
            uid_a = create_upload(srv, name_a, "accept-A")
            check(srv.head_offset(uid_a) == 0, "新上传 HEAD 偏移为 0")

            patch_result: dict = {}

            def big_patch():
                try:
                    st, hdrs, _ = srv.http(
                        "PATCH", f"/uploads/{uid_a}",
                        {"Upload-Offset": "0"}, data_a, timeout=60)
                    patch_result["status"] = st
                    patch_result["offset"] = int(hdrs.get("upload-offset", -1))
                except Exception as exc:  # noqa: BLE001
                    patch_result["exc"] = repr(exc)

            worker = threading.Thread(target=big_patch)
            worker.start()
            # 等到 part 文件明显增长，确认 PATCH 正在接收中
            part_a = os.path.join(data_dir, "uploads", uid_a + ".part")
            deadline = time.time() + 10
            while time.time() < deadline:
                if os.path.exists(part_a) and os.path.getsize(part_a) > 4 * MIB:
                    break
                time.sleep(0.02)
            mid = srv.head_offset(uid_a)
            check(mid == 0,
                  f"接收期间 HEAD 只报已确认偏移（仍为 0，不报 part 实际大小）")

            # 同一上传结果未定前不能发布
            st, _, err = srv.json("POST", f"/uploads/{uid_a}/complete")
            check(st == 409, "结果未定前同一上传的发布被拒绝（409）")

            # 其他对象的上传与发布不受影响，必须能完整完成
            uid_c = create_upload(srv, name_c, "accept-C")
            pos = 0
            while pos < len(small):
                st, hdrs, _ = srv.http(
                    "PATCH", f"/uploads/{uid_c}",
                    {"Upload-Offset": str(pos)}, small[pos:pos + 256 * 1024])
                assert st == 204, st
                pos = int(hdrs["upload-offset"])
            st, _, ver_c = srv.json("POST", f"/uploads/{uid_c}/complete")
            check(st == 200 and ver_c["size"] == MIB,
                  "64 MiB 接收期间，其他对象仍可完成发布")
            check(fetch_all(srv, name_c, MIB) == small,
                  "并行发布的对象字节正确")

            worker.join(timeout=60)
            check(patch_result.get("status") == 204
                  and patch_result.get("offset") == BIG,
                  "单个 PATCH 64 MiB 正常提交，响应回写绝对偏移 64 MiB")
            check(os.path.getsize(part_a) == BIG, "part 文件长度为 64 MiB")
            check(srv.head_offset(uid_a) == BIG,
                  "完成接收后 HEAD 才报 64 MiB 已确认偏移")

            print("[3/7] 短请求体：声明长度大于实发，偏移不动、可原样重传")
            uid_s = create_upload(srv, "probe/short", "accept-short")
            part_s = os.path.join(data_dir, "uploads", uid_s + ".part")
            declared = 8 * MIB
            st, hdrs, _ = srv.raw_request(
                "PATCH", f"/uploads/{uid_s}",
                {"Upload-Offset": "0",
                 "Content-Length": str(declared)},
                body=data_a[:MIB])  # 只发 1 MiB 就断连
            check(st == 400, f"短请求体返回 400（实际 {st}）")
            time.sleep(0.1)
            check(srv.head_offset(uid_s) == 0, "短请求体后已确认偏移仍为 0")
            check(os.path.getsize(part_s) == 0,
                  "未确认的 1 MiB 尾巴被截断，part 回到 0 字节")

            # 从原偏移重传整段（这次发完整），验证已确认内容不变
            st, hdrs, _ = srv.http(
                "PATCH", f"/uploads/{uid_s}",
                {"Upload-Offset": "0"}, data_a[:declared])
            check(st == 204 and int(hdrs["upload-offset"]) == declared,
                  "从原偏移重传整段成功")
            check(open(part_s, "rb").read() == data_a[:declared],
                  "重传后 part 内容与重传字节逐字节一致")

            print("[4/7] 本地可控写盘故障：部分写盘失败后偏移不动，重试成功")
            uid_f = create_upload(srv, "probe/fault", "accept-fault")
            part_f = os.path.join(data_dir, "uploads", uid_f + ".part")
            st, _, cfg = srv.json(
                "POST", "/admin/faults",
                {"Content-Type": "application/json"},
                json.dumps({"patch_fail_after": 5 * MIB}).encode())
            check(st == 200 and cfg["patch_fail_after"] == 5 * MIB,
                "注入下一次 PATCH 在写入 5 MiB 后失败的故障")
            # 故障在 5 MiB 后触发，服务端随即关闭连接：
            # 客户端可能读到 507，也可能在继续发送时收到 BrokenPipe/连接重置，
            # 两种表现都等价于「这次提交失败、偏移不动、可重传」。
            try:
                st, _, err = srv.http(
                    "PATCH", f"/uploads/{uid_f}",
                    {"Upload-Offset": "0"}, data_a, timeout=60)
            except (BrokenPipeError, ConnectionResetError, http.client.HTTPException) as exc:
                st, err = 0, {"error": repr(exc)}
            check(st in (507, 0), f"部分写盘失败返回 507 或连接被关闭（实际 {st}）")
            check(srv.head_offset(uid_f) == 0, "写盘故障后已确认偏移仍为 0")
            check(os.path.getsize(part_f) == 0,
                  "部分写入的未确认尾巴被丢弃，part 回到 0 字节")
            # 故障一次性：下一次请求不再故障
            st, hdrs, _ = srv.http(
                "PATCH", f"/uploads/{uid_f}",
                {"Upload-Offset": "0"}, data_a, timeout=60)
            check(st == 204 and int(hdrs["upload-offset"]) == BIG,
                  "清除故障后从原偏移重传整段 64 MiB 成功")
            check(open(part_f, "rb").read() == data_a,
                  "故障重试后的 part 与源数据逐字节一致")

            print("[5/7] 原子发布 + 重复完成 + 提交后响应丢失的幂等性")
            # 先发布 uid_a（前面已收满 64 MiB）
            st, _, ver_a = srv.json("POST", f"/uploads/{uid_a}/complete")
            check(st == 200 and ver_a["size"] == BIG
                  and ver_a["sha256"] == sha_a,
                  "对象 A 原子发布，大小 64 MiB，SHA-256 与源数据一致")
            first_vid = ver_a["version"]
            # 重复完成永远返回原版本
            st, _, again = srv.json("POST", f"/uploads/{uid_a}/complete")
            check(st == 200 and again.get("reused")
                  and again["version"] == first_vid,
                  "重复完成返回原版本（reused=true），不产生新版本")
            # 发布后再按旧偏移 PATCH：必须拒绝且不能改动已提交内容
            st, _, _ = srv.http(
                "PATCH", f"/uploads/{uid_a}",
                {"Upload-Offset": "0"}, b"z")
            check(st == 409, "已发布上传拒绝任何 PATCH（409）")

            # 模拟「提交后响应丢失」：complete 请求发出但不读响应、直接断连
            st, _, ver_f = srv.json("POST", f"/uploads/{uid_f}/complete")
            assert st == 200
            # 再制造一个已收满待发布的上传用于响应丢失演练
            uid_l = create_upload(srv, "probe/lost-resp", "accept-lost")
            srv.http("PATCH", f"/uploads/{uid_l}",
                     {"Upload-Offset": "0"}, small)
            raw = srv.raw_request(
                "POST", f"/uploads/{uid_l}/complete",
                {"Content-Length": "0"}, b"", read_response=False)
            check(raw[0] is None, "complete 请求发出后丢弃响应（模拟响应丢失）")
            time.sleep(0.3)
            st, _, retry = srv.json("POST", f"/uploads/{uid_l}/complete")
            check(st == 200 and retry.get("reused"),
                  "响应丢失后重试完成，返回的是已提交的原版本")
            check(fetch_all(srv, "probe/lost-resp", MIB) == small,
                  "响应丢失不影响已提交内容，字节完好")

            # 已发布对象 A 的当前字节全量核对
            check(fetch_all(srv, name_a, BIG) == data_a,
                  "对象 A 发布后经 HTTP 全量读取，64 MiB 逐字节一致")

        rss_peak = max(sampler.samples)
        rss_delta = rss_peak - rss_baseline
        print(f"[6/7] 内存考核：峰值 RSS {rss_peak / MIB:.2f} MiB，"
              f"基线 {rss_baseline / MIB:.2f} MiB，"
              f"增量 {rss_delta / MIB:.2f} MiB（上限 16 MiB）")
        check(rss_delta <= MEM_LIMIT,
              f"64 MiB 单 PATCH 期间 RSS 峰值增量 {rss_delta / MIB:.2f} "
              f"MiB <= 16 MiB（采样 {len(sampler.samples)} 点）")

        print("[7/7] 进程中断（SIGKILL）：重启按已确认偏移续传，最终字节核对")
        uid_b = create_upload(srv, name_b, "accept-B")
        part_b = os.path.join(data_dir, "uploads", uid_b + ".part")
        # 先确认 20 MiB
        st, hdrs, _ = srv.http(
            "PATCH", f"/uploads/{uid_b}",
            {"Upload-Offset": "0"}, data_b[:20 * MIB])
        assert st == 204
        confirmed = int(hdrs["upload-offset"])
        check(confirmed == 20 * MIB, "对象 B 先确认 20 MiB")

        kill_result: dict = {}

        def killed_patch():
            # 再发一个 64 MiB 大 PATCH（偏移 20 MiB），传输途中被 SIGKILL
            try:
                srv.http("PATCH", f"/uploads/{uid_b}",
                         {"Upload-Offset": str(confirmed)},
                         data_b[confirmed:], timeout=15)
            except OSError as exc:
                kill_result["exc"] = repr(exc)

        kt = threading.Thread(target=killed_patch)
        kt.start()
        deadline = time.time() + 10
        while time.time() < deadline:
            if os.path.exists(part_b) and os.path.getsize(part_b) > 24 * MIB:
                break
            time.sleep(0.02)
        srv.stop(subprocess.signal.SIGKILL)  # 不可捕获、不可清理的硬中断
        kt.join(timeout=20)

        srv.start()
        offset_after = srv.head_offset(uid_b)
        check(offset_after == confirmed,
              f"硬重启后 HEAD 回到已确认偏移 {offset_after // MIB} MiB == 20 MiB")
        check(os.path.getsize(part_b) == confirmed,
              "重启恢复把 part 截断到已确认偏移，无脏尾巴")

        # 从已确认偏移续传剩余部分
        st, hdrs, _ = srv.http(
            "PATCH", f"/uploads/{uid_b}",
            {"Upload-Offset": str(offset_after)},
            data_b[offset_after:], timeout=60)
        check(st == 204 and int(hdrs["upload-offset"]) == BIG,
              "重启后从已确认偏移续传成功，达到 64 MiB")
        st, _, ver_b = srv.json("POST", f"/uploads/{uid_b}/complete")
        check(st == 200 and ver_b["size"] == BIG
              and ver_b["sha256"] == sha_b,
              "对象 B 发布，大小 64 MiB，SHA-256 与源数据一致")

        # 最终版本长度与全部字节核对（两个 64 MiB 对象都走 HTTP 全量比对）
        got_a = fetch_all(srv, name_a, BIG)
        got_b = fetch_all(srv, name_b, BIG)
        check(len(got_a) == BIG and hashlib.sha256(got_a).hexdigest() == sha_a,
              "最终版本 A：长度 64 MiB 且全部字节 SHA-256 一致")
        check(len(got_b) == BIG and hashlib.sha256(got_b).hexdigest() == sha_b,
              "最终版本 B：长度 64 MiB 且全部字节 SHA-256 一致")

        # 重启再验一次：已提交版本在进程重启后依然完整可读
        srv.restart()
        check(hashlib.sha256(fetch_all(srv, name_a, BIG)).hexdigest() == sha_a,
              "再次重启后版本 A 已提交内容不变")
        check(hashlib.sha256(fetch_all(srv, name_b, BIG)).hexdigest() == sha_b,
              "再次重启后版本 B 已提交内容不变")

    except Exception as exc:  # noqa: BLE001
        failures.append(f"测试异常: {exc!r}")
        import traceback
        traceback.print_exc()
    finally:
        srv.stop()
        srv.log.close()

    elapsed = time.time() - t0
    print("-" * 68)
    if failures:
        print(f"失败 {len(failures)} 项，共 {checks} 项检查，用时 {elapsed:.1f}s")
        for f in failures:
            print(f"  - {f}")
        print(f"数据目录已保留以便排查: {data_dir}")
        return 1
    shutil.rmtree(work, ignore_errors=True)
    print(f"全部 {checks} 项检查通过，用时 {elapsed:.1f}s（上限 80s）")
    print("验收结论：单 PATCH 64 MiB 流式提交、RSS 增量 <= 16 MiB、"
          "短请求体/写盘故障/进程中断均可从原偏移续传，")
    print("发布原子且幂等，最终两个 64 MiB 版本的长度与全部字节核对一致。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
