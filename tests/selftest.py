#!/usr/bin/env python3
"""labstore 端到端自测（仅标准库，80 秒内完成）。

覆盖：
  1. 分段上传：中途杀进程、重启查询已确认进度、陈旧偏移重传被拒、断点续传
  2. 幂等发布：同一 Idempotency-Key 重试返回同一版本；新旧版本隔离
  3. 下载会话：绑定版本、确认只向前、断线/重启后按已确认偏移续读
  4. 并发：回收为进行中的读暂停（预留块保留、不阻塞读/上传），读结束后续删
  5. fd 软上限 64：两个重叠 96 MiB 慢读均返回正确 206；慢读期间确认点推进/
     会话关闭不影响原响应；同轮回收释放未被该读覆盖的可回收块；客户端断连后
     下一轮回收删除保留块；重启后已有会话从已确认位置续读
  6. 回收：延迟 GC 中途杀进程，重启后游标续做
  7. 验收场景：64 MiB 旧版退役、会话确认 48/56 MiB、新版 1 MiB，
     回收后数据目录实际占用 <= 20 MiB，两个会话逐字节读完未确认后缀

用法：python3 tests/selftest.py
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


def human(n: int) -> str:
    return f"{n / MIB:.2f} MiB ({n} B)"


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


# ---------------------------------------------------------------- HTTP 客户端

class ServerProc:
    def __init__(self, data_dir: str, port: int, extra_args: list[str] | None = None):
        self.data_dir = data_dir
        self.port = port
        self.extra_args = extra_args or []
        self.proc: subprocess.Popen | None = None
        self.log = open(os.path.join(data_dir, "server.log"), "a", encoding="utf-8")

    def start(self) -> None:
        # -P：不把 cwd/脚本目录塞进 sys.path；代码路径只来自显式 PYTHONPATH，
        # 数据目录（含任何植入的 json.py 之类）永远不会被 import。
        env = dict(os.environ, PYTHONPATH=REPO_ROOT)
        cmd = [sys.executable, "-P", "-m", "labstore",
               "--data-dir", self.data_dir,
               "--host", "127.0.0.1", "--port", str(self.port),
               *self.extra_args]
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

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=15)
        self.proc = None

    def restart(self) -> None:
        self.stop()
        self.start()

    def http(self, method: str, path: str, headers: dict | None = None,
             body: bytes | None = None, timeout: float = 30):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=timeout)
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        hdrs = {k.lower(): v for k, v in resp.getheaders()}
        conn.close()
        return resp.status, hdrs, data

    def json(self, method: str, path: str, headers: dict | None = None,
             body: bytes | None = None, timeout: float = 30):
        st, hdrs, data = self.http(method, path, headers, body, timeout)
        payload = json.loads(data.decode("utf-8")) if data else {}
        return st, hdrs, payload


def upload_full(srv: ServerProc, name: str, token: str, data: bytes,
                chunk: int = 3 * MIB) -> str:
    """健康状态下的完整上传，返回版本号。"""
    st, _, info = srv.json("POST", f"/objects/{quote(name)}/uploads",
                           {"Idempotency-Key": token})
    assert st == 201, info
    uid = info["uid"]
    pos = 0
    while pos < len(data):
        part = data[pos:pos + chunk]
        st, hdrs, _ = srv.http("PATCH", f"/uploads/{uid}",
                               {"Upload-Offset": str(pos)}, part)
        assert st == 204, (st, _)
        pos = int(hdrs["upload-offset"])  # 响应头是绝对偏移，直接对齐而非累加
    st, _, info = srv.json("POST", f"/uploads/{uid}/complete")
    assert st == 200, info
    return info["version"]


def read_range(srv: ServerProc, sid: str, start: int, length: int) -> bytes:
    st, _, data = srv.http("GET", f"/sessions/{sid}",
                           {"Range": f"bytes={start}-{start + length - 1}"})
    assert st == 206, st
    assert len(data) == length, (len(data), length)
    return data


# ---------------------------------------------------------------- 主流程

def main() -> int:
    t0 = time.time()
    work = tempfile.mkdtemp(prefix="labstore-selftest-")
    data_dir = os.path.join(work, "data")
    os.makedirs(data_dir, exist_ok=True)
    port = free_port()
    # 全流程在文件描述符软上限 64 下运行：旧实现一次 96 块的大范围读
    # 就会 EMFILE，新实现每流同时只持一个 fd，两个 96 MiB 读可重叠。
    srv = ServerProc(data_dir, port, extra_args=["--fd-limit", "64"])

    rnd = random.Random(20261201)
    old_data = rnd.randbytes(64 * MIB)        # 伪随机 => 不可压缩
    old_sha = hashlib.sha256(old_data).hexdigest()
    new_data = random.Random(77).randbytes(1 * MIB)
    notes_data = random.Random(99).randbytes(2 * MIB)
    name = "instrument/recording-001"

    print(f"工作目录: {work}")
    try:
        srv.start()
        print(f"[1/8] 分段上传 + 进程中断恢复（对象 {name}，64 MiB）")
        token_a = "publish-run-A"
        st, _, info = srv.json("POST", f"/objects/{quote(name)}/uploads",
                               {"Idempotency-Key": token_a})
        check(st == 201 and info["offset"] == 0, "创建上传，初始进度为 0")
        uid = info["uid"]

        pos = 0
        for _ in range(9):  # 先稳稳确认 27 MiB
            part = old_data[pos:pos + 3 * MIB]
            st, hdrs, _ = srv.http("PATCH", f"/uploads/{uid}",
                                   {"Upload-Offset": str(pos)}, part)
            check(st == 204, "分段上传应答 204") if pos == 0 else None
            pos = int(hdrs["upload-offset"])
        check(pos == 27 * MIB, f"已确认 27 MiB，实际 {pos / MIB:.0f} MiB")

        # 在一个分段传输途中直接杀进程（请求可能成功也可能失败，都必须可恢复）
        victim = old_data[pos:pos + 3 * MIB]

        def crashing_patch():
            try:
                srv.http("PATCH", f"/uploads/{uid}",
                         {"Upload-Offset": str(pos)}, victim, timeout=10)
            except OSError:
                pass

        th = threading.Thread(target=crashing_patch)
        th.start()
        time.sleep(0.15)
        srv.stop()
        th.join(timeout=15)
        srv.start()

        st, hdrs, info = srv.json("HEAD", f"/uploads/{uid}")
        offset = int(hdrs["upload-offset"])
        check(offset in (27 * MIB, 30 * MIB),
              f"重启后查询到已确认进度 {offset / MIB:.0f} MiB（27 或 30）")
        part_size = os.path.getsize(os.path.join(data_dir, "uploads", uid + ".part"))
        check(part_size == offset, "part 文件被截断到已确认偏移，无脏尾巴")

        # 重传已确认分段：陈旧偏移必须被拒，且字节不被追加/改写
        st, _, _ = srv.http("PATCH", f"/uploads/{uid}",
                            {"Upload-Offset": "0"}, b"x")
        check(st == 409, "陈旧偏移的重传被拒绝（409）")
        st, hdrs, _ = srv.json("HEAD", f"/uploads/{uid}")
        check(int(hdrs["upload-offset"]) == offset, "拒绝后已确认进度不变")

        while offset < len(old_data):
            part = old_data[offset:offset + 3 * MIB]
            st, hdrs, _ = srv.http("PATCH", f"/uploads/{uid}",
                                   {"Upload-Offset": str(offset)}, part)
            check(st == 204, "断点续传分段被接受") if offset == pos else None
            offset = int(hdrs["upload-offset"])
        st, _, ver = srv.json("POST", f"/uploads/{uid}/complete")
        check(st == 200 and ver["size"] == 64 * MIB, "上传完成，版本一次性发布")
        check(ver["sha256"] == old_sha, "服务端 SHA256 与本地数据逐字节一致")
        old_vid = ver["version"]

        # 同一次发布重试：必须返回原版本
        st, _, again = srv.json("POST", f"/objects/{quote(name)}/uploads",
                                {"Idempotency-Key": token_a})
        check(st == 201 and again.get("reused") and again.get("version") == old_vid,
              "同一 Idempotency-Key 重试返回原版本")
        st, _, again = srv.json("POST", f"/uploads/{old_vid}/complete")
        check(again.get("reused") and again["version"] == old_vid,
              "重复完成请求幂等，不产生新版本")

        print("[2/8] 下载会话、版本退役与新版发布")
        st, h, s1 = srv.json("GET", f"/objects/{quote(name)}")
        sid1 = h["session-id"]
        check(st == 201 and s1["vid"] == old_vid, "会话 s1 绑定当前旧版本")
        _, _, s2 = srv.json("GET", f"/objects/{quote(name)}")
        sid2 = s2["sid"]
        _, _, s3 = srv.json("GET", f"/objects/{quote(name)}")  # 留给并发读测试
        sid3 = s3["sid"]

        for off in (40 * MIB, 48 * MIB):
            st, _, info = srv.json("POST", f"/sessions/{sid1}/confirm",
                                   {"Confirm-Offset": str(off)})
            check(st == 200 and info["confirmed"] == off, f"s1 确认到 {off // MIB} MiB")
        st, _, info = srv.json("POST", f"/sessions/{sid1}/confirm",
                               {"Confirm-Offset": str(48 * MIB)})
        check(info["advanced"] is False, "确认可重试：重复确认不改变进度")
        st, _, info = srv.json("POST", f"/sessions/{sid1}/confirm",
                               {"Confirm-Offset": str(47 * MIB)})
        check(info["confirmed"] == 48 * MIB, "进度只向前：回退确认被忽略")
        srv.json("POST", f"/sessions/{sid2}/confirm",
                 {"Confirm-Offset": str(56 * MIB)})

        st, _, _ = srv.json("POST", f"/versions/{old_vid}/retire")
        check(st == 200, "旧版本退役")
        st, _, err = srv.json("GET", f"/objects/{quote(name)}")
        check(st == 410, "退役版本拒绝新会话（410 Gone）")

        new_vid = upload_full(srv, name, "publish-run-B", new_data, chunk=MIB)
        check(new_vid != old_vid, "同名新版发布得到新版本号")
        _, _, state = srv.json("GET", "/admin/state")
        check(state["objects"][name]["current"] == new_vid,
              "对象当前指针指向新版本")
        st, h, sn = srv.json("GET", f"/objects/{quote(name)}")
        check(st == 201 and sn["vid"] == new_vid, "新会话默认选中新版本")
        _, h, _ = srv.http("HEAD", f"/sessions/{sid1}")
        check(h["version-id"] == old_vid, "已有会话仍钉在旧版本上")

        print("[3/8] 会话续读基本功能（按已确认偏移读后缀）")
        chunk = read_range(srv, sid1, 48 * MIB, MIB)
        check(chunk == old_data[48 * MIB:49 * MIB], "s1 从 48 MiB 处续读正确")
        chunk = read_range(srv, sid2, 56 * MIB, MIB)
        check(chunk == old_data[56 * MIB:57 * MIB], "s2 从 56 MiB 处续读正确")

        print("[4/8] 并发：回收进行中读取 / 上传同时进行")
        started = threading.Event()
        slow_result: dict = {}

        def slow_reader():
            # 慢慢读 s3 的前 4 MiB：读到 64 KiB 后挂住，让 GC 有机会 unlink 该块。
            # 确认动作在读取已开始之后才发生，保证起点不落在已确认前缀里。
            try:
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
                conn.request("GET", f"/sessions/{sid3}",
                             headers={"Range": f"bytes=0-{4 * MIB - 1}"})
                r = conn.getresponse()
                slow_result["status"] = r.status
                first = r.read(64 * 1024)
                started.set()
                time.sleep(1.3)
                slow_result["data"] = first + r.read()
                conn.close()
            except Exception as exc:  # noqa: BLE001
                slow_result["exc"] = repr(exc)

        reader = threading.Thread(target=slow_reader)
        reader.start()
        started.wait(5)
        # 读取进行中推进确认并立即回收（每块间隔 0.2s）。新语义下读预留
        # 保护其覆盖的块：本轮回收在第 0 块处暂停，不删任何块、也不阻塞。
        st, _, _ = srv.json("POST", f"/sessions/{sid3}/confirm",
                            {"Confirm-Offset": str(4 * MIB)})
        check(st == 200, "读取进行中可以确认进度")

        upload_out: dict = {}

        def concurrent_upload():
            try:
                vid = upload_full(srv, "run/notes", "publish-notes",
                                  notes_data, chunk=512 * 1024)
                upload_out["vid"] = vid
            except Exception as exc:  # noqa: BLE001
                upload_out["exc"] = repr(exc)

        up = threading.Thread(target=concurrent_upload)
        up.start()
        st, _, gc = srv.json("POST", "/gc?delay=0.2")
        check(st == 200 and gc["deleted_blocks"] == 0,
              "回收为进行中的读暂停：预留块本轮保留，且回收不阻塞读/上传")
        reader.join(timeout=30)
        up.join(timeout=30)
        check("exc" not in slow_result and slow_result.get("status") == 206
              and slow_result.get("data") == old_data[:4 * MIB],
              "预留保护下进行中的读逐字节读完")
        check("exc" not in upload_out, "回收并行期间上传正常完成")
        st, nh, _ = srv.http("GET", f"/objects/{quote('run/notes')}")
        nsid = nh["session-id"]
        check(st == 201 and read_range(srv, nsid, 0, len(notes_data)) == notes_data,
              "并行上传的数据可读且一致")

        srv.http("DELETE", f"/sessions/{sid3}")  # s3 使命完成，预留早已随读结束释放
        st, _, gc = srv.json("POST", "/gc")
        check(gc["deleted_blocks"] == 48,
              "读结束且会话关闭后下一轮回收释放此前保留的块，累计 48 块")
        check(read_range(srv, sid1, 49 * MIB, MIB)
              == old_data[49 * MIB:50 * MIB], "回收后 s1 仍可正常续读")

        print("[5/8] fd 软上限 64：两个重叠 96 MiB 慢读 + 回收暂停/续做 + 断连释放")
        big_data = random.Random(31337).randbytes(96 * MIB)
        big_vid = upload_full(srv, "fd/big", "publish-fd-big",
                              big_data, chunk=2 * MIB)
        # 会话必须在退役前打开：退役后拒绝新会话，已有会话仍可读完。
        _, h, sA = srv.json("GET", "/objects/fd%2Fbig")
        sidA = h["session-id"]
        _, h, sB = srv.json("GET", "/objects/fd%2Fbig")
        sidB = h["session-id"]
        _, h, sC = srv.json("GET", "/objects/fd%2Fbig")
        sidC = h["session-id"]
        _, h, sD = srv.json("GET", "/objects/fd%2Fbig")
        sidD = h["session-id"]
        _, h, sE = srv.json("GET", "/objects/fd%2Fbig")
        sidE = h["session-id"]
        check(all(s["vid"] == big_vid for s in (sA, sB, sC, sD, sE)),
              "五个会话均钉住 96 MiB 版本")
        # 此刻所有会话确认点都是 0：整版本读可从偏移 0 开始；确认点一律
        # 等对应读开始后再推进，避免读起点落入已确认前缀被 416 拒绝。
        st, _, _ = srv.json("POST", f"/versions/{big_vid}/retire")
        check(st == 200, "96 MiB 版本退役（已有会话保留）")
        st, _, err = srv.json("GET", "/objects/fd%2Fbig")
        check(st == 410, "退役版本拒绝新会话（410）")
        big_vdir = os.path.join(data_dir, "blobs", big_vid)

        def start_slow_read(sid: str, start: int, length: int,
                            hold_name: str, max_wait: float = 30.0) -> dict:
            """发起带命名挂起点的慢读：流在第一个 1 MiB 边界阻塞，直到
            测试显式 POST /admin/holds/<name>/release 才继续。响应头就绪
            即表示读预留已登记，预留可稳定覆盖任意长的回收周期。"""
            out: dict = {}

            def worker():
                try:
                    conn = http.client.HTTPConnection(
                        "127.0.0.1", port, timeout=60)
                    conn.request(
                        "GET",
                        f"/sessions/{sid}?slow={max_wait}&hold={hold_name}",
                        headers={"Range":
                                 f"bytes={start}-{start + length - 1}"})
                    r = conn.getresponse()
                    out["status"] = r.status
                    out["ready"].set()  # 响应头已到：read_session 已登记预留
                    out["data"] = r.read()
                    conn.close()
                except Exception as exc:  # noqa: BLE001
                    out["exc"] = repr(exc)
                finally:
                    out["done"].set()
                    out["ready"].set()

            out["ready"] = threading.Event()
            out["done"] = threading.Event()
            out["thread"] = threading.Thread(target=worker, daemon=True)
            out["thread"].start()
            out["ready"].wait(10)
            return out

        def release_hold(name: str) -> None:
            st, _, _ = srv.http("POST", f"/admin/holds/{name}/release")
            assert st == 204, st

        def active_reads() -> list:
            _, _, state = srv.json("GET", "/admin/state")
            return state.get("active_reads", [])

        def wait_active_reads(n: int, timeout: float = 10.0) -> bool:
            deadline = time.time() + timeout
            while time.time() < deadline:
                if len(active_reads()) >= n:
                    return True
                time.sleep(0.02)
            return False

        # (a) 两个重叠的整版本 96 MiB 慢读同时进行：旧实现各需 96 个 fd，
        # 在软上限 64 下必然 EMFILE；新实现每流仅持 1 个 fd。
        ra = start_slow_read(sidA, 0, 96 * MIB, "hold-a")
        rb = start_slow_read(sidB, 0, 96 * MIB, "hold-b")
        check(wait_active_reads(2), "两个慢读的预留均已登记")
        check(ra.get("status") == 206 and rb.get("status") == 206,
              "两个重叠 96 MiB 范围读在 fd 软上限 64 下均返回 206")
        # 慢读开始后推进确认点、甚至关闭会话，原响应仍须逐字节读完。
        st, _, _ = srv.json("POST", f"/sessions/{sidA}/confirm",
                            {"Confirm-Offset": str(56 * MIB)})
        check(st == 200, "慢读进行中确认点可继续推进")
        st, _, _ = srv.http("DELETE", f"/sessions/{sidB}")
        check(st == 204, "慢读进行中会话可关闭")
        st, _, _ = srv.http("HEAD", f"/sessions/{sidB}")
        check(st == 404, "会话关闭后状态查询返回 404")
        # 放行两条挂起的慢读，等待结束并核对完整字节流。
        release_hold("hold-a")
        release_hold("hold-b")
        ra["thread"].join(timeout=60)
        rb["thread"].join(timeout=60)
        check("exc" not in ra and ra.get("data") == big_data,
              "A 的 96 MiB 响应在确认点推进后逐字节正确")
        check("exc" not in rb and rb.get("data") == big_data,
              "B 的 96 MiB 响应在会话关闭后逐字节正确")

        # (b) 回收暂停期间，合法新读不被阻塞且能完成。
        # 先让 C 从确认点 0 开始慢读块 16..19（16-20 MiB）；读开始后再把
        # C 的确认点推进到 48 MiB —— 与第 4 节同一时序：进行中的读 pin 住
        # 已进入可回收范围的块。D 预先确认到 80 MiB 供后面的合法新读。
        # 命名挂起点保证读预留稳定覆盖整个回收周期，回收结束后才放行。
        rc = start_slow_read(sidC, 16 * MIB, 4 * MIB, "hold-c")
        check(rc.get("status") == 206, "回收前发起的读拿到 206")
        check(wait_active_reads(1), "C 的慢读预留已登记，再推进确认点/回收")
        # 回收门槛是「同版本所有会话确认点的最小值」：把仍存在的 A/C/E
        # 都确认到 48 MiB（D 为 80 MiB，B 已关闭），最低确认点才到 48 MiB。
        for sid in (sidA, sidC, sidE):
            srv.json("POST", f"/sessions/{sid}/confirm",
                     {"Confirm-Offset": str(48 * MIB)})
        srv.json("POST", f"/sessions/{sidD}/confirm",
                 {"Confirm-Offset": str(80 * MIB)})

        def bg_gc(delay: str = "0.02") -> tuple[dict, threading.Thread]:
            res: dict = {}

            def worker():
                try:
                    _, _, payload = srv.json("POST", f"/gc?delay={delay}",
                                             timeout=60)
                    res.update(payload)
                except Exception as exc:  # noqa: BLE001
                    res["exc"] = repr(exc)

            th = threading.Thread(target=worker, daemon=True)
            th.start()
            return res, th

        gc1, gc1_thread = bg_gc()
        # 等回收确实走到块删除阶段（块 0 未被预留，先被删掉）。
        deadline = time.time() + 15
        while time.time() < deadline and len(os.listdir(big_vdir)) == 96:
            time.sleep(0.02)
        t_read = time.time()
        legal = read_range(srv, sidD, 80 * MIB, MIB)
        read_elapsed = time.time() - t_read
        check(legal == big_data[80 * MIB:81 * MIB],
              "回收暂停期间合法新读（确认点之后）完成且字节正确")
        check(read_elapsed < 5.0,
              f"新读不被回收阻塞（用时 {read_elapsed:.2f}s）")
        # 新读仍遵循确认点/会话/退役规则。
        st, _, _ = srv.http("GET", f"/sessions/{sidD}",
                            {"Range": f"bytes=0-{MIB - 1}"})
        check(st == 416, "落在已确认前缀内的新读被拒绝（416）")
        st, _, _ = srv.http("GET", f"/sessions/{sidB}")
        check(st == 404, "已关闭会话的新读返回 404")
        # 本轮计划：最低确认点 48 MiB，块 0..47 可回收；C 的读 pin 住
        # 16..19，回收在 16 暂停并跳过这 4 块，20..47 同轮继续删除，
        # 共删 44 块；游标停在 16。
        gc1_thread.join(timeout=30)
        check("exc" not in gc1 and gc1.get("deleted_blocks") == 44,
              "回收暂停但同轮释放同版本未被该读覆盖的 44 个可回收块")
        # 回收已完整跑完且 pin 校验完成，才放行被挂住的慢读。
        release_hold("hold-c")
        rc["thread"].join(timeout=30)
        check("exc" not in rc and rc.get("data")
              == big_data[16 * MIB:20 * MIB],
              "暂停期间进行的慢读最终逐字节读完")
        check(all(os.path.exists(os.path.join(big_vdir, f"{i:06d}"))
                  for i in range(16, 20)),
              "被读预留的块 16..19 本轮保留")
        check(not os.path.exists(os.path.join(big_vdir, "000015"))
              and not os.path.exists(os.path.join(big_vdir, "000020"))
              and not os.path.exists(os.path.join(big_vdir, "000047"))
              and os.path.exists(os.path.join(big_vdir, "000048")),
              "预留块之前/之后的可回收块同轮已释放，边界正确")
        check(os.path.exists(os.path.join(data_dir, "gc.json")),
              "回收暂停点已写入 gc.json 游标")
        srv.http("DELETE", f"/sessions/{sidC}")  # C 读完，关闭并解除其确认约束

        # (c) 客户端断开：预留随断连释放，下一轮回收删掉此前保留的数据。
        # E 从确认点 0 开始慢读块 48..51（48-52 MiB），读建立后再确认到
        # 56 MiB（不超过读起点），读到一半主动断连。
        connE = http.client.HTTPConnection("127.0.0.1", port, timeout=30)
        connE.request("GET", f"/sessions/{sidE}",
                      headers={"Range": f"bytes={48 * MIB}-{52 * MIB - 1}"})
        rE = connE.getresponse()
        _ = rE.read(64 * 1024)  # 读一点，确保服务端流已建立并登记预留
        check(rE.status == 206, "断连场景的读正常返回 206")
        check(wait_active_reads(1), "断连读的预留已登记")
        srv.json("POST", f"/sessions/{sidE}/confirm",
                 {"Confirm-Offset": str(56 * MIB)})

        check(len(active_reads()) >= 1, "进行中的读出现在 /admin/state")
        connE.close()  # 客户端直接断开，不读完
        deadline = time.time() + 15
        while time.time() < deadline and active_reads():
            time.sleep(0.05)
        check(not active_reads(),
              "客户端断开后读预留被确定性释放（active_reads 归零）")
        # 现最低确认点为 E 的 56 MiB（B、C 已关闭）。gc1 已删 0..15 与
        # 20..47（共 44），游标停在 16；本轮从 16 续删，实际仍存在的是
        # 16..19（gc1 为 C 保留，断连后已可删）与 48..55（E 新确认），
        # 共 12 块 —— 其中正包含「此前为该读保留、断连后释放」的数据。
        st, _, gc2 = srv.json("POST", "/gc")
        check(st == 200 and gc2["deleted_blocks"] == 12,
              "断连后下一轮回收释放此前为该读保留的可回收数据（12 块）")
        check(not any(os.path.exists(os.path.join(big_vdir, f"{i:06d}"))
                      for i in range(0, 56)),
              "块 0..55 全部回收，断连保留块已删除")
        check(all(os.path.exists(os.path.join(big_vdir, f"{i:06d}"))
                  for i in range(56, 96)),
              "未确认后缀块 56..95 原样保留")

        # (d) 重启后已有会话从已确认位置续读。
        srv.restart()
        _, h, _ = srv.http("HEAD", f"/sessions/{sidE}")
        check(int(h["confirm-offset"]) == 56 * MIB,
              "重启后会话确认点仍为 56 MiB")
        chunk = read_range(srv, sidE, 56 * MIB, 8 * MIB)
        check(chunk == big_data[56 * MIB:64 * MIB],
              "重启后已有会话从已确认位置续读，字节正确")
        st, _, _ = srv.http("GET", f"/sessions/{sidE}",
                            {"Range": f"bytes={55 * MIB}-{56 * MIB - 1}"})
        check(st == 416, "重启后已确认前缀依旧拒绝重读（416）")
        # 清场：关闭剩余会话后整版本可彻底回收，不影响后续磁盘占用验收。
        for sid in (sidA, sidC, sidD, sidE):
            srv.http("DELETE", f"/sessions/{sid}")
        st, _, gc3 = srv.json("POST", "/gc")
        check(st == 200 and not os.path.exists(big_vdir),
              "全部会话关闭后 96 MiB 退役版本被彻底回收")
        check(not os.path.exists(os.path.join(data_dir, "gc.json")),
              "彻底回收后游标已清理")

        print("[6/8] 回收途中杀进程，重启后按游标续做（独立 64 MiB 退役对象）")
        crash_data = random.Random(2027).randbytes(64 * MIB)
        crash_vid = upload_full(srv, "crash/big", "publish-crash",
                                crash_data, chunk=2 * MIB)
        _, h, csess = srv.json("GET", "/objects/crash%2Fbig")
        csid = h["session-id"]
        srv.json("POST", f"/sessions/{csid}/confirm",
                 {"Confirm-Offset": str(60 * MIB)})
        srv.json("POST", f"/versions/{crash_vid}/retire")
        crash_vdir = os.path.join(data_dir, "blobs", crash_vid)

        boom = threading.Event()

        def delayed_gc():
            try:
                srv.http("POST", "/gc?delay=0.05", timeout=60)
            except OSError:
                boom.set()  # 预期：连接随进程被砍断

        gt = threading.Thread(target=delayed_gc)
        gt.start()
        # 60 个可回收块 * 0.05s 约 3 秒，确认至少开始删除后立刻杀进程。
        deadline = time.time() + 20
        while time.time() < deadline:
            remaining = len(os.listdir(crash_vdir)) if os.path.isdir(crash_vdir) else 0
            if remaining <= 62:
                break
            time.sleep(0.02)
        srv.stop()
        gt.join(timeout=15)
        check(boom.is_set(), "回收进行中进程被终止")
        cursor_path = os.path.join(data_dir, "gc.json")
        check(os.path.exists(cursor_path), "回收游标已落盘")

        srv.start()
        _, h, _ = srv.http("HEAD", f"/sessions/{sid1}")
        check(int(h["confirm-offset"]) == 48 * MIB, "重启后 s1 确认进度仍在")
        _, h, _ = srv.http("HEAD", f"/sessions/{sid2}")
        check(int(h["confirm-offset"]) == 56 * MIB, "重启后 s2 确认进度仍在")
        _, h, _ = srv.http("HEAD", f"/sessions/{csid}")
        check(int(h["confirm-offset"]) == 60 * MIB, "崩溃对象的会话进度同样恢复")
        st, _, gc = srv.json("POST", "/gc")
        check(st == 200, "重启后回收按游标续做完成")
        check(read_range(srv, csid, 60 * MIB, 4 * MIB)
              == crash_data[60 * MIB:], "崩溃对象未确认后缀逐字节可读")
        # 关闭会话后，剩余 4 块也应被回收，整个块目录与游标消失。
        srv.http("DELETE", f"/sessions/{csid}")
        st, _, gc = srv.json("POST", "/gc")
        check(st == 200 and not os.path.exists(crash_vdir),
              "会话关闭后崩溃对象被彻底回收")
        check(not os.path.exists(cursor_path), "全部完成后回收游标已清理")
        check(read_range(srv, sid2, 57 * MIB, MIB)
              == old_data[57 * MIB:58 * MIB], "重启后续读字节正确")

        print("[7/8] 验收：磁盘占用 <= 20 MiB 且两个会话读完未确认后缀")
        st, _, gc = srv.json("POST", "/gc")  # 幂等再跑一轮，不应误删
        check(gc["deleted_blocks"] == 0, "回收幂等：重复执行不再删除数据")
        _, _, usage = srv.json("GET", "/admin/usage")
        disk_bytes = usage["disk_bytes"]
        check(disk_bytes <= 20 * MIB,
              f"数据目录实际占用 {human(disk_bytes)} <= 20 MiB")
        if shutil.which("du"):
            du = subprocess.run(["du", "-sk", data_dir], capture_output=True,
                                text=True, check=True).stdout.split()[0]
            check(int(du) * 1024 <= 20 * MIB,
                  f"du(1) 独立复核占用 {int(du) / 1024:.1f} MiB <= 20 MiB")
        else:
            print("    [INFO] 环境无 du，跳过独立复核")

        suffix1 = read_range(srv, sid1, 48 * MIB, 16 * MIB)
        check(suffix1 == old_data[48 * MIB:], "s1 逐字节读完 16 MiB 未确认后缀")
        suffix2 = read_range(srv, sid2, 56 * MIB, 8 * MIB)
        check(suffix2 == old_data[56 * MIB:], "s2 逐字节读完 8 MiB 未确认后缀")

        st, _, _ = srv.http("GET", f"/sessions/{sid1}",
                            {"Range": f"bytes={47 * MIB}-{48 * MIB - 1}"})
        check(st == 416, "读取已确认前缀被拒绝（416）")

        print("[8/8] 新版本完整性与隔离性")
        _, h, _ = srv.http("GET", f"/objects/{quote(name)}?version={new_vid}")
        nsid = h["session-id"]
        check(read_range(srv, nsid, 0, MIB) == new_data,
              "1 MiB 新版本可整读且字节一致")
        check(read_range(srv, sid2, 60 * MIB, MIB)
              == old_data[60 * MIB:61 * MIB],
              "旧会话在新版发布、回收之后仍读旧版本字节")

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
    print("验收结论：64 MiB 不可压缩旧版退役、会话确认 48/56 MiB、")
    print("1 MiB 新版替换后，回收占用 <= 20 MiB，两个会话均可逐字节读完后缀。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
