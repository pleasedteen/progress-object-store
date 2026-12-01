#!/usr/bin/env python3
"""labstore 端到端自测（仅标准库，80 秒内完成）。

覆盖：
  1. 分段上传：中途杀进程、重启查询已确认进度、陈旧偏移重传被拒、断点续传
  2. 幂等发布：同一 Idempotency-Key 重试返回同一版本；新旧版本隔离
  3. 下载会话：绑定版本、确认只向前、断线/重启后按已确认偏移续读
  4. 并发：GC 删除正在流式读取的块（unlink 已打开文件）与并发上传
  5. 回收：延迟 GC 中途杀进程，重启后游标续做
  6. 验收场景：64 MiB 旧版退役、会话确认 48/56 MiB、新版 1 MiB，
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
    def __init__(self, data_dir: str, port: int):
        self.data_dir = data_dir
        self.port = port
        self.proc: subprocess.Popen | None = None
        self.log = open(os.path.join(data_dir, "server.log"), "a", encoding="utf-8")

    def start(self) -> None:
        # -P：不把 cwd/脚本目录塞进 sys.path；代码路径只来自显式 PYTHONPATH，
        # 数据目录（含任何植入的 json.py 之类）永远不会被 import。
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
             body: bytes | None = None):
        st, hdrs, data = self.http(method, path, headers, body)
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
    srv = ServerProc(data_dir, port)

    rnd = random.Random(20261201)
    old_data = rnd.randbytes(64 * MIB)        # 伪随机 => 不可压缩
    old_sha = hashlib.sha256(old_data).hexdigest()
    new_data = random.Random(77).randbytes(1 * MIB)
    notes_data = random.Random(99).randbytes(2 * MIB)
    name = "instrument/recording-001"

    print(f"工作目录: {work}")
    try:
        srv.start()
        print(f"[1/7] 分段上传 + 进程中断恢复（对象 {name}，64 MiB）")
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

        print("[2/7] 下载会话、版本退役与新版发布")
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

        print("[3/7] 会话续读基本功能（按已确认偏移读后缀）")
        chunk = read_range(srv, sid1, 48 * MIB, MIB)
        check(chunk == old_data[48 * MIB:49 * MIB], "s1 从 48 MiB 处续读正确")
        chunk = read_range(srv, sid2, 56 * MIB, MIB)
        check(chunk == old_data[56 * MIB:57 * MIB], "s2 从 56 MiB 处续读正确")

        print("[4/7] 并发：回收进行中读取 / 上传同时进行")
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
        # 读取进行中推进确认并立即回收（每块间隔 0.2s，块在流传输期间被 unlink）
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
        check(st == 200 and gc["deleted_blocks"] == 4,
              "GC 与读取并行，删除 s3 已确认的 4 个块")
        reader.join(timeout=30)
        up.join(timeout=30)
        check("exc" not in slow_result and slow_result.get("status") == 206
              and slow_result.get("data") == old_data[:4 * MIB],
              "被 unlink 的块已被打开，进行中的读取逐字节读完")
        check("exc" not in upload_out, "回收并行期间上传正常完成")
        st, nh, _ = srv.http("GET", f"/objects/{quote('run/notes')}")
        nsid = nh["session-id"]
        check(st == 201 and read_range(srv, nsid, 0, len(notes_data)) == notes_data,
              "并行上传的数据可读且一致")

        srv.http("DELETE", f"/sessions/{sid3}")  # s3 使命完成
        st, _, gc = srv.json("POST", "/gc")
        check(gc["deleted_blocks"] == 44,
              "会话关闭后继续回收，累计到最低确认点 48 MiB（44 块）")
        check(read_range(srv, sid1, 49 * MIB, MIB)
              == old_data[49 * MIB:50 * MIB], "回收后 s1 仍可正常续读")

        print("[5/7] 回收途中杀进程，重启后按游标续做（独立 64 MiB 退役对象）")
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

        print("[6/7] 验收：磁盘占用 <= 20 MiB 且两个会话读完未确认后缀")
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

        print("[7/7] 新版本完整性与隔离性")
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
