"""labstore.storage -- 本地对象存储的状态机、崩溃恢复与空间回收。

磁盘布局（data_dir 下）::

    registry.json           全部已持久化状态（原子替换 + fsync 写入）
    blobs/<vid>/000000      版本数据块，每块 BLOCK_SIZE（1 MiB），最后一块可短
    uploads/<uid>.part      进行中的上传数据（追加写，每次 fsync）
    uploads/<uid>.tmp       完成时的暂存块，rename 到 blobs 后即消失
    gc.json                 回收游标（崩溃重启后据此续做）

设计要点：
- 所有状态变更顺序为「数据落盘 fsync -> 改写 registry 原子替换」，
  重启时以 registry 为准，截断多出的上传尾巴、清理孤儿文件。
- 下载会话只记录「已确认偏移」，读取一律从当前 blobs 流式取块。
- GC 删除的是所有会话都已确认过的完整块；正在读取的块已被打开，
  POSIX unlink 不影响已打开的文件句柄，因此回收与读写可并行。
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import uuid

BLOCK_SIZE = 1 << 20  # 1 MiB 一块，同时也是回收粒度


class StoreError(Exception):
    """带 HTTP 状态码的存储层错误。"""

    status = 400

    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        if status is not None:
            self.status = status


class NotFound(StoreError):
    status = 404


class Conflict(StoreError):
    status = 409


class Gone(StoreError):
    status = 410


class ShortBody(StoreError):
    """客户端声明的 Content-Length 与实际收到的字节数不符。"""

    status = 400


class WriteFault(StoreError):
    """本地可控的写盘故障（模拟磁盘满/IO 错误），用于故障演练。"""

    status = 507


def _fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _new_id() -> str:
    return uuid.uuid4().hex


class LocalStore:
    def __init__(self, data_dir: str):
        self.data_dir = os.path.abspath(data_dir)
        self.blobs_dir = os.path.join(self.data_dir, "blobs")
        self.uploads_dir = os.path.join(self.data_dir, "uploads")
        self.registry_path = os.path.join(self.data_dir, "registry.json")
        self.gc_path = os.path.join(self.data_dir, "gc.json")
        self.lock = threading.RLock()       # 保护内存状态与 registry 写
        self.gc_lock = threading.Lock()     # 同一时刻只跑一轮回收
        # 每个进行中的上传一把锁：PATCH 流式写盘在锁外进行，只占自己那把锁，
        # 因此一个 64 MiB 上传在传输期间不会阻塞其他对象的 HEAD/complete。
        self.upload_locks: dict[str, threading.Lock] = {}
        # 可控故障注入（仅内存态，重启即失效）：
        # {"patch_fail_after": int | None}，对下一次 PATCH 写入达到该字节数后
        # 抛出 WriteFault，模拟只写成功一部分；触发一次后自动清除。
        self.faults: dict = {"patch_fail_after": None}
        self.registry = self._empty_registry()

    # ------------------------------------------------------------------ 初始化

    @staticmethod
    def _empty_registry() -> dict:
        return {
            "objects": {},   # name -> {"current": vid}
            "versions": {},  # vid  -> 版本元数据
            "uploads": {},   # uid  -> 上传元数据（含 offset）
            "tokens": {},    # 幂等 token -> uid
            "sessions": {},  # sid  -> 会话元数据（含 confirmed）
        }

    @classmethod
    def open(cls, data_dir: str) -> "LocalStore":
        store = cls(data_dir)
        os.makedirs(store.blobs_dir, exist_ok=True)
        os.makedirs(store.uploads_dir, exist_ok=True)
        if os.path.exists(store.registry_path):
            with open(store.registry_path, "r", encoding="utf-8") as fh:
                store.registry = json.load(fh)
        store._recover()
        return store

    def _recover(self) -> None:
        """以 registry 为权威状态，修复一切半成品。"""
        with self.lock:
            # 1. 上传数据截断到已确认偏移（数据 fsync 与 registry 替换之间崩溃）。
            for uid, up in list(self.registry["uploads"].items()):
                part = self._part_path(uid)
                if os.path.exists(part):
                    size = os.path.getsize(part)
                    if size > up["offset"]:
                        with open(part, "r+b") as fh:
                            fh.truncate(up["offset"])
                else:
                    # 数据丢了但状态还在：丢弃上传，客户端可重新发起。
                    self.registry["uploads"].pop(uid, None)
                    for tok, mapped in list(self.registry["tokens"].items()):
                        if mapped == uid:
                            self.registry["tokens"].pop(tok, None)

            # 2. 清理不被任何（已完成或进行中）版本引用的块目录。
            live_vids = set(self.registry["versions"])
            if os.path.isdir(self.blobs_dir):
                for vid in os.listdir(self.blobs_dir):
                    if vid not in live_vids:
                        self._rmtree(os.path.join(self.blobs_dir, vid))

            # 3. 清理上传暂存与孤儿 part。
            known_parts = {self._part_path(u) for u in self.registry["uploads"]}
            if os.path.isdir(self.uploads_dir):
                for name in os.listdir(self.uploads_dir):
                    p = os.path.join(self.uploads_dir, name)
                    if name.endswith(".tmp"):
                        self._rmtree(p)
                    elif name.endswith(".part") and p not in known_parts:
                        self._rmtree(p)

            # 4. 回收游标指向的版本若已不存在则丢弃游标。
            if os.path.exists(self.gc_path):
                try:
                    with open(self.gc_path, "r", encoding="utf-8") as fh:
                        cursor = json.load(fh)
                    if cursor.get("vid") not in live_vids:
                        os.unlink(self.gc_path)
                except (OSError, ValueError):
                    pass

            self._save_locked()

    # ------------------------------------------------------------------ 持久化

    def _save_locked(self) -> None:
        tmp = self.registry_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.registry, fh, ensure_ascii=False, indent=1)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.registry_path)
        _fsync_dir(self.data_dir)

    # ------------------------------------------------------------------ 路径

    def _part_path(self, uid: str) -> str:
        return os.path.join(self.uploads_dir, uid + ".part")

    def _block_path(self, vid: str, index: int) -> str:
        return os.path.join(self.blobs_dir, vid, f"{index:06d}")

    def _tmp_upload_dir(self, uid: str) -> str:
        return os.path.join(self.uploads_dir, uid + ".tmp")

    @staticmethod
    def _rmtree(path: str) -> None:
        if not os.path.exists(path):
            return
        if os.path.isdir(path):
            for root, dirs, files in os.walk(path, topdown=False):
                for f in files:
                    os.unlink(os.path.join(root, f))
                for d in dirs:
                    os.rmdir(os.path.join(root, d))
            os.rmdir(path)
        else:
            os.unlink(path)

    # ------------------------------------------------------------------ 上传

    def create_upload(self, name: str, token: str) -> dict:
        with self.lock:
            if token in self.registry["tokens"]:
                # 同一次发布重试：返回原上传（已完成则带原版本号）。
                uid = self.registry["tokens"][token]
                up = self.registry["uploads"].get(uid)
                if up is None:
                    ver = self.registry["versions"].get(uid)
                    if ver is not None:
                        return {"uid": uid, "offset": ver["size"],
                                "version": uid, "reused": True}
                    # 状态不一致：token 悬空，重建。
                    self.registry["tokens"].pop(token, None)
                else:
                    return {"uid": uid, "offset": up["offset"], "reused": True}

            uid = _new_id()
            self.registry["uploads"][uid] = {
                "uid": uid, "object": name, "token": token,
                "offset": 0, "done": False,
            }
            self.registry["tokens"][token] = uid
            # 预建 part 文件，崩溃后恢复逻辑才找得到它。
            open(self._part_path(uid), "ab").close()
            _fsync_dir(self.uploads_dir)
            self._save_locked()
            return {"uid": uid, "offset": 0, "reused": False}

    def upload_status(self, uid: str) -> dict:
        with self.lock:
            up = self.registry["uploads"].get(uid)
            if up is not None:
                return {"uid": uid, "offset": up["offset"], "done": False}
            ver = self.registry["versions"].get(uid)
            if ver is not None:
                return {"uid": uid, "offset": ver["size"], "done": True,
                        "version": uid}
            raise NotFound(f"upload {uid} 不存在", 404)

    def _upload_lock(self, uid: str) -> threading.Lock:
        # upload_locks 只在 self.lock 下增删；这里由调用方已持锁或做惰性创建。
        lk = self.upload_locks.get(uid)
        if lk is None:
            lk = threading.Lock()
            self.upload_locks[uid] = lk
        return lk

    def set_fault(self, patch_fail_after: int | None) -> dict:
        with self.lock:
            self.faults["patch_fail_after"] = patch_fail_after
            return dict(self.faults)

    def patch_upload(self, uid: str, offset: int, data: bytes) -> dict:
        """一次性小分段写入（保留给测试/轻量客户端；大分段请用 patch_stream）。"""
        with self.lock:
            lk = self._upload_lock(uid)
        with lk:
            with self.lock:
                up = self.registry["uploads"].get(uid)
                if up is None:
                    if uid in self.registry["versions"]:
                        raise Conflict("该上传已完成发布", 409)
                    raise NotFound(f"upload {uid} 不存在", 404)
                confirmed = up["offset"]
            if offset < confirmed:
                raise Conflict(
                    f"偏移 {offset} 落后于已确认进度 {confirmed}", 409)
            if offset > confirmed:
                raise Conflict(
                    f"偏移 {offset} 超过已确认进度 {confirmed}，请从该偏移续传", 409)
            if not data:
                return {"offset": confirmed, "duplicate": False}
            # 复用流式路径，保证两条路径的崩溃/故障语义完全一致。
            self._stream_into_part(uid, confirmed, iter([data]), len(data))
            with self.lock:
                return {"offset": self.registry["uploads"][uid]["offset"],
                        "duplicate": False}

    def patch_stream(self, uid: str, offset: int, reader, length: int) -> dict:
        """流式追加一段：reader 产出原始字节块，全程只持有该上传自己的锁。

        - 偏移必须严格等于已确认偏移，否则 409 且不碰任何字节；
        - 收短（实际字节少于 length）或写盘故障：已写入的未确认尾巴立即
          截断回已确认偏移，registry 不改，HEAD 仍报原偏移，可原样重传整段；
        - 完整收齐并 fsync 后才原子更新 registry 确认新偏移。
        调用方在异常后必须关闭连接（本连接上已无可同步的剩余字节）。
        """
        with self.lock:
            up = self.registry["uploads"].get(uid)
            if up is None:
                if uid in self.registry["versions"]:
                    raise Conflict("该上传已完成发布", 409)
                raise NotFound(f"upload {uid} 不存在", 404)
            confirmed = up["offset"]
            lk = self._upload_lock(uid)
        if offset < confirmed:
            raise Conflict(
                f"偏移 {offset} 落后于已确认进度 {confirmed}", 409)
        if offset > confirmed:
            raise Conflict(
                f"偏移 {offset} 超过已确认进度 {confirmed}，请从该偏移续传", 409)
        if length == 0:
            return {"offset": confirmed, "duplicate": False}

        with lk:
            # 拿到上传锁后在锁内复核一次：并发 PATCH 可能已把偏移推进。
            with self.lock:
                up = self.registry["uploads"].get(uid)
                if up is None:
                    if uid in self.registry["versions"]:
                        raise Conflict("该上传已完成发布", 409)
                    raise NotFound(f"upload {uid} 不存在", 404)
                confirmed = up["offset"]
            if offset != confirmed:
                raise Conflict(
                    f"偏移 {offset} 与已确认进度 {confirmed} 不一致，"
                    "请按 HEAD 偏移重传", 409)
            self._stream_into_part(uid, confirmed, reader, length)
            with self.lock:
                return {"offset": self.registry["uploads"][uid]["offset"],
                        "duplicate": False}

    def _stream_into_part(self, uid: str, confirmed: int,
                          reader, length: int) -> None:
        """把 reader 的 length 字节追加进 part，全程不持 self.lock。

        任何失败都把 part 截断回 confirmed，已确认字节永不被改写。
        """
        part = self._part_path(uid)
        written = 0
        fail_after = self.faults.get("patch_fail_after")
        fh = open(part, "ab")
        try:
            while written < length:
                chunk = next(reader)
                if not chunk:
                    continue
                if fail_after is not None and written > fail_after:
                    # 已写入 fail_after 字节后模拟磁盘写失败：
                    # 故障一次性，触发后清除，便于客户端重试。
                    with self.lock:
                        self.faults["patch_fail_after"] = None
                    raise WriteFault(
                        f"写盘故障注入：在写入 {written} 字节后失败，"
                        "未确认尾巴将被丢弃", 507)
                fh.write(chunk)
                written += len(chunk)
                if written > length:
                    # reader 产出的字节超出声明长度：按协议错误处理并回滚。
                    raise ShortBody("请求体超过声明的 Content-Length", 400)
            fh.flush()
            os.fsync(fh.fileno())
        except StopIteration:
            # reader 提前耗尽 => 请求体收短。
            pass
        except OSError as exc:
            self._rollback_part(fh, part, confirmed)
            raise WriteFault(f"写盘失败: {exc}", 507)
        except StoreError:
            # ShortBody / WriteFault：统一丢弃未确认尾巴后再向上抛。
            self._rollback_part(fh, part, confirmed)
            raise
        finally:
            fh.close()

        if written < length:
            self._truncate_part(part, confirmed)
            raise ShortBody(
                f"请求体收短：声明 {length} 字节，实收 {written} 字节；"
                "已确认偏移不变，请从原偏移重传整段", 400)

        # 数据已 fsync，现在才原子确认新偏移。
        with self.lock:
            up = self.registry["uploads"].get(uid)
            if up is None or up["offset"] != confirmed:
                # 极端情况下上传被恢复流程重置：以 registry 为准截断。
                self._truncate_part(part, up["offset"] if up else 0)
                raise Conflict("上传状态已变化，请重新查询偏移", 409)
            up["offset"] = confirmed + length
            self._save_locked()

    @staticmethod
    def _truncate_part(part: str, size: int) -> None:
        with open(part, "r+b") as fh:
            fh.truncate(size)
            fh.flush()
            os.fsync(fh.fileno())

    def _rollback_part(self, fh, part: str, confirmed: int) -> None:
        try:
            fh.flush()
            os.fsync(fh.fileno())
        except OSError:
            pass
        self._truncate_part(part, confirmed)

    def complete_upload(self, uid: str) -> dict:
        with self.lock:
            up = self.registry["uploads"].get(uid)
            if up is None:
                ver = self.registry["versions"].get(uid)
                if ver is not None:  # 完成请求重试：返回原版本。
                    return {"version": uid, "object": ver["object"],
                            "size": ver["size"], "reused": True}
                raise NotFound(f"upload {uid} 不存在", 404)

            # 同一上传正在接收 PATCH 时拒绝发布：结果未定前不能发布。
            # 非阻塞尝试该上传自己的锁，拿不到说明流式写入正在进行。
            lk = self._upload_lock(uid)
            if not lk.acquire(blocking=False):
                raise Conflict("该上传正在接收数据，结果未定，暂不能发布", 409)
            try:
                part = self._part_path(uid)
                size = os.path.getsize(part)
                if size != up["offset"]:
                    raise Conflict("上传数据与已确认长度不一致", 409)

                # 切块到暂存目录，逐块 fsync。
                tmp_dir = self._tmp_upload_dir(uid)
                os.makedirs(tmp_dir, exist_ok=True)
                digest = hashlib.sha256()
                nblocks = 0
                with open(part, "rb") as src:
                    while True:
                        chunk = src.read(BLOCK_SIZE)
                        if not chunk:
                            break
                        bp = os.path.join(tmp_dir, f"{nblocks:06d}")
                        with open(bp, "wb") as dst:
                            dst.write(chunk)
                            dst.flush()
                            os.fsync(dst.fileno())
                        digest.update(chunk)
                        nblocks += 1

                # 原子 rename 进 blobs，再更新 registry —— 版本在这之后一次性可见。
                final_dir = os.path.join(self.blobs_dir, uid)
                os.replace(tmp_dir, final_dir)
                _fsync_dir(self.blobs_dir)

                name = up["object"]
                self.registry["versions"][uid] = {
                    "vid": uid,
                    "object": name,
                    "size": size,
                    "blocks": nblocks,
                    "sha256": digest.hexdigest(),
                    "retired": False,
                }
                self.registry["objects"].setdefault(name, {})["current"] = uid
                self.registry["uploads"].pop(uid, None)
                # tokens 保留 uid 映射，使发布重试能找回原版本。
                self._save_locked()
            finally:
                self.upload_locks.pop(uid, None)
                lk.release()

            os.unlink(part)
            _fsync_dir(self.uploads_dir)
            return {"version": uid, "object": name, "size": size,
                    "sha256": digest.hexdigest(), "reused": False}

    # ------------------------------------------------------------------ 版本

    def _resolve_version(self, name: str, vid: str | None) -> dict:
        obj = self.registry["objects"].get(name)
        if obj is None:
            raise NotFound(f"object {name} 不存在", 404)
        if vid is None:
            vid = obj["current"]
        ver = self.registry["versions"].get(vid)
        if ver is None or ver["object"] != name:
            raise NotFound("版本不存在", 404)
        return ver

    def retire_version(self, vid: str) -> dict:
        with self.lock:
            ver = self.registry["versions"].get(vid)
            if ver is None:
                raise NotFound("版本不存在", 404)
            ver["retired"] = True
            # 保留对象的当前指针：_resolve_version 会依据 retired 标志拒绝新会话，
            # 新版发布时指针自然切换；这样退役语义不依赖指针是否被摘掉。
            self._save_locked()
            return {"version": vid, "retired": True}

    # ------------------------------------------------------------------ 会话

    def open_session(self, name: str, vid: str | None) -> dict:
        with self.lock:
            ver = self._resolve_version(name, vid)
            if ver["retired"]:
                raise Gone("版本已退役，拒绝新会话", 410)
            sid = _new_id()
            self.registry["sessions"][sid] = {
                "sid": sid,
                "object": name,
                "vid": ver["vid"],
                "confirmed": 0,
                "size": ver["size"],
            }
            self._save_locked()
            return dict(self.registry["sessions"][sid])

    def _get_session(self, sid: str) -> dict:
        s = self.registry["sessions"].get(sid)
        if s is None:
            raise NotFound("下载会话不存在", 404)
        return s

    def confirm_session(self, sid: str, offset: int) -> dict:
        with self.lock:
            s = self._get_session(sid)
            if offset < s["confirmed"]:
                # 确认可重试、进度只向前：回退请求当作无效但幂等返回当前值。
                return {"sid": sid, "confirmed": s["confirmed"], "advanced": False}
            if offset > s["size"]:
                raise Conflict("确认偏移超过版本大小", 409)
            if offset > s["confirmed"]:
                s["confirmed"] = offset
                self._save_locked()
                return {"sid": sid, "confirmed": offset, "advanced": True}
            return {"sid": sid, "confirmed": offset, "advanced": False}

    def session_status(self, sid: str) -> dict:
        with self.lock:
            return dict(self._get_session(sid))

    def close_session(self, sid: str) -> None:
        with self.lock:
            if sid not in self.registry["sessions"]:
                raise NotFound("下载会话不存在", 404)
            self.registry["sessions"].pop(sid)
            self._save_locked()

    def read_session(self, sid: str, start: int, end_inclusive: int):
        """生成 (块流迭代器, 总长度)。调用方在锁外消费迭代器。

        请求区间内的所有块在返回前就打开并持有 fd：之后即使 GC 把这些
        块 unlink，已打开的句柄仍可读完（POSIX 语义），从而保证
        「已经开始的读取可照常完成」与回收真正并行。
        """
        with self.lock:
            s = self._get_session(sid)
            ver = self.registry["versions"][s["vid"]]
            size = ver["size"]
            if start >= size:
                raise Conflict("读取偏移已到版本末尾或越界", 416)
            end = min(end_inclusive, size - 1)
            if start > end:
                raise Conflict("无效读取区间", 416)
            vid = s["vid"]
            confirmed = s["confirmed"]
            if start < confirmed:
                raise Conflict(
                    f"起始偏移 {start} 位于已确认前缀 {confirmed} 之内", 416)

        length = end - start + 1
        first_idx = start // BLOCK_SIZE
        last_idx = end // BLOCK_SIZE
        handles: list = []
        # 与 GC 的删除段互斥：要么 pin fd 先完成（之后 unlink 不影响已打开句柄），
        # 要么 GC 先完成（本请求随后按最新确认点重新校验/续读）。
        # 必须在 self.lock 之外获取，避免与 run_gc 的加锁顺序形成死锁。
        with self.gc_lock:
            for idx in range(first_idx, last_idx + 1):
                try:
                    handles.append(open(self._block_path(vid, idx), "rb"))
                except FileNotFoundError:
                    raise Gone("请求的块已被回收，请按最新确认偏移续读", 410)

        def stream():
            pos = start
            remaining = length
            try:
                for fh in handles:
                    block_start = pos % BLOCK_SIZE
                    take = min(remaining, BLOCK_SIZE - block_start)
                    fh.seek(block_start)
                    while take > 0:
                        chunk = fh.read(min(1 << 16, take))
                        if not chunk:
                            raise Conflict("版本数据块不完整", 500)
                        yield chunk
                        take -= len(chunk)
                        remaining -= len(chunk)
                        pos += len(chunk)
            finally:
                for fh in handles:
                    fh.close()

        return stream, length

    # ------------------------------------------------------------------ 回收

    def _load_gc_cursor(self) -> dict | None:
        if not os.path.exists(self.gc_path):
            return None
        try:
            with open(self.gc_path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except (OSError, ValueError):
            return None

    def _save_gc_cursor(self, vid: str, next_block: int) -> None:
        tmp = self.gc_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"vid": vid, "next_block": next_block}, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.gc_path)
        _fsync_dir(self.data_dir)

    def gc_plan_locked(self) -> list[dict]:
        """每个退役版本的回收计划。

        safe_to: 所有会话都已确认过、可按块游标安全删除的完整块边界。
        delete_all: 已无任何会话引用该版本（或确认到版本末尾），
                    safe_to 之外的最后一个短块等残余也可整体清除。
        """
        plan = []
        for vid, ver in self.registry["versions"].items():
            if not ver["retired"]:
                continue
            referenced = False
            min_confirmed = ver["size"]  # 无会话时视为全部已确认
            for s in self.registry["sessions"].values():
                if s["vid"] == vid:
                    referenced = True
                    min_confirmed = min(min_confirmed, s["confirmed"])
            safe_to = min_confirmed // BLOCK_SIZE  # 完整块数
            plan.append({
                "vid": vid, "safe_to": safe_to,
                "blocks": ver["blocks"], "size": ver["size"],
                # 没有会话，或剩余会话都已确认到版本末尾：残余可全清。
                "delete_all": (not referenced) or min_confirmed >= ver["size"],
            })
        return plan

    def run_gc(self, per_block_delay: float = 0.0, progress=None) -> dict:
        """跑一轮回收。可与上传/下载并行，可崩溃后续做。

        progress: 可选回调 (vid, deleted_blocks)，测试用来在中途杀进程。
        """
        with self.gc_lock:
            with self.lock:
                plan = self.gc_plan_locked()
            cursor = self._load_gc_cursor()
            deleted_total = 0
            freed_bytes = 0

            for item in plan:
                vid = item["vid"]
                safe_to, blocks = item["safe_to"], item["blocks"]
                vdir = os.path.join(self.blobs_dir, vid)

                # 阶段一：逐块删除已确认前缀，每块落盘游标，崩溃可续做。
                start_block = 0
                if cursor and cursor.get("vid") == vid:
                    start_block = min(cursor.get("next_block", 0), safe_to)
                for idx in range(start_block, safe_to):
                    bp = self._block_path(vid, idx)
                    if os.path.exists(bp):
                        os.unlink(bp)
                        freed_bytes += BLOCK_SIZE
                        deleted_total += 1
                    # 每删一块都持久化游标：崩溃重启后从下一块继续。
                    self._save_gc_cursor(vid, idx + 1)
                    if per_block_delay:
                        threading.Event().wait(per_block_delay)
                    if progress is not None:
                        progress(vid, idx + 1)
                cursor = None

                # 阶段二：无会话引用（或都确认到末尾）后，清掉边界外的残余，
                # 例如不足 1 MiB 的最后一个短块；随后移除空目录与游标。
                # 崩溃在本阶段：重启后该版本已无会话，delete_all 仍为真，
                # 会重新走到这里把残余清干净。
                if item["delete_all"] and os.path.isdir(vdir):
                    if os.path.exists(self.gc_path):
                        os.unlink(self.gc_path)
                        _fsync_dir(self.data_dir)
                    for name in os.listdir(vdir):
                        p = os.path.join(vdir, name)
                        if os.path.isfile(p):
                            freed_bytes += os.path.getsize(p)
                            os.unlink(p)
                            deleted_total += 1
                    if not os.listdir(vdir):
                        os.rmdir(vdir)
                        _fsync_dir(self.blobs_dir)

            return {"deleted_blocks": deleted_total,
                    "freed_bytes": freed_bytes}

    # ------------------------------------------------------------------ 统计

    def disk_usage(self) -> dict:
        """统计数据目录实际占用（按已分配磁盘块 st_blocks 求和）。"""
        total_bytes = 0
        apparent = 0
        for root, _dirs, files in os.walk(self.data_dir):
            for f in files:
                p = os.path.join(root, f)
                st = os.stat(p)
                total_bytes += st.st_blocks * 512
                apparent += st.st_size
        return {"disk_bytes": total_bytes, "apparent_bytes": apparent}

    def snapshot(self) -> dict:
        """供管理接口查看的只读状态摘要。"""
        with self.lock:
            return json.loads(json.dumps({
                "objects": self.registry["objects"],
                "versions": self.registry["versions"],
                "uploads": list(self.registry["uploads"].values()),
                "sessions": list(self.registry["sessions"].values()),
            }))
