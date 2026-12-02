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
- 进行中的读在内存里登记「块区间预留」（active_reads），读期间每块
  惰性打开、读完即关，整条流同时只持有一个 fd：任意大范围读都不会
  耗尽文件描述符，多个大范围读可重叠。
- 回收与读通过 reclaim_lock 在每块的短临界区内互斥：被预留的块跳过
  （本轮回收在该处暂停、游标不前移），未预留的可回收块照常 unlink；
  读不参与 gc_lock，回收再慢也不会阻塞新读开始。客户端断连即释放预留，
  下一轮回收便可删除此前为该读保留的块。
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
        # 只覆盖「登记/撤销读预留」与「逐块检查并 unlink」的短临界区。
        # 读绝不在 gc_lock 上等待，因此长耗时回收（含每块延迟）不阻塞新读。
        self.reclaim_lock = threading.Lock()
        # 读 id -> (vid, 起始块, 结束块(含))：进行中的读对该块区间的预留。
        # 纯内存状态：读不是可持久化资源，进程重启后客户端凭已确认偏移续读。
        self.active_reads: dict[str, tuple[str, int, int]] = {}
        self._read_seq = 0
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

            # 4. 回收游标里指向的版本若已不存在则丢弃对应条目；全部悬空则删文件。
            cursors = self._load_gc_cursor()
            if cursors is not None:
                live = {v: n for v, n in cursors.items() if v in live_vids}
                if live:
                    self._save_gc_cursor(live)
                else:
                    self._rmtree(self.gc_path)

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

    def patch_upload(self, uid: str, offset: int, data: bytes) -> dict:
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
            if offset == confirmed:
                if not data:
                    return {"offset": confirmed, "duplicate": False}
                part = self._part_path(uid)
                with open(part, "ab") as fh:
                    fh.write(data)
                    fh.flush()
                    os.fsync(fh.fileno())
                up["offset"] = confirmed + len(data)
                self._save_locked()
                return {"offset": up["offset"], "duplicate": False}
            # offset > confirmed：重传了尚未被服务端确认的区间，拒绝。
            raise Conflict(
                f"偏移 {offset} 超过已确认进度 {confirmed}，请从该偏移续传", 409)

    def complete_upload(self, uid: str) -> dict:
        with self.lock:
            up = self.registry["uploads"].get(uid)
            if up is None:
                ver = self.registry["versions"].get(uid)
                if ver is not None:  # 完成请求重试：返回原版本。
                    return {"version": uid, "object": ver["object"],
                            "size": ver["size"], "reused": True}
                raise NotFound(f"upload {uid} 不存在", 404)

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

    def _block_pinned_locked(self, vid: str, index: int) -> bool:
        """调用方须持有 reclaim_lock：该块是否被某个进行中的读预留。"""
        for r_vid, first, last in self.active_reads.values():
            if r_vid == vid and first <= index <= last:
                return True
        return False

    def read_session(self, sid: str, start: int, end_inclusive: int):
        """生成 (块流迭代器, 总长度)。调用方在锁外消费迭代器。

        读开始时只在内存登记区间预留（reclaim_lock 短临界区），不预开
        任何数据块；流式传输时逐块惰性 open、读完立即 close，整条流同时
        只占用一个 fd —— 因此 96 MiB 这种 96 块的大范围读在 fd 软上限
        64 下也能并发重叠，且回收不会因等待读而阻塞新读。

        预留保证：读所覆盖的块在其存活期间不会被 GC unlink；慢读开始后
        即使会话确认点推进、甚至会话被关闭，本读仍逐字节可读。客户端
        断连或读完时生成器关闭，预留随即在 finally 中释放。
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

        # 与 GC 的逐块删除在 reclaim_lock 内互斥：要么预留先登记（GC 跳过
        # 这些块），要么 unlink 先完成（下面 open 抛 FileNotFoundError，按
        # 最新确认点续读）。临界区只做登记，不做 IO，读不会被回收延迟拖住。
        with self.reclaim_lock:
            self._read_seq += 1
            read_id = f"r{self._read_seq}"
            self.active_reads[read_id] = (vid, first_idx, last_idx)

        def stream():
            pos = start
            remaining = length
            idx = first_idx
            try:
                while remaining > 0:
                    block_start = pos % BLOCK_SIZE
                    take = min(remaining, BLOCK_SIZE - block_start)
                    # 每次只打开当前块：fd 占用与版本大小解耦。
                    try:
                        fh = open(self._block_path(vid, idx), "rb")
                    except FileNotFoundError:
                        raise Gone(
                            "请求的块已被回收，请按最新确认偏移续读", 410)
                    try:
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
                        fh.close()
                    idx += 1
            finally:
                with self.reclaim_lock:
                    self.active_reads.pop(read_id, None)

        return stream, length

    # ------------------------------------------------------------------ 回收

    def _load_gc_cursor(self) -> dict | None:
        """载入回收游标。

        现行格式为 ``{"cursors": {vid: next_block, ...}}``：每个退役版本
        各自记录续做位置，多个退役版本并存、且某版本因读预留暂停时，
        其他版本的进度不会被覆盖。兼容旧的单版本扁平格式
        ``{"vid": ..., "next_block": ...}``。
        """
        if not os.path.exists(self.gc_path):
            return None
        try:
            with open(self.gc_path, "r", encoding="utf-8") as fh:
                raw = json.load(fh)
        except (OSError, ValueError):
            return None
        if isinstance(raw, dict) and isinstance(raw.get("cursors"), dict):
            return {v: int(n) for v, n in raw["cursors"].items()
                    if isinstance(v, str)}
        if isinstance(raw, dict) and "vid" in raw:
            return {raw["vid"]: int(raw.get("next_block", 0))}
        return None

    def _save_gc_cursor(self, cursors: dict) -> None:
        tmp = self.gc_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump({"cursors": dict(cursors)}, fh)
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

        回收从不阻塞新读：gc_lock 只保证同一时刻一轮回收，逐块的
        「预留检查 + unlink」在 reclaim_lock 短临界区内完成，读登记预留
        同样只进该临界区。被进行中的读预留的可回收块本轮跳过（回收在
        该处暂停、游标不前移），同版本里未被该读覆盖、满足回收条件的
        块仍在本轮释放；读结束（含客户端断连）后下一轮从游标续删。

        progress: 可选回调 (vid, deleted_blocks)，测试用来在中途杀进程。
        """
        with self.gc_lock:
            with self.lock:
                plan = self.gc_plan_locked()
            cursors = self._load_gc_cursor() or {}
            deleted_total = 0
            freed_bytes = 0

            # 先处理「有进行中的读」的退役版本：它们可能在本轮暂停并留下
            # 游标，先落盘可保证即便处理后续版本时崩溃，暂停点也不丢。
            def has_active_read(vid: str) -> bool:
                return any(r_vid == vid
                           for r_vid, _f, _l in self.active_reads.values())

            plan.sort(key=lambda it: 0 if has_active_read(it["vid"]) else 1)

            for item in plan:
                vid = item["vid"]
                safe_to = item["safe_to"]
                vdir = os.path.join(self.blobs_dir, vid)

                # 阶段一：逐块删除已确认前缀，每块落盘游标，崩溃可续做。
                start_block = min(cursors.get(vid, 0), safe_to)
                # 本轮遇到的第一个被读预留的块：该版本游标停在它前面，
                # 其后未预留的块仍继续删除，下一轮再从该块重试。
                pinned_stop: int | None = None
                for idx in range(start_block, safe_to):
                    bp = self._block_path(vid, idx)
                    with self.reclaim_lock:
                        pinned = self._block_pinned_locked(vid, idx)
                        if not pinned and os.path.exists(bp):
                            os.unlink(bp)
                            freed_bytes += BLOCK_SIZE
                            deleted_total += 1
                    if pinned:
                        if pinned_stop is None:
                            pinned_stop = idx
                        # 块被进行中的读预留：跳过它，继续回收后面未预留
                        # 的块；不推进该版本游标越过它，保证崩溃后不漏删。
                        if progress is not None:
                            progress(vid, idx)
                        continue
                    # 每删一块都持久化该版本游标：崩溃重启后从下一块继续。
                    # 遇到预留块后该版本游标固定停在该块，不再前移。
                    if pinned_stop is None:
                        cursors[vid] = idx + 1
                        self._save_gc_cursor(cursors)
                    if per_block_delay:
                        threading.Event().wait(per_block_delay)
                    if progress is not None:
                        progress(vid, idx + 1)
                if pinned_stop is None:
                    # 本版本阶段一顺利走完：清除它的游标（其他版本不受影响）。
                    cursors.pop(vid, None)
                else:
                    # 回收在预留块处暂停：显式落盘该版本暂停点供下一轮续做。
                    cursors[vid] = pinned_stop
                self._save_gc_cursor(cursors)

                # 阶段二：无会话引用（或都确认到末尾）后，清掉边界外的残余，
                # 例如不足 1 MiB 的最后一个短块；随后移除空目录与游标。
                # 崩溃在本阶段：重启后该版本已无会话，delete_all 仍为真，
                # 会重新走到这里把残余清干净。仍被读预留的块跳过，读结束后
                # 的下一轮回收再清。
                if item["delete_all"] and os.path.isdir(vdir):
                    remaining_pinned = False
                    for name in os.listdir(vdir):
                        p = os.path.join(vdir, name)
                        if not os.path.isfile(p):
                            continue
                        idx = int(name)
                        with self.reclaim_lock:
                            pinned = self._block_pinned_locked(vid, idx)
                            if not pinned:
                                freed_bytes += os.path.getsize(p)
                                os.unlink(p)
                                deleted_total += 1
                        if pinned:
                            remaining_pinned = True
                    if not remaining_pinned and not os.listdir(vdir):
                        os.rmdir(vdir)
                        _fsync_dir(self.blobs_dir)
                    cursors.pop(vid, None)
                    self._save_gc_cursor(cursors)

            # 所有退役版本都处理完且无暂停：移除游标文件。
            if not cursors and os.path.exists(self.gc_path):
                os.unlink(self.gc_path)
                _fsync_dir(self.data_dir)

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
            snap = json.loads(json.dumps({
                "objects": self.registry["objects"],
                "versions": self.registry["versions"],
                "uploads": list(self.registry["uploads"].values()),
                "sessions": list(self.registry["sessions"].values()),
            }))
        # 单独获取 reclaim_lock，不与 self.lock 嵌套，避免锁序耦合。
        with self.reclaim_lock:
            snap["active_reads"] = [
                {"read": rid, "vid": vid, "first_block": first,
                 "last_block": last}
                for rid, (vid, first, last) in sorted(self.active_reads.items())
            ]
        return snap
