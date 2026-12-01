# labstore — 本地 HTTP 对象存储

面向实验室仪器原始记录的单机对象存储，仅依赖 Python 3.11+ 标准库。
数据与全部恢复状态保存在本机一个目录内，支持分段上传的崩溃恢复、
版本原子发布、绑定版本的可续传下载会话，以及按会话确认进度安全回收空间。

## 1. 启动

```bash
python3 -m labstore --data-dir /var/lib/labstore --port 8080
# 可选 --host 127.0.0.1（默认）、-v 打印请求日志
```

建议用隔离模式启动，保证数据目录里即使存在同名的 `json.py` 等植入文件
也不会被解释器加载（代码路径只来自显式 `PYTHONPATH`，数据目录从不进 `sys.path`）：

```bash
PYTHONPATH=/opt/labstore python3 -P -m labstore --data-dir /var/lib/labstore
```

`--data-dir` 首次运行自动创建。服务只绑定回环地址，不做鉴权（本地可信网络模型）。

## 2. 磁盘布局

```
<data-dir>/
├── registry.json        全部权威状态（原子 rename + fsync 写入）
├── gc.json              回收游标，仅在回收未完成时存在
├── blobs/<vid>/000000   版本数据块，每块 1 MiB，最后一块可短
└── uploads/<uid>.part   进行中的上传，追加写、每次 fsync
```

恢复规则：重启时以 `registry.json` 为准——上传 `.part` 截断到已确认偏移，
孤儿块目录、暂存目录与悬空游标一律清理。任何状态变更都遵循
**先 fsync 数据、再原子替换 registry** 的顺序，因此不存在「状态已确认但数据不在」的窗口。

## 3. 接口契约

所有请求/响应体为 JSON（读字节除外）。错误统一为 `{"error": "..."}` + 状态码。

### 3.1 上传与发布

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/objects/<name>/uploads` | 创建上传，必带 `Idempotency-Key`。同 key 重试返回原 `uid`（已发布则带原 `version`） |
| HEAD | `/uploads/<uid>` | 查已确认进度，响应头 `Upload-Offset` |
| PATCH | `/uploads/<uid>` | 追加一段。请求头 `Upload-Offset` 必须**等于当前已确认偏移**；body 为原始字节。响应头回写新的绝对偏移 |
| POST | `/uploads/<uid>/complete` | 切块、落盘、原子发布为新版本；重试返回同一版本（`"reused": true`） |

分段上传的幂等/恢复语义：

- `Upload-Offset == 已确认偏移`：接受并追加，fsync 后才更新进度。
- `Upload-Offset < 已确认偏移`：`409` 拒绝，不追加、不改写任何已确认字节。
- `Upload-Offset > 已确认偏移`：`409` 拒绝，要求从已确认偏移续传。
- 进程在 PATCH 途中被杀：已 fsync 的字节保留，未确认的尾巴重启时截断；
  客户端 `HEAD` 查偏移后续传即可。
- 发布完成的瞬间版本才整体可见；同 `Idempotency-Key` 的重复发布永远返回同一版本号。

### 3.2 下载会话

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/objects/<name>[?version=<vid>]` | 打开会话，绑定当前（或指定）版本。响应头 `Session-Id`，body 含 `sid/vid/confirmed/size` |
| HEAD | `/sessions/<sid>` | 会话状态，响应头 `Confirm-Offset`、`Version-Id` |
| GET | `/sessions/<sid>` | 读字节，支持 `Range: bytes=start-end`（默认整版本），返回 `206` |
| POST | `/sessions/<sid>/confirm` | 头 `Confirm-Offset: <已连续收到的总长度>`，进度只向前；回退值被忽略并返回当前值 |
| DELETE | `/sessions/<sid>` | 关闭会话，其确认约束随即解除 |

语义：

- 会话在打开时**钉住版本**：之后同名对象发布新版、甚至旧版退役，都不影响它读到的字节。
- 读取起点不得落在已确认前缀之内（否则 `416`），强制客户端从确认点之后续读。
- 确认可任意重试；相同偏移返回 `"advanced": false`，更小的偏移不改变进度。
- 退役版本拒绝新会话（`410 Gone`），但**已有会话仍可读完**整个版本。
- 读请求开始时一次性 pin 住所涉块的文件句柄；之后 GC 删除（unlink）这些块
  不影响进行中的读取（POSIX 已打开句柄语义）。

### 3.3 退役与回收

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/versions/<vid>/retire` | 标记退役（保留数据等已有会话读完） |
| POST | `/gc[?delay=<秒>]` | 跑一轮空间回收；`delay` 给每块之间加延迟，便于制造中断 |
| GET | `/admin/usage` | 数据目录真实磁盘占用（按 `st_blocks*512` 统计） |
| GET | `/admin/state` | 状态摘要（对象/版本/上传/会话） |
| GET | `/healthz` | 存活探针 |

回收规则：

- 只处理**退役版本**；对每个版本取其所有会话确认偏移的最小值 `m`。
- 删除所有会话都已越过的完整 1 MiB 块（`0 .. m//MiB`）；
  没有会话、或会话都确认到版本末尾时，残余（含不足 1 MiB 的尾块）整体清除。
- 每删一块就 fsync 一次 `gc.json` 游标；回收途中杀进程，重启后下一轮从游标续做，
  已删的不重删、未删的不漏删。
- 回收与上传、下载并行；已开始的读取照常完成。

## 4. 自测

一条命令，自带 64 MiB 不可压缩数据和可控故障（真实 `SIGTERM` 杀进程两次），
约 3 秒完成、上限 80 秒：

```bash
python3 tests/selftest.py
```

覆盖：分段上传中途杀进程与续传、陈旧偏移重传拒绝、幂等发布、版本隔离、
确认只向前、GC 与流式读取/上传并行、GC 中途杀进程后游标续做，以及验收场景
（64 MiB 旧版退役、两会话确认 48/56 MiB、1 MiB 新版替换后
数据目录真实占用 ≤ 20 MiB，两个会话逐字节读完未确认后缀）。
失败时保留临时数据目录并打印路径。

## 5. 客户端最小示例

见 `examples/client_demo.py`：可恢复上传（按 `HEAD` 偏移续传）、
可恢复下载（按确认偏移续读并周期性 confirm）。

## 6. 设计边界

- 单机、回环、无鉴权；面向采集/分析程序的本地协作，不做复制与多机一致性。
- 并发模型：线程化 HTTP + 单把状态锁（粒度只覆盖元数据与 registry 写），
  字节流式传输在锁外进行。
- 单个版本按 1 MiB 块存放，回收粒度同为 1 MiB；
  块数即文件数，64 MiB 版本约 64 个文件，避免大文件重写。
