#!/usr/bin/env python3
"""一条离线命令跑完全部 labstore 场景（上限 80 秒，仅标准库）。

依次执行：
  1. tests/selftest.py          分段/续传、版本隔离、确认只向前、GC 与游标恢复
  2. tests/acceptance_upload.py 单 PATCH 64 MiB、RSS 增量 <= 16 MiB、
                                短请求体、可控写盘故障、SIGKILL 中断、幂等发布

用法：python3 tests/run_all.py
任一失败即保留其临时数据目录并以非零码退出。
"""

from __future__ import annotations

import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
SUITES = [
    os.path.join(HERE, "selftest.py"),
    os.path.join(HERE, "acceptance_upload.py"),
]
TIME_BUDGET = 80.0


def main() -> int:
    t0 = time.time()
    for suite in SUITES:
        print("=" * 68)
        print(f"运行 {os.path.basename(suite)}")
        print("=" * 68)
        result = subprocess.run([sys.executable, suite], check=False)
        if result.returncode != 0:
            print(f"[run_all] {os.path.basename(suite)} 失败，终止。")
            return result.returncode
        if time.time() - t0 > TIME_BUDGET:
            print(f"[run_all] 已超 {TIME_BUDGET:.0f}s 预算，终止。")
            return 2
    elapsed = time.time() - t0
    print("=" * 68)
    print(f"两套测试全部通过，总用时 {elapsed:.1f}s（预算 {TIME_BUDGET:.0f}s）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
