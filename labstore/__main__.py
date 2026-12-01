"""python -m labstore --data-dir DIR [--host 127.0.0.1] [--port 8080] [-v]"""

import argparse

from .server import serve


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="python -m labstore",
        description="本地 HTTP 对象存储（分段上传 / 版本发布 / 续读会话 / 空间回收）")
    parser.add_argument("--data-dir", required=True,
                        help="数据与恢复状态目录（首次运行自动创建）")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("-v", "--verbose", action="store_true",
                        help="打印每条 HTTP 请求日志")
    args = parser.parse_args()
    serve(args.data_dir, args.host, args.port, verbose=args.verbose)


if __name__ == "__main__":
    main()
