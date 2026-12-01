"""labstore -- 面向实验室仪器记录的本地 HTTP 对象存储。"""

from .storage import LocalStore, BLOCK_SIZE

__all__ = ["LocalStore", "BLOCK_SIZE"]
__version__ = "1.0.0"
