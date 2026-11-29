"""控制器内部共享的异常与小工具。

单独成模块以避免 service（暖转接状态机）与 callbacks（排队回呼状态机）
之间的循环导入。
"""
from __future__ import annotations

import time


def now() -> float:
    return time.time()


class Conflict(Exception):
    """业务规则冲突（HTTP 409）。"""


class NotFound(Exception):
    """资源不存在（HTTP 404）。"""


class SimUnavailable(Exception):
    """模拟器不可用且无法对账（HTTP 503）。"""
