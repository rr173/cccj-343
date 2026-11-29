"""确定性 ID 与幂等命令号生成。

命令号由 (reception_id, 语义标签, 关键参数) 经 uuid5 派生：
同一语义动作在任何重试、任何重启后都得到同一个 command_id，
既满足模拟器侧的幂等重放，也让控制器台账不会重复发命令。
"""
from __future__ import annotations

import json
import uuid

NAMESPACE = uuid.UUID("6f3d1a2b-9c4e-4f7a-8b21-5d6e7f809102")


def reception_id() -> str:
    return f"rec-{uuid.uuid4().hex[:12]}"


def consent_id() -> str:
    """录制授权编号：全局随机，撤回与重授权都靠它引用具体轮次。"""
    return f"consent-{uuid.uuid4().hex[:16]}"


def command_id(reception_id_: str, label: str, *parts: object) -> str:
    tail = "|".join(
        json.dumps(p, sort_keys=True, ensure_ascii=False) if not isinstance(p, str) else p
        for p in parts
    )
    key = f"{reception_id_}:{label}:{tail}"
    return f"cmd-{uuid.uuid5(NAMESPACE, key).hex[:16]}"
