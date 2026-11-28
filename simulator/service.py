"""电话模拟器领域服务：腿、桥接、命令台账、事件队列。

设计要点
--------
* 每条命令带客户端生成的 command_id，天然幂等：重复提交直接回原结果。
* 命令可能「已生效但 HTTP 响应丢失」——drop 模式下命令照常落库执行，
  只是接口不回成功，调用方凭 command_id 查询原结果。
* auto_resolve_after > 0 时，drop 的命令会延迟后在模拟器内部执行，
  用来模拟「迟到的接通回报」；控制器侧的快照对账会发现真实状态变化。
* 腿状态变化（接通/断开）产生事件，按配置注入 duplicate/drop/delay 故障，
  由后台 worker 投递给控制器 webhook，控制器侧再做去重与终态判断。
* 所有公开变更方法都获取同一把异步锁；内部 *_locked 版本假定锁已持有，
  避免 asyncio.Lock 不可重入导致的死锁。
"""
from __future__ import annotations

import asyncio
import json
import threading
import time
import uuid
from typing import Any

import httpx

from .store import Store


def now() -> float:
    return time.time()


class SimError(Exception):
    """模拟器明确失败（命令记录为 FAILED）。"""


class SimService:
    def __init__(self, store: Store, event_transport: Any = None):
        self.store = store
        self.event_transport = event_transport
        self.lock = asyncio.Lock()
        self._worker_task: asyncio.Task | None = None
        self._delivery_task: asyncio.Task | None = None
        self._delivery_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._stop = asyncio.Event()

    # ================================================================
    # 腿与桥接原语（公开版：加锁）
    # ================================================================
    async def create_leg(self, leg_id: str, leg_type: str) -> dict[str, Any]:
        async with self.lock:
            return await self._create_leg_locked(leg_id, leg_type)

    async def answer_leg(self, leg_id: str) -> dict[str, Any]:
        async with self.lock:
            return await self._answer_leg_locked(leg_id)

    async def disconnect_leg(self, leg_id: str) -> dict[str, Any]:
        async with self.lock:
            return await self._disconnect_leg_locked(leg_id)

    async def bridge_legs(
        self, bridge_id: str, leg_ids: list[str]
    ) -> dict[str, Any]:
        async with self.lock:
            return await self._bridge_legs_locked(bridge_id, leg_ids)

    async def unbridge(self, bridge_id: str) -> dict[str, Any]:
        async with self.lock:
            return await self._unbridge_locked(bridge_id)

    async def snapshot(self) -> dict[str, Any]:
        """电话系统当前真实状态——所有业务判断的唯一事实来源。"""
        async with self.lock:
            return await self._snapshot_locked()

    # ================================================================
    # 持锁内部实现
    # ================================================================
    async def _create_leg_locked(
        self, leg_id: str, leg_type: str
    ) -> dict[str, Any]:
        conn = self.store.conn
        row = await (
            await conn.execute("SELECT * FROM legs WHERE leg_id=?", (leg_id,))
        ).fetchone()
        ts = now()
        if row:
            if row["leg_type"] != leg_type:
                raise SimError(f"leg {leg_id} 已存在且类型不同")
            return dict(row)
        await conn.execute(
            "INSERT INTO legs(leg_id,leg_type,state,created_at,updated_at)"
            " VALUES(?,?,?,?,?)",
            (leg_id, leg_type, "RINGING", ts, ts),
        )
        await conn.commit()
        return await self._get_leg_locked(leg_id)

    async def _answer_leg_locked(self, leg_id: str) -> dict[str, Any]:
        leg = await self._get_leg_or_404_locked(leg_id)
        if leg["state"] == "ACTIVE":
            return leg  # 幂等：重复接通
        if leg["state"] == "DISCONNECTED":
            raise SimError(f"腿 {leg_id} 已断开，无法接通")
        await self.store.conn.execute(
            "UPDATE legs SET state='ACTIVE', updated_at=? WHERE leg_id=?",
            (now(), leg_id),
        )
        await self.store.conn.commit()
        await self._enqueue_event_locked(
            "leg.answered", leg_id, {"leg_type": leg["leg_type"]}
        )
        return await self._get_leg_locked(leg_id)

    async def _disconnect_leg_locked(self, leg_id: str) -> dict[str, Any]:
        """模拟挂机/掉线；会先把该腿从所有现存桥接中摘除。"""
        leg = await self._get_leg_or_404_locked(leg_id)
        conn = self.store.conn
        if leg["state"] != "DISCONNECTED":
            await conn.execute(
                "UPDATE legs SET state='DISCONNECTED', updated_at=? WHERE leg_id=?",
                (now(), leg_id),
            )
            await conn.execute(
                "DELETE FROM bridge_members WHERE leg_id=?", (leg_id,)
            )
            # 没有活跃成员的桥接自动移除
            rows = await conn.execute(
                "SELECT bridge_id FROM bridges WHERE state='ESTABLISHED'"
            )
            bridges = [dict(r) async for r in rows]
            for b in bridges:
                members = await (
                    await conn.execute(
                        "SELECT COUNT(*) c FROM bridge_members WHERE bridge_id=?",
                        (b["bridge_id"],),
                    )
                ).fetchone()
                if members["c"] == 0:
                    await conn.execute(
                        "UPDATE bridges SET state='REMOVED', updated_at=?"
                        " WHERE bridge_id=?",
                        (now(), b["bridge_id"]),
                    )
            await conn.commit()
            await self._enqueue_event_locked(
                "leg.disconnected", leg_id, {"leg_type": leg["leg_type"]}
            )
        return await self._get_leg_locked(leg_id)

    async def _bridge_legs_locked(
        self, bridge_id: str, leg_ids: list[str]
    ) -> dict[str, Any]:
        conn = self.store.conn
        for lid in leg_ids:
            leg = await self._get_leg_or_404_locked(lid)
            if leg["state"] != "ACTIVE":
                raise SimError(f"腿 {lid} 状态为 {leg['state']}，无法加入桥接")
        row = await (
            await conn.execute(
                "SELECT * FROM bridges WHERE bridge_id=?", (bridge_id,)
            )
        ).fetchone()
        ts = now()
        await conn.execute(
            "INSERT INTO bridges(bridge_id,state,created_at,updated_at)"
            " VALUES(?,?,?,?) ON CONFLICT(bridge_id) DO UPDATE SET"
            " state='ESTABLISHED', updated_at=excluded.updated_at",
            (bridge_id, "ESTABLISHED", ts, ts),
        )
        for lid in leg_ids:
            await conn.execute(
                "INSERT OR IGNORE INTO bridge_members(bridge_id,leg_id)"
                " VALUES(?,?)",
                (bridge_id, lid),
            )
        await conn.commit()
        if row and row["state"] == "REMOVED":
            pass  # 桥接 id 重建，成员已按本次请求写入
        return await self._get_bridge_locked(bridge_id)

    async def _unbridge_locked(self, bridge_id: str) -> dict[str, Any]:
        """拆桥（幂等：不存在或已移除都算成功）。"""
        conn = self.store.conn
        row = await (
            await conn.execute(
                "SELECT * FROM bridges WHERE bridge_id=?", (bridge_id,)
            )
        ).fetchone()
        if row is None:
            return {"bridge_id": bridge_id, "state": "REMOVED", "members": []}
        await conn.execute(
            "UPDATE bridges SET state='REMOVED', updated_at=? WHERE bridge_id=?",
            (now(), bridge_id),
        )
        await conn.execute(
            "DELETE FROM bridge_members WHERE bridge_id=?", (bridge_id,)
        )
        await conn.commit()
        return {"bridge_id": bridge_id, "state": "REMOVED", "members": []}

    async def _snapshot_locked(self) -> dict[str, Any]:
        conn = self.store.conn
        legs = [dict(r) async for r in await conn.execute(
            "SELECT * FROM legs ORDER BY created_at")]
        bridges = []
        bridge_rows = await conn.execute(
            "SELECT * FROM bridges WHERE state='ESTABLISHED'"
        )
        async for b in bridge_rows:
            members = [r["leg_id"] async for r in await conn.execute(
                "SELECT leg_id FROM bridge_members WHERE bridge_id=?"
                " ORDER BY leg_id", (b["bridge_id"],))]
            bridges.append({"bridge_id": b["bridge_id"], "state": b["state"],
                            "members": members})
        pending = [dict(r) async for r in await conn.execute(
            "SELECT command_id,command_type,params,status,run_after FROM commands"
            " WHERE status='PENDING'")]
        return {
            "legs": legs,
            "bridges": bridges,
            "pending_commands": pending,
            "timestamp": now(),
        }

    # ================================================================
    # 命令台账
    # ================================================================
    async def get_command(self, command_id: str) -> dict[str, Any] | None:
        async with self.lock:
            row = await (
                await self.store.conn.execute(
                    "SELECT * FROM commands WHERE command_id=?", (command_id,)
                )
            ).fetchone()
            return dict(row) if row else None

    async def list_commands(self) -> list[dict[str, Any]]:
        async with self.lock:
            rows = await self.store.conn.execute(
                "SELECT * FROM commands ORDER BY created_at"
            )
            return [dict(r) async for r in rows]

    async def list_events(self) -> list[dict[str, Any]]:
        async with self.lock:
            rows = await self.store.conn.execute(
                "SELECT * FROM events ORDER BY seq"
            )
            return [dict(r) async for r in rows]

    async def execute_command(
        self, command_id: str, command_type: str, params: dict[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        """幂等执行命令并返回 (record, already_exists)。

        已存在的命令号直接返回台账里的原结果，绝不重放副作用。
        """
        async with self.lock:
            existing = await self._get_command_locked(command_id)
            if existing is not None:
                if existing["status"] == "PENDING":
                    # 同号命令重放：之前只落了台账（响应丢失），现在当场执行，
                    # 把原结果补齐——副作用本身按腿/桥接原语幂等。
                    params = json.loads(existing["params"])
                    result, error = await self._apply_locked(
                        existing["command_type"], params)
                    await self._finish_command_locked(command_id, result, error)
                    return await self._get_command_locked(command_id), False
                return existing, True
            ts = now()
            await self.store.conn.execute(
                "INSERT INTO commands(command_id,command_type,params,status,"
                "result,error,run_after,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (command_id, command_type, json.dumps(params, sort_keys=True),
                 "PENDING", None, None, 0.0, ts, ts),
            )
            await self.store.conn.commit()
            result, error = await self._apply_locked(command_type, params)
            await self._finish_command_locked(command_id, result, error)
            return await self._get_command_locked(command_id), False

    async def schedule_dropped_command(
        self, command_id: str, command_type: str, params: dict[str, Any],
        run_after: float,
    ) -> None:
        """drop 模式：命令落 PENDING 台账，但本次 HTTP 不返回成功。"""
        async with self.lock:
            existing = await self._get_command_locked(command_id)
            if existing is not None:
                return
            ts = now()
            await self.store.conn.execute(
                "INSERT INTO commands(command_id,command_type,params,status,"
                "result,error,run_after,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (command_id, command_type, json.dumps(params, sort_keys=True),
                 "PENDING", None, None, run_after, ts, ts),
            )
            await self.store.conn.commit()

    async def _apply_locked(
        self, command_type: str, params: dict[str, Any]
    ) -> tuple[dict | None, str | None]:
        """真正的副作用执行；返回 (result, error)。调用时已持锁。"""
        try:
            if command_type == "create_leg":
                leg = await self._create_leg_locked(
                    params["leg_id"], params["leg_type"])
                return {"leg": leg}, None
            if command_type == "answer_leg":
                leg = await self._answer_leg_locked(params["leg_id"])
                return {"leg": leg}, None
            if command_type == "disconnect_leg":
                leg = await self._disconnect_leg_locked(params["leg_id"])
                return {"leg": leg}, None
            if command_type == "bridge_legs":
                bridge = await self._bridge_legs_locked(
                    params["bridge_id"], params["leg_ids"])
                return {"bridge": bridge}, None
            if command_type == "unbridge":
                bridge = await self._unbridge_locked(params["bridge_id"])
                return {"bridge": bridge}, None
            raise SimError(f"未知命令类型 {command_type}")
        except SimError as exc:
            return None, str(exc)

    async def _finish_command_locked(
        self, command_id: str, result: dict | None, error: str | None
    ) -> None:
        conn = self.store.conn
        if error is None:
            await conn.execute(
                "UPDATE commands SET status='SUCCESS', result=?, updated_at=?,"
                " run_after=0 WHERE command_id=?",
                (json.dumps(result), now(), command_id),
            )
        else:
            await conn.execute(
                "UPDATE commands SET status='FAILED', error=?, updated_at=?,"
                " run_after=0 WHERE command_id=?",
                (error, now(), command_id),
            )
        await conn.commit()

    # ================================================================
    # 事件
    # ================================================================
    async def _enqueue_event_locked(
        self, event_type: str, leg_id: str, data: dict[str, Any]
    ) -> None:
        """调用时已持有 self.lock。按 event_faults 决定投递方式。"""
        cfg = await self.store.get_config()
        fault = (cfg.get("event_faults") or {}).get(event_type, "normal")
        event_id = f"evt-{uuid.uuid4().hex[:12]}"
        ts = now()
        run_after = ts + cfg["event_delay_seconds"] if fault == "delay" else ts
        await self.store.conn.execute(
            "INSERT INTO events(event_id,event_type,leg_id,data,status,"
            "attempts,run_after,created_at) VALUES(?,?,?,?,?,?,?,?)",
            (event_id, event_type, leg_id, json.dumps(data), "QUEUED", 0,
             run_after, ts),
        )
        if fault == "duplicate":
            dup_id = f"evt-{uuid.uuid4().hex[:12]}"
            await self.store.conn.execute(
                "INSERT INTO events(event_id,event_type,leg_id,data,status,"
                "attempts,run_after,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (dup_id, event_type, leg_id, json.dumps(data), "QUEUED", 0,
                 ts, ts),
            )
        elif fault == "drop":
            await self.store.conn.execute(
                "UPDATE events SET status='SKIPPED' WHERE event_id=?",
                (event_id,),
            )
        await self.store.conn.commit()

    async def replay_event(self, event_id: str) -> dict[str, Any]:
        async with self.lock:
            row = await (
                await self.store.conn.execute(
                    "SELECT * FROM events WHERE event_id=?", (event_id,)
                )
            ).fetchone()
            if row is None:
                raise SimError(f"事件 {event_id} 不存在")
            await self.store.conn.execute(
                "UPDATE events SET status='QUEUED', run_after=? WHERE event_id=?",
                (now(), event_id),
            )
            await self.store.conn.commit()
            return await self._get_event_locked(event_id)

    async def get_event(self, event_id: str) -> dict[str, Any] | None:
        async with self.lock:
            return await self._get_event_locked(event_id)

    # ================================================================
    # 后台 worker：到期的 drop 命令 + 事件投递
    # ================================================================
    def start_workers(self) -> None:
        if self._worker_task is None:
            self._stop.clear()
            self._worker_task = asyncio.create_task(self._worker_loop())

    async def stop_workers(self) -> None:
        if self._worker_task is not None:
            self._stop.set()
            self._worker_task.cancel()
            try:
                await self._worker_task
            except (asyncio.CancelledError, Exception):
                pass
            self._worker_task = None

    async def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self._process_due_commands()
                await self._process_due_events()
            except asyncio.CancelledError:
                raise
            except Exception:  # worker 永不因单次异常退出
                pass
            await asyncio.sleep(0.2)

    async def _process_due_commands(self) -> None:
        async with self.lock:
            rows = await self.store.conn.execute(
                "SELECT * FROM commands WHERE status='PENDING' AND run_after>0"
                " AND run_after<=?",
                (now(),),
            )
            due = [dict(r) async for r in rows]
            for cmd in due:
                params = json.loads(cmd["params"])
                result, error = await self._apply_locked(
                    cmd["command_type"], params)
                await self._finish_command_locked(
                    cmd["command_id"], result, error)

    async def _process_due_events(self) -> None:
        async with self.lock:
            cfg = await self.store.get_config()
            url = cfg.get("callback_url")
            rows = await self.store.conn.execute(
                "SELECT * FROM events WHERE status='QUEUED' AND run_after<=?",
                (now(),),
            )
            due = [dict(r) async for r in rows]
        if not due:
            return
        for evt in due:
            async with self.lock:
                await self.store.conn.execute(
                    "UPDATE events SET attempts=attempts+1 WHERE event_id=?",
                    (evt["event_id"],),
                )
                await self.store.conn.commit()
            payload = {
                "event_id": evt["event_id"],
                "event_type": evt["event_type"],
                "leg_id": evt["leg_id"],
                "data": json.loads(evt["data"]),
                "occurred_at": evt["created_at"],
            }
            if not url:
                # 没注册回调就一直留在队列里，等注册后再投
                continue
            ok = await self._deliver_event(url, payload)
            if ok:
                async with self.lock:
                    await self.store.conn.execute(
                        "UPDATE events SET status='DELIVERED', delivered_at=?"
                        " WHERE event_id=?",
                        (now(), evt["event_id"]),
                    )
                    await self.store.conn.commit()
            else:
                async with self.lock:
                    await self.store.conn.execute(
                        "UPDATE events SET status='FAILED', run_after=?"
                        " WHERE event_id=?",
                        (now() + 2.0, evt["event_id"]),
                    )
                    await self.store.conn.commit()

    # ================================================================
    # 内部辅助（无锁）
    # ================================================================
    async def _get_leg_locked(self, leg_id: str) -> dict[str, Any]:
        row = await (
            await self.store.conn.execute(
                "SELECT * FROM legs WHERE leg_id=?", (leg_id,)
            )
        ).fetchone()
        return dict(row)

    async def _get_leg_or_404_locked(self, leg_id: str) -> dict[str, Any]:
        row = await (
            await self.store.conn.execute(
                "SELECT * FROM legs WHERE leg_id=?", (leg_id,)
            )
        ).fetchone()
        if row is None:
            raise SimError(f"腿 {leg_id} 不存在")
        return dict(row)

    async def _get_bridge_locked(self, bridge_id: str) -> dict[str, Any]:
        members = [
            r["leg_id"] async for r in await self.store.conn.execute(
                "SELECT leg_id FROM bridge_members WHERE bridge_id=?"
                " ORDER BY leg_id", (bridge_id,))
        ]
        return {"bridge_id": bridge_id, "state": "ESTABLISHED",
                "members": members}

    async def _get_command_locked(self, command_id: str) -> dict[str, Any] | None:
        row = await (
            await self.store.conn.execute(
                "SELECT * FROM commands WHERE command_id=?", (command_id,)
            )
        ).fetchone()
        return dict(row) if row else None

    async def _get_event_locked(self, event_id: str) -> dict[str, Any] | None:
        row = await (
            await self.store.conn.execute(
                "SELECT * FROM events WHERE event_id=?", (event_id,)
            )
        ).fetchone()
        return dict(row) if row else None
