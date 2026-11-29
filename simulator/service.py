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

from .prepaid import PrepaidEngine
from .store import Store


def now() -> float:
    return time.time()


class SimError(Exception):
    """模拟器明确失败（命令记录为 FAILED）。"""


class FragmentConflict(SimError):
    """媒体片段冲突：同号重送内容不一致（HTTP 409）。"""


class SimService:
    def __init__(self, store: Store, event_transport: Any = None):
        self.store = store
        self.event_transport = event_transport
        self.lock = asyncio.Lock()
        self._worker_task: asyncio.Task | None = None
        self._delivery_task: asyncio.Task | None = None
        self._delivery_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
        self._stop = asyncio.Event()
        # 预付费计费：独立于控制器，按真实音路与墙上时钟累计，
        # 额度用尽时自行切断音路
        self.prepaid = PrepaidEngine(store, self)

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

    async def reject_leg(self, leg_id: str) -> dict[str, Any]:
        """来电人明确拒接：仅 RINGING 中的腿可拒接，落 DISCONNECTED 并
        产生 leg.rejected 事件（与物理掉线的 leg.disconnected 区分）。"""
        async with self.lock:
            return await self._reject_leg_locked(leg_id)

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

    async def recover_prepaid(self) -> None:
        """服务启动、重新接受电话/媒体操作前落实预付费恢复与切断。"""
        async with self.lock:
            await self.prepaid.recover_locked()

    async def report_prepaid(self, reception_id: str) -> dict[str, Any] | None:
        """模拟器侧预付费账本（控制器对账与演示查询用）。"""
        async with self.lock:
            return await self.prepaid.status_locked(reception_id)

    async def list_prepaid(self) -> list[dict[str, Any]]:
        async with self.lock:
            return await self.prepaid.list_locked()

    # ================================================================
    # 媒体片段（短文本代替音频）
    # ================================================================
    async def receive_fragment(
        self, reception_id: str, seq: int, leg_id: str, text: str
    ) -> tuple[dict[str, Any], bool]:
        """接收一个媒体片段，并按**接收当时**的真实音路判定回放资格。

        幂等键是 (reception_id, seq)：
        * 同号同内容重送 -> 原样返回首次记录（replayed=True），不重复计入、
          不重新判定、不改变第一次的归属；
        * 同号不同内容 -> FragmentConflict，拒绝接收；
        * 新号 -> 在同一把锁内读取当时的腿/桥接拓扑并给出资格结论后落库，
          再入 media.fragment 事件队列回报控制器。
        资格结论一旦写下就不可变——之后拓扑如何变化（送达控制器的时间、
        回放时的桥状态）都不能替代接收当时的判定。
        """
        async with self.lock:
            return await self._receive_fragment_locked(
                reception_id, seq, leg_id, text)

    async def list_fragments(
        self, reception_id: str | None = None
    ) -> list[dict[str, Any]]:
        async with self.lock:
            conn = self.store.conn
            if reception_id:
                rows = await conn.execute(
                    "SELECT * FROM media_fragments WHERE reception_id=?"
                    " ORDER BY rowid", (reception_id,))
            else:
                rows = await conn.execute(
                    "SELECT * FROM media_fragments ORDER BY rowid")
            out = []
            for r in [dict(x) async for x in rows]:
                r["eligible"] = bool(r["eligible"])
                r["evidence"] = json.loads(r["evidence"])
                out.append(r)
            return out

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
        # 新腿出现不改变音路；但仍以此刻刷新一次计费边界
        await self.prepaid.recompute_legs_locked([leg_id], ts)
        return await self._get_leg_locked(leg_id)

    async def _answer_leg_locked(self, leg_id: str) -> dict[str, Any]:
        leg = await self._get_leg_or_404_locked(leg_id)
        if leg["state"] == "ACTIVE":
            return leg  # 幂等：重复接通
        if leg["state"] == "DISCONNECTED":
            # 额度耗尽后模拟器会自行切断音路；迟到的接通不得让音路复通
            raise SimError(
                f"腿 {leg_id} 已断开，无法接通"
                + ("（所属预付费接待额度已耗尽）"
                   if await self.prepaid.leg_reception_exhausted_locked(leg_id)
                   else ""))
        ts = now()
        await self.store.conn.execute(
            "UPDATE legs SET state='ACTIVE', updated_at=? WHERE leg_id=?",
            (ts, leg_id),
        )
        await self.store.conn.commit()
        await self._enqueue_event_locked(
            "leg.answered", leg_id, {"leg_type": leg["leg_type"]}
        )
        await self.prepaid.recompute_legs_locked([leg_id], ts)
        return await self._get_leg_locked(leg_id)

    async def _disconnect_leg_locked(self, leg_id: str) -> dict[str, Any]:
        """模拟挂机/掉线；会先把该腿从所有现存桥接中摘除。"""
        leg = await self._get_leg_or_404_locked(leg_id)
        conn = self.store.conn
        if leg["state"] != "DISCONNECTED":
            ts = now()
            await conn.execute(
                "UPDATE legs SET state='DISCONNECTED', updated_at=? WHERE leg_id=?",
                (ts, leg_id),
            )
            await self._remove_leg_from_bridges_locked(leg_id)
            await conn.commit()
            await self._enqueue_event_locked(
                "leg.disconnected", leg_id, {"leg_type": leg["leg_type"]}
            )
            await self.prepaid.recompute_legs_locked([leg_id], ts)
        return await self._get_leg_locked(leg_id)

    async def _reject_leg_locked(self, leg_id: str) -> dict[str, Any]:
        """明确拒接：仅响铃中的腿可拒接，事件类型为 leg.rejected。"""
        leg = await self._get_leg_or_404_locked(leg_id)
        if leg["state"] == "DISCONNECTED":
            return await self._get_leg_locked(leg_id)  # 幂等
        if leg["state"] != "RINGING":
            raise SimError(f"腿 {leg_id} 状态为 {leg['state']}，无法拒接（仅响铃中可拒接）")
        conn = self.store.conn
        ts = now()
        await conn.execute(
            "UPDATE legs SET state='DISCONNECTED', updated_at=? WHERE leg_id=?",
            (ts, leg_id),
        )
        await self._remove_leg_from_bridges_locked(leg_id)
        await conn.commit()
        await self._enqueue_event_locked(
            "leg.rejected", leg_id, {"leg_type": leg["leg_type"]}
        )
        await self.prepaid.recompute_legs_locked([leg_id], ts)
        return await self._get_leg_locked(leg_id)

    async def _remove_leg_from_bridges_locked(self, leg_id: str) -> None:
        """把一条腿从所有现存桥接中摘除，并清理空桥（调用时已持锁）。"""
        conn = self.store.conn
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

    async def _bridge_legs_locked(
        self, bridge_id: str, leg_ids: list[str]
    ) -> dict[str, Any]:
        conn = self.store.conn
        # 已耗尽/已结算的预付费接待：迟到的建桥不得让音路复通
        if await self.prepaid.blocked_legs_locked(leg_ids):
            raise SimError(
                f"腿 {sorted(leg_ids)} 所属预付费接待额度已耗尽或已结算，"
                "拒绝建立音路")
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
        await self.prepaid.recompute_legs_locked(leg_ids, ts)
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
        members = [r["leg_id"] async for r in await conn.execute(
            "SELECT leg_id FROM bridge_members WHERE bridge_id=?",
            (bridge_id,))]
        ts = now()
        await conn.execute(
            "UPDATE bridges SET state='REMOVED', updated_at=? WHERE bridge_id=?",
            (ts, bridge_id),
        )
        await conn.execute(
            "DELETE FROM bridge_members WHERE bridge_id=?", (bridge_id,)
        )
        await conn.commit()
        await self.prepaid.recompute_legs_locked(members, ts)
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
    # 媒体片段持锁实现
    # ================================================================
    async def _receive_fragment_locked(
        self, reception_id: str, seq: int, leg_id: str, text: str
    ) -> tuple[dict[str, Any], bool]:
        conn = self.store.conn
        row = await (
            await conn.execute(
                "SELECT * FROM media_fragments WHERE reception_id=? AND seq=?",
                (reception_id, seq),
            )
        ).fetchone()
        if row is not None:
            first = dict(row)
            if first["text"] != text or first["leg_id"] != leg_id:
                # 不同内容（或不同说话腿）复用同一编号：拒绝，绝不覆盖首条
                raise FragmentConflict(
                    f"片段编号 {seq} 已用于接待 {reception_id} 的另一条内容，"
                    "同一片段编号不允许复用"
                )
            first["eligible"] = bool(first["eligible"])
            first["evidence"] = json.loads(first["evidence"])
            return first, True

        if not leg_id.startswith(f"leg-{reception_id}-"):
            raise SimError(
                f"说话腿 {leg_id} 不属于接待 {reception_id}，无法挂接该片段"
            )
        leg_row = await (
            await self.store.conn.execute(
                "SELECT * FROM legs WHERE leg_id=?", (leg_id,))
        ).fetchone()
        if leg_row is None:
            raise SimError(f"说话腿 {leg_id} 不存在")
        ts = now()
        # 预付费接待在额度耗尽时先落实切断，再判定片段资格。
        # 耗尽后不再允许形成合格质检片段（音路已被停止）。
        await self.prepaid.recompute_legs_locked([leg_id], ts)
        eligible, reason, evidence = await self._evaluate_audio_path_locked(
            leg_id, ts)
        if await self.prepaid.leg_reception_exhausted_locked(leg_id):
            eligible, reason = False, "prepaid_exhausted"
        event_id = f"evt-frag-{uuid.uuid4().hex[:12]}"
        await conn.execute(
            "INSERT INTO media_fragments(reception_id,seq,leg_id,text,"
            "received_at,eligible,reason,evidence,event_id)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (reception_id, seq, leg_id, text, ts,
             1 if eligible else 0, reason,
             json.dumps(evidence, sort_keys=True), event_id),
        )
        await conn.commit()
        # 回报事件：携带接收时刻证据与资格结论，由控制器按接收顺序消费
        await self._enqueue_fragment_event_locked(
            event_id, reception_id, seq, leg_id, text, ts,
            eligible, reason, evidence)
        record = await (
            await conn.execute(
                "SELECT * FROM media_fragments WHERE reception_id=? AND seq=?",
                (reception_id, seq),
            )
        ).fetchone()
        out = dict(record)
        out["eligible"] = bool(out["eligible"])
        out["evidence"] = json.loads(out["evidence"])
        return out, False

    async def _evaluate_audio_path_locked(
        self, leg_id: str, ts: float
    ) -> tuple[bool, str, dict[str, Any]]:
        """按当前（即片段接收当时）真实拓扑判定资格。

        合格条件（全部满足）：
        1. 说话腿存在且 ACTIVE（在线）；
        2. 说话腿恰好在一座 ESTABLISHED 桥里——同时在多座桥视为音路不明确；
        3. 该桥恰好只有两条成员腿，另一条是来电腿，且两条腿都在线；
        4. 两条腿都不在任何其它桥里（音路唯一、只含这两条腿）。
        """
        conn = self.store.conn
        leg_row = await (
            await conn.execute("SELECT * FROM legs WHERE leg_id=?", (leg_id,))
        ).fetchone()
        member_rows = await conn.execute(
            "SELECT b.bridge_id, b.state, m.leg_id FROM bridge_members m"
            " JOIN bridges b ON b.bridge_id = m.bridge_id"
            " WHERE m.leg_id=? ORDER BY b.bridge_id", (leg_id,))
        memberships = [dict(r) async for r in member_rows]
        active_memberships = [m for m in memberships
                              if m["state"] == "ESTABLISHED"]

        def evidence(extra: dict[str, Any]) -> dict[str, Any]:
            return {
                "at": ts,
                "speaking_leg": leg_id,
                "leg_state": leg_row["state"] if leg_row else None,
                "established_bridges_of_speaker": sorted(
                    {m["bridge_id"] for m in active_memberships}),
                **extra,
            }

        if leg_row is None:
            return False, "speaking_leg_unknown", evidence({})
        if leg_row["state"] != "ACTIVE":
            return False, f"speaking_leg_{leg_row['state'].lower()}", evidence({})
        if len(active_memberships) == 0:
            return False, "speaking_leg_not_bridged", evidence({})
        if len(active_memberships) > 1:
            # 说话腿同时在多座桥：音路不明确
            return False, "speaking_leg_in_multiple_bridges", evidence({})

        bridge_id = active_memberships[0]["bridge_id"]
        member_rows = await conn.execute(
            "SELECT l.leg_id, l.leg_type, l.state FROM bridge_members m"
            " JOIN legs l ON l.leg_id = m.leg_id"
            " WHERE m.bridge_id=? ORDER BY l.leg_id", (bridge_id,))
        members = [dict(r) async for r in member_rows]
        other_legs = [m for m in members if m["leg_id"] != leg_id]
        ev = evidence({"bridge_id": bridge_id,
                       "bridge_members": [m["leg_id"] for m in members]})

        if len(members) != 2 or len(other_legs) != 1:
            return False, "bridge_not_exactly_two_legs", ev
        other = other_legs[0]
        # 两人桥：一条来电腿 + 一条顾问腿，谁在说话都可以
        pair_types = {leg_row["leg_type"], other["leg_type"]}
        if pair_types != {"caller", "consultant"}:
            return False, "bridge_not_caller_consultant_pair", ev
        if leg_row["state"] != "ACTIVE" or other["state"] != "ACTIVE":
            return False, "leg_not_active", ev
        # 任意一条腿同时还在别的 ESTABLISHED 桥里 -> 音路不明确
        for lid in (leg_id, other["leg_id"]):
            rows = await conn.execute(
                "SELECT COUNT(*) c FROM bridge_members m JOIN bridges b"
                " ON b.bridge_id=m.bridge_id WHERE m.leg_id=?"
                " AND b.state='ESTABLISHED'", (lid,))
            count = (await rows.fetchone())["c"]
            if count != 1:
                return False, "leg_in_another_bridge", ev
        return True, "ok", ev

    async def _enqueue_fragment_event_locked(
        self, event_id: str, reception_id: str, seq: int, leg_id: str,
        text: str, received_at: float, eligible: bool, reason: str,
        evidence: dict[str, Any],
    ) -> None:
        """调用时已持锁。按 event_faults['media.fragment'] 决定投递方式，
        与腿事件共用同一套故障注入（normal/duplicate/drop/delay）。"""
        cfg = await self.store.get_config()
        fault = (cfg.get("event_faults") or {}).get(
            "media.fragment", "normal")
        ts = now()
        run_after = ts + cfg["event_delay_seconds"] if fault == "delay" else ts
        data = {
            "reception_id": reception_id,
            "seq": seq,
            "leg_id": leg_id,
            "text": text,
            "received_at": received_at,
            "eligible": eligible,
            "reason": reason,
            "evidence": evidence,
        }
        await self.store.conn.execute(
            "INSERT INTO events(event_id,event_type,leg_id,data,status,"
            "attempts,run_after,created_at) VALUES(?,?,?,?,?,?,?,?)",
            (event_id, "media.fragment", leg_id, json.dumps(data), "QUEUED",
             0, run_after, ts),
        )
        if fault == "duplicate":
            dup_id = f"evt-frag-{uuid.uuid4().hex[:12]}"
            await self.store.conn.execute(
                "INSERT INTO events(event_id,event_type,leg_id,data,status,"
                "attempts,run_after,created_at) VALUES(?,?,?,?,?,?,?,?)",
                (dup_id, "media.fragment", leg_id, json.dumps(data), "QUEUED",
                 0, ts, ts),
            )
        elif fault == "drop":
            await self.store.conn.execute(
                "UPDATE events SET status='SKIPPED' WHERE event_id=?",
                (event_id,),
            )
        await self.store.conn.commit()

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

    async def record_explicit_failure(
        self, command_id: str, command_type: str, params: dict[str, Any]
    ) -> dict[str, Any]:
        """fail 模式：命令只落 FAILED 台账，不产生任何电话副作用；
        同号重放返回原 FAILED 记录，天然幂等。"""
        async with self.lock:
            existing = await self._get_command_locked(command_id)
            if existing is not None:
                return existing
            ts = now()
            error = f"注入的明确失败：命令 {command_type} 被故障配置拒绝执行"
            await self.store.conn.execute(
                "INSERT INTO commands(command_id,command_type,params,status,"
                "result,error,run_after,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (command_id, command_type, json.dumps(params, sort_keys=True),
                 "FAILED", None, error, 0.0, ts, ts),
            )
            await self.store.conn.commit()
            return await self._get_command_locked(command_id)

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
            if command_type == "reject_leg":
                leg = await self._reject_leg_locked(params["leg_id"])
                return {"leg": leg}, None
            if command_type == "bridge_legs":
                bridge = await self._bridge_legs_locked(
                    params["bridge_id"], params["leg_ids"])
                return {"bridge": bridge}, None
            if command_type == "unbridge":
                bridge = await self._unbridge_locked(params["bridge_id"])
                return {"bridge": bridge}, None
            if command_type == "prepaid_register_leg":
                await self.prepaid.add_leg_locked(
                    params["reception_id"], params["leg_id"],
                    params["role"], params.get("consultant_id"))
                return {"registered": True}, None
            if command_type == "prepaid_open":
                await self.prepaid.ensure_open_locked(
                    params["reception_id"], params["account_id"],
                    params["request_id"], params["limit_ms"])
                return {"opened": True}, None
            if command_type == "prepaid_close":
                settlement = await self.prepaid.close_locked(
                    params["reception_id"])
                return {"settlement": settlement}, None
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
        # 事件产生即是一个计费边界：先把截至此刻的用量计入相应预付费接待，
        # 再按真实拓扑决定下一段是否继续计费。已耗尽则不再投递该腿事件。
        await self.prepaid.recompute_legs_locked([leg_id], ts)
        if event_type != "leg.disconnected" and leg_id and \
                await self.prepaid.leg_reception_exhausted_locked(leg_id):
            return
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
                await self._tick_prepaid()
            except asyncio.CancelledError:
                raise
            except Exception:  # worker 永不因单次异常退出
                pass
            await asyncio.sleep(0.2)

    async def _tick_prepaid(self) -> None:
        """周期累计计费用量；用尽时自行切断音路（不依赖控制器）。"""
        async with self.lock:
            await self.prepaid.tick_all_locked()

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

    async def _deliver_event(self, url: str, payload: dict[str, Any]) -> bool:
        """把事件 POST 到控制器 webhook。

        测试中 event_transport 是进程内 ASGI transport（无真实端口）；
        真实服务里为 None，走默认网络传输。任何传输/非 2xx 都视为投递失败，
        由调用方把事件留待下个周期重试，绝不丢失。
        """
        try:
            if self.event_transport is not None:
                async with httpx.AsyncClient(
                    transport=self.event_transport
                ) as client:
                    resp = await client.post(url, json=payload)
            else:
                async with httpx.AsyncClient(timeout=8.0) as client:
                    resp = await client.post(url, json=payload)
        except httpx.HTTPError:
            return False
        return resp.status_code == 200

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
