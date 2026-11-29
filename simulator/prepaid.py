"""模拟器侧预付费计费引擎。

设计要点
========
* 计费完全在模拟器内按**真实音路生效的时刻**与墙上时钟累计毫秒，
  不依赖控制器在线、不依赖媒体片段、也不依赖控制器收到回报的时间。
* 计费音路成立的条件与质检资格一致：来电腿和本次接待的一条顾问腿
  均 ACTIVE，且同处一座只含这两条腿的桥，两条腿都不在任何其它桥里。
  因此暖转接响铃（原接待桥仍在）继续计费；来电等待、顾问私聊、
  音路不明确时自动暂停；恢复原接待或交接成功后继续用同一预留上限。
* 额度用尽时模拟器**自行**切断该接待的音路并记下精确耗尽时刻；
  此后迟到的建桥命令一律拒绝，音路不会复通。
* 重启时以停机前最后确认的计费音路状态（billing_active）为准计入
  停机期间，最多累计到耗尽时刻；停机前处于暂停则继续暂停。
* 结算幂等：同一接待反复关闭都返回首次结算的用量。
"""
from __future__ import annotations

import time
from typing import Any, Iterable

ACTIVE, EXHAUSTED, FINALIZED = "ACTIVE", "EXHAUSTED", "FINALIZED"
ABSENT = "absent"


def now() -> float:
    return time.time()


class PrepaidError(Exception):
    """预付费登记参数错误（由命令层转成明确失败）。"""


class PrepaidEngine:
    """所有方法都假定调用方已持有 SimService.lock。"""

    def __init__(self, store: Any, sim: Any):
        self.store = store
        self.sim = sim

    # ================================================================
    # 登记与腿身份
    # ================================================================
    async def ensure_open_locked(
        self, reception_id: str, account_id: str, request_id: str,
        limit_ms: int, ts: float | None = None,
    ) -> dict[str, Any]:
        if not isinstance(limit_ms, int) or isinstance(limit_ms, bool) \
                or limit_ms <= 0:
            raise PrepaidError("预留上限必须为正整数毫秒")
        if not reception_id or not account_id or not request_id:
            raise PrepaidError("预付费登记缺少接待号/账户/请求号")
        ts = now() if ts is None else ts
        row = await self._row_locked(reception_id)
        if row is None:
            await self.store.conn.execute(
                "INSERT INTO prepaid_receptions(reception_id,account_id,"
                "request_id,limit_ms,used_ms,state,billing_active,last_tick,"
                "exhausted_at,closed_at,created_at,updated_at)"
                " VALUES(?,?,?,?,0,'ACTIVE',0,?,NULL,NULL,?,?)",
                (reception_id, account_id, request_id, limit_ms, ts, ts, ts),
            )
            await self.store.conn.commit()
            row = await self._row_locked(reception_id)
        else:
            if (row["account_id"] != account_id
                    or row["request_id"] != request_id
                    or int(row["limit_ms"]) != limit_ms):
                raise PrepaidError(
                    f"预付费接待 {reception_id} 登记信息不一致，拒绝覆盖")
        return row

    async def add_leg_locked(
        self, reception_id: str, leg_id: str, role: str,
        consultant_id: str | None = None,
    ) -> None:
        """登记属于本次接待的腿。登记与打开解耦：即使 open 命令仍在途，
        腿身份也可以先落库，待接待真正打开后立即参与判定。"""
        if not reception_id or not leg_id:
            raise PrepaidError("腿登记缺少接待号/腿号")
        await self.store.conn.execute(
            "INSERT OR IGNORE INTO prepaid_legs(reception_id,leg_id,role,"
            "consultant_id) VALUES(?,?,?,?)",
            (reception_id, leg_id, role, consultant_id),
        )
        await self.store.conn.commit()

    # ================================================================
    # 结算
    # ================================================================
    async def close_locked(
        self, reception_id: str, ts: float | None = None
    ) -> dict[str, Any]:
        ts = now() if ts is None else ts
        row = await self._row_locked(reception_id)
        if row is None:
            return {"reception_id": reception_id, "state": ABSENT,
                    "used_ms": 0, "limit_ms": 0, "remaining_ms": 0}
        if row["state"] == FINALIZED:
            return self._view(row)
        # 先把截至此刻的计费用量结清；音频仍在则停在结算时刻
        await self._tick_locked(row, ts)
        row = await self._row_locked(reception_id)
        if row["state"] == EXHAUSTED:
            await self._cut_locked(reception_id, ts)
        await self.store.conn.execute(
            "UPDATE prepaid_receptions SET state='FINALIZED', billing_active=0,"
            " last_tick=?, closed_at=?, updated_at=? WHERE reception_id=?",
            (ts, ts, ts, reception_id),
        )
        await self.store.conn.commit()
        return self._view(await self._row_locked(reception_id))

    # ================================================================
    # 查询
    # ================================================================
    async def status_locked(self, reception_id: str) -> dict[str, Any] | None:
        row = await self._row_locked(reception_id)
        return None if row is None else self._view(row)

    async def list_locked(self) -> list[dict[str, Any]]:
        rows = await self.store.conn.execute(
            "SELECT * FROM prepaid_receptions ORDER BY created_at")
        return [self._view(dict(r)) async for r in rows]

    # ================================================================
    # 音路变化 -> 重新判定计费状态
    # ================================================================
    async def recompute_legs_locked(
        self, leg_ids: Iterable[str], ts: float | None = None
    ) -> None:
        leg_ids = [lid for lid in leg_ids if lid]
        if not leg_ids:
            return
        ts = now() if ts is None else ts
        placeholders = ",".join("?" for _ in leg_ids)
        rows = await self.store.conn.execute(
            f"SELECT DISTINCT reception_id FROM prepaid_legs"
            f" WHERE leg_id IN ({placeholders})", leg_ids)
        for r in [dict(x) async for x in rows]:
            await self._recompute_one_locked(r["reception_id"], ts)

    async def _recompute_one_locked(self, reception_id: str, ts: float) -> None:
        row = await self._row_locked(reception_id)
        if row is None or row["state"] != ACTIVE:
            return
        exhausted = await self._tick_locked(row, ts)
        if exhausted:
            await self._cut_locked(reception_id, ts)
            return
        qualified = await self.qualified_locked(reception_id)
        await self.store.conn.execute(
            "UPDATE prepaid_receptions SET billing_active=?, last_tick=?,"
            " updated_at=? WHERE reception_id=?",
            (1 if qualified else 0, ts, ts, reception_id),
        )
        await self.store.conn.commit()

    async def qualified_locked(self, reception_id: str) -> bool:
        """来电腿 + 本次接待的一条顾问腿，唯一两人桥，两腿都 ACTIVE。"""
        leg_rows = await self.store.conn.execute(
            "SELECT leg_id, role FROM prepaid_legs WHERE reception_id=?",
            (reception_id,))
        legs = [dict(r) async for r in leg_rows]
        callers = [x["leg_id"] for x in legs if x["role"] == "caller"]
        consultants = {x["leg_id"] for x in legs if x["role"] == "consultant"}
        if not callers or not consultants:
            return False
        for caller in callers:
            bridge_id = await self._sole_bridge_locked(caller)
            if bridge_id is None:
                continue
            members = await self._members_locked(bridge_id)
            if len(members) != 2 or caller not in members:
                continue
            other = next((m for m in members if m != caller), None)
            if other not in consultants:
                continue
            if await self._leg_state_locked(caller) != "ACTIVE":
                continue
            if await self._leg_state_locked(other) != "ACTIVE":
                continue
            # 两条腿都只能在这一座桥里（音路唯一）
            if await self._bridge_count_locked(caller) != 1:
                continue
            if await self._bridge_count_locked(other) != 1:
                continue
            return True
        return False

    # ================================================================
    # 累计与耗尽
    # ================================================================
    async def _tick_locked(self, row: dict[str, Any], ts: float) -> bool:
        """把截至 ts 的计费时长计入；返回本次是否刚刚耗尽。"""
        if row["state"] != ACTIVE or not row["billing_active"]:
            return False
        last = float(row["last_tick"])
        limit = int(row["limit_ms"])
        used = int(row["used_ms"])
        remaining = limit - used
        delta_ms = int((ts - last) * 1000)
        if remaining <= 0:
            # 已无剩余：无论时间是否前移，都按耗尽处理
            exhausted_at = last
        elif ts <= last or delta_ms <= 0:
            return False
        elif delta_ms >= remaining:
            exhausted_at = last + remaining / 1000.0
        else:
            used += delta_ms
            new_last = last + delta_ms / 1000.0
            await self.store.conn.execute(
                "UPDATE prepaid_receptions SET used_ms=?, last_tick=?,"
                " updated_at=? WHERE reception_id=?",
                (used, new_last, ts, row["reception_id"]),
            )
            await self.store.conn.commit()
            row["used_ms"] = used
            row["last_tick"] = new_last
            return False
        # 额度用尽：精确记下耗尽时刻，计费停止
        await self.store.conn.execute(
            "UPDATE prepaid_receptions SET state='EXHAUSTED', used_ms=?,"
            " billing_active=0, last_tick=?, exhausted_at=?, updated_at=?"
            " WHERE reception_id=?",
            (limit, exhausted_at, exhausted_at, ts, row["reception_id"]),
        )
        await self.store.conn.commit()
        row.update({"state": EXHAUSTED, "used_ms": limit,
                    "billing_active": 0, "last_tick": exhausted_at,
                    "exhausted_at": exhausted_at})
        return True

    async def _cut_locked(self, reception_id: str, ts: float) -> None:
        """切断该接待的音路：拆掉所有含其登记腿的现存桥。
        控制器即使联系不到，模拟器也必须自行停止计费音路。"""
        leg_ids = await self._leg_ids_locked(reception_id)
        if not leg_ids:
            return
        placeholders = ",".join("?" for _ in leg_ids)
        rows = await self.store.conn.execute(
            f"SELECT DISTINCT b.bridge_id FROM bridges b"
            f" JOIN bridge_members m ON m.bridge_id=b.bridge_id"
            f" WHERE b.state='ESTABLISHED' AND m.leg_id IN ({placeholders})",
            leg_ids)
        for r in [dict(x) async for x in rows]:
            await self.sim._unbridge_locked(r["bridge_id"])
        await self.store.conn.execute(
            "UPDATE prepaid_receptions SET billing_active=0, last_tick=?,"
            " updated_at=? WHERE reception_id=?",
            (ts, ts, reception_id),
        )
        await self.store.conn.commit()

    # ================================================================
    # 后台周期 / 重启恢复
    # ================================================================
    async def tick_all_locked(self, ts: float | None = None) -> None:
        ts = now() if ts is None else ts
        rows = await self.store.conn.execute(
            "SELECT * FROM prepaid_receptions WHERE state='ACTIVE'")
        for row in [dict(r) async for r in rows]:
            exhausted = await self._tick_locked(row, ts)
            if exhausted:
                await self._cut_locked(row["reception_id"], ts)

    async def recover_locked(self) -> None:
        """模拟器重启后的恢复。

        * 停机前计费音路成立（billing_active=1）：按停机前最后确认的
          音路计入停机期间，最多累计到耗尽时刻；
        * 停机前处于暂停（billing_active=0）：继续暂停，不补计停机时长；
        * 任何已耗尽却未完成切断的记录，在重新接受电话/媒体操作前落实切断。
        """
        ts = now()
        rows = await self.store.conn.execute(
            "SELECT * FROM prepaid_receptions WHERE state IN ('ACTIVE','EXHAUSTED')")
        for row in [dict(r) async for r in rows]:
            if row["state"] == EXHAUSTED:
                await self._cut_locked(row["reception_id"], ts)
                continue
            if row["billing_active"]:
                exhausted = await self._tick_locked(row, ts)
                if exhausted:
                    await self._cut_locked(row["reception_id"], ts)
            else:
                # 暂停态：last_tick 前移但不会累计（billing_active=0）
                await self.store.conn.execute(
                    "UPDATE prepaid_receptions SET last_tick=?, updated_at=?"
                    " WHERE reception_id=?", (ts, ts, row["reception_id"]))
                await self.store.conn.commit()

    # ================================================================
    # 对迟到操作的拦截
    # ================================================================
    async def blocked_legs_locked(self, leg_ids: Iterable[str]) -> bool:
        """这些腿是否属于已耗尽/已结算的预付费接待——是则不允许再建桥。"""
        leg_ids = [lid for lid in leg_ids if lid]
        if not leg_ids:
            return False
        placeholders = ",".join("?" for _ in leg_ids)
        row = await (
            await self.store.conn.execute(
                f"SELECT 1 FROM prepaid_legs l JOIN prepaid_receptions p"
                f" ON p.reception_id=l.reception_id"
                f" WHERE l.leg_id IN ({placeholders})"
                f" AND p.state IN ('EXHAUSTED','FINALIZED') LIMIT 1",
                leg_ids)
        ).fetchone()
        return row is not None

    async def leg_reception_exhausted_locked(
        self, leg_id: str
    ) -> bool:
        row = await (
            await self.store.conn.execute(
                "SELECT 1 FROM prepaid_legs l JOIN prepaid_receptions p"
                " ON p.reception_id=l.reception_id WHERE l.leg_id=?"
                " AND p.state='EXHAUSTED' LIMIT 1", (leg_id,))
        ).fetchone()
        return row is not None

    # ================================================================
    # 内部查询
    # ================================================================
    async def _row_locked(self, reception_id: str) -> dict[str, Any] | None:
        row = await (
            await self.store.conn.execute(
                "SELECT * FROM prepaid_receptions WHERE reception_id=?",
                (reception_id,))
        ).fetchone()
        return dict(row) if row else None

    async def _leg_ids_locked(self, reception_id: str) -> list[str]:
        rows = await self.store.conn.execute(
            "SELECT leg_id FROM prepaid_legs WHERE reception_id=?",
            (reception_id,))
        return [r["leg_id"] async for r in rows]

    async def _sole_bridge_locked(self, leg_id: str) -> str | None:
        rows = await self.store.conn.execute(
            "SELECT b.bridge_id FROM bridge_members m JOIN bridges b"
            " ON b.bridge_id=m.bridge_id WHERE m.leg_id=?"
            " AND b.state='ESTABLISHED'", (leg_id,))
        ids = [r["bridge_id"] async for r in rows]
        return ids[0] if len(ids) == 1 else None

    async def _bridge_count_locked(self, leg_id: str) -> int:
        rows = await self.store.conn.execute(
            "SELECT COUNT(*) c FROM bridge_members m JOIN bridges b"
            " ON b.bridge_id=m.bridge_id WHERE m.leg_id=?"
            " AND b.state='ESTABLISHED'", (leg_id,))
        return (await rows.fetchone())["c"]

    async def _members_locked(self, bridge_id: str) -> list[str]:
        rows = await self.store.conn.execute(
            "SELECT leg_id FROM bridge_members WHERE bridge_id=?",
            (bridge_id,))
        return [r["leg_id"] async for r in rows]

    async def _leg_state_locked(self, leg_id: str) -> str | None:
        row = await (
            await self.store.conn.execute(
                "SELECT state FROM legs WHERE leg_id=?", (leg_id,))
        ).fetchone()
        return row["state"] if row else None

    @staticmethod
    def _view(row: dict[str, Any]) -> dict[str, Any]:
        limit = int(row["limit_ms"])
        used = int(row["used_ms"])
        return {
            "reception_id": row["reception_id"],
            "account_id": row["account_id"],
            "request_id": row["request_id"],
            "limit_ms": limit,
            "used_ms": min(used, limit),
            "remaining_ms": max(limit - used, 0),
            "state": row["state"],
            "billing_active": bool(row["billing_active"]),
            "exhausted_at": row["exhausted_at"],
            "closed_at": row["closed_at"],
            "last_tick": row["last_tick"],
        }
