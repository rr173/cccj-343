"""控制器的 SQLite 持久化层。

与模拟器使用完全独立的数据库文件：控制器存业务状态与自己的命令台账，
模拟器存腿/桥接/事件，两边各自重启互不影响，靠对账重新对齐。
"""
from __future__ import annotations

import json
from typing import Any

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS consultants(
    consultant_id TEXT PRIMARY KEY,
    name          TEXT NOT NULL,
    status        TEXT NOT NULL,              -- FREE / BUSY
    reception_id  TEXT,
    updated_at    REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS receptions(
    id                 TEXT PRIMARY KEY,
    state              TEXT NOT NULL,         -- ACTIVE / ENDED
    stage              TEXT NOT NULL,         -- INIT/DIALING/CONSULT/COMPLETING/
                                               -- RESTORING/TERMINATING/NONE
    caller_phone       TEXT NOT NULL,
    caller_leg_id      TEXT NOT NULL,
    original_leg_id    TEXT NOT NULL,
    successor_leg_id   TEXT,
    primary_bridge_id  TEXT NOT NULL,         -- 当前接待桥（原或新）
    consult_bridge_id  TEXT,
    original_consultant TEXT NOT NULL,
    successor_consultant TEXT,
    end_reason         TEXT,
    created_at         REAL NOT NULL,
    updated_at         REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS command_ledger(
    command_id   TEXT PRIMARY KEY,            -- 确定性幂等键
    reception_id TEXT,
    command_type TEXT NOT NULL,
    params       TEXT NOT NULL,               -- JSON
    status       TEXT NOT NULL,               -- PENDING / SUCCESS / FAILED / UNKNOWN
    detail       TEXT,
    http_status  INTEGER,
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS processed_events(
    event_id     TEXT PRIMARY KEY,
    payload      TEXT NOT NULL,
    received_at  REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS kv(
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
"""


class ControllerStore:
    def __init__(self, path: str):
        self.path = path
        self.conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        self.conn = await aiosqlite.connect(self.path, check_same_thread=False)
        self.conn.row_factory = aiosqlite.Row
        await self.conn.executescript(SCHEMA)
        await self.conn.commit()

    async def close(self) -> None:
        if self.conn is not None:
            await self.conn.close()
            self.conn = None

    # ---------- 顾问 ----------
    async def upsert_consultant(self, consultant_id: str, name: str, now: float) -> None:
        await self.conn.execute(
            "INSERT INTO consultants(consultant_id,name,status,reception_id,updated_at)"
            " VALUES(?,?, 'FREE', NULL, ?) ON CONFLICT(consultant_id) DO NOTHING",
            (consultant_id, name, now),
        )
        await self.conn.commit()

    async def get_consultant(self, consultant_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM consultants WHERE consultant_id=?", (consultant_id,)
            )
        ).fetchone()
        return dict(row) if row else None

    async def list_consultants(self) -> list[dict[str, Any]]:
        rows = await self.conn.execute(
            "SELECT * FROM consultants ORDER BY consultant_id"
        )
        return [dict(r) async for r in rows]

    async def set_consultant(
        self, consultant_id: str, status: str, reception_id: str | None, now: float
    ) -> None:
        await self.conn.execute(
            "UPDATE consultants SET status=?, reception_id=?, updated_at=?"
            " WHERE consultant_id=?",
            (status, reception_id, now, consultant_id),
        )
        await self.conn.commit()

    # ---------- 接待 ----------
    async def create_reception(self, rec: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO receptions(id,state,stage,caller_phone,caller_leg_id,"
            "original_leg_id,successor_leg_id,primary_bridge_id,consult_bridge_id,"
            "original_consultant,successor_consultant,end_reason,created_at,updated_at)"
            " VALUES(:id,:state,:stage,:caller_phone,:caller_leg_id,:original_leg_id,"
            ":successor_leg_id,:primary_bridge_id,:consult_bridge_id,"
            ":original_consultant,:successor_consultant,:end_reason,"
            ":created_at,:updated_at)",
            rec,
        )
        await self.conn.commit()

    async def get_reception(self, reception_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM receptions WHERE id=?", (reception_id,)
            )
        ).fetchone()
        return dict(row) if row else None

    async def list_receptions(self) -> list[dict[str, Any]]:
        rows = await self.conn.execute(
            "SELECT * FROM receptions ORDER BY created_at"
        )
        return [dict(r) async for r in rows]

    async def update_reception(
        self, reception_id: str, fields: dict[str, Any], now: float
    ) -> None:
        fields = {**fields, "updated_at": now}
        sets = ", ".join(f"{k}=:{k}" for k in fields)
        fields["id"] = reception_id
        await self.conn.execute(
            f"UPDATE receptions SET {sets} WHERE id=:id", fields
        )
        await self.conn.commit()

    # ---------- 命令台账 ----------
    async def get_ledger_entry(self, command_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM command_ledger WHERE command_id=?", (command_id,)
            )
        ).fetchone()
        return dict(row) if row else None

    async def add_ledger_entry(self, entry: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO command_ledger(command_id,reception_id,"
            "command_type,params,status,detail,http_status,created_at,updated_at)"
            " VALUES(:command_id,:reception_id,:command_type,:params,:status,"
            ":detail,:http_status,:created_at,:updated_at)",
            entry,
        )
        await self.conn.commit()

    async def update_ledger_entry(
        self, command_id: str, fields: dict[str, Any], now: float
    ) -> None:
        fields = {**fields, "updated_at": now}
        sets = ", ".join(f"{k}=:{k}" for k in fields)
        fields["command_id"] = command_id
        await self.conn.execute(
            f"UPDATE command_ledger SET {sets} WHERE command_id=:command_id", fields
        )
        await self.conn.commit()

    async def list_ledger(self, reception_id: str | None = None) -> list[dict[str, Any]]:
        if reception_id:
            rows = await self.conn.execute(
                "SELECT * FROM command_ledger WHERE reception_id=? ORDER BY created_at",
                (reception_id,),
            )
        else:
            rows = await self.conn.execute(
                "SELECT * FROM command_ledger ORDER BY created_at"
            )
        out = []
        for r in [dict(x) async for x in rows]:
            r["params"] = json.loads(r["params"])
            out.append(r)
        return out

    async def pending_command_ids(self) -> list[str]:
        rows = await self.conn.execute(
            "SELECT command_id FROM command_ledger WHERE status IN ('PENDING','UNKNOWN')"
        )
        return [r["command_id"] async for r in rows]

    # ---------- 事件去重 ----------
    async def event_seen(self, event_id: str) -> bool:
        row = await (
            await self.conn.execute(
                "SELECT 1 FROM processed_events WHERE event_id=?", (event_id,)
            )
        ).fetchone()
        return row is not None

    async def mark_event(self, event_id: str, payload: dict[str, Any], now: float) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO processed_events(event_id,payload,received_at)"
            " VALUES(?,?,?)",
            (event_id, json.dumps(payload, sort_keys=True), now),
        )
        await self.conn.commit()

    async def kv_get(self, k: str) -> str | None:
        row = await (
            await self.conn.execute("SELECT v FROM kv WHERE k=?", (k,))
        ).fetchone()
        return row["v"] if row else None

    async def kv_set(self, k: str, v: str) -> None:
        await self.conn.execute(
            "INSERT INTO kv(k,v) VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (k, v),
        )
        await self.conn.commit()
