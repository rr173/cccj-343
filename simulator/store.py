"""模拟器的 SQLite 持久化层。"""
from __future__ import annotations

import json
from typing import Any

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS legs(
    leg_id     TEXT PRIMARY KEY,
    leg_type   TEXT NOT NULL,              -- caller / consultant
    state      TEXT NOT NULL,              -- RINGING / ACTIVE / DISCONNECTED
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS bridges(
    bridge_id  TEXT PRIMARY KEY,
    state      TEXT NOT NULL,              -- ESTABLISHED / REMOVED
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS bridge_members(
    bridge_id TEXT NOT NULL,
    leg_id    TEXT NOT NULL,
    PRIMARY KEY (bridge_id, leg_id)
);
CREATE TABLE IF NOT EXISTS commands(
    command_id   TEXT PRIMARY KEY,         -- 客户端提供的幂等命令号
    command_type TEXT NOT NULL,
    params       TEXT NOT NULL,            -- JSON
    status       TEXT NOT NULL,            -- PENDING / SUCCESS / FAILED
    result       TEXT,                     -- JSON, 可空
    error        TEXT,
    run_after    REAL NOT NULL,            -- drop 命令延迟执行时间戳，0 表示立即
    created_at   REAL NOT NULL,
    updated_at   REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS events(
    event_id     TEXT NOT NULL UNIQUE,
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type   TEXT NOT NULL,            -- leg.answered / leg.disconnected /
                                           -- media.fragment
    leg_id       TEXT NOT NULL,
    data         TEXT NOT NULL,            -- JSON
    status       TEXT NOT NULL,            -- QUEUED / DELIVERED / SKIPPED / FAILED
    attempts     INTEGER NOT NULL DEFAULT 0,
    run_after    REAL NOT NULL,
    created_at   REAL NOT NULL,
    delivered_at REAL
);
CREATE TABLE IF NOT EXISTS media_fragments(
    reception_id  TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    leg_id        TEXT NOT NULL,           -- 说话腿（接收片段时归属该接待）
    text          TEXT NOT NULL,           -- 短文本片段（代替音频）
    received_at   REAL NOT NULL,           -- 模拟器接收时刻：判定音路的唯一时点
    eligible      INTEGER NOT NULL,        -- 按接收当时真实音路给出的资格结论
    reason        TEXT NOT NULL,
    evidence      TEXT NOT NULL,           -- 接收当时的音路快照证据（JSON）
    event_id      TEXT,                    -- 投递给控制器的 media.fragment 事件号
    PRIMARY KEY (reception_id, seq)
);
CREATE TABLE IF NOT EXISTS kv(
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
-- 预付费接待：模拟器侧独立维护的计费账本。
-- 控制器在受理时登记接待编号与预留上限；此后计费完全按模拟器自己的
-- 真实音路拓扑与墙上时钟累计，不依赖控制器在线，也不依赖媒体片段。
CREATE TABLE IF NOT EXISTS prepaid_receptions(
    reception_id   TEXT PRIMARY KEY,
    account_id     TEXT NOT NULL,
    request_id     TEXT NOT NULL,
    limit_ms       INTEGER NOT NULL,       -- 本次预留上限（正整数毫秒）
    used_ms        INTEGER NOT NULL DEFAULT 0,
    state          TEXT NOT NULL,          -- ACTIVE / EXHAUSTED / FINALIZED
    billing_active INTEGER NOT NULL DEFAULT 0,  -- 当前是否处于计费音路
    last_tick      REAL NOT NULL,          -- 上一个计费边界时刻
    exhausted_at   REAL,                   -- 额度用尽的精确时刻
    closed_at      REAL,                   -- 控制器结算/关闭时刻
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prepaid_state
    ON prepaid_receptions(state);
-- 预付费接待名下的腿身份：来电腿 / 顾问腿（含暖转接接任腿）。
-- 计费音路与质检资格同规则：来电腿 + 本次接待的一条顾问腿、唯一两人桥。
CREATE TABLE IF NOT EXISTS prepaid_legs(
    reception_id  TEXT NOT NULL,
    leg_id        TEXT NOT NULL,
    role          TEXT NOT NULL,          -- caller / consultant
    consultant_id TEXT,
    PRIMARY KEY (reception_id, leg_id)
);
CREATE INDEX IF NOT EXISTS idx_prepaid_legs_leg
    ON prepaid_legs(leg_id);
"""

DEFAULT_CONFIG: dict[str, Any] = {
    # 事件回报回调地址（通话控制后端的 webhook）
    "callback_url": None,
    # 按命令类型注入故障：normal / drop / fail / delay
    "command_faults": {},
    # delay 模式下的同步响应延迟秒数
    "command_delay_seconds": 1.0,
    # drop 模式下，命令在模拟器内延迟多少秒后真正执行（模拟迟到的命令/回报）；
    # 0 表示永不自动执行，只能靠对账发现它一直 PENDING。
    "auto_resolve_after": 0.0,
    # 按事件类型注入故障：normal / duplicate / drop / delay
    "event_faults": {},
    "event_delay_seconds": 0.5,
}


class Store:
    """对 aiosqlite 连接的薄封装，所有方法都是协程。"""

    def __init__(self, path: str):
        self.path = path
        self.conn: aiosqlite.Connection | None = None

    async def connect(self) -> None:
        self.conn = await aiosqlite.connect(self.path, check_same_thread=False)
        self.conn.row_factory = aiosqlite.Row
        await self.conn.executescript(SCHEMA)
        await self.conn.commit()
        if await self.get_config() is None:
            await self.set_config(DEFAULT_CONFIG)

    async def close(self) -> None:
        if self.conn is not None:
            await self.conn.close()
            self.conn = None

    # ---------- KV / 故障配置 ----------
    async def get_config(self) -> dict[str, Any] | None:
        row = await self.conn.execute("SELECT v FROM kv WHERE k='config'")
        rec = await row.fetchone()
        return json.loads(rec["v"]) if rec else None

    async def set_config(self, cfg: dict[str, Any]) -> dict[str, Any]:
        merged = dict(DEFAULT_CONFIG)
        merged.update(cfg or {})
        await self.conn.execute(
            "INSERT INTO kv(k,v) VALUES('config',?) ON CONFLICT(k) DO UPDATE SET v=excluded.v",
            (json.dumps(merged),),
        )
        await self.conn.commit()
        return merged

    # ---------- 通用 ----------
    async def reset(self) -> None:
        for table in ("media_fragments", "bridge_members", "bridges", "legs",
                      "commands", "events", "kv"):
            await self.conn.execute(f"DELETE FROM {table}")
        await self.conn.commit()
        await self.set_config(DEFAULT_CONFIG)
