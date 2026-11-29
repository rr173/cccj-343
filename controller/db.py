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
-- 接待内每条腿的角色与对应顾问身份（含转接前的原顾问），
-- 用于把片段说话腿稳定地归到来电人或当时的接待顾问。
CREATE TABLE IF NOT EXISTS reception_legs(
    reception_id  TEXT NOT NULL,
    leg_id        TEXT NOT NULL,
    role          TEXT NOT NULL,             -- caller / consultant
    consultant_id TEXT,                       -- role=consultant 时的顾问编号
    created_at    REAL NOT NULL,
    PRIMARY KEY (reception_id, leg_id)
);
-- 录制授权轮次：同一接待至多一轮在录（GRANTED 且未撤回）。
CREATE TABLE IF NOT EXISTS recording_consents(
    consent_id    TEXT PRIMARY KEY,
    reception_id  TEXT NOT NULL,
    state         TEXT NOT NULL,             -- GRANTED / WITHDRAWN
    granted_at    REAL NOT NULL,
    withdrawn_at  REAL,
    created_at    REAL NOT NULL,
    updated_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_consents_reception
    ON recording_consents(reception_id, granted_at);
-- 媒体片段台账：以模拟器事件号去重，(接待,片段号) 首次写入不可变。
CREATE TABLE IF NOT EXISTS media_fragments(
    event_id      TEXT PRIMARY KEY,          -- 模拟器 media.fragment 事件号
    reception_id  TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    leg_id        TEXT NOT NULL,
    speaker_role  TEXT NOT NULL,             -- caller / consultant
    consultant_id TEXT,                      -- 说话顾问（role=consultant 时）
    text          TEXT NOT NULL,
    sim_received_at REAL NOT NULL,           -- 模拟器接收时刻（音路判定时点）
    ingested_at   REAL NOT NULL,             -- 控制器入账时刻
    eligible      INTEGER NOT NULL,          -- 模拟器按当时音路给出的结论
    reason        TEXT NOT NULL,
    evidence      TEXT NOT NULL,             -- JSON
    consent_id    TEXT,                      -- 入账时落入的授权轮次（可空）
    UNIQUE (reception_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_fragments_reception
    ON media_fragments(reception_id, sim_received_at);
CREATE TABLE IF NOT EXISTS kv(
    k TEXT PRIMARY KEY,
    v TEXT NOT NULL
);
-- 排队回呼申请。id 即预分配的接待编号：真正接通时用它建立接待，
-- 模拟器腿/桥接 id 全部以该 id 命名，媒体片段的归属规则天然兼容。
CREATE TABLE IF NOT EXISTS callback_requests(
    id              TEXT PRIMARY KEY,
    state           TEXT NOT NULL,          -- QUEUED / DIALING / CONNECTING /
                                            -- CONNECTED / CANCELLED / CLOSED
    caller_phone    TEXT NOT NULL,          -- 回呼号码
    consultant_pool TEXT NOT NULL,          -- JSON 数组：可接待顾问编号集合
    position_seq    INTEGER NOT NULL UNIQUE,-- 排位（受理顺序，最早受理最小）
    consultant_id   TEXT,                   -- 本次拨号选中并占席的顾问
    reception_id    TEXT,                   -- 接通后建立的接待编号（等于 id）
    ring_deadline   REAL,                   -- 响铃超时绝对时刻：一次写入，
                                            -- 重启/重送均不延长
    end_reason      TEXT,
    replayed        INTEGER NOT NULL DEFAULT 0,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_callbacks_state_seq
    ON callback_requests(state, position_seq);
-- 模拟器腿事件信号（拒接/掉线/接听），供回呼收敛在快照之外区分
-- "明确拒接" 与 "物理掉线"；事件丢失时仍有快照兜底判未接通。
CREATE TABLE IF NOT EXISTS callback_signals(
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    leg_id      TEXT NOT NULL,
    signal      TEXT NOT NULL,              -- rejected / disconnected / answered
    event_id    TEXT NOT NULL,
    created_at  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_callback_signals_leg
    ON callback_signals(leg_id, signal);
-- 预付费账户：balance_ms 为「尚未预留」的可用余额，reserved_ms 为
-- 所有未结束接待当前预留之和。充值只增加可用余额，不提高已受理上限。
CREATE TABLE IF NOT EXISTS prepaid_accounts(
    account_id  TEXT PRIMARY KEY,
    balance_ms  INTEGER NOT NULL,             -- 可用（未预留）时长
    reserved_ms INTEGER NOT NULL,             -- 在途预留合计
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL
);
-- 预付费请求幂等表：(账户, 请求号) 唯一。同号同内容返回原结果，
-- 同号不同内容（含充值与发起接待互串）一律冲突。
CREATE TABLE IF NOT EXISTS prepaid_requests(
    account_id   TEXT NOT NULL,
    request_id   TEXT NOT NULL,
    kind         TEXT NOT NULL,               -- topup / reception
    fingerprint  TEXT NOT NULL,               -- 规范化内容指纹
    topup_id     TEXT,
    reception_id TEXT,
    created_at   REAL NOT NULL,
    PRIMARY KEY (account_id, request_id)
);
CREATE TABLE IF NOT EXISTS prepaid_topups(
    topup_id        TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL,
    request_id      TEXT NOT NULL,
    amount_ms       INTEGER NOT NULL,
    balance_after_ms INTEGER NOT NULL,        -- 充值后可用余额
    created_at      REAL NOT NULL
);
-- 每通预付费接待：预留上限固定不变，结算后记录实际用量与退回时长。
CREATE TABLE IF NOT EXISTS prepaid_receptions(
    reception_id    TEXT PRIMARY KEY,
    account_id      TEXT NOT NULL,
    request_id      TEXT NOT NULL,
    caller_phone    TEXT NOT NULL,
    consultant_id   TEXT NOT NULL,
    limit_ms        INTEGER NOT NULL,
    state           TEXT NOT NULL,            -- ACTIVE / ENDED
    settlement_state TEXT NOT NULL,           -- PENDING / SETTLED / HELD
    used_ms         INTEGER,                  -- 结算后的实际用量
    returned_ms     INTEGER,                  -- 结算后退回的时长
    sim_state       TEXT,                     -- 模拟器最后确认的计费状态
    end_reason      TEXT,
    created_at      REAL NOT NULL,
    updated_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prepaid_receptions_state
    ON prepaid_receptions(state, settlement_state);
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

    # ---------- 接待腿/顾问身份历史 ----------
    async def upsert_reception_leg(
        self, reception_id: str, leg_id: str, role: str,
        consultant_id: str | None, now: float,
    ) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO reception_legs(reception_id,leg_id,role,"
            "consultant_id,created_at) VALUES(?,?,?,?,?)",
            (reception_id, leg_id, role, consultant_id, now),
        )
        await self.conn.commit()

    async def get_reception_leg(
        self, reception_id: str, leg_id: str
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM reception_legs WHERE reception_id=? AND leg_id=?",
                (reception_id, leg_id),
            )
        ).fetchone()
        return dict(row) if row else None

    # ---------- 录制授权轮次 ----------
    async def insert_consent(self, consent: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO recording_consents(consent_id,reception_id,state,"
            "granted_at,withdrawn_at,created_at,updated_at)"
            " VALUES(:consent_id,:reception_id,:state,:granted_at,"
            ":withdrawn_at,:created_at,:updated_at)",
            consent,
        )
        await self.conn.commit()

    async def get_consent(self, consent_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM recording_consents WHERE consent_id=?",
                (consent_id,),
            )
        ).fetchone()
        return dict(row) if row else None

    async def active_consent(self, reception_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM recording_consents WHERE reception_id=?"
                " AND state='GRANTED' ORDER BY granted_at DESC LIMIT 1",
                (reception_id,),
            )
        ).fetchone()
        return dict(row) if row else None

    async def list_consents(self, reception_id: str) -> list[dict[str, Any]]:
        rows = await self.conn.execute(
            "SELECT * FROM recording_consents WHERE reception_id=?"
            " ORDER BY granted_at", (reception_id,))
        return [dict(r) async for r in rows]

    async def withdraw_consent(
        self, consent_id: str, now: float
    ) -> None:
        await self.conn.execute(
            "UPDATE recording_consents SET state='WITHDRAWN',"
            " withdrawn_at=?, updated_at=? WHERE consent_id=?",
            (now, now, consent_id),
        )
        await self.conn.commit()

    # ---------- 媒体片段 ----------
    async def get_fragment_by_event(
        self, event_id: str
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM media_fragments WHERE event_id=?", (event_id,)
            )
        ).fetchone()
        return dict(row) if row else None

    async def get_fragment_by_seq(
        self, reception_id: str, seq: int
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM media_fragments WHERE reception_id=? AND seq=?",
                (reception_id, seq),
            )
        ).fetchone()
        return dict(row) if row else None

    async def insert_fragment(self, frag: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO media_fragments(event_id,reception_id,seq,leg_id,"
            "speaker_role,consultant_id,text,sim_received_at,ingested_at,"
            "eligible,reason,evidence,consent_id)"
            " VALUES(:event_id,:reception_id,:seq,:leg_id,:speaker_role,"
            ":consultant_id,:text,:sim_received_at,:ingested_at,:eligible,"
            ":reason,:evidence,:consent_id)",
            frag,
        )
        await self.conn.commit()

    async def list_fragments(self, reception_id: str) -> list[dict[str, Any]]:
        rows = await self.conn.execute(
            "SELECT * FROM media_fragments WHERE reception_id=?"
            " ORDER BY sim_received_at, rowid", (reception_id,))
        out = []
        for r in [dict(x) async for x in rows]:
            r["eligible"] = bool(r["eligible"])
            r["evidence"] = json.loads(r["evidence"])
            out.append(r)
        return out

    async def count_fragments(self, reception_id: str) -> int:
        row = await (
            await self.conn.execute(
                "SELECT COUNT(*) c FROM media_fragments WHERE reception_id=?",
                (reception_id,),
            )
        ).fetchone()
        return row["c"]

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

    # ---------- 排队回呼 ----------
    async def insert_callback(self, cb: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO callback_requests(id,state,caller_phone,consultant_pool,"
            "position_seq,consultant_id,reception_id,ring_deadline,end_reason,"
            "replayed,created_at,updated_at) VALUES(:id,:state,:caller_phone,"
            ":consultant_pool,:position_seq,:consultant_id,:reception_id,"
            ":ring_deadline,:end_reason,:replayed,:created_at,:updated_at)",
            {**cb, "consultant_pool": json.dumps(cb["consultant_pool"])},
        )
        await self.conn.commit()

    async def get_callback(self, callback_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM callback_requests WHERE id=?", (callback_id,)
            )
        ).fetchone()
        if row is None:
            return None
        out = dict(row)
        out["consultant_pool"] = json.loads(out["consultant_pool"])
        out["replayed"] = bool(out["replayed"])
        return out

    async def get_callback_by_phone(self, caller_phone: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM callback_requests WHERE caller_phone=?"
                " ORDER BY position_seq DESC LIMIT 1", (caller_phone,))
        ).fetchone()
        if row is None:
            return None
        out = dict(row)
        out["consultant_pool"] = json.loads(out["consultant_pool"])
        out["replayed"] = bool(out["replayed"])
        return out

    async def list_callbacks(
        self, states: tuple[str, ...] | None = None
    ) -> list[dict[str, Any]]:
        if states:
            placeholders = ",".join("?" for _ in states)
            rows = await self.conn.execute(
                f"SELECT * FROM callback_requests WHERE state IN ({placeholders})"
                " ORDER BY position_seq", states)
        else:
            rows = await self.conn.execute(
                "SELECT * FROM callback_requests ORDER BY position_seq")
        out = []
        for r in [dict(x) async for x in rows]:
            r["consultant_pool"] = json.loads(r["consultant_pool"])
            r["replayed"] = bool(r["replayed"])
            out.append(r)
        return out

    async def update_callback(
        self, callback_id: str, fields: dict[str, Any], now: float
    ) -> None:
        fields = {**fields, "updated_at": now}
        if "consultant_pool" in fields:
            fields["consultant_pool"] = json.dumps(fields["consultant_pool"])
        sets = ", ".join(f"{k}=:{k}" for k in fields)
        fields["id"] = callback_id
        await self.conn.execute(
            f"UPDATE callback_requests SET {sets} WHERE id=:id", fields
        )
        await self.conn.commit()

    async def next_callback_position(self) -> int:
        row = await (
            await self.conn.execute(
                "SELECT COALESCE(MAX(position_seq), 0) + 1 AS next_seq"
                " FROM callback_requests")
        ).fetchone()
        return row["next_seq"]

    # ---------- 回呼电话事件信号 ----------
    async def insert_callback_signal(
        self, leg_id: str, signal: str, event_id: str, now: float
    ) -> None:
        await self.conn.execute(
            "INSERT INTO callback_signals(leg_id,signal,event_id,created_at)"
            " VALUES(?,?,?,?)",
            (leg_id, signal, event_id, now),
        )
        await self.conn.commit()

    async def callback_signal_exists(
        self, leg_id: str, signal: str
    ) -> bool:
        row = await (
            await self.conn.execute(
                "SELECT 1 FROM callback_signals WHERE leg_id=? AND signal=?"
                " LIMIT 1", (leg_id, signal))
        ).fetchone()
        return row is not None

    # ---------- 预付费账户 / 请求幂等 / 接待 ----------
    async def get_prepaid_account(
        self, account_id: str
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM prepaid_accounts WHERE account_id=?",
                (account_id,))
        ).fetchone()
        return dict(row) if row else None

    async def insert_prepaid_account(
        self, account_id: str, now: float
    ) -> None:
        await self.conn.execute(
            "INSERT OR IGNORE INTO prepaid_accounts(account_id,balance_ms,"
            "reserved_ms,created_at,updated_at) VALUES(?,0,0,?,?)",
            (account_id, now, now),
        )
        await self.conn.commit()

    async def credit_prepaid_account(
        self, account_id: str, amount_ms: int, now: float
    ) -> dict[str, Any]:
        """充值：只增加可用余额，不改变任何已受理接待的预留上限。"""
        await self.conn.execute(
            "UPDATE prepaid_accounts SET balance_ms=balance_ms+?, updated_at=?"
            " WHERE account_id=?", (amount_ms, now, account_id))
        await self.conn.commit()
        return await self.get_prepaid_account(account_id)

    async def get_prepaid_request(
        self, account_id: str, request_id: str
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM prepaid_requests WHERE account_id=?"
                " AND request_id=?", (account_id, request_id))
        ).fetchone()
        return dict(row) if row else None

    async def insert_prepaid_request(self, req: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO prepaid_requests(account_id,request_id,kind,"
            "fingerprint,topup_id,reception_id,created_at)"
            " VALUES(:account_id,:request_id,:kind,:fingerprint,:topup_id,"
            ":reception_id,:created_at)", req)
        await self.conn.commit()

    async def insert_prepaid_topup(self, topup: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO prepaid_topups(topup_id,account_id,request_id,"
            "amount_ms,balance_after_ms,created_at)"
            " VALUES(:topup_id,:account_id,:request_id,:amount_ms,"
            ":balance_after_ms,:created_at)", topup)
        await self.conn.commit()

    async def get_prepaid_topup(self, topup_id: str) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM prepaid_topups WHERE topup_id=?", (topup_id,))
        ).fetchone()
        return dict(row) if row else None

    async def insert_prepaid_reception(self, rec: dict[str, Any]) -> None:
        await self.conn.execute(
            "INSERT INTO prepaid_receptions(reception_id,account_id,request_id,"
            "caller_phone,consultant_id,limit_ms,state,settlement_state,"
            "used_ms,returned_ms,sim_state,end_reason,created_at,updated_at)"
            " VALUES(:reception_id,:account_id,:request_id,:caller_phone,"
            ":consultant_id,:limit_ms,:state,:settlement_state,:used_ms,"
            ":returned_ms,:sim_state,:end_reason,:created_at,:updated_at)", rec)
        await self.conn.commit()

    async def get_prepaid_reception(
        self, reception_id: str
    ) -> dict[str, Any] | None:
        row = await (
            await self.conn.execute(
                "SELECT * FROM prepaid_receptions WHERE reception_id=?",
                (reception_id,))
        ).fetchone()
        return dict(row) if row else None

    async def list_prepaid_receptions(
        self, account_id: str | None = None
    ) -> list[dict[str, Any]]:
        if account_id:
            rows = await self.conn.execute(
                "SELECT * FROM prepaid_receptions WHERE account_id=?"
                " ORDER BY created_at", (account_id,))
        else:
            rows = await self.conn.execute(
                "SELECT * FROM prepaid_receptions ORDER BY created_at")
        return [dict(r) async for r in rows]

    async def update_prepaid_reception(
        self, reception_id: str, fields: dict[str, Any], now: float
    ) -> None:
        fields = {**fields, "updated_at": now}
        sets = ", ".join(f"{k}=:{k}" for k in fields)
        fields["reception_id"] = reception_id
        await self.conn.execute(
            f"UPDATE prepaid_receptions SET {sets} WHERE reception_id=:reception_id",
            fields)
        await self.conn.commit()

    async def prepaid_admission(
        self, *, account_id: str, amount_ms: int,
        reception_row: dict[str, Any], prepaid_row: dict[str, Any],
        request_row: dict[str, Any], consultant_id: str,
        legs: list[tuple[str, str, str | None]], now: float,
    ) -> bool:
        """受理事务：预留余额、落主接待/预付费接待/请求幂等/腿身份、
        占席，全部成功或全部不生效。

        预留用条件 UPDATE 完成——只有「当前可用余额 >= 本次上限」才能
        扣减成功；失败时不留任何行、不产生任何电话腿。
        """
        cur = await self.conn.execute(
            "UPDATE prepaid_accounts SET balance_ms=balance_ms-?,"
            " reserved_ms=reserved_ms+?, updated_at=?"
            " WHERE account_id=? AND balance_ms>=?",
            (amount_ms, amount_ms, now, account_id, amount_ms))
        if cur.rowcount != 1:
            await self.conn.rollback()
            return False
        await self.conn.execute(
            "INSERT INTO receptions(id,state,stage,caller_phone,caller_leg_id,"
            "original_leg_id,successor_leg_id,primary_bridge_id,consult_bridge_id,"
            "original_consultant,successor_consultant,end_reason,created_at,updated_at)"
            " VALUES(:id,:state,:stage,:caller_phone,:caller_leg_id,"
            ":original_leg_id,:successor_leg_id,:primary_bridge_id,"
            ":consult_bridge_id,:original_consultant,:successor_consultant,"
            ":end_reason,:created_at,:updated_at)", reception_row)
        await self.conn.execute(
            "INSERT INTO prepaid_receptions(reception_id,account_id,request_id,"
            "caller_phone,consultant_id,limit_ms,state,settlement_state,"
            "used_ms,returned_ms,sim_state,end_reason,created_at,updated_at)"
            " VALUES(:reception_id,:account_id,:request_id,:caller_phone,"
            ":consultant_id,:limit_ms,:state,:settlement_state,:used_ms,"
            ":returned_ms,:sim_state,:end_reason,:created_at,:updated_at)",
            prepaid_row)
        await self.conn.execute(
            "INSERT INTO prepaid_requests(account_id,request_id,kind,"
            "fingerprint,topup_id,reception_id,created_at)"
            " VALUES(:account_id,:request_id,:kind,:fingerprint,:topup_id,"
            ":reception_id,:created_at)", request_row)
        for leg_id, role, consultant in legs:
            await self.conn.execute(
                "INSERT INTO reception_legs(reception_id,leg_id,role,"
                "consultant_id,created_at) VALUES(?,?,?,?,?)",
                (reception_row["id"], leg_id, role, consultant, now))
        await self.conn.execute(
            "UPDATE consultants SET status='BUSY', reception_id=?, updated_at=?"
            " WHERE consultant_id=?", (reception_row["id"], now, consultant_id))
        await self.conn.commit()
        return True

    async def prepaid_abort_admission(
        self, *, reception_id: str, account_id: str, request_id: str,
        reserved_ms: int, consultant_id: str, now: float,
    ) -> None:
        """受理在模拟器登记阶段明确失败：释放预留、删除本接待全部痕迹、
        归还席位。此路径下尚未创建任何电话腿。"""
        await self.conn.execute(
            "UPDATE prepaid_accounts SET balance_ms=balance_ms+?,"
            " reserved_ms=MAX(reserved_ms-?,0), updated_at=?"
            " WHERE account_id=?",
            (reserved_ms, reserved_ms, now, account_id))
        await self.conn.execute(
            "DELETE FROM reception_legs WHERE reception_id=?", (reception_id,))
        await self.conn.execute(
            "DELETE FROM prepaid_receptions WHERE reception_id=?",
            (reception_id,))
        await self.conn.execute(
            "DELETE FROM prepaid_requests WHERE account_id=? AND request_id=?",
            (account_id, request_id))
        await self.conn.execute(
            "DELETE FROM receptions WHERE id=?", (reception_id,))
        await self.conn.execute(
            "UPDATE consultants SET status='FREE', reception_id=NULL,"
            " updated_at=? WHERE consultant_id=? AND reception_id=?",
            (now, consultant_id, reception_id))
        await self.conn.commit()

    async def prepaid_settlement(
        self, *, reception_id: str, account_id: str, reserved_ms: int,
        returned_ms: int, used_ms: int, sim_state: str, end_reason: str,
        now: float,
    ) -> bool:
        """结算事务：条件把 settlement_state 置 SETTLED 并释放预留、
        退回未用时长。返回 False 表示已结算过（绝不重复扣费/退款）。"""
        cur = await self.conn.execute(
            "UPDATE prepaid_receptions SET settlement_state='SETTLED',"
            " used_ms=?, returned_ms=?, sim_state=?, end_reason=?, updated_at=?"
            " WHERE reception_id=? AND settlement_state!='SETTLED'",
            (used_ms, returned_ms, sim_state, end_reason, now, reception_id))
        if cur.rowcount != 1:
            await self.conn.rollback()
            return False
        await self.conn.execute(
            "UPDATE prepaid_accounts SET reserved_ms=MAX(reserved_ms-?,0),"
            " balance_ms=balance_ms+?, updated_at=? WHERE account_id=?",
            (reserved_ms, returned_ms, now, account_id))
        await self.conn.commit()
        return True
