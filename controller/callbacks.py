"""排队回呼状态机。

与暖转接共用同一套设计纪律
==========================
1. **电话快照是唯一事实来源**：只有模拟器确认来电腿与顾问腿都 ACTIVE、
   两人接待桥真实建立（接待音路成立），才创建接待并返回接待编号。
   "命令已发出" 绝不等于 "已经接通"。
2. **所有命令先落台账再发送**，命令号由 (申请号即接待号, 语义标签, 参数)
   确定性派生；响应丢失、回报重复、服务重启都复用同一命令号，模拟器侧
   天然幂等——因此**每份申请最多拨号一次**，重试/重启不产生第二次尝试。
3. **排队不占席，开始拨号前才占席**：回呼与直接受理、暖转接使用同一组
   顾问席位（consultants 表是唯一事实），任何路径占席前都必须确认 FREE。
4. **终态优先 + 席位归属保护**：申请一旦进入终态（CONNECTED/CANCELLED/
   CLOSED），迟到的电话结果只核清台账，不再改变顾问占用；旧尝试的迟到
   结果不能释放该顾问后来占用的席位。

状态机
======
QUEUED ──派发占席──▶ DIALING（两腿建立中，来电腿响铃）
  │                    ├── 明确拒接/掉线/拨号失败/响铃超时 ──▶ CLOSED
  │                    ├── 撤销 ──▶ CANCELING ──▶ CANCELLED
  │                    └── 两腿 ACTIVE ──▶ CONNECTING（建接待桥）
  │                                         ├── 桥确认建立 ──▶ CONNECTED（接待诞生）
  │                                         ├── 任一方掉线/超时 ──▶ CLOSED
  │                                         └── 撤销 ──▶ CANCELING ──▶ CANCELLED
  └── 撤销（排队中直接落 CANCELLED）

派发规则：按受理排位（position_seq）扫描，选择**最早受理且顾问集合中
至少一人空闲**的申请；暂时没有合适顾问的申请保留原排位，不会被跳过
重排，也不会阻塞更靠后但可派发的申请。多位顾问合适时按编号升序选取。
"""
from __future__ import annotations

import asyncio
import json
import os
from typing import Any

from .common import Conflict, NotFound, now
from .db import ControllerStore
from .ids import command_id, reception_id

# 稳定接待阶段（与 service.py 中的阶段常量保持一致；这里直接用字面量，
# 避免与 service 模块产生循环导入）
STAGE_NONE = "NONE"

# 回呼申请状态
QUEUED, DIALING, CONNECTING = "QUEUED", "DIALING", "CONNECTING"
CONNECTED, CANCELLED, CLOSED = "CONNECTED", "CANCELLED", "CLOSED"
CANCELING = "CANCELING"
TERMINAL_STATES = {CONNECTED, CANCELLED, CLOSED}
# 对外分组（排队 / 回呼中 / 已接通 / 未接通）
VIEW_GROUPS = {
    QUEUED: "queued",
    DIALING: "dialing",
    CONNECTING: "dialing",
    CANCELING: "canceling",
    CONNECTED: "connected",
    CANCELLED: "not_connected",
    CLOSED: "not_connected",
}

DEFAULT_RING_TIMEOUT = float(os.environ.get("CALLBACK_RING_TIMEOUT", "30"))
RING_TIMEOUT_KV_KEY = "callback.ring_timeout_seconds"

# 未接通原因
R_REJECTED = "rejected"
R_DISCONNECTED = "caller_disconnected"
R_DIAL_FAILED = "dial_failed"
R_TIMEOUT = "ring_timeout"
R_CANCELLED = "cancelled"


class CallbackService:
    def __init__(self, store: ControllerStore, sim: Any, lock: asyncio.Lock):
        self.store = store
        self.sim = sim
        self.lock = lock

    # ==================================================================
    # 配置：响铃超时（可配置；重启/重送均不改变已写定的绝对截止时刻）
    # ==================================================================
    async def get_ring_timeout(self) -> float:
        raw = await self.store.kv_get(RING_TIMEOUT_KV_KEY)
        if raw is not None:
            return float(raw)
        return DEFAULT_RING_TIMEOUT

    async def set_ring_timeout(self, seconds: float) -> float:
        seconds = float(seconds)
        if seconds <= 0:
            raise Conflict("响铃超时时限必须为正数")
        await self.store.kv_set(RING_TIMEOUT_KV_KEY, str(seconds))
        return seconds

    # ==================================================================
    # 申请受理：同号同内容重试返回同一申请；内容冲突拒绝
    # ==================================================================
    async def request_callback(
        self, caller_phone: str, consultant_pool: list[str]
    ) -> dict[str, Any]:
        async with self.lock:
            if not isinstance(caller_phone, str) or not caller_phone.strip():
                raise Conflict("回呼号码不能为空")
            pool = sorted({c.strip() for c in consultant_pool if c.strip()})
            if not pool:
                raise Conflict("可接待顾问编号集合不能为空")
            for cid in pool:
                if await self.store.get_consultant(cid) is None:
                    raise NotFound(f"顾问 {cid} 不存在")
            # 同号码只保留一份在途申请用于幂等/冲突判定
            prior = await self.store.get_callback_by_phone(caller_phone)
            if prior is not None and prior["state"] not in TERMINAL_STATES:
                if prior["consultant_pool"] == pool:
                    return self._view(prior, replayed=True)
                raise Conflict(
                    f"号码 {caller_phone} 已有在途回呼申请 {prior['id']}，"
                    "顾问集合与本次请求不一致，拒绝重复申请"
                )
            ts = now()
            cb_id = reception_id()  # 申请号即预分配的接待号
            await self.store.insert_callback({
                "id": cb_id,
                "state": QUEUED,
                "caller_phone": caller_phone,
                "consultant_pool": pool,
                "position_seq": await self.store.next_callback_position(),
                "consultant_id": None,
                "reception_id": None,
                "ring_deadline": None,
                "end_reason": None,
                "replayed": 0,
                "created_at": ts,
                "updated_at": ts,
            })
            return self._view(await self.store.get_callback(cb_id))

    # ==================================================================
    # 查询
    # ==================================================================
    async def list_callbacks(self, group: str | None = None) -> list[dict[str, Any]]:
        async with self.lock:
            states: tuple[str, ...] | None = None
            if group is not None:
                wanted = {
                    s for s, g in VIEW_GROUPS.items() if g == group
                }
                if not wanted:
                    raise Conflict(
                        f"未知分组 {group}，可选 queued/dialing/connected/"
                        "not_connected/canceling")
                states = tuple(wanted)
            return [self._view(c)
                    for c in await self.store.list_callbacks(states)]

    async def get_callback(self, cb_id: str) -> dict[str, Any]:
        async with self.lock:
            cb = await self.store.get_callback(cb_id)
            if cb is None:
                raise NotFound(f"回呼申请 {cb_id} 不存在")
            return self._view(cb)

    # ==================================================================
    # 撤销：尚未接通可撤；已接通返回接待编号走正常挂机
    # ==================================================================
    async def cancel_callback(self, cb_id: str) -> dict[str, Any]:
        """返回 (http_status, view)。

        * 排队中：当场落 CANCELLED（200）；
        * 拨号/建桥中：落 CANCELING（202 处理中），由收敛按真实电话结果
          收敛为 CANCELLED，或在极窄竞争窗口里已实际接通时落 CONNECTED；
        * 已接通：返回该接待编号（200），调用方走正常挂机流程；
        * 已结束：幂等回当前终态（撤销成功记录返回 200，其他未接通原因
          返回 409 并附原因）。
        """
        async with self.lock:
            cb = await self.store.get_callback(cb_id)
            if cb is None:
                raise NotFound(f"回呼申请 {cb_id} 不存在")
            state = cb["state"]
            if state == CONNECTED:
                # 接待已建立：撤销不再可能，返回接待编号走正常挂机
                return 200, self._view(cb)
            if state == CANCELLED:
                return 200, self._view(cb, replayed=True)
            if state == CLOSED:
                raise Conflict(
                    f"回呼申请 {cb_id} 已结束（原因 {cb['end_reason']}），"
                    "无法撤销")
            if state == QUEUED:
                # 排队不占席：直接终态，没有任何电话资源需要清理
                await self.store.update_callback(cb_id, {
                    "state": CANCELLED,
                    "end_reason": R_CANCELLED,
                }, now())
                return 200, self._view(await self.store.get_callback(cb_id))
            # DIALING / CONNECTING / CANCELING：与电话动作相遇，允许处理中
            if state != CANCELING:
                await self.store.update_callback(cb_id, {
                    "state": CANCELING,
                }, now())
            await self._converge_one(
                await self.store.get_callback(cb_id),
                await self._index(),
            )
            return 202, self._view(await self.store.get_callback(cb_id))

    # ==================================================================
    # 模拟器事件：拒接/掉线信号（接听由快照确认，无需信号）
    # ==================================================================
    async def handle_leg_signal(
        self, event_type: str, leg_id: str, event_id: str
    ) -> None:
        """在事件去重之后调用（同一 event_id 只会进来一次）。

        由主服务的 webhook 入口在已持有全局锁时调用，这里不再加锁，
        避免 asyncio.Lock 不可重入导致死锁。
        """
        if event_type == "leg.rejected":
            signal = "rejected"
        elif event_type == "leg.disconnected":
            signal = "disconnected"
        else:
            return
        await self.store.insert_callback_signal(
            leg_id, signal, event_id, now())

    # ==================================================================
    # 收敛入口（由主对账循环在同一把锁内调用）
    # ==================================================================
    async def converge_all(
        self, snapshot: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        """一轮回呼收敛：先派发排队申请，再推进所有在途申请。

        返回最新快照索引（收敛中可能发命令改变拓扑），供接待侧复用。
        """
        await self._dispatch_queued()
        index = await self._index()
        if index is None:
            return None
        for cb in await self.store.list_callbacks(
            (QUEUED, DIALING, CONNECTING, CANCELING)
        ):
            await self._converge_one(cb, index)
            fresh = await self._index()
            if fresh is not None:
                index = fresh
        return index

    # ------------------------------------------------------------------
    # 派发：最早受理且至少一位合适顾问空闲；顾问按编号升序
    # ------------------------------------------------------------------
    async def _dispatch_queued(self) -> None:
        queued = await self.store.list_callbacks((QUEUED,))
        for cb in queued:
            free = []
            for cid in cb["consultant_pool"]:  # pool 已排序
                consultant = await self.store.get_consultant(cid)
                if consultant is not None and consultant["status"] == "FREE":
                    free.append(cid)
            if not free:
                # 暂时找不到合适顾问：保留原排位，继续看后面的申请
                continue
            chosen = free[0]  # 编号升序
            ts = now()
            # 占席先于任何拨号命令；reception_id 先挂申请号，保证迟到结果
            # 核对席位归属时有稳定依据
            await self.store.set_consultant(chosen, "BUSY", cb["id"], ts)
            await self.store.update_callback(cb["id"], {
                "state": DIALING,
                "consultant_id": chosen,
                "reception_id": cb["id"],
                "ring_deadline": ts + await self.get_ring_timeout(),
            }, ts)
            # 同一轮只派发一份；其余等下一轮（顾问释放会立即触发新对账）
            return

    # ------------------------------------------------------------------
    # 单申请收敛
    # ------------------------------------------------------------------
    async def _converge_one(
        self, cb: dict[str, Any], index: dict[str, Any] | None
    ) -> None:
        if cb["state"] in TERMINAL_STATES:
            return
        if index is None:
            index = await self._index()
            if index is None:
                return
        if cb["state"] == QUEUED:
            return  # 派发只在 _dispatch_queued 中发生
        if cb["state"] == CANCELING:
            # 撤销与电话动作相遇：若音路已实际成立则尊重事实，否则取消
            if await self._audio_path_established(cb, index):
                await self._complete_connection(cb, index)
            else:
                await self._finish_not_connected(cb, index, R_CANCELLED)
            return
        if cb["state"] == DIALING:
            await self._conv_dialing(cb, index)
            return
        if cb["state"] == CONNECTING:
            await self._conv_connecting(cb, index)
            return

    async def _conv_dialing(
        self, cb: dict[str, Any], index: dict[str, Any]
    ) -> None:
        rid = cb["id"]
        caller_leg, consultant_leg = self._leg_ids(rid)
        # 1) 明确拒接：本地信号（webhook 已到）或模拟器事件台账（webhook
        #    延迟/被丢弃时的持久事实）二者任一确认即可，确定性且不依赖时序
        if await self._is_rejected(caller_leg):
            await self._finish_not_connected(cb, index, R_REJECTED)
            return
        # 2) 来电人物理掉线（快照事实；已排除拒接）
        if self._leg_state(index, caller_leg) == "DISCONNECTED":
            await self._finish_not_connected(cb, index, R_DISCONNECTED)
            return
        # 3) 顾问侧异常：本次拨号失败，归还席位
        if self._leg_state(index, consultant_leg) == "DISCONNECTED":
            await self._finish_not_connected(cb, index, R_DIAL_FAILED)
            return
        # 4) 拨号命令明确失败：两条腿的 create_leg 任一 FAILED 即拨号失败
        if await self._has_failed_command(rid, "create_leg"):
            await self._finish_not_connected(cb, index, R_DIAL_FAILED)
            return
        # 5) 响铃超时：截止时刻一次写定，重启/重送均不延长。
        #    仅在来电腿仍处响铃（尚未接听）时判定；已接听则进入建桥阶段，
        #    不再按响铃超时结束（建桥异常由掉线/失败路径处理）。
        if (cb["ring_deadline"] is not None
                and now() >= cb["ring_deadline"]
                and self._leg_state(index, caller_leg) == "RINGING"):
            await self._finish_not_connected(cb, index, R_TIMEOUT)
            return
        # 6) 续做拨号（确定性命令号；重试/重启都是同一次尝试）
        #    顾问腿：占席即由系统自动摘机；来电腿：保持真实响铃，
        #    等模拟器侧的真实接听 / 明确拒接 / 超时判定。
        for _ in range(8):
            if self._leg_state(index, caller_leg) is None:
                await self._issue(rid, "cb-create-caller", "create_leg",
                                  {"leg_id": caller_leg, "leg_type": "caller"})
                index = await self._refresh(index)
                if index is None:
                    return
                # fail 模式下 create 当场 FAILED：下一轮顶部第 4 步收尾
                if await self._has_failed_command(rid, "create_leg"):
                    await self._finish_not_connected(cb, index, R_DIAL_FAILED)
                    return
                continue
            if self._leg_state(index, consultant_leg) is None:
                await self._issue(rid, "cb-create-consultant", "create_leg",
                                  {"leg_id": consultant_leg,
                                   "leg_type": "consultant"})
                index = await self._refresh(index)
                if index is None:
                    return
                if await self._has_failed_command(rid, "create_leg"):
                    await self._finish_not_connected(cb, index, R_DIAL_FAILED)
                    return
                continue
            if self._leg_state(index, consultant_leg) == "RINGING":
                await self._issue(rid, "cb-answer-consultant", "answer_leg",
                                  {"leg_id": consultant_leg})
                index = await self._refresh(index)
                if index is None:
                    return
                continue
            break
        # 命令在途/刚失败等情况先复核快照
        caller_state = self._leg_state(index, caller_leg)
        consultant_state = self._leg_state(index, consultant_leg)
        if await self._is_rejected(caller_leg):
            await self._finish_not_connected(cb, index, R_REJECTED)
            return
        if caller_state == "DISCONNECTED" or consultant_state == "DISCONNECTED":
            reason = (R_DISCONNECTED if caller_state == "DISCONNECTED"
                      else R_DIAL_FAILED)
            await self._finish_not_connected(cb, index, reason)
            return
        if caller_state == "ACTIVE" and consultant_state == "ACTIVE":
            # 来电人真实接听、顾问腿就绪：进入建接待音路阶段
            await self.store.update_callback(rid, {
                "state": CONNECTING,
            }, now())
            fresh = await self.store.get_callback(rid)
            await self._conv_connecting(fresh, index)

    async def _is_rejected(self, leg_id: str) -> bool:
        """是否明确拒接：本地信号优先，其次查模拟器持久事件台账。

        webhook 可能因故障延迟或丢弃，但模拟器一旦产生 leg.rejected
        事件就落库，可凭 /events 复核，保证拒接不被误判成普通掉线。
        """
        if await self.store.callback_signal_exists(leg_id, "rejected"):
            return True
        for evt in await self.sim.leg_events(leg_id):
            if evt.get("event_type") == "leg.rejected":
                return True
        return False

    async def _conv_connecting(
        self, cb: dict[str, Any], index: dict[str, Any]
    ) -> None:
        rid = cb["id"]
        caller_leg, consultant_leg = self._leg_ids(rid)
        # 建桥期间任一方掉线都不能再建立接待
        if await self._is_rejected(caller_leg):
            await self._finish_not_connected(cb, index, R_REJECTED)
            return
        if self._leg_state(index, caller_leg) == "DISCONNECTED":
            await self._finish_not_connected(cb, index, R_DISCONNECTED)
            return
        if self._leg_state(index, consultant_leg) == "DISCONNECTED":
            await self._finish_not_connected(cb, index, R_DIAL_FAILED)
            return
        # 建桥阶段来电人已接听（两腿 ACTIVE），不再适用响铃超时；
        # 响铃超时只在 DIALING 且来电腿仍 RINGING 时判定。
        if await self._audio_path_established(cb, index):
            await self._complete_connection(cb, index)
            return
        # 两腿部 ACTIVE 后才发建桥；否则先补接听命令
        for lid, label in (
            (caller_leg, "cb-answer-caller"),
            (consultant_leg, "cb-answer-consultant"),
        ):
            if self._leg_state(index, lid) == "RINGING":
                await self._issue(rid, label, "answer_leg", {"leg_id": lid})
                index = await self._refresh(index)
                if index is None:
                    return
        if await self._audio_path_established(cb, index):
            await self._complete_connection(cb, index)
            return
        if (self._leg_state(index, caller_leg) == "ACTIVE"
                and self._leg_state(index, consultant_leg) == "ACTIVE"):
            await self._issue(rid, "cb-bridge-reception", "bridge_legs", {
                "bridge_id": self._bridge_id(rid),
                "leg_ids": sorted([caller_leg, consultant_leg]),
            })
            index = await self._refresh(index)
            if index is None:
                return
        if await self._audio_path_established(cb, index):
            await self._complete_connection(cb, index)
        # 否则等下一轮快照确认，绝不凭"命令已发"创建接待

    # ------------------------------------------------------------------
    # 接通：模拟器确认接待音路成立后，才创建接待并返回接待编号
    # ------------------------------------------------------------------
    async def _complete_connection(
        self, cb: dict[str, Any], index: dict[str, Any]
    ) -> None:
        rid = cb["id"]
        if not await self._audio_path_established(cb, index):
            return
        existing = await self.store.get_reception(rid)
        ts = now()
        caller_leg, consultant_leg = self._leg_ids(rid)
        if existing is None:
            # 腿身份历史：媒体片段说话腿归属（与直接受理同表同规则）
            await self.store.upsert_reception_leg(
                rid, caller_leg, "caller", None, ts)
            await self.store.upsert_reception_leg(
                rid, consultant_leg, "consultant", cb["consultant_id"], ts)
            await self.store.create_reception({
                "id": rid, "state": "ACTIVE", "stage": STAGE_NONE,
                "caller_phone": cb["caller_phone"],
                "caller_leg_id": caller_leg,
                "original_leg_id": consultant_leg,
                "successor_leg_id": None,
                "primary_bridge_id": self._bridge_id(rid),
                "consult_bridge_id": None,
                "original_consultant": cb["consultant_id"],
                "successor_consultant": None, "end_reason": None,
                "created_at": ts, "updated_at": ts,
            })
        # 席位归属落到接待号（此前挂申请号，二者本就相同——显式写一次）
        await self.store.set_consultant(
            cb["consultant_id"], "BUSY", rid, ts)
        await self.store.update_callback(rid, {
            "state": CONNECTED,
            "reception_id": rid,
            "end_reason": None,
        }, ts)

    # ------------------------------------------------------------------
    # 未接通收尾：清理电话资源、归还顾问；终态只落一次
    # ------------------------------------------------------------------
    async def _finish_not_connected(
        self, cb: dict[str, Any], index: dict[str, Any] | None, reason: str
    ) -> None:
        rid = cb["id"]
        if index is None:
            index = await self._index()
        caller_leg, consultant_leg = self._leg_ids(rid)
        bridge = self._bridge_id(rid)
        # 电话资源清理：未决命令保留在台账里由对账循环继续核清，
        # 但申请终态照落，迟到的回报不会再改变任何关系。
        for _ in range(10):
            if index is None:
                break
            pending = False
            if bridge in index["bridges"]:
                await self._issue(rid, "cb-unbridge-on-finish",
                                  "unbridge", {"bridge_id": bridge})
                pending = True
            for lid in (caller_leg, consultant_leg):
                if lid in index["legs"] and \
                        self._leg_state(index, lid) != "DISCONNECTED":
                    await self._issue(rid, f"cb-disconnect-{lid}",
                                      "disconnect_leg", {"leg_id": lid})
                    pending = True
            if not pending:
                break
            index = await self._refresh(index)
        # 归还顾问：仅当席位确实挂在本申请上时才释放——
        # 旧尝试的迟到结果不能释放顾问后来占用的席位。
        ts = now()
        if cb["consultant_id"]:
            consultant = await self.store.get_consultant(cb["consultant_id"])
            if consultant is not None and consultant["reception_id"] == rid:
                await self.store.set_consultant(
                    cb["consultant_id"], "FREE", None, ts)
        await self.store.update_callback(rid, {
            "state": CLOSED if reason != R_CANCELLED else CANCELLED,
            "end_reason": reason,
        }, ts)

    # ==================================================================
    # 小工具
    # ==================================================================
    @staticmethod
    def _leg_ids(rid: str) -> tuple[str, str]:
        return f"leg-{rid}-caller", f"leg-{rid}-consultant"

    @staticmethod
    def _bridge_id(rid: str) -> str:
        return f"br-{rid}-reception"

    async def _audio_path_established(
        self, cb: dict[str, Any], index: dict[str, Any]
    ) -> bool:
        """模拟器确认：来电腿与顾问腿都 ACTIVE，且同处一座两人接待桥。"""
        rid = cb["id"]
        caller_leg, consultant_leg = self._leg_ids(rid)
        if self._leg_state(index, caller_leg) != "ACTIVE":
            return False
        if self._leg_state(index, consultant_leg) != "ACTIVE":
            return False
        members = index["bridges"].get(self._bridge_id(rid))
        return members is not None and {caller_leg, consultant_leg}.issubset(
            members)

    async def _has_failed_command(self, rid: str, cmd_type: str) -> bool:
        for entry in await self.store.list_ledger(rid):
            if entry["command_type"] == cmd_type and entry["status"] == "FAILED":
                return True
        return False

    async def _issue(
        self, rid: str, label: str, cmd_type: str, params: dict[str, Any]
    ) -> str:
        """与主服务同一套确定性命令号 + 台账纪律（独立函数但同表同规则）。"""
        cid = command_id(rid, label, cmd_type, params)
        existing = await self.store.get_ledger_entry(cid)
        ts = now()
        if existing is None:
            await self.store.add_ledger_entry({
                "command_id": cid,
                "reception_id": rid,
                "command_type": cmd_type,
                "params": json.dumps(params, sort_keys=True),
                "status": "PENDING",
                "detail": None,
                "http_status": None,
                "created_at": ts,
                "updated_at": ts,
            })
            existing = await self.store.get_ledger_entry(cid)
        if existing["status"] in ("SUCCESS", "FAILED"):
            return cid
        result = await self.sim.dispatch(cid, cmd_type, params)
        if result["outcome"] == "success":
            await self.store.update_ledger_entry(cid, {
                "status": "SUCCESS", "detail": None,
                "http_status": result["http_status"],
            }, now())
        elif result["outcome"] == "failed":
            await self.store.update_ledger_entry(cid, {
                "status": "FAILED", "detail": result["detail"],
                "http_status": result["http_status"],
            }, now())
        else:
            await self.store.update_ledger_entry(cid, {
                "status": "UNKNOWN", "detail": result["detail"],
                "http_status": result["http_status"],
            }, now())
        return cid

    async def _index(self) -> dict[str, Any] | None:
        try:
            snapshot = await self.sim.snapshot()
        except Exception:
            return None
        legs = {leg["leg_id"]: leg for leg in snapshot["legs"]}
        bridges = {b["bridge_id"]: set(b["members"])
                   for b in snapshot["bridges"]}
        return {"legs": legs, "bridges": bridges}

    async def _refresh(
        self, index: dict[str, Any] | None
    ) -> dict[str, Any] | None:
        return await self._index()

    @staticmethod
    def _leg_state(index: dict[str, Any], leg_id: str) -> str | None:
        leg = index["legs"].get(leg_id)
        return leg["state"] if leg else None

    def _view(self, cb: dict[str, Any], replayed: bool = False) -> dict[str, Any]:
        state = cb["state"]
        return {
            "callback_id": cb["id"],
            "state": state,
            "group": VIEW_GROUPS[state],
            "caller_phone": cb["caller_phone"],
            "consultant_pool": cb["consultant_pool"],
            "position_seq": cb["position_seq"],
            "consultant_id": cb["consultant_id"],
            "reception_id": cb["reception_id"] if state == CONNECTED else None,
            "ring_deadline": cb["ring_deadline"],
            "end_reason": cb["end_reason"],
            "replayed": replayed or cb["replayed"],
            "created_at": cb["created_at"],
            "updated_at": cb["updated_at"],
        }
