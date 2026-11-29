"""通话控制核心服务：暖转接状态机 + 命令台账对账 + 快照收敛。

核心原则
========
1. **电话快照是唯一事实来源**。任何状态推进（私下咨询、恢复接待、正式交接、
   结束接待）都必须先从模拟器拉快照，确认相应桥接真的建立 / 腿真的断开，
   "命令已发出" 绝不等于 "已经接通"。
2. **所有命令先落台账再发送**。传输超时 / 504 一律记 UNKNOWN/PENDING，
   由后台对账循环凭 command_id 向模拟器查询原结果；命令号是确定性派生的，
   重启后重发也是同一个号，模拟器侧天然幂等。
3. **终态优先**。接待一旦 ENDED，迟到的接通回报只记台账、不再改变任何
   顾问占用关系，更不会重新挂起来电。
4. 全局异步锁串行化所有变更；与挂机相遇的操作返回 202「处理中」，
   由收敛循环按真实电话状态收敛，不允许出现两份成功接待。
"""
from __future__ import annotations

import asyncio
import json
from typing import Any

from simulator.client import SimClient

from .callbacks import CallbackService
from .common import Conflict, NotFound, SimUnavailable, now
from .db import ControllerStore
from .ids import command_id, consent_id, reception_id
from .prepaid import PrepaidService


# 阶段常量
INIT, DIALING, CONSULT, COMPLETING, RESTORING, TERMINATING, NONE = (
    "INIT", "DIALING", "CONSULT", "COMPLETING", "RESTORING", "TERMINATING", "NONE",
)
ACTIVE_STAGES = {INIT, DIALING, CONSULT, COMPLETING, RESTORING, TERMINATING}


class CallControlService:
    def __init__(self, store: ControllerStore, sim: SimClient):
        self.store = store
        self.sim = sim
        self.lock = asyncio.Lock()
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()
        # 排队回呼：与直接受理、暖转接共用同一把锁、同一组顾问席位、
        # 同一张命令台账
        self.callbacks = CallbackService(store, sim, self.lock)
        # 预付费：账户余额/预留/请求幂等/结算，复用同一把锁与命令台账
        self.prepaid = PrepaidService(store, sim, self.lock, self)

    # ==================================================================
    # 生命周期与后台对账
    # ==================================================================
    def start_reconciler(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._reconcile_loop())

    async def stop_reconciler(self) -> None:
        if self._task is not None:
            self._stop.set()
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):
                pass
            self._task = None

    async def _reconcile_loop(self) -> None:
        # 服务重启后立即核清未决命令，之后周期收敛
        while not self._stop.is_set():
            try:
                await self.reconcile_all()
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=0.7)
            except asyncio.TimeoutError:
                pass

    async def reconcile_all(self) -> None:
        """一次完整对账：核台账 -> 回呼派发/收敛 -> 按快照收敛各接待
        -> 发现被动掉线。

        台账核清可能让模拟器补执行命令、改变真实拓扑，因此快照必须在
        核清之后重新拉取，绝不能用核清前的旧快照判断桥接是否建立。
        回呼收敛排在接待收敛之前：回呼在这一轮真正接通后创建的接待，
        同一轮就能被接待状态机接管；顾问释放后的自动派发也发生在这里，
        无须前端重复提交。
        """
        async with self.lock:
            await self._reconcile_pending_commands()
            # 回呼：排队派发 + 在途申请收敛（内部自行拉取最新快照）
            index = await self.callbacks.converge_all(None)
            if index is None:
                snapshot = await self._safe_snapshot()
                if snapshot is None:
                    return
                index = self._index_snapshot(snapshot)
            for rec in await self.store.list_receptions():
                if rec["state"] != "ACTIVE":
                    continue
                await self._converge(rec, index)
                # 收敛过程中可能又发了命令并立即生效，刷新快照供下一个接待使用
                fresh = await self._safe_snapshot()
                if fresh is not None:
                    index = self._index_snapshot(fresh)
            # 收敛后再扫一遍：稳定接待中被动掉线的腿
            snapshot = await self._safe_snapshot()
            if snapshot is None:
                return
            index = self._index_snapshot(snapshot)
            for rec in await self.store.list_receptions():
                if rec["state"] == "ACTIVE":
                    await self._passive_disconnect_check(rec, index)
            # 预付费收尾：模拟器已确认耗尽 / 结束后尚未结算的接待
            await self.prepaid.converge()

    # ==================================================================
    # 命令台账
    # ==================================================================
    async def _issue(
        self, rec_id: str | None, label: str, cmd_type: str, params: dict[str, Any]
    ) -> str:
        """派生确定性命令号；台账里已有终态记录就直接复用，不重发。"""
        cid = command_id(rec_id or "global", label, cmd_type, params)
        existing = await self.store.get_ledger_entry(cid)
        ts = now()
        if existing is None:
            await self.store.add_ledger_entry({
                "command_id": cid,
                "reception_id": rec_id,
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
        await self._record_dispatch(cid, result)
        return cid

    async def _record_dispatch(self, cid: str, result: dict[str, Any]) -> None:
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

    async def _reconcile_pending_commands(self) -> None:
        """凭命令号向模拟器查询原结果并核清台账。"""
        for cid in await self.store.pending_command_ids():
            entry = await self.store.get_ledger_entry(cid)
            params = (
                entry["params"]
                if isinstance(entry["params"], dict)
                else json.loads(entry["params"])
            )
            record = await self.sim.query_command(cid)
            if record is not None:
                if record["status"] == "SUCCESS":
                    await self.store.update_ledger_entry(cid, {
                        "status": "SUCCESS", "detail": None, "http_status": 200,
                    }, now())
                    continue
                if record["status"] == "FAILED":
                    await self.store.update_ledger_entry(cid, {
                        "status": "FAILED",
                        "detail": record.get("error") or "simulator failed",
                        "http_status": 422,
                    }, now())
                    continue
                # 模拟器里仍 PENDING，分两种：
                #  - run_after>0：模拟器安排的延迟生效命令（模拟迟到回报），继续等
                #  - run_after=0：响应丢失的命令，用同号重放，模拟器当场补执行
                if (record.get("run_after") or 0) > 0:
                    continue
            # 模拟器没有该命令（请求从未到达），或 PENDING 且非延迟：
            # 用同一确定性命令号重发，模拟器侧幂等。
            result = await self.sim.dispatch(
                cid, entry["command_type"], params
            )
            await self._record_dispatch(cid, result)

    # ==================================================================
    # 快照工具
    # ==================================================================
    async def _safe_snapshot(self) -> dict[str, Any] | None:
        try:
            return await self.sim.snapshot()
        except Exception:
            return None

    @staticmethod
    def _index_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
        legs = {leg["leg_id"]: leg for leg in snapshot["legs"]}
        bridges = {b["bridge_id"]: set(b["members"]) for b in snapshot["bridges"]}
        return {"legs": legs, "bridges": bridges}

    def _leg_state(self, index: dict[str, Any], leg_id: str | None) -> str | None:
        if not leg_id:
            return None
        leg = index["legs"].get(leg_id)
        return leg["state"] if leg else None

    def _bridge_established(
        self, index: dict[str, Any], bridge_id: str, expected: set[str]
    ) -> bool:
        members = index["bridges"].get(bridge_id)
        return members is not None and expected.issubset(members)

    # ==================================================================
    # 接待受理
    # ==================================================================
    async def intake(self, caller_phone: str, consultant_id: str) -> dict[str, Any]:
        async with self.lock:
            consultant = await self._require_consultant(consultant_id)
            if consultant["status"] != "FREE":
                raise Conflict(
                    f"顾问 {consultant_id} 正忙（接待 {consultant['reception_id']}），"
                    "同一时刻只能接待一个来电"
                )
            rid = reception_id()
            caller_leg = f"leg-{rid}-caller"
            orig_leg = f"leg-{rid}-original"
            bridge = f"br-{rid}-reception"
            # 建立两条腿并接通，再建接待桥；任何一步失败都会在收敛中续做
            await self._issue(rid, "create-caller", "create_leg",
                              {"leg_id": caller_leg, "leg_type": "caller"})
            await self._issue(rid, "create-original", "create_leg",
                              {"leg_id": orig_leg, "leg_type": "consultant"})
            await self._issue(rid, "answer-caller", "answer_leg",
                              {"leg_id": caller_leg})
            await self._issue(rid, "answer-original", "answer_leg",
                              {"leg_id": orig_leg})
            await self._issue(rid, "bridge-reception", "bridge_legs",
                              {"bridge_id": bridge, "leg_ids": [caller_leg, orig_leg]})
            ts = now()
            await self.store.create_reception({
                "id": rid, "state": "ACTIVE", "stage": INIT,
                "caller_phone": caller_phone, "caller_leg_id": caller_leg,
                "original_leg_id": orig_leg, "successor_leg_id": None,
                "primary_bridge_id": bridge, "consult_bridge_id": None,
                "original_consultant": consultant_id,
                "successor_consultant": None, "end_reason": None,
                "created_at": ts, "updated_at": ts,
            })
            # 记录腿身份历史：片段说话腿据此归到来电人或具体顾问，
            # 暖转接后原顾问腿的身份也不会丢失。
            await self.store.upsert_reception_leg(
                rid, caller_leg, "caller", None, ts)
            await self.store.upsert_reception_leg(
                rid, orig_leg, "consultant", consultant_id, ts)
            await self.store.set_consultant(consultant_id, "BUSY", rid, ts)
            await self._converge_by_id(rid)
            out = await self.store.get_reception(rid)
            return self._decorate(out)

    # ==================================================================
    # 暖转接：发起 / 接受 / 拒绝 / 取消 / 完成
    # ==================================================================
    async def start_transfer(
        self, reception_id_: str, successor_consultant: str
    ) -> dict[str, Any]:
        async with self.lock:
            rec = await self._require_active_reception(reception_id_)
            if rec["stage"] != NONE:
                raise Conflict(
                    "转接期间不得发起第二份转接（当前阶段 "
                    f"{rec['stage']}）"
                )
            if successor_consultant == rec["original_consultant"]:
                raise Conflict("不能把来电转接给当前接待顾问自己")
            succ = await self._require_consultant(successor_consultant)
            if succ["status"] != "FREE":
                raise Conflict(
                    f"接任顾问 {successor_consultant} 正忙，无法被占住"
                )
            snapshot = await self._require_snapshot()
            index = self._index_snapshot(snapshot)
            if self._leg_state(index, rec["caller_leg_id"]) != "ACTIVE":
                raise Conflict("来电人已不在线，无法发起转接")

            succ_leg = f"leg-{reception_id_}-successor"
            await self._issue(reception_id_, "create-successor", "create_leg",
                              {"leg_id": succ_leg, "leg_type": "consultant"})
            # 预付费接待：接任腿也要登记到模拟器计费账本，
            # 交接后的新桥才能继续用同一预留上限计费
            await self.prepaid.register_successor(
                reception_id_, succ_leg, successor_consultant)
            ts = now()
            # 接任腿的顾问身份在创建时即固定，交接完成后片段仍能正确归属
            await self.store.upsert_reception_leg(
                reception_id_, succ_leg, "consultant",
                successor_consultant, ts)
            # 接任顾问立即被占住，但此时还没接通、不能私下咨询
            await self.store.set_consultant(successor_consultant, "BUSY",
                                            reception_id_, ts)
            await self.store.update_reception(reception_id_, {
                "stage": DIALING,
                "successor_leg_id": succ_leg,
                "successor_consultant": successor_consultant,
            }, ts)
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    async def accept_transfer(self, reception_id_: str) -> dict[str, Any]:
        """接任顾问明确接通接任腿。"""
        async with self.lock:
            rec = await self._require_active_reception(reception_id_)
            if rec["stage"] != DIALING:
                raise Conflict(f"当前阶段 {rec['stage']} 不能接受转接")
            await self._issue(reception_id_, "answer-successor", "answer_leg",
                              {"leg_id": rec["successor_leg_id"]})
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    async def reject_transfer(self, reception_id_: str) -> dict[str, Any]:
        """接任拒绝：恢复来电与原顾问，释放接任顾问。"""
        async with self.lock:
            rec = await self._require_active_reception(reception_id_)
            if rec["stage"] != DIALING:
                raise Conflict(f"当前阶段 {rec['stage']} 不能拒绝转接")
            ts = now()
            await self.store.update_reception(reception_id_, {
                "stage": RESTORING,
            }, ts)
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    async def cancel_transfer(self, reception_id_: str) -> dict[str, Any]:
        """原顾问取消（DIALING 或 CONSULT 均可）。"""
        async with self.lock:
            rec = await self._require_active_reception(reception_id_)
            if rec["stage"] not in (DIALING, CONSULT):
                raise Conflict(f"当前阶段 {rec['stage']} 没有进行中的转接")
            ts = now()
            await self.store.update_reception(reception_id_, {
                "stage": RESTORING,
            }, ts)
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    async def complete_transfer(self, reception_id_: str) -> dict[str, Any]:
        """正式交接：必须在私下咨询中，且新桥确认建立后才换接待者。"""
        async with self.lock:
            rec = await self._require_active_reception(reception_id_)
            if rec["stage"] != CONSULT:
                raise Conflict(
                    "只有接任腿明确接通、进入私下咨询后才能正式交接"
                    f"（当前阶段 {rec['stage']}）"
                )
            ts = now()
            await self.store.update_reception(reception_id_, {
                "stage": COMPLETING,
            }, ts)
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    async def caller_hangup(self, reception_id_: str) -> dict[str, Any]:
        """来电人挂机：终止接待并清理所有咨询腿，未决命令继续核清。"""
        async with self.lock:
            rec = await self.store.get_reception(reception_id_)
            if rec is None:
                raise NotFound(f"接待 {reception_id_} 不存在")
            if rec["state"] == "ENDED":
                # 幂等：重复挂机直接回终态
                return self._decorate(rec)
            ts = now()
            await self.store.update_reception(reception_id_, {
                "stage": TERMINATING,
            }, ts)
            await self._converge_by_id(reception_id_)
            return self._decorate(await self.store.get_reception(reception_id_))

    # ==================================================================
    # 状态查询
    # ==================================================================
    async def reception_status(self, reception_id_: str) -> dict[str, Any]:
        async with self.lock:
            rec = await self.store.get_reception(reception_id_)
            if rec is None:
                raise NotFound(f"接待 {reception_id_} 不存在")
            return self._decorate(rec)

    async def overview(self) -> dict[str, Any]:
        async with self.lock:
            consultants = await self.store.list_consultants()
            receptions = [
                self._decorate(r) for r in await self.store.list_receptions()
            ]
            return {"consultants": consultants, "receptions": receptions}

    async def _index_or_empty(self) -> dict[str, Any]:
        index = await self._fresh_index()
        return index if index is not None else {"legs": {}, "bridges": {}}

    async def ledger(self, reception_id_: str | None = None) -> list[dict[str, Any]]:
        async with self.lock:
            return await self.store.list_ledger(reception_id_)

    # ==================================================================
    # 模拟器事件 webhook（去重 + 触发收敛，不直接驱动状态）
    # ==================================================================
    async def handle_sim_event(self, payload: dict[str, Any]) -> dict[str, str]:
        """模拟器事件入口：只做去重落库，然后异步触发收敛，立即返回。

        不能在 webhook 调用链里同步对账——模拟器的事件投递任务正等待本
        接口返回，而对账又要回调模拟器拉快照，单事件循环内会形成请求嵌套
        死锁。去重后把收敛丢给后台任务（与周期性 reconciler 同一把锁串行）。

        media.fragment 事件携带接收时刻已判定好的音路资格，入账是纯本地
        SQLite 操作，在锁内同步完成即可（不回调模拟器，不会死锁），保证
        同一事件循环内按回报顺序入账。
        """
        event_id = payload.get("event_id")
        if not event_id:
            raise Conflict("事件缺少 event_id")
        if payload.get("event_type") == "media.fragment":
            # 片段入账自带事件号去重，无需再占 processed_events
            await self.ingest_fragment_event(payload)
            return {"event_id": event_id, "duplicate": "false"}
        async with self.lock:
            seen = await self.store.event_seen(event_id)
            if not seen:
                await self.store.mark_event(event_id, payload, now())
                # 回呼电话信号（拒接/掉线）：在去重之后、同一把锁内落信号；
                # 接听不产生信号——是否接通一律以快照确认的音路为准。
                if payload.get("event_type") in (
                    "leg.rejected", "leg.disconnected"
                ):
                    await self.callbacks.handle_leg_signal(
                        payload["event_type"],
                        payload.get("leg_id", ""), event_id)
        if not seen:
            # 独立任务执行；锁竞争在 reconcile_all 入口自然排队
            asyncio.create_task(self._event_driven_reconcile())
        return {"event_id": event_id, "duplicate": str(bool(seen)).lower()}

    async def _event_driven_reconcile(self) -> None:
        try:
            await self.reconcile_all()
        except Exception:
            # 收敛失败不影响事件接收；下个周期会重试
            pass

    # ==================================================================
    # 状态机收敛：阶段 -> 期望电话拓扑 -> 发缺失命令 -> 确认后推进
    # ==================================================================
    async def _converge_by_id(self, rid: str) -> None:
        snapshot = await self._safe_snapshot()
        if snapshot is None:
            return  # 模拟器暂不可用：状态已落库，等后台循环收敛
        index = self._index_snapshot(snapshot)
        rec = await self.store.get_reception(rid)
        if rec and rec["state"] == "ACTIVE":
            await self._converge(rec, index)

    async def _fresh_index(self) -> dict[str, Any] | None:
        """重新拉取电话快照。刚发出的命令可能已改变真实拓扑，
        状态推进只能基于最新快照确认，不能基于发命令前的旧快照。"""
        snapshot = await self._safe_snapshot()
        return None if snapshot is None else self._index_snapshot(snapshot)

    async def _converge(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        stage = rec["stage"]
        if stage == INIT:
            await self._conv_init(rec, index)
        elif stage == DIALING:
            await self._conv_dialing(rec, index)
        elif stage == CONSULT:
            await self._conv_consult(rec, index)
        elif stage == RESTORING:
            await self._conv_restoring(rec, index)
        elif stage == COMPLETING:
            await self._conv_completing(rec, index)
        elif stage == TERMINATING:
            await self._conv_terminating(rec, index)
        # NONE：稳定接待态，无转换动作

    async def _conv_init(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        rid = rec["id"]
        caller, orig, bridge = (
            rec["caller_leg_id"], rec["original_leg_id"], rec["primary_bridge_id"])
        for _ in range(12):  # 单轮内最多做有限步，避免异常情况下忙等
            if self._leg_state(index, caller) is None:
                await self._issue(rid, "create-caller", "create_leg",
                                  {"leg_id": caller, "leg_type": "caller"})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if self._leg_state(index, orig) is None:
                await self._issue(rid, "create-original", "create_leg",
                                  {"leg_id": orig, "leg_type": "consultant"})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if self._leg_state(index, caller) == "RINGING":
                await self._issue(rid, "answer-caller", "answer_leg",
                                  {"leg_id": caller})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if self._leg_state(index, orig) == "RINGING":
                await self._issue(rid, "answer-original", "answer_leg",
                                  {"leg_id": orig})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if self._leg_state(index, caller) == "DISCONNECTED":
                await self._terminate(rec, index, "caller_hangup")
                return
            if self._leg_state(index, orig) == "DISCONNECTED":
                # 受理中原顾问掉线：没有可恢复的对象，结束接待
                await self._terminate(rec, index, "original_consultant_disconnected")
                return
            # 桥接确认建立后才进入稳定接待
            if self._bridge_established(index, bridge, {caller, orig}):
                await self.store.update_reception(rid, {"stage": NONE}, now())
                return
            await self._issue(rid, "bridge-reception", "bridge_legs",
                              {"bridge_id": bridge, "leg_ids": [caller, orig]})
            index = await self._fresh_index()
            if index is None:
                return

    async def _conv_dialing(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        rid = rec["id"]
        succ_leg = rec["successor_leg_id"]
        # 来电人/原顾问掉线优先
        if self._leg_state(index, rec["caller_leg_id"]) == "DISCONNECTED":
            await self._terminate(rec, index, "caller_hangup")
            return
        if self._leg_state(index, rec["original_leg_id"]) == "DISCONNECTED":
            await self._terminate(rec, index, "original_consultant_disconnected")
            return
        # 续做接任腿的建立与接通
        if self._leg_state(index, succ_leg) is None:
            await self._issue(rid, "create-successor", "create_leg",
                              {"leg_id": succ_leg, "leg_type": "consultant"})
            index = await self._fresh_index()
            if index is None:
                return
        succ_state = self._leg_state(index, succ_leg)
        if succ_state == "DISCONNECTED":
            # 接任腿中断：恢复来电与原顾问
            await self.store.update_reception(rid, {"stage": RESTORING}, now())
            fresh = await self.store.get_reception(rid)
            await self._conv_restoring(fresh, index)
            return
        if succ_state == "RINGING":
            # accept 尚未发生（也可能 answer 命令在途），保持 DIALING
            return
        if succ_state != "ACTIVE":
            return

        # 接任腿明确接通——先拆接待桥（来电人听不到两位顾问私聊），
        # 再建顾问间咨询桥，两个事实都经快照确认后才进入 CONSULT
        consult_bridge = rec["consult_bridge_id"] or f"br-{rid}-consult"
        if rec["consult_bridge_id"] is None:
            await self.store.update_reception(
                rid, {"consult_bridge_id": consult_bridge}, now())
        if rec["primary_bridge_id"] in index["bridges"]:
            await self._issue(rid, "unbridge-reception-for-consult",
                              "unbridge", {"bridge_id": rec["primary_bridge_id"]})
            index = await self._fresh_index()
            if index is None:
                return
        if rec["primary_bridge_id"] in index["bridges"]:
            return  # 接待桥还没真正拆掉，等下一轮
        if not self._bridge_established(
            index, consult_bridge, {rec["original_leg_id"], succ_leg}
        ):
            await self._issue(rid, "bridge-consult", "bridge_legs", {
                "bridge_id": consult_bridge,
                "leg_ids": [rec["original_leg_id"], succ_leg],
            })
            index = await self._fresh_index()
            if index is None:
                return
        if self._bridge_established(
            index, consult_bridge, {rec["original_leg_id"], succ_leg}
        ):
            await self.store.update_reception(rid, {"stage": CONSULT}, now())
        # 否则等下一轮快照；期间 caller_waiting=True，来电人保持等待音乐

    async def _conv_consult(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        rid = rec["id"]
        succ_leg = rec["successor_leg_id"]
        if self._leg_state(index, rec["caller_leg_id"]) == "DISCONNECTED":
            await self._terminate(rec, index, "caller_hangup")
            return
        if self._leg_state(index, rec["original_leg_id"]) == "DISCONNECTED":
            # 咨询中原顾问掉线：无法恢复原接待，结束并释放接任顾问
            await self._terminate(rec, index, "original_consultant_disconnected")
            return
        if self._leg_state(index, succ_leg) == "DISCONNECTED":
            # 接任腿中断：恢复来电与原顾问
            await self.store.update_reception(rid, {"stage": RESTORING}, now())
            fresh = await self.store.get_reception(rid)
            await self._conv_restoring(fresh, index)
            return
        # 私聊期间持续保证来电人不在任何顾问桥里
        if rec["primary_bridge_id"] in index["bridges"]:
            await self._issue(rid, "unbridge-reception-for-consult",
                              "unbridge", {"bridge_id": rec["primary_bridge_id"]})

    async def _conv_restoring(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        rid = rec["id"]
        succ_leg, succ_id = rec["successor_leg_id"], rec["successor_consultant"]
        for _ in range(12):
            if self._leg_state(index, rec["caller_leg_id"]) == "DISCONNECTED":
                await self._terminate(rec, index, "caller_hangup")
                return
            if self._leg_state(index, rec["original_leg_id"]) == "DISCONNECTED":
                # 原顾问也已断线：结束本次接待
                await self._terminate(rec, index,
                                      "original_consultant_disconnected")
                return
            # 1) 拆掉/确保没有咨询桥
            consult_bridge = rec["consult_bridge_id"]
            if consult_bridge and consult_bridge in index["bridges"]:
                await self._issue(rid, "unbridge-consult", "unbridge",
                                  {"bridge_id": consult_bridge})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            # 2) 接任腿断开并释放接任顾问（幂等）
            if succ_leg and self._leg_state(index, succ_leg) != "DISCONNECTED":
                await self._issue(rid, "disconnect-successor",
                                  "disconnect_leg", {"leg_id": succ_leg})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if succ_id:
                c = await self.store.get_consultant(succ_id)
                if c and c["reception_id"] == rid:
                    await self.store.set_consultant(succ_id, "FREE", None, now())
            # 3) 接待桥重新确认建立——不能把命令发出当成接通
            bridge = rec["primary_bridge_id"]
            if self._bridge_established(
                index, bridge,
                {rec["caller_leg_id"], rec["original_leg_id"]}
            ):
                await self.store.update_reception(rid, {
                    "stage": NONE,
                    "successor_leg_id": None,
                    "successor_consultant": None,
                }, now())
                return
            await self._issue(rid, "bridge-reception-restore", "bridge_legs", {
                "bridge_id": bridge,
                "leg_ids": [rec["caller_leg_id"], rec["original_leg_id"]],
            })
            index = await self._fresh_index()
            if index is None:
                return

    async def _conv_completing(self, rec: dict[str, Any], index: dict[str, Any]) -> None:
        rid = rec["id"]
        bridge = rec["primary_bridge_id"]
        new_pair = {rec["caller_leg_id"], rec["successor_leg_id"]}
        for _ in range(12):
            # 挂机与交接相遇：以实际电话状态为准
            if self._leg_state(index, rec["caller_leg_id"]) == "DISCONNECTED":
                await self._terminate(rec, index, "caller_hangup")
                return
            if self._leg_state(index, rec["successor_leg_id"]) == "DISCONNECTED":
                # 接任腿掉了，交接不可能完成；原顾问还在则恢复，否则结束
                if self._leg_state(index, rec["original_leg_id"]) == "DISCONNECTED":
                    await self._terminate(rec, index,
                                          "all_consultants_disconnected")
                else:
                    await self.store.update_reception(
                        rid, {"stage": RESTORING}, now())
                    fresh = await self.store.get_reception(rid)
                    await self._conv_restoring(fresh, index)
                return
            # 1) 拆咨询桥
            consult_bridge = rec["consult_bridge_id"]
            if consult_bridge and consult_bridge in index["bridges"]:
                await self._issue(rid, "unbridge-consult", "unbridge",
                                  {"bridge_id": consult_bridge})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            # 2) 建 [来电人, 接任顾问] 新桥（复用接待桥 id，先拆后建）
            if bridge in index["bridges"] and not new_pair.issubset(
                index["bridges"][bridge]
            ):
                await self._issue(rid, "unbridge-reception-for-handover",
                                  "unbridge", {"bridge_id": bridge})
                index = await self._fresh_index()
                if index is None:
                    return
                continue
            if not self._bridge_established(index, bridge, new_pair):
                await self._issue(rid, "bridge-handover", "bridge_legs",
                                  {"bridge_id": bridge,
                                   "leg_ids": sorted(new_pair)})
                index = await self._fresh_index()
                if index is None:
                    return
            # 3) 只有快照确认新桥真的建立，才交换接待者身份
            if not self._bridge_established(index, bridge, new_pair):
                return
            orig_id, succ_id = (
                rec["original_consultant"], rec["successor_consultant"])
            ts = now()
            await self.store.set_consultant(succ_id, "BUSY", rid, ts)
            # 原顾问此刻才可接其他来电
            orig = await self.store.get_consultant(orig_id)
            if orig and orig["reception_id"] == rid:
                await self.store.set_consultant(orig_id, "FREE", None, ts)
            # 原顾问腿断开清理（已不在任何桥里）
            if self._leg_state(index, rec["original_leg_id"]) != "DISCONNECTED":
                await self._issue(rid, "disconnect-original", "disconnect_leg",
                                  {"leg_id": rec["original_leg_id"]})
            await self.store.update_reception(rid, {
                "stage": NONE,
                "original_leg_id": rec["successor_leg_id"],
                "successor_leg_id": None,
                "original_consultant": succ_id,
                "successor_consultant": None,
                "consult_bridge_id": None,
            }, ts)
            return

    async def _conv_terminating(
        self, rec: dict[str, Any], index: dict[str, Any]
    ) -> None:
        await self._terminate(rec, index, rec.get("end_reason") or "caller_hangup")

    async def _terminate(
        self, rec: dict[str, Any], index: dict[str, Any], reason: str
    ) -> None:
        """结束接待：断开所有腿、拆所有桥、释放仍被本接待占用的顾问。

        已发未决的命令不撤销——保留在台账里由对账循环继续核清，
        但接待已是终态，迟到的回报不会再改变任何关系。
        """
        rid = rec["id"]
        for _ in range(16):
            pending_work = False
            for lid in (rec["caller_leg_id"], rec["original_leg_id"],
                        rec["successor_leg_id"]):
                if lid and lid in index["legs"] and \
                        self._leg_state(index, lid) != "DISCONNECTED":
                    await self._issue(rid, f"disconnect-{lid}",
                                      "disconnect_leg", {"leg_id": lid})
                    pending_work = True
            for bid in (rec["primary_bridge_id"], rec["consult_bridge_id"]):
                if bid and bid in index["bridges"]:
                    await self._issue(rid, f"unbridge-{bid}",
                                      "unbridge", {"bridge_id": bid})
                    pending_work = True
            if not pending_work:
                break
            fresh = await self._fresh_index()
            if fresh is None:
                break  # 模拟器暂不可用：终态照落，剩余清理等后台循环
            index = fresh
        ts = now()
        for cid in (rec["original_consultant"], rec["successor_consultant"]):
            if not cid:
                continue
            c = await self.store.get_consultant(cid)
            if c and c["reception_id"] == rid:
                await self.store.set_consultant(cid, "FREE", None, ts)
        await self.store.update_reception(rid, {
            "state": "ENDED", "stage": TERMINATING, "end_reason": reason,
        }, ts)
        # 预付费接待：在 ENDED 落定后按模拟器确认的用量结算并退还预留
        await self.prepaid.on_reception_ended(rid, reason)

    async def _passive_disconnect_check(
        self, rec: dict[str, Any], index: dict[str, Any]
    ) -> None:
        """稳定/咨询接待中，电话侧真实掉线的兜底发现。"""
        if rec["state"] != "ACTIVE":
            return
        if self._leg_state(index, rec["caller_leg_id"]) == "DISCONNECTED":
            await self._terminate(rec, index, "caller_hangup")
            return
        # 转换进行中的掉线交给各阶段收敛处理，避免与在途命令打架
        if rec["stage"] in (DIALING, COMPLETING, RESTORING, TERMINATING, INIT):
            return
        if self._leg_state(index, rec["original_leg_id"]) == "DISCONNECTED":
            if rec["stage"] == CONSULT:
                await self._terminate(rec, index,
                                      "original_consultant_disconnected")
            else:
                await self._terminate(rec, index,
                                      "original_consultant_disconnected")

    # ==================================================================
    # 录制授权（来电默认未授权）
    # ==================================================================
    async def grant_recording_consent(self, rid: str) -> dict[str, Any]:
        """来电人为本次接待开启一轮录制授权。

        * 接待必须仍在通话中：结束后不能再授权（但仍可撤回）；
        * 同一接待至多一轮在录：已有 GRANTED 轮次时重复授权只返回原编号，
          要开启下一轮必须先撤回当前轮；
        * 授权在接口确认后立即生效，之后新接收的片段必须落入本轮范围。
        """
        async with self.lock:
            rec = await self.store.get_reception(rid)
            if rec is None:
                raise NotFound(f"接待 {rid} 不存在")
            if rec["state"] != "ACTIVE":
                raise Conflict(
                    f"接待 {rid} 已结束，不能再开启录制授权；"
                    "已有授权仍可按编号撤回")
            existing = await self.store.active_consent(rid)
            if existing is not None:
                # 幂等：重复提交同一授权操作只返回原编号
                return self._consent_view(existing, replayed=True)
            ts = now()
            cid = consent_id()
            await self.store.insert_consent({
                "consent_id": cid, "reception_id": rid, "state": "GRANTED",
                "granted_at": ts, "withdrawn_at": None,
                "created_at": ts, "updated_at": ts,
            })
            return self._consent_view(
                await self.store.get_consent(cid), replayed=False)

    async def withdraw_recording_consent(
        self, rid: str, cid: str
    ) -> dict[str, Any]:
        """按授权编号撤回；撤回立即让该编号下整个录制范围退出质检回放，
        包括已经入账的片段。接待结束后仍可撤回。"""
        async with self.lock:
            rec = await self.store.get_reception(rid)
            if rec is None:
                raise NotFound(f"接待 {rid} 不存在")
            consent = await self.store.get_consent(cid)
            if consent is None or consent["reception_id"] != rid:
                raise NotFound(
                    f"接待 {rid} 下不存在授权编号 {cid}")
            if consent["state"] == "WITHDRAWN":
                # 幂等：重复撤回返回同一结果，绝不复活旧内容
                return self._consent_view(consent, replayed=True)
            await self.store.withdraw_consent(cid, now())
            return self._consent_view(
                await self.store.get_consent(cid), replayed=False)

    async def list_consents(self, rid: str) -> list[dict[str, Any]]:
        async with self.lock:
            rec = await self.store.get_reception(rid)
            if rec is None:
                raise NotFound(f"接待 {rid} 不存在")
            return [self._consent_view(c)
                    for c in await self.store.list_consents(rid)]

    # ==================================================================
    # 媒体片段入账（模拟器 media.fragment 事件）
    # ==================================================================
    async def ingest_fragment_event(self, payload: dict[str, Any]) -> None:
        """消费模拟器的 media.fragment 回报。

        关键规则：
        * 事件号去重 + (接待,片段号) 首次写入不可变：重放/重试不重复计入、
          不改变第一次的归属；同号不同内容直接拒绝入账；
        * 资格结论采用模拟器在**接收当时**按真实音路写下的结果，
          绝不用入账时刻或回放时刻的桥状态重新判定；
        * 授权轮次按「授权生效 <= 模拟器接收时刻 < 撤回时刻」匹配，
          因此授权接口确认之后新接收的片段一定看得到本次决定。
        """
        async with self.lock:
            event_id = payload.get("event_id")
            data = payload.get("data") or {}
            rid = data.get("reception_id")
            seq = data.get("seq")
            if not event_id or not rid or seq is None or \
                    "leg_id" not in data or "text" not in data:
                # 畸形事件：无法入账，不回 5xx 触发模拟器无限重投
                return
            if await self.store.get_fragment_by_event(event_id) is not None:
                return  # 同事件号重放：首次归属保持不变
            rec = await self.store.get_reception(rid)
            if rec is None:
                # 不认识的接待：不回 5xx 让模拟器无限重投，忽略即可
                return
            prior = await self.store.get_fragment_by_seq(rid, seq)
            if prior is not None:
                # 同号不同内容：模拟器侧已 409 拦截，这里做防御性兜底——
                # 不插入、不覆盖首条，也不回 5xx 让模拟器无限重投
                if prior["text"] != data.get("text") or \
                        prior["leg_id"] != data.get("leg_id"):
                    return
                return  # 同内容不同事件号：不重复计入
            leg_id = data["leg_id"]
            leg_info = await self.store.get_reception_leg(rid, leg_id)
            if leg_info is None:
                # 说话腿不属于该接待：按音路不合格处理，仅留痕不入质检
                speaker_role, consultant = "unknown", None
            else:
                speaker_role = leg_info["role"]
                consultant = leg_info["consultant_id"]
            sim_received_at = float(data["received_at"])
            consent = await self._consent_effective_at(rid, sim_received_at)
            ts = now()
            await self.store.insert_fragment({
                "event_id": event_id,
                "reception_id": rid,
                "seq": seq,
                "leg_id": leg_id,
                "speaker_role": speaker_role,
                "consultant_id": consultant,
                "text": data["text"],
                "sim_received_at": sim_received_at,
                "ingested_at": ts,
                "eligible": 1 if data.get("eligible") else 0,
                "reason": data.get("reason") or "unknown",
                "evidence": json.dumps(data.get("evidence") or {},
                                       sort_keys=True),
                "consent_id": consent["consent_id"] if consent else None,
            })

    async def _consent_effective_at(
        self, rid: str, at: float
    ) -> dict[str, Any] | None:
        """返回在给定时刻（片段被模拟器接收的时刻）实际生效的授权轮次。

        生效区间为 [granted_at, withdrawn_at)：撤回时刻起该轮立即失效；
        撤回后重新授权产生的新轮次互不影响，旧轮撤回不影响新一轮。
        """
        for c in await self.store.list_consents(rid):
            if c["granted_at"] > at:
                continue
            if c["withdrawn_at"] is not None and c["withdrawn_at"] <= at:
                continue
            return c
        return None

    # ==================================================================
    # 质检回放
    # ==================================================================
    async def qa_replay(self, rid: str) -> dict[str, Any]:
        """按接待编号组装质检回放。

        只返回同时满足以下条件的片段：
        1. 模拟器接收当时音路合格（来电腿 + 一条顾问腿、唯一两人桥）；
        2. 接收时刻处于某轮授权生效区间内，且该轮**当前仍未撤回**。
        未授权片段、等待/私聊片段、已撤回轮次下的片段一律取不到；
        查询时实时计算，撤回成功后的新请求立刻反映撤回结果，
        服务重启、旧回报重放、同号重试都不会让旧内容重新出现。
        顺序按模拟器接收顺序（sim_received_at, rowid）。
        """
        async with self.lock:
            rec = await self.store.get_reception(rid)
            if rec is None:
                raise NotFound(f"接待 {rid} 不存在")
            fragments = await self.store.list_fragments(rid)
            total = len(fragments)
            if total == 0:
                # 功能上线前没有媒体记录的历史接待：明确显示无可用记录
                return {
                    "reception_id": rid,
                    "state": rec["state"],
                    "record_available": False,
                    "reason": "no_media_record",
                    "message": "该接待没有任何媒体片段记录，无可用质检回放",
                    "consents": [self._consent_view(c)
                                 for c in await self.store.list_consents(rid)],
                    "fragments": [],
                    "counts": {"received": 0, "eligible": 0,
                               "visible": 0, "withheld": 0},
                }
            active = {
                c["consent_id"]
                for c in await self.store.list_consents(rid)
                if c["state"] == "GRANTED"
            }
            visible, eligible_total = [], 0
            for f in fragments:
                is_eligible = bool(f["eligible"])
                if is_eligible:
                    eligible_total += 1
                if is_eligible and f["consent_id"] and \
                        f["consent_id"] in active:
                    visible.append(self._fragment_view(f))
            if visible:
                reason, message = "ok", "质检回放可用"
            elif active:
                # 还有在录轮次，但没有落入授权范围的合格片段
                # （未授权片段、等待/私聊片段等）
                reason, message = (
                    "no_authorized_eligible_fragment",
                    "该接待没有处于授权范围内的合格片段，无可用质检回放")
            else:
                # 不存在任何在录轮次：从未授权，或授权已全部撤回
                ever_granted = any(
                    c["state"] == "WITHDRAWN"
                    for c in await self.store.list_consents(rid))
                if ever_granted:
                    reason, message = (
                        "all_withdrawn",
                        "该接待的录制授权已全部撤回，无可用质检回放")
                else:
                    reason, message = (
                        "not_authorized",
                        "来电人从未授权录制，无可用质检回放")
            return {
                "reception_id": rid,
                "state": rec["state"],
                "record_available": bool(visible),
                "reason": reason,
                "message": message,
                "consents": [self._consent_view(c)
                             for c in await self.store.list_consents(rid)],
                "fragments": visible,
                "counts": {
                    "received": total,
                    "eligible": eligible_total,
                    "visible": len(visible),
                    "withheld": total - len(visible),
                },
            }

    def _consent_view(self, c: dict[str, Any], replayed: bool = False) -> dict[str, Any]:
        return {
            "consent_id": c["consent_id"],
            "reception_id": c["reception_id"],
            "state": c["state"],
            "granted_at": c["granted_at"],
            "withdrawn_at": c["withdrawn_at"],
            "replayed": replayed,
        }

    def _fragment_view(self, f: dict[str, Any]) -> dict[str, Any]:
        return {
            "seq": f["seq"],
            "speaker": {
                "role": f["speaker_role"],
                "leg_id": f["leg_id"],
                "consultant_id": f["consultant_id"],
            },
            "text": f["text"],
            "sim_received_at": f["sim_received_at"],
            "consent_id": f["consent_id"],
        }

    # ==================================================================
    # 组装对外视图
    # ==================================================================
    def _decorate(self, rec: dict[str, Any]) -> dict[str, Any]:
        stage = rec["stage"]
        caller_waiting = rec["state"] == "ACTIVE" and stage in (
            DIALING, CONSULT, COMPLETING, RESTORING, TERMINATING)
        return {
            "reception_id": rec["id"],
            "state": rec["state"],
            "stage": stage,
            "caller": {
                "phone": rec["caller_phone"],
                "leg_id": rec["caller_leg_id"],
            },
            "original_consultant": rec["original_consultant"],
            "successor_consultant": rec["successor_consultant"],
            "primary_bridge_id": rec["primary_bridge_id"],
            "consult_bridge_id": rec["consult_bridge_id"],
            "caller_waiting": caller_waiting,
            "in_consultation": stage == CONSULT,
            "end_reason": rec["end_reason"],
            "created_at": rec["created_at"],
            "updated_at": rec["updated_at"],
        }

    # ==================================================================
    # 小工具
    # ==================================================================
    async def _require_consultant(self, consultant_id: str) -> dict[str, Any]:
        c = await self.store.get_consultant(consultant_id)
        if c is None:
            raise NotFound(f"顾问 {consultant_id} 不存在")
        return c

    async def _require_active_reception(self, rid: str) -> dict[str, Any]:
        rec = await self.store.get_reception(rid)
        if rec is None:
            raise NotFound(f"接待 {rid} 不存在")
        if rec["state"] != "ACTIVE":
            raise Conflict(f"接待 {rid} 已结束（{rec['end_reason']}）")
        return rec

    async def _require_snapshot(self) -> dict[str, Any]:
        snapshot = await self._safe_snapshot()
        if snapshot is None:
            raise SimUnavailable("电话模拟器暂不可用，命令已记录，请稍后重试")
        return snapshot
