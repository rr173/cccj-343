"""预付费接待：账户充值、并发预留、受理与结算编排。

职责划分
========
* **控制器**：账户可用余额与在途预留、请求号幂等、顾问席位确认、
  受理时一次性预留完整上限、结束时按模拟器确认的用量结算并退回未用时长。
* **模拟器**：按真实音路与墙上时钟累计毫秒、额度用尽自行切断音路。
  控制器即使在结算时联系不到模拟器，也只保留预留（HELD），绝不臆测用量。

关键不变量
==========
1. 同一账户所有未结束接待的预留之和永不超过已充值总额：
   `balance_ms + reserved_ms` 恒定等于累计充值减去已确认用量；
   预留用条件 UPDATE 原子完成，并发请求只能使用尚未预留的余额。
2. 充值只增加可用余额，绝不修改任何已受理接待的 `limit_ms`。
3. 请求号按账户维度幂等：同号同内容返回原结果，同号不同内容冲突。
4. 结算只发生一次：先向模拟器取回已确认用量，再以单事务释放预留并落
   用量/退回时长；重复回报、重启都不会重复扣费或退款。
5. 预付费接待本身仍是普通接待（同一张 receptions 表），因此暖转接、
   挂机等既有入口全部沿用；普通接待与排队回呼不进入本表。
"""
from __future__ import annotations

import hashlib
import json
import uuid
from typing import Any

from .common import Conflict, NotFound, now
from .db import ControllerStore
from .ids import reception_id

PENDING, SETTLED, HELD = "PENDING", "SETTLED", "HELD"
TOPUP, RECEPTION = "topup", "reception"


def _fingerprint(kind: str, payload: dict[str, Any]) -> str:
    raw = json.dumps({"kind": kind, **payload}, sort_keys=True,
                     ensure_ascii=False)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class PrepaidService:
    """公开查询/变更方法自行获取全局锁（与回呼一致）；
    以 `_locked` 语义供主服务在已持锁时调用的方法（on_reception_ended /
    converge / register_successor）不再加锁，避免不可重入死锁。"""

    def __init__(self, store: ControllerStore, sim: Any, lock: Any, core: Any):
        self.store = store
        self.sim = sim
        self.lock = lock
        self.core = core  # CallControlService：复用确定性命令号与对账

    # ==================================================================
    # 充值
    # ==================================================================
    async def top_up(
        self, account_id: str, request_id: str, amount_ms: int
    ) -> dict[str, Any]:
        async with self.lock:
            return await self._top_up(account_id, request_id, amount_ms)

    async def _top_up(
        self, account_id: str, request_id: str, amount_ms: int
    ) -> dict[str, Any]:
        account_id = (account_id or "").strip()
        request_id = (request_id or "").strip()
        if not account_id:
            raise Conflict("账户编号不能为空")
        if not request_id:
            raise Conflict("请求号不能为空")
        self._require_positive_ms(amount_ms)
        existing = await self.store.get_prepaid_request(account_id, request_id)
        if existing is not None:
            if existing["kind"] == TOPUP and existing["fingerprint"] == \
                    _fingerprint(TOPUP, {"amount_ms": amount_ms}):
                topup = await self.store.get_prepaid_topup(existing["topup_id"])
                return self._topup_view(topup, replayed=True)
            raise Conflict(
                f"账户 {account_id} 的请求号 {request_id} 已用于另一内容，"
                "同一请求号不允许复用")
        await self.store.insert_prepaid_account(account_id, now())
        ts = now()
        topup_id = f"topup-{uuid.uuid4().hex[:12]}"
        account = await self.store.credit_prepaid_account(
            account_id, amount_ms, ts)
        await self.store.insert_prepaid_topup({
            "topup_id": topup_id, "account_id": account_id,
            "request_id": request_id, "amount_ms": amount_ms,
            "balance_after_ms": account["balance_ms"], "created_at": ts,
        })
        await self.store.insert_prepaid_request({
            "account_id": account_id, "request_id": request_id,
            "kind": TOPUP,
            "fingerprint": _fingerprint(TOPUP, {"amount_ms": amount_ms}),
            "topup_id": topup_id, "reception_id": None, "created_at": ts,
        })
        return self._topup_view(
            await self.store.get_prepaid_topup(topup_id), replayed=False)

    # ==================================================================
    # 发起预付费接待
    # ==================================================================
    async def request_reception(
        self, account_id: str, request_id: str, caller_phone: str,
        consultant_id: str, limit_ms: int,
    ) -> dict[str, Any]:
        async with self.lock:
            return await self._request_reception(
                account_id, request_id, caller_phone, consultant_id, limit_ms)

    async def _request_reception(
        self, account_id: str, request_id: str, caller_phone: str,
        consultant_id: str, limit_ms: int,
    ) -> dict[str, Any]:
        account_id = (account_id or "").strip()
        request_id = (request_id or "").strip()
        caller_phone = (caller_phone or "").strip()
        consultant_id = (consultant_id or "").strip()
        if not account_id:
            raise Conflict("账户编号不能为空")
        if not request_id:
            raise Conflict("请求号不能为空")
        if not caller_phone:
            raise Conflict("来电号码不能为空")
        if not consultant_id:
            raise Conflict("顾问编号不能为空")
        self._require_positive_ms(limit_ms)

        payload = {"caller_phone": caller_phone,
                   "consultant_id": consultant_id, "limit_ms": limit_ms}
        existing = await self.store.get_prepaid_request(account_id, request_id)
        if existing is not None:
            if existing["kind"] == RECEPTION and existing["fingerprint"] == \
                    _fingerprint(RECEPTION, payload):
                prec = await self.store.get_prepaid_reception(
                    existing["reception_id"])
                return await self._reception_view(prec, replayed=True)
            raise Conflict(
                f"账户 {account_id} 的请求号 {request_id} 已用于另一内容，"
                "同一请求号不允许复用")

        account = await self.store.get_prepaid_account(account_id)
        if account is None:
            raise NotFound(f"账户 {account_id} 不存在，请先充值")
        # 受理前同时确认顾问可用；席位被占用时不得预留、不得产生电话腿
        consultant = await self.store.get_consultant(consultant_id)
        if consultant is None:
            raise NotFound(f"顾问 {consultant_id} 不存在")
        if consultant["status"] != "FREE":
            raise Conflict(
                f"顾问 {consultant_id} 正忙（接待 {consultant['reception_id']}），"
                "无法受理预付费接待")

        rid = reception_id()
        caller_leg = f"leg-{rid}-caller"
        orig_leg = f"leg-{rid}-original"
        bridge = f"br-{rid}-reception"
        ts = now()
        # 原子预留 + 落接待/请求/腿/席位：余额不足时不留下任何痕迹
        reserved = await self.store.prepaid_admission(
            account_id=account_id, amount_ms=limit_ms,
            reception_row={
                "id": rid, "state": "ACTIVE", "stage": "INIT",
                "caller_phone": caller_phone, "caller_leg_id": caller_leg,
                "original_leg_id": orig_leg, "successor_leg_id": None,
                "primary_bridge_id": bridge, "consult_bridge_id": None,
                "original_consultant": consultant_id,
                "successor_consultant": None, "end_reason": None,
                "created_at": ts, "updated_at": ts,
            },
            prepaid_row={
                "reception_id": rid, "account_id": account_id,
                "request_id": request_id, "caller_phone": caller_phone,
                "consultant_id": consultant_id, "limit_ms": limit_ms,
                "state": "ACTIVE", "settlement_state": PENDING,
                "used_ms": None, "returned_ms": None, "sim_state": None,
                "end_reason": None, "created_at": ts, "updated_at": ts,
            },
            request_row={
                "account_id": account_id, "request_id": request_id,
                "kind": RECEPTION,
                "fingerprint": _fingerprint(RECEPTION, payload),
                "topup_id": None, "reception_id": rid, "created_at": ts,
            },
            consultant_id=consultant_id,
            legs=[(caller_leg, "caller", None),
                  (orig_leg, "consultant", consultant_id)],
            now=ts,
        )
        if not reserved:
            raise Conflict(
                f"账户 {account_id} 可用余额不足：本次需预留 {limit_ms}ms，"
                f"当前可用 {account['balance_ms']}ms")

        # 先让模拟器登记预付费账本与腿身份，再建立电话腿/桥。
        # 命令号确定性派生，重试/重启复用同一次登记。
        cid = await self.core._issue(rid, "prepaid-open", "prepaid_open", {
            "reception_id": rid, "account_id": account_id,
            "request_id": request_id, "limit_ms": limit_ms,
        })
        entry = await self.store.get_ledger_entry(cid)
        if entry is not None and entry["status"] == "FAILED":
            # 模拟器明确拒绝登记：不留任何痕迹（尚未发任何电话腿命令）
            await self.store.prepaid_abort_admission(
                reception_id=rid, account_id=account_id,
                request_id=request_id, reserved_ms=limit_ms,
                consultant_id=consultant_id, now=now())
            raise Conflict("模拟器拒绝登记预付费接待，已撤销本次受理")
        await self._register_leg(rid, caller_leg, "caller", None)
        await self._register_leg(rid, orig_leg, "consultant", consultant_id)
        await self.core._issue(rid, "create-caller", "create_leg",
                               {"leg_id": caller_leg, "leg_type": "caller"})
        await self.core._issue(rid, "create-original", "create_leg",
                               {"leg_id": orig_leg, "leg_type": "consultant"})
        await self.core._issue(rid, "answer-caller", "answer_leg",
                               {"leg_id": caller_leg})
        await self.core._issue(rid, "answer-original", "answer_leg",
                               {"leg_id": orig_leg})
        await self.core._issue(rid, "bridge-reception", "bridge_legs",
                               {"bridge_id": bridge,
                                "leg_ids": [caller_leg, orig_leg]})
        await self.core._converge_by_id(rid)
        return await self._reception_view(
            await self.store.get_prepaid_reception(rid), replayed=False)

    # ==================================================================
    # 暖转接：把接任腿登记到模拟器的预付费账本
    # ==================================================================
    async def register_successor(
        self, rid: str, leg_id: str, consultant_id: str
    ) -> None:
        prec = await self.store.get_prepaid_reception(rid)
        if prec is None:
            return
        await self._register_leg(rid, leg_id, "consultant", consultant_id)

    async def _register_leg(
        self, rid: str, leg_id: str, role: str, consultant_id: str | None
    ) -> None:
        await self.core._issue(rid, f"prepaid-leg-{leg_id}",
                               "prepaid_register_leg", {
                                   "reception_id": rid, "leg_id": leg_id,
                                   "role": role,
                                   "consultant_id": consultant_id,
                               })

    # ==================================================================
    # 接待结束：按模拟器确认用量结算
    # ==================================================================
    async def on_reception_ended(
        self, rid: str, end_reason: str | None
    ) -> None:
        """在 `_terminate` 落 ENDED 之后调用；幂等。"""
        prec = await self.store.get_prepaid_reception(rid)
        if prec is None:
            return
        if prec["state"] != "ENDED" or prec["end_reason"] != end_reason:
            await self.store.update_prepaid_reception(rid, {
                "state": "ENDED", "end_reason": end_reason,
            }, now())
            prec = await self.store.get_prepaid_reception(rid)
        if prec["settlement_state"] == SETTLED:
            return
        await self._try_settle(prec)

    async def _try_settle(self, prec: dict[str, Any]) -> None:
        rid = prec["reception_id"]
        limit = int(prec["limit_ms"])
        # 结算必须由模拟器确认用量：先凭确定性命令号关闭（幂等），
        # 再读模拟器账本里的最终用量。重试/重启复用同一次关闭。
        await self._issue_close(rid)
        report = await self.sim.prepaid_report(rid)
        if report is None:
            # 模拟器不可达：电话结果未定，保留预留，等对账重试
            await self.store.update_prepaid_reception(rid, {
                "settlement_state": HELD, "sim_state": "unknown"}, now())
            return
        state = report.get("state")
        if state not in ("FINALIZED", "absent"):
            # 关闭尚未落实（仍 ACTIVE/EXHAUSTED）：保留预留继续重试
            await self.store.update_prepaid_reception(rid, {
                "settlement_state": HELD, "sim_state": state}, now())
            return
        used = 0 if state == "absent" else int(report.get("used_ms") or 0)
        used = max(0, min(used, limit))
        returned = limit - used
        committed = await self.store.prepaid_settlement(
            reception_id=rid, account_id=prec["account_id"],
            reserved_ms=limit, returned_ms=returned, used_ms=used,
            sim_state=state, end_reason=prec["end_reason"] or "ended",
            now=now())
        if committed:
            await self.store.update_prepaid_reception(rid, {
                "used_ms": used, "returned_ms": returned,
                "sim_state": state}, now())

    async def _issue_close(self, rid: str) -> None:
        await self.core._issue(rid, "prepaid-close", "prepaid_close",
                               {"reception_id": rid})

    # ==================================================================
    # 对账：发现模拟器已耗尽/已结算的接待并完成收尾
    # ==================================================================
    async def converge(self) -> None:
        """由后台对账循环在已持有全局锁时调用。

        * 模拟器账本已耗尽：结束接待（模拟器已自行切断音路），再结算；
        * 主接待已结束但结算未完成：重试结算（重启后继续收尾）。
        """
        for prec in await self.store.list_prepaid_receptions():
            rid = prec["reception_id"]
            rec = await self.store.get_reception(rid)
            if rec is None:
                continue
            if rec["state"] == "ACTIVE":
                report = await self.sim.prepaid_report(rid)
                if report is None:
                    continue
                if report.get("state") in ("EXHAUSTED", "FINALIZED"):
                    # 模拟器已停止该接待音路（或已结算）：按终态收尾
                    await self.core._terminate(
                        rec, await self.core._index_or_empty(),
                        "prepaid_exhausted")
                continue
            # 主接待已结束：完成仍未结清的结算
            if prec["settlement_state"] != SETTLED:
                latest = await self.store.get_prepaid_reception(rid)
                if latest["state"] != "ENDED":
                    await self.store.update_prepaid_reception(rid, {
                        "state": "ENDED",
                        "end_reason": rec.get("end_reason") or "ended",
                    }, now())
                    latest = await self.store.get_prepaid_reception(rid)
                await self._try_settle(latest)

    # ==================================================================
    # 查询视图
    # ==================================================================
    async def account_view(self, account_id: str) -> dict[str, Any]:
        async with self.lock:
            account = await self.store.get_prepaid_account(account_id)
            if account is None:
                raise NotFound(f"账户 {account_id} 不存在")
            receptions = []
            for prec in await self.store.list_prepaid_receptions(account_id):
                receptions.append(await self._settlement_view(prec))
            return {
                "account_id": account_id,
                "available_ms": account["balance_ms"],
                "reserved_ms": account["reserved_ms"],
                "total_ms": account["balance_ms"] + account["reserved_ms"],
                "receptions": receptions,
            }

    async def reception_view(self, rid: str) -> dict[str, Any]:
        async with self.lock:
            prec = await self.store.get_prepaid_reception(rid)
            if prec is None:
                raise NotFound(f"接待 {rid} 不是预付费接待")
            return await self._reception_view(prec, replayed=False)

    async def list_receptions(self) -> list[dict[str, Any]]:
        async with self.lock:
            return [await self._settlement_view(p)
                    for p in await self.store.list_prepaid_receptions()]

    async def _reception_view(
        self, prec: dict[str, Any] | None, replayed: bool
    ) -> dict[str, Any]:
        if prec is None:
            raise NotFound("预付费接待不存在")
        view = await self._settlement_view(prec)
        if prec["settlement_state"] != SETTLED and prec["state"] == "ACTIVE":
            # 未结清时附带模拟器实时用量（尽力而为；取不到不影响接口）
            report = await self.sim.prepaid_report(prec["reception_id"])
            if report is not None:
                view["live"] = {
                    "used_ms": report.get("used_ms"),
                    "remaining_ms": report.get("remaining_ms"),
                    "billing": bool(report.get("billing_active")),
                    "sim_state": report.get("state"),
                }
        rec = await self.store.get_reception(prec["reception_id"])
        if rec is not None:
            core_view = self.core._decorate(rec)
            view["reception"] = {
                "state": core_view["state"], "stage": core_view["stage"],
                "end_reason": core_view["end_reason"],
            }
        view["replayed"] = replayed
        return view

    async def _settlement_view(self, prec: dict[str, Any]) -> dict[str, Any]:
        settled = prec["settlement_state"] == SETTLED
        return {
            "reception_id": prec["reception_id"],
            "account_id": prec["account_id"],
            "request_id": prec["request_id"],
            "caller_phone": prec["caller_phone"],
            "consultant_id": prec["consultant_id"],
            "limit_ms": prec["limit_ms"],
            "state": prec["state"],
            "settlement": {
                "state": prec["settlement_state"],
                "used_ms": prec["used_ms"] if settled else None,
                "returned_ms": prec["returned_ms"] if settled else None,
                "sim_state": prec["sim_state"],
            },
            "end_reason": prec["end_reason"],
            "created_at": prec["created_at"],
            "updated_at": prec["updated_at"],
        }

    @staticmethod
    def _topup_view(topup: dict[str, Any], replayed: bool) -> dict[str, Any]:
        return {
            "topup_id": topup["topup_id"],
            "account_id": topup["account_id"],
            "request_id": topup["request_id"],
            "amount_ms": topup["amount_ms"],
            "balance_after_ms": topup["balance_after_ms"],
            "created_at": topup["created_at"],
            "replayed": replayed,
        }

    @staticmethod
    def _require_positive_ms(value: Any) -> None:
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise Conflict("毫秒数必须为正整数")
