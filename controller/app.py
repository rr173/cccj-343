"""通话控制后端 HTTP 路由与应用装配。"""
from __future__ import annotations

import os
import secrets
from typing import Any

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field

from simulator.client import SimClient

from .common import Conflict, NotFound, SimUnavailable
from .db import ControllerStore
from .service import CallControlService

SEED_CONSULTANTS = [
    ("c-alice", "Alice 顾问"),
    ("c-bob", "Bob 顾问"),
    ("c-carol", "Carol 顾问"),
]


class IntakeIn(BaseModel):
    caller_phone: str = Field(..., examples=["13800001111"])
    consultant_id: str


class TransferIn(BaseModel):
    successor_consultant: str


class SimEventIn(BaseModel):
    event_id: str
    event_type: str
    leg_id: str
    data: dict[str, Any] = Field(default_factory=dict)
    occurred_at: float | None = None


class WithdrawConsentIn(BaseModel):
    consent_id: str = Field(..., description="要撤回的授权编号")


class CallbackIn(BaseModel):
    caller_phone: str = Field(..., examples=["13800001111"],
                              description="回呼号码")
    consultant_pool: list[str] = Field(
        ..., min_length=1,
        description="可接待的顾问编号集合（非空、自动去重并按升序规范化）")


class RingTimeoutIn(BaseModel):
    ring_timeout_seconds: float = Field(..., gt=0,
                                        description="响铃超时时限（秒）")


class PrepaidTopUpIn(BaseModel):
    request_id: str = Field(..., min_length=1,
                            description="账户内唯一的充值请求号（幂等键）")
    amount_ms: int = Field(..., gt=0, description="充值毫秒数（正整数）")


class PrepaidReceptionIn(BaseModel):
    request_id: str = Field(..., min_length=1,
                            description="账户内唯一的接待请求号（幂等键）")
    caller_phone: str = Field(..., min_length=1, description="来电号码")
    consultant_id: str = Field(..., min_length=1, description="指定顾问")
    limit_ms: int = Field(..., gt=0, description="本次愿意预留的上限（正整数毫秒）")


def create_app(
    controller_db: str | None = None,
    sim_base_url: str | None = None,
    sim_transport: Any = None,
) -> FastAPI:
    controller_db = controller_db or os.environ.get(
        "CONTROLLER_DB", "/tmp/warm-transfer/controller.db"
    )
    sim_base_url = sim_base_url or os.environ.get(
        "SIMULATOR_URL", "http://127.0.0.1:8100"
    )
    os.makedirs(os.path.dirname(controller_db) or ".", exist_ok=True)

    app = FastAPI(title="暖转接通话控制后端", version="1.0.0")
    app.state.store = ControllerStore(controller_db)
    app.state.sim_client = SimClient(sim_transport, base_url=sim_base_url)
    app.state.service = CallControlService(app.state.store, app.state.sim_client)

    @app.on_event("startup")
    async def _startup() -> None:
        import time as _t

        await app.state.store.connect()
        for cid, name in SEED_CONSULTANTS:
            await app.state.store.upsert_consultant(cid, name, _t.time())
        app.state.service.start_reconciler()  # 重启后继续核清未决命令

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        await app.state.service.stop_reconciler()
        await app.state.sim_client.aclose()
        await app.state.store.close()

    svc: CallControlService = app.state.service

    # ---------------- 质检凭证（本地演示用，可由环境变量配置） ----------------
    qa_user = os.environ.get("QA_BASIC_USER", "qa")
    qa_pass = os.environ.get("QA_BASIC_PASSWORD", "qa-password")
    qa_security = HTTPBasic(realm="quality-inspection")

    async def require_qa(
        credentials: HTTPBasicCredentials = Depends(qa_security),
    ) -> str:
        ok_user = secrets.compare_digest(credentials.username, qa_user)
        ok_pass = secrets.compare_digest(credentials.password, qa_pass)
        if not (ok_user and ok_pass):
            raise HTTPException(
                status_code=401,
                detail="质检凭证无效",
                headers={"WWW-Authenticate":
                         'Basic realm="quality-inspection"'},
            )
        return credentials.username

    # ---------------- 异常映射 ----------------
    @app.exception_handler(Conflict)
    async def _conflict(_: Request, exc: Conflict):
        return JSONResponse(status_code=409, content={"error": str(exc)})

    @app.exception_handler(NotFound)
    async def _not_found(_: Request, exc: NotFound):
        return JSONResponse(status_code=404, content={"error": str(exc)})

    @app.exception_handler(SimUnavailable)
    async def _sim_down(_: Request, exc: SimUnavailable):
        return JSONResponse(
            status_code=503,
            content={"error": str(exc), "hint": "命令已落台账，恢复后自动对账"},
        )

    # ---------------- 来电受理 ----------------
    @app.post("/receptions", status_code=201)
    async def intake(body: IntakeIn):
        return await svc.intake(body.caller_phone, body.consultant_id)

    @app.get("/receptions")
    async def list_receptions():
        overview = await svc.overview()
        return overview["receptions"]

    @app.get("/receptions/{reception_id}")
    async def reception_status(reception_id: str):
        return await svc.reception_status(reception_id)

    @app.post("/receptions/{reception_id}/hangup")
    async def caller_hangup(reception_id: str):
        return await svc.caller_hangup(reception_id)

    # ---------------- 暖转接 ----------------
    @app.post("/receptions/{reception_id}/transfers", status_code=202)
    async def start_transfer(reception_id: str, body: TransferIn):
        return await svc.start_transfer(reception_id, body.successor_consultant)

    @app.post("/receptions/{reception_id}/transfers/accept", status_code=202)
    async def accept_transfer(reception_id: str):
        return await svc.accept_transfer(reception_id)

    @app.post("/receptions/{reception_id}/transfers/reject", status_code=202)
    async def reject_transfer(reception_id: str):
        return await svc.reject_transfer(reception_id)

    @app.post("/receptions/{reception_id}/transfers/cancel", status_code=202)
    async def cancel_transfer(reception_id: str):
        return await svc.cancel_transfer(reception_id)

    @app.post("/receptions/{reception_id}/transfers/complete", status_code=202)
    async def complete_transfer(reception_id: str):
        return await svc.complete_transfer(reception_id)

    # ---------------- 录制授权与撤回（来电人侧） ----------------
    @app.post("/receptions/{reception_id}/recording/consent")
    async def grant_consent(reception_id: str):
        """来电人为本次接待授权录制；重复提交只返回原授权编号。"""
        return await svc.grant_recording_consent(reception_id)

    @app.post("/receptions/{reception_id}/recording/withdraw")
    async def withdraw_consent(reception_id: str, body: WithdrawConsentIn):
        """按编号撤回授权，立即把该轮范围移出质检回放（通话结束后亦可）。"""
        return await svc.withdraw_recording_consent(
            reception_id, body.consent_id)

    @app.get("/receptions/{reception_id}/recording/consents")
    async def list_consents(reception_id: str):
        return await svc.list_consents(reception_id)

    # ---------------- 质检回放（质检凭证保护） ----------------
    @app.get("/receptions/{reception_id}/qa/replay")
    async def qa_replay(
        reception_id: str, _qa_user: str = Depends(require_qa)
    ):
        """按接待编号读取回放：仅含接收当时音路合格且授权仍有效的片段，
        按模拟器接收顺序返回，可区分来电人与当时的接待顾问。"""
        return await svc.qa_replay(reception_id)

    # ---------------- 排队回呼 ----------------
    @app.post("/callbacks", status_code=201)
    async def request_callback(body: CallbackIn):
        """登记回呼申请：同号同内容重试返回同一申请，内容冲突 409 拒绝。"""
        return await svc.callbacks.request_callback(
            body.caller_phone, body.consultant_pool)

    @app.get("/callbacks")
    async def list_callbacks(group: str | None = None):
        """查看回呼申请；可按 group 过滤：
        queued（排队）/ dialing（回呼中）/ connected（已接通）/
        not_connected（未接通）/ canceling（撤销处理中）。"""
        return await svc.callbacks.list_callbacks(group)

    @app.get("/callbacks/{callback_id}")
    async def get_callback(callback_id: str):
        return await svc.callbacks.get_callback(callback_id)

    @app.post("/callbacks/{callback_id}/cancel")
    async def cancel_callback(callback_id: str):
        """撤销尚未接通的申请；与电话动作相遇返回 202 处理中，
        已实际接通则返回该接待编号，之后走正常挂机流程。"""
        status, view = await svc.callbacks.cancel_callback(callback_id)
        return JSONResponse(status_code=status, content=view)

    @app.get("/callbacks-config/ring-timeout")
    async def get_ring_timeout():
        return {"ring_timeout_seconds": await svc.callbacks.get_ring_timeout()}

    @app.put("/callbacks-config/ring-timeout")
    async def set_ring_timeout(body: RingTimeoutIn):
        seconds = await svc.callbacks.set_ring_timeout(
            body.ring_timeout_seconds)
        return {"ring_timeout_seconds": seconds}

    # ---------------- 预付费接待 ----------------
    @app.post("/prepaid/accounts/{account_id}/topups", status_code=201)
    async def prepaid_top_up(account_id: str, body: PrepaidTopUpIn):
        """为账户充值：同号同内容返回原充值结果，同号不同内容 409。"""
        return await svc.prepaid.top_up(
            account_id, body.request_id, body.amount_ms)

    @app.get("/prepaid/accounts/{account_id}")
    async def prepaid_account(account_id: str):
        """账户可用时长、在途预留与每通接待的结算状态。"""
        return await svc.prepaid.account_view(account_id)

    @app.post("/prepaid/accounts/{account_id}/receptions", status_code=201)
    async def prepaid_reception(account_id: str, body: PrepaidReceptionIn):
        """受理预付费接待：确认顾问可用并一次性预留完整上限后建腿建桥。
        余额不足或席位被占用时 409，且不产生预留或电话腿。"""
        return await svc.prepaid.request_reception(
            account_id, body.request_id, body.caller_phone,
            body.consultant_id, body.limit_ms)

    @app.get("/prepaid/receptions")
    async def prepaid_receptions():
        return await svc.prepaid.list_receptions()

    @app.get("/prepaid/receptions/{reception_id}")
    async def prepaid_reception_status(reception_id: str):
        """查看单通预付费接待：结算状态、结清后的实际用量与退回时长。"""
        return await svc.prepaid.reception_view(reception_id)

    # ---------------- 各方状态 ----------------
    @app.get("/status")
    async def status_overview():
        return await svc.overview()

    @app.get("/consultants")
    async def list_consultants():
        return (await svc.overview())["consultants"]

    @app.get("/receptions/{reception_id}/ledger")
    async def reception_ledger(reception_id: str):
        return await svc.ledger(reception_id)

    @app.get("/ledger")
    async def all_ledger():
        return await svc.ledger()

    @app.post("/internal/reconcile")
    async def force_reconcile():
        """手动触发一次完整对账（测试/演示用）。"""
        await svc.reconcile_all()
        return {"reconciled": True}

    # ---------------- 模拟器事件入口 ----------------
    @app.post("/sim/events")
    async def sim_event(body: SimEventIn):
        return await svc.handle_sim_event(body.model_dump())

    return app


app = create_app()
