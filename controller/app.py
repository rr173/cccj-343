"""通话控制后端 HTTP 路由与应用装配。"""
from __future__ import annotations

import os
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from simulator.client import SimClient

from .db import ControllerStore
from .service import (
    CallControlService,
    Conflict,
    NotFound,
    SimUnavailable,
)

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
