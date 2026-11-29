"""模拟器 HTTP 接口。

命令类接口统一为 POST /commands：请求体带 command_id（幂等键）、type、params。
故障注入（config）决定同步响应行为：

* normal：正常执行，回 200 + 命令台账记录（SUCCESS/FAILED）
* delay ：延迟 command_delay_seconds 后再走 normal
* fail  ：明确失败，命令落 FAILED 台账，HTTP 422
* drop  ：响应丢失——命令落 PENDING 台账后直接回 HTTP 504；
          auto_resolve_after>0 时由后台 worker 延迟真正执行。
"""
from __future__ import annotations

import asyncio
import contextlib
import os
from typing import Any

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from .service import FragmentConflict, SimError, SimService
from .store import DEFAULT_CONFIG, Store


class CommandIn(BaseModel):
    command_id: str
    type: str
    params: dict[str, Any] = Field(default_factory=dict)


class FragmentIn(BaseModel):
    reception_id: str = Field(..., description="片段所属接待编号")
    seq: int = Field(..., ge=1, description="该接待内的片段编号，从 1 递增")
    leg_id: str = Field(..., description="说话腿 ID（来电腿或顾问腿）")
    text: str = Field(..., min_length=1, description="短文本片段，代替音频")


class ConfigIn(BaseModel):
    callback_url: str | None = None
    command_faults: dict[str, str] | None = None
    command_delay_seconds: float | None = None
    auto_resolve_after: float | None = None
    event_faults: dict[str, str] | None = None
    event_delay_seconds: float | None = None

    def patch_dict(self) -> dict[str, Any]:
        # exclude_unset：只包含调用方显式给出的字段，
        # 这样显式传 {} 才能真正清空故障 dict，而不是被当成默认值忽略。
        return self.model_dump(exclude_unset=True)


class HangupIn(BaseModel):
    leg_id: str


class RejectIn(BaseModel):
    leg_id: str


class AnswerIn(BaseModel):
    leg_id: str


class ReplayIn(BaseModel):
    event_id: str


def create_app(db_path: str | None = None, event_transport: Any = None) -> FastAPI:
    db_path = db_path or os.environ.get(
        "SIMULATOR_DB", "/tmp/warm-transfer/simulator.db"
    )
    os.makedirs(os.path.dirname(db_path) or ".", exist_ok=True)

    app = FastAPI(title="本地电话模拟器", version="1.0.0")
    app.state.store = Store(db_path)
    app.state.service = SimService(app.state.store, event_transport)

    @app.on_event("startup")
    async def _startup() -> None:
        await app.state.store.connect()
        # 重新接受电话/媒体操作前：落实已到期的预付费切断，并按停机前
        # 最后确认的音路计入停机期间（最多计到耗尽时刻）
        await app.state.service.recover_prepaid()
        app.state.service.start_workers()

    @app.on_event("shutdown")
    async def _shutdown() -> None:
        await app.state.service.stop_workers()
        await app.state.store.close()

    svc: SimService = app.state.service

    # ---------------- 命令 ----------------
    @app.post("/commands")
    async def submit_command(cmd: CommandIn):
        cfg = await app.state.store.get_config()
        faults = cfg.get("command_faults") or {}
        fault = faults.get(cmd.type, "normal")
        if fault == "delay":
            await asyncio.sleep(cfg.get("command_delay_seconds", 1.0))
            fault = "normal"

        if fault == "drop":
            auto = float(cfg.get("auto_resolve_after") or 0.0)
            import time as _t

            await svc.schedule_dropped_command(
                cmd.command_id, cmd.type, cmd.params,
                _t.time() + auto if auto > 0 else 0.0,
            )
            raise HTTPException(
                status_code=504,
                detail={
                    "message": "响应丢失：命令已被模拟器接收（PENDING），"
                               "请凭 command_id 查询原结果",
                    "command_id": cmd.command_id,
                    "query": f"/commands/{cmd.command_id}",
                },
            )

        if fault == "fail":
            # 明确失败：只落 FAILED 台账，无任何电话副作用
            record = await svc.record_explicit_failure(
                cmd.command_id, cmd.type, cmd.params)
            raise HTTPException(status_code=422, detail={
                "message": record["error"],
                "command_id": cmd.command_id,
            })

        record, already = await svc.execute_command(
            cmd.command_id, cmd.type, cmd.params
        )
        if record["status"] == "FAILED":
            raise HTTPException(status_code=422, detail={
                "message": record["error"],
                "command_id": cmd.command_id,
                "replayed": already,
            })
        return {"replayed": already, "command": _decode_command(record)}

    @app.get("/commands/{command_id}")
    async def query_command(command_id: str):
        record = await svc.get_command(command_id)
        if record is None:
            raise HTTPException(status_code=404, detail={
                "message": "命令号不存在：请求可能从未到达模拟器",
                "command_id": command_id,
            })
        return _decode_command(record)

    @app.get("/commands")
    async def list_commands():
        return [_decode_command(r) for r in await svc.list_commands()]

    # ---------------- 状态 ----------------
    @app.get("/snapshot")
    async def get_snapshot():
        return await svc.snapshot()

    # ---------------- 故障注入配置 ----------------
    @app.get("/config")
    async def get_config():
        return await app.state.store.get_config()

    @app.put("/config")
    async def put_config(cfg: ConfigIn):
        current = await app.state.store.get_config()
        current.update(cfg.patch_dict())
        return await app.state.store.set_config(current)

    # ---------------- 模拟真实电话事件（非命令） ----------------
    @app.post("/sim/hangup")
    async def sim_hangup(body: HangupIn):
        """模拟腿在真实电话侧挂机/掉线（来电人挂机、线路中断等）。"""
        try:
            leg = await svc.disconnect_leg(body.leg_id)
        except SimError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        return {"leg": leg}

    @app.post("/sim/reject")
    async def sim_reject(body: RejectIn):
        """模拟来电人在响铃中明确拒接（产生 leg.rejected 事件，区别于掉线）。"""
        try:
            leg = await svc.reject_leg(body.leg_id)
        except SimError as exc:
            raise HTTPException(status_code=422, detail={"message": str(exc)})
        return {"leg": leg}

    @app.post("/sim/answer")
    async def sim_answer(body: AnswerIn):
        """模拟来电人在响铃中真实接听（腿进入 ACTIVE，产生 leg.answered 事件）。"""
        try:
            leg = await svc.answer_leg(body.leg_id)
        except SimError as exc:
            raise HTTPException(status_code=422, detail={"message": str(exc)})
        return {"leg": leg}

    @app.get("/events")
    async def list_events():
        out = []
        for e in await svc.list_events():
            out.append({**e, "data": _safe_json(e["data"])})
        return out

    @app.post("/events/replay")
    async def replay_event(body: ReplayIn):
        try:
            evt = await svc.replay_event(body.event_id)
        except SimError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        return {**evt, "data": _safe_json(evt["data"])}

    # ---------------- 媒体片段（短文本代替音频） ----------------
    @app.post("/media/fragments")
    async def receive_fragment(body: FragmentIn):
        """模拟器接收一个媒体片段。

        在接收的同一时刻按真实腿/桥接拓扑给出回放资格结论并持久化；
        (reception_id, seq) 为幂等键：同号同内容重放回原记录，
        同号不同内容 409 拒绝。接收后以 media.fragment 事件回报控制器，
        回报同样受 event_faults 故障注入约束。
        """
        try:
            record, replayed = await svc.receive_fragment(
                body.reception_id, body.seq, body.leg_id, body.text)
        except FragmentConflict as exc:
            raise HTTPException(status_code=409, detail={"message": str(exc)})
        except SimError as exc:
            raise HTTPException(status_code=422, detail={"message": str(exc)})
        return {"replayed": replayed, "fragment": record}

    @app.get("/media/fragments")
    async def list_fragments(reception_id: str | None = None):
        return await svc.list_fragments(reception_id)

    # ---------------- 预付费计费账本 ----------------
    @app.get("/prepaid/receptions/{reception_id}")
    async def get_prepaid(reception_id: str):
        """模拟器侧预付费账本：实际用量、剩余、是否在计费、耗尽时刻。"""
        view = await svc.report_prepaid(reception_id)
        if view is None:
            raise HTTPException(status_code=404, detail={
                "message": f"接待 {reception_id} 不是预付费接待"})
        return view

    @app.get("/prepaid/receptions")
    async def list_prepaid():
        return await svc.list_prepaid()

    @app.post("/test/reset")
    async def test_reset():
        """清空模拟器全部数据（仅测试/演示使用）。"""
        await app.state.store.reset()
        return {"reset": True, "config": DEFAULT_CONFIG}

    return app


def _decode_command(record: dict[str, Any]) -> dict[str, Any]:
    import json

    return {
        "command_id": record["command_id"],
        "type": record["command_type"],
        "params": json.loads(record["params"]),
        "status": record["status"],
        "result": _safe_json(record["result"]),
        "error": record["error"],
        "run_after": record["run_after"],
        "created_at": record["created_at"],
        "updated_at": record["updated_at"],
    }


def _safe_json(value: str | None):
    import json

    if value is None:
        return None
    with contextlib.suppress(json.JSONDecodeError):
        return json.loads(value)
    return value


app = create_app()
