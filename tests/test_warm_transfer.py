"""暖转接主流程集成测试（进程内双 ASGI）。"""
from __future__ import annotations

import pytest

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"


async def _intake(h, phone="13800001111", consultant=ALICE):
    r = await h.client.post(
        "http://controller/receptions",
        json={"caller_phone": phone, "consultant_id": consultant},
    )
    assert r.status_code == 201, r.text
    return r.json()


async def _start_transfer(h, rid, successor=BOB):
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": successor},
    )
    assert r.status_code == 202, r.text
    return r.json()


@pytest.mark.asyncio
async def test_full_warm_transfer_success(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    assert rec["stage"] == "NONE"
    assert rec["caller_waiting"] is False

    snap = await h.snapshot()
    assert {b["bridge_id"] for b in snap["bridges"]} == {rec["primary_bridge_id"]}
    assert all(l["state"] == "ACTIVE" for l in snap["legs"])

    # 1) 发起暖转接：接任顾问被占住，但还不能私聊
    t = await _start_transfer(h, rid)
    assert t["stage"] == "DIALING"
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert consultants[BOB]["status"] == "BUSY"
    assert consultants[BOB]["reception_id"] == rid
    assert t["caller_waiting"] is True
    assert t["in_consultation"] is False

    # 未接通就想完成交接 -> 409
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    assert r.status_code == 409

    # 2) 接任腿明确接通 -> 私下咨询；来电人不在任何顾问桥里
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    assert r.status_code == 202, r.text
    t = r.json()
    assert t["stage"] == "CONSULT"
    assert t["in_consultation"] is True
    snap = await h.snapshot()
    consult_bridge = t["consult_bridge_id"]
    cb = next(b for b in snap["bridges"] if b["bridge_id"] == consult_bridge)
    consultant_legs = {l["leg_id"] for l in snap["legs"]
                       if l["leg_type"] == "consultant"}
    assert set(cb["members"]) == consultant_legs
    caller_leg = t["caller"]["leg_id"]
    for b in snap["bridges"]:
        assert caller_leg not in b["members"], "私聊绝不能让来电人听到"

    # 3) 正式交接：新桥确认后接任者成为接待者，原顾问释放
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    assert r.status_code == 202, r.text
    t = r.json()
    assert t["stage"] == "NONE"
    assert t["original_consultant"] == BOB
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert consultants[ALICE]["status"] == "FREE"
    assert consultants[BOB]["status"] == "BUSY"
    assert consultants[BOB]["reception_id"] == rid

    snap = await h.snapshot()
    bridges = snap["bridges"]
    assert len(bridges) == 1
    assert set(bridges[0]["members"]) == {
        caller_leg,
        next(l["leg_id"] for l in snap["legs"] if l["state"] == "ACTIVE"
             and l["leg_type"] == "consultant"),
    }
    # 原顾问腿已清理
    assert all(
        l["state"] == "DISCONNECTED"
        for l in snap["legs"] if "original" in l["leg_id"]
    )

    # 原顾问现在可以接新来电
    rec2 = await _intake(h, phone="13900002222", consultant=ALICE)
    assert rec2["stage"] == "NONE"


@pytest.mark.asyncio
async def test_consultant_single_reception_guard(harness):
    h = harness
    await _intake(h)
    r = await h.client.post(
        "http://controller/receptions",
        json={"caller_phone": "13700003333", "consultant_id": ALICE},
    )
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_no_second_transfer_during_transfer(harness):
    h = harness
    rid = (await _intake(h))["reception_id"]
    await _start_transfer(h, rid, BOB)
    # 转接期间再发起第二份 -> 409（即使换一个接任者）
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": CAROL},
    )
    assert r.status_code == 409


@pytest.mark.asyncio
async def test_successor_reject_restores_reception(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    await _start_transfer(h, rid, BOB)
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/reject")
    assert r.status_code == 202
    t = r.json()
    assert t["stage"] == "NONE"
    snap = await h.snapshot()
    bridge = snap["bridges"][0]
    orig_leg = rec["caller"]["leg_id"].replace("caller", "original")
    assert set(bridge["members"]) == {rec["caller"]["leg_id"], orig_leg}
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert consultants[BOB]["status"] == "FREE"
    assert consultants[ALICE]["status"] == "BUSY"


@pytest.mark.asyncio
async def test_cancel_from_consult_restores(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    await _start_transfer(h, rid, BOB)
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/cancel")
    assert r.status_code == 202
    t = r.json()
    assert t["stage"] == "NONE"
    snap = await h.snapshot()
    orig_leg = rec["caller"]["leg_id"].replace("caller", "original")
    assert set(snap["bridges"][0]["members"]) == {
        rec["caller"]["leg_id"], orig_leg}
    # 咨询腿已清理
    assert all(
        l["state"] == "DISCONNECTED"
        for l in snap["legs"] if "successor" in l["leg_id"]
    )


@pytest.mark.asyncio
async def test_successor_leg_drops_during_consult(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    t = await _start_transfer(h, rid, BOB)
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    # 模拟接任腿物理中断
    r = await h.client.post(
        "http://sim/sim/hangup", json={"leg_id": t["caller"]["leg_id"].replace(
            "caller", "successor")})
    assert r.status_code == 200
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    snap = await h.snapshot()
    orig_leg = rec["caller"]["leg_id"].replace("caller", "original")
    assert set(snap["bridges"][0]["members"]) == {
        rec["caller"]["leg_id"], orig_leg}
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert consultants[BOB]["status"] == "FREE"


@pytest.mark.asyncio
async def test_caller_hangup_terminates_and_cleans_consult_legs(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    t = await _start_transfer(h, rid, BOB)
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    # 来电人挂机
    r = await h.client.post(
        f"http://controller/receptions/{rid}/hangup")
    assert r.status_code == 200
    t = r.json()
    assert t["state"] == "ENDED"
    assert t["end_reason"] == "caller_hangup"
    await h.reconcile()
    snap = await h.snapshot()
    assert all(l["state"] == "DISCONNECTED" for l in snap["legs"])
    assert snap["bridges"] == []
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert all(c["status"] == "FREE" for c in consultants.values())
    # 重复挂机幂等
    r = await h.client.post(f"http://controller/receptions/{rid}/hangup")
    assert r.status_code == 200 and r.json()["state"] == "ENDED"


@pytest.mark.asyncio
async def test_original_disconnect_ends_reception(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    await h.client.post(
        "http://sim/sim/hangup",
        json={"leg_id": rec["caller"]["leg_id"].replace("caller", "original")})
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["state"] == "ENDED"
    assert "disconnected" in status["end_reason"]


@pytest.mark.asyncio
async def test_late_answer_report_does_not_revive_ended_reception(harness):
    """丢响应 + 迟到的接通回报，不得重新挂起已结束来电，
    也不得释放该顾问后来接待的另一个人。"""
    h = harness
    # 让 create_leg / answer_leg 的响应丢失，但 2.5s 后在模拟器内部真正生效
    await h.reset_sim_data(
        command_faults={"answer_leg": "drop", "create_leg": "drop"},
        auto_resolve_after=2.5,
    )
    rec = await _intake(h, consultant=ALICE)
    rid = rec["reception_id"]
    # 命令已发出但响应全丢；接待处于 INIT 收敛中
    assert rec["stage"] == "INIT"
    # 来电人在命令到期前挂机 -> 接待终止
    r = await h.client.post(f"http://controller/receptions/{rid}/hangup")
    assert r.status_code == 200
    assert r.json()["state"] == "ENDED"
    # 原顾问立刻接待另一位来电
    await h.reset_sim_config()  # 仅恢复正常链路，不清模拟器数据
    rec2 = await _intake(h, phone="13600009999", consultant=ALICE)
    rid2 = rec2["reception_id"]

    # 等迟到的 drop 命令在模拟器内部到期执行
    import asyncio
    await asyncio.sleep(3.0)
    await h.reconcile()

    # 旧接待保持终态，没有被迟到回报重新挂起
    old = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert old["state"] == "ENDED"
    # 新接待仍由同一顾问持有，没有被迟到回报释放
    consultants = {c["consultant_id"]: c for c in
                   (await h.client.get("http://controller/consultants")).json()}
    assert consultants[ALICE]["status"] == "BUSY"
    assert consultants[ALICE]["reception_id"] == rid2
    ledger = await h.client.get(f"http://controller/receptions/{rid}/ledger")
    # 旧接待的未决命令都被核清（有终态）
    assert ledger.json(), "台账不应为空"
    assert all(e["status"] in ("SUCCESS", "FAILED") for e in ledger.json())


@pytest.mark.asyncio
async def test_dropped_response_reconciled_by_command_id(harness):
    """命令已生效但响应丢失：凭命令号查询原结果后状态照常收敛。"""
    h = harness
    await h.reset_sim_config(command_faults={"bridge_legs": "drop"})
    rec = await _intake(h)
    rid = rec["reception_id"]
    # 建桥响应丢失，接待停在 INIT；恢复故障配置后一次对账即收敛
    assert rec["stage"] == "INIT"
    await h.reset_sim_config()
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    ledger = (await h.client.get(
        f"http://controller/receptions/{rid}/ledger")).json()
    bridge_cmds = [e for e in ledger if e["command_type"] == "bridge_legs"]
    assert bridge_cmds and all(e["status"] == "SUCCESS" for e in bridge_cmds)
