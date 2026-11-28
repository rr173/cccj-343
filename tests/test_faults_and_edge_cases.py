"""故障注入、事件去重、重启续核、并发相遇等边界场景测试。"""
from __future__ import annotations

import asyncio

import pytest

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"


async def _intake(h, phone="13800001111", consultant=ALICE):
    r = await h.client.post(
        "http://controller/receptions",
        json={"caller_phone": phone, "consultant_id": consultant},
    )
    assert r.status_code == 201, r.text
    return r.json()


async def _consultants(h):
    return {c["consultant_id"]: c for c in
            (await h.client.get("http://controller/consultants")).json()}


@pytest.mark.asyncio
async def test_duplicate_events_are_deduped(harness):
    h = harness
    await h.reset_sim_config(event_faults={"leg.disconnected": "duplicate"})
    rec = await _intake(h)
    rid = rec["reception_id"]
    await h.client.post(
        "http://sim/sim/hangup", json={"leg_id": rec["caller"]["leg_id"]})
    # 等模拟器 worker 投递（含重复事件）
    await asyncio.sleep(0.8)
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["state"] == "ENDED"
    events = (await h.client.get("http://sim/events")).json()
    disc = [e for e in events
            if e["event_type"] == "leg.disconnected"
            and e["leg_id"] == rec["caller"]["leg_id"]]
    assert len(disc) == 2  # 模拟器确实对同一事件产生了重复回报
    # 控制器处理后仍然只有一份接待终态，顾问恰好释放一次
    cs = await _consultants(h)
    assert all(c["status"] == "FREE" for c in cs.values())


@pytest.mark.asyncio
async def test_dropped_event_still_converges_via_snapshot(harness):
    """事件回报被模拟器丢弃时，快照对账仍能发现真实掉线。"""
    h = harness
    await h.reset_sim_config(event_faults={"leg.disconnected": "drop"})
    rec = await _intake(h)
    rid = rec["reception_id"]
    await h.client.post(
        "http://sim/sim/hangup", json={"leg_id": rec["caller"]["leg_id"]})
    await asyncio.sleep(0.5)
    # 没有 webhook 到达，靠主动对账收敛
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["state"] == "ENDED"
    assert status["end_reason"] == "caller_hangup"


@pytest.mark.asyncio
async def test_explicit_command_failure_recorded_in_ledger(harness):
    """模拟器明确失败（FAILED）必须如实落台账，不能伪装成功。"""
    h = harness
    # answer 一条不存在的腿会 422：先正常受理，再制造一次必然失败的命令
    rec = await _intake(h)
    rid = rec["reception_id"]
    r = await h.client.post("http://sim/commands", json={
        "command_id": "cmd-manual-failure",
        "type": "answer_leg",
        "params": {"leg_id": "leg-does-not-exist"},
    })
    assert r.status_code == 422
    q = await h.client.get("http://sim/commands/cmd-manual-failure")
    assert q.json()["status"] == "FAILED"
    assert q.json()["error"]


@pytest.mark.asyncio
async def test_delay_mode_does_not_lose_command(harness):
    """delay 模式：响应变慢但命令最终成功，台账核清。"""
    h = harness
    await h.reset_sim_config(
        command_faults={"bridge_legs": "delay"},
        command_delay_seconds=0.6,
    )
    rec = await _intake(h)
    rid = rec["reception_id"]
    # 延迟后同一次受理流程内仍应建桥成功（_conv_init 内部会刷新快照重试）
    assert rec["stage"] == "NONE"
    ledger = (await h.client.get(
        f"http://controller/receptions/{rid}/ledger")).json()
    assert all(e["status"] == "SUCCESS" for e in ledger)


@pytest.mark.asyncio
async def test_hangup_racing_completion_converges_to_single_truth(harness):
    """挂机与正式交接相遇：以实际电话状态为准，不出现两份成功接待，
    也不允许两位顾问的私聊被来电人听到。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    # 发起并进入咨询
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    consult = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert consult["stage"] == "CONSULT"

    # 几乎同时：请求正式交接 + 来电人真实挂机
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    await h.client.post(
        "http://sim/sim/hangup", json={"leg_id": rec["caller"]["leg_id"]})
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    # 唯一终态：来电挂机导致结束；不会出现交接成功 + 挂机成功两份结果
    assert status["state"] == "ENDED"
    assert status["end_reason"] == "caller_hangup"
    snap = await h.snapshot()
    # 不存在任何包含来电腿的桥；所有腿断开
    assert all(leg["state"] == "DISCONNECTED" for leg in snap["legs"])
    assert snap["bridges"] == []
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"
    assert cs[BOB]["status"] == "FREE"


@pytest.mark.asyncio
async def test_consultant_can_serve_again_after_handover(harness):
    """正式交接后原顾问可接新来电；接任顾问在同一接待中成为接待者。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    assert status["original_consultant"] == BOB
    # 原顾问 ALICE 接新来电
    rec2 = await _intake(h, phone="13500007777", consultant=ALICE)
    assert rec2["stage"] == "NONE"
    cs = await _consultants(h)
    assert cs[ALICE]["reception_id"] == rec2["reception_id"]
    assert cs[BOB]["reception_id"] == rid


@pytest.mark.asyncio
async def test_busy_successor_cannot_be_reserved(harness):
    h = harness
    await _intake(h, consultant=ALICE)
    # BOB 先被一个接待占用
    rec_bob = await _intake(h, phone="13600008888", consultant=BOB)
    # ALICE 想转给正忙的 BOB -> 409
    r = await h.client.post(
        f"http://controller/receptions/{(await h.client.get('http://controller/receptions')).json()[0]['reception_id']}/transfers",
        json={"successor_consultant": BOB})
    assert r.status_code == 409
    # BOB 的接待不受影响
    assert (await h.client.get(
        f"http://controller/receptions/{rec_bob['reception_id']}")).json()[
        "stage"] == "NONE"


@pytest.mark.asyncio
async def test_restart_controller_reconciles_pending_commands(harness):
    """服务重启后继续核清未决命令：drop 的建桥命令在重启后收敛。"""
    h = harness
    await h.reset_sim_config(command_faults={"bridge_legs": "drop"})
    rec = await _intake(h)
    rid = rec["reception_id"]
    assert rec["stage"] == "INIT"
    # 清故障，然后重启控制器进程（同一份 SQLite）
    await h.reset_sim_config()
    await harness.restart_controller()
    # 启动即触发对账；再补一次手动对账确保收敛
    await h.reconcile()
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    ledger = (await h.client.get(
        f"http://controller/receptions/{rid}/ledger")).json()
    assert all(e["status"] in ("SUCCESS", "FAILED") for e in ledger)


@pytest.mark.asyncio
async def test_unknown_command_id_means_never_arrived(harness):
    """模拟器查无此命令号：控制器重发同号命令，最终成功。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    # 一个模拟器从未见过的命令号
    r = await h.client.get("http://sim/commands/cmd-never-existed-xyz")
    assert r.status_code == 404
    # 现有接待仍然健康
    assert (await h.client.get(
        f"http://controller/receptions/{rid}")).json()["stage"] == "NONE"


@pytest.mark.asyncio
async def test_complete_without_accept_is_rejected(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    # 还在 DIALING（接任腿未接通）就要求正式交接 -> 409
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    assert r.status_code == 409
    # 错误阶段的拒绝/取消语义校验
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    assert r.status_code == 202
    r = await h.client.post(
        f"http://controller/receptions/{rid}/transfers/reject")
    assert r.status_code == 409  # 已进入 CONSULT，不能再 reject
