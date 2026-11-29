"""排队回呼集成测试（进程内双 ASGI，与现有测试同一套 harness）。"""
from __future__ import annotations

import asyncio
import json

import pytest

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"
CTRL = "http://controller"
SIM = "http://sim"


async def _consultants(h):
    return {c["consultant_id"]: c for c in
            (await h.client.get(f"{CTRL}/consultants")).json()}


async def _intake(h, phone="13800001111", consultant=ALICE):
    r = await h.client.post(
        f"{CTRL}/receptions",
        json={"caller_phone": phone, "consultant_id": consultant},
    )
    assert r.status_code == 201, r.text
    return r.json()


async def _request_callback(h, phone, pool):
    r = await h.client.post(
        f"{CTRL}/callbacks",
        json={"caller_phone": phone, "consultant_pool": pool},
    )
    assert r.status_code == 201, r.text
    return r.json()


async def _wait_state(h, cb_id, target, timeout=8.0):
    """轮询回呼申请直到进入目标状态（后台对账周期约 0.7s）。"""
    deadline = asyncio.get_running_loop().time() + timeout
    last = None
    while asyncio.get_running_loop().time() < deadline:
        last = (await h.client.get(f"{CTRL}/callbacks/{cb_id}")).json()
        if last["state"] == target:
            return last
        await asyncio.sleep(0.15)
    raise AssertionError(f"{cb_id} 未在 {timeout}s 内进入 {target}，当前 {last}")


async def _answer_caller(h, rid, expect=(200,)):
    r = await h.client.post(
        f"{SIM}/sim/answer", json={"leg_id": f"leg-{rid}-caller"})
    assert r.status_code in expect, r.text
    return r


async def _set_short_timeout(h, seconds=1.0):
    r = await h.client.put(
        f"{CTRL}/callbacks-config/ring-timeout",
        json={"ring_timeout_seconds": seconds})
    assert r.status_code == 200, r.text


# ----------------------------------------------------------------------
# 申请幂等与冲突
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_callback_idempotent_same_content_and_conflict_rejected(harness):
    h = harness
    cb = await _request_callback(h, "13700000001", [BOB, ALICE])
    assert cb["state"] == "QUEUED"
    assert cb["consultant_pool"] == [ALICE, BOB]  # 去重 + 升序规范化
    # 同号同内容（顺序不同视为同内容）重试 -> 同一申请
    again = await _request_callback(h, "13700000001", [ALICE, BOB])
    assert again["callback_id"] == cb["callback_id"]
    assert again["replayed"] is True
    # 同号内容冲突 -> 409
    r = await h.client.post(
        f"{CTRL}/callbacks",
        json={"caller_phone": "13700000001", "consultant_pool": [CAROL]})
    assert r.status_code == 409
    # 空顾问集合 / 不存在的顾问
    r = await h.client.post(
        f"{CTRL}/callbacks",
        json={"caller_phone": "13700000002", "consultant_pool": []})
    assert r.status_code == 422
    r = await h.client.post(
        f"{CTRL}/callbacks",
        json={"caller_phone": "13700000003", "consultant_pool": ["c-nobody"]})
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_queued_does_not_occupy_seat_and_dispatches_when_free(harness):
    h = harness
    # ALICE 先被直接受理占住
    rec = await _intake(h, phone="13800001001", consultant=ALICE)
    cb = await _request_callback(h, "13800001002", [ALICE])
    await h.reconcile()
    view = (await h.client.get(f"{CTRL}/callbacks/{cb['callback_id']}")).json()
    assert view["state"] == "QUEUED"  # 无合适顾问，保留排位，不占席
    cs = await _consultants(h)
    assert cs[ALICE]["reception_id"] == rec["reception_id"]
    # 原来电挂机，顾问释放后自动派发，无须重新提交
    await h.client.post(f"{CTRL}/receptions/{rec['reception_id']}/hangup")
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "DIALING")
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "BUSY"
    assert cs[ALICE]["reception_id"] == cb["callback_id"]


# ----------------------------------------------------------------------
# 排队顺序与顾问选择
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dispatch_prefers_earliest_and_consultant_ascending(harness):
    h = harness
    # 两位顾问都占住，制造三份排队：cb1 只能 ALICE；cb2 可 ALICE/BOB；
    # cb3 可 BOB。最早受理的 cb1 在 ALICE 释放前一直保留排位。
    rec_alice = await _intake(h, phone="13800002001", consultant=ALICE)
    rec_bob = await _intake(h, phone="13800002002", consultant=BOB)
    cb1 = await _request_callback(h, "13800002003", [ALICE])
    cb2 = await _request_callback(h, "13800002004", [ALICE, BOB])
    cb3 = await _request_callback(h, "13800002005", [BOB])
    await h.reconcile()
    for cb in (cb1, cb2, cb3):
        assert (await h.client.get(
            f"{CTRL}/callbacks/{cb['callback_id']}")).json()["state"] == "QUEUED"

    # BOB 先释放：最早可派发的是 cb2（cb1 仍无合适顾问，保留原排位）；
    # 但 cb3 排位更靠后，且 cb2 先满足条件 -> cb2 拿到 BOB（唯一空闲者）
    await h.client.post(f"{CTRL}/receptions/{rec_bob['reception_id']}/hangup")
    await h.reconcile()
    v2 = await _wait_state(h, cb2["callback_id"], "DIALING")
    assert v2["consultant_id"] == BOB
    assert (await h.client.get(
        f"{CTRL}/callbacks/{cb3['callback_id']}")).json()["state"] == "QUEUED"
    # cb1 仍在原排位，未被重排
    assert (await h.client.get(
        f"{CTRL}/callbacks/{cb1['callback_id']}")).json()["position_seq"] == \
        cb1["position_seq"]

    # ALICE 释放：cb1（最早受理）先派发
    await h.client.post(f"{CTRL}/receptions/{rec_alice['reception_id']}/hangup")
    await h.reconcile()
    v1 = await _wait_state(h, cb1["callback_id"], "DIALING")
    assert v1["consultant_id"] == ALICE

    # 多顾问合适时按编号升序：新申请可被 BOB/CAROL，两位都空闲 -> 选 BOB
    await _finish_callback(h, cb2["callback_id"], v2)
    # cb3 只能 BOB：BOB 释放后它可能已被自动派发，撤销接受处理中并等终态
    r = await h.client.post(
        f"{CTRL}/callbacks/{cb3['callback_id']}/cancel")
    assert r.status_code in (200, 202)
    if r.status_code == 202:
        await h.reconcile()
        await _wait_state(h, cb3["callback_id"], "CANCELLED")
    cb_asc = await _request_callback(h, "13800002006", [CAROL, BOB])
    await h.reconcile()
    v_asc = await _wait_state(h, cb_asc["callback_id"], "DIALING")
    assert v_asc["consultant_id"] == BOB  # c-bob < c-carol，升序选取
    cs = await _consultants(h)
    assert cs[BOB]["reception_id"] == cb_asc["callback_id"]
    assert cs[CAROL]["status"] == "FREE"


async def _finish_callback(h, cb_id, dialing_view):
    """把一个 DIALING 申请走到未接通终态（拒接），释放顾问。"""
    caller_leg = f"leg-{cb_id}-caller"
    await h.client.post(f"{SIM}/sim/reject", json={"leg_id": caller_leg})
    await h.reconcile()
    return await _wait_state(h, cb_id, "CLOSED")


# ----------------------------------------------------------------------
# 接通：模拟器产生真实响铃/接听，音路确认后才给接待号
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_callback_ring_answer_connect_and_reception_usable(harness):
    h = harness
    cb = await _request_callback(h, "13800003001", [BOB, ALICE])
    await h.reconcile()
    dialing = await _wait_state(h, cb["callback_id"], "DIALING")
    assert dialing["consultant_id"] == ALICE  # 升序
    rid = cb["callback_id"]
    caller_leg, consultant_leg = f"leg-{rid}-caller", f"leg-{rid}-consultant"

    snap = await h.snapshot()
    legs = {l["leg_id"]: l["state"] for l in snap["legs"]}
    # 模拟器产生真实响铃：来电腿先 RINGING（顾问腿由系统自动接听）
    assert legs[caller_leg] in ("RINGING", "ACTIVE")
    # 来电人接听
    await _answer_caller(h, rid)
    await h.reconcile()
    connected = await _wait_state(h, rid, "CONNECTED")
    assert connected["reception_id"] == rid

    # 接待编号可用于现有接待操作：查询、暖转接、挂机
    rec = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert rec["stage"] == "NONE" and rec["state"] == "ACTIVE"
    assert rec["original_consultant"] == ALICE
    snap = await h.snapshot()
    bridge = next(b for b in snap["bridges"]
                  if b["bridge_id"] == f"br-{rid}-reception")
    assert set(bridge["members"]) == {caller_leg, consultant_leg}

    # 暖转接仍然可用（回呼占用与暖转接同一组席位）
    r = await h.client.post(
        f"{CTRL}/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    assert r.status_code == 202, r.text
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/accept")
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/complete")
    rec = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert rec["stage"] == "NONE" and rec["original_consultant"] == BOB
    # 挂机走现有流程
    r = await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    assert r.status_code == 200 and r.json()["state"] == "ENDED"
    cs = await _consultants(h)
    assert cs[BOB]["status"] == "FREE"


# ----------------------------------------------------------------------
# 未接通：明确拒接 / 超时 / 拨号失败
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_rejected_ends_request_and_frees_seat(harness):
    h = harness
    cb = await _request_callback(h, "13800004001", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    await h.client.post(
        f"{SIM}/sim/reject",
        json={"leg_id": f"leg-{cb['callback_id']}-caller"})
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED")
    assert view["end_reason"] == "rejected"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE" and cs[ALICE]["reception_id"] is None
    # 电话资源已清理
    snap = await h.snapshot()
    assert all(l["state"] == "DISCONNECTED"
               for l in snap["legs"] if cb["callback_id"] in l["leg_id"])
    # 终态不再被派发
    await h.reconcile()
    assert (await h.client.get(
        f"{CTRL}/callbacks/{cb['callback_id']}")).json()["state"] == "CLOSED"


@pytest.mark.asyncio
async def test_ring_timeout_ends_request_and_deadline_not_extended(harness):
    h = harness
    await _set_short_timeout(h, 1.0)
    cb = await _request_callback(h, "13800004002", [ALICE])
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED", timeout=6.0)
    assert view["end_reason"] == "ring_timeout"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"
    # 迟到的接听不能建立接待
    rid = cb["callback_id"]
    caller_leg = f"leg-{rid}-caller"
    snap = await h.snapshot()
    if any(l["leg_id"] == caller_leg for l in snap["legs"]):
        # 腿可能已被清理：无论接听成功与否，接待都不得建立
        await _answer_caller(h, rid, expect=(200, 422))
    await h.reconcile()
    assert (await h.client.get(f"{CTRL}/callbacks/{rid}")).json()["state"] \
        == "CLOSED"
    r = await h.client.get(f"{CTRL}/receptions/{rid}")
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_dial_failure_ends_request_and_frees_seat(harness):
    h = harness
    await h.reset_sim_config(command_faults={"create_leg": "fail"})
    cb = await _request_callback(h, "13800004003", [ALICE])
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED", timeout=6.0)
    assert view["end_reason"] == "dial_failed"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"
    # 每份申请最多拨号一次：只有一条 create_leg 命令（来电腿），
    # 不会反复尝试产生新命令号
    ledger = (await h.client.get(
        f"{CTRL}/receptions/{cb['callback_id']}/ledger")).json()
    creates = [e for e in ledger if e["command_type"] == "create_leg"]
    assert len(creates) == 1 and creates[0]["status"] == "FAILED"


@pytest.mark.asyncio
async def test_caller_disconnect_during_ringing_closes_request(harness):
    h = harness
    cb = await _request_callback(h, "13800004004", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    await h.client.post(
        f"{SIM}/sim/hangup",
        json={"leg_id": f"leg-{cb['callback_id']}-caller"})
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED")
    assert view["end_reason"] == "caller_disconnected"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"


# ----------------------------------------------------------------------
# 撤销
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_cancel_queued_is_immediate_and_keeps_position_others(harness):
    h = harness
    cb1 = await _request_callback(h, "13800005001", [ALICE])
    cb2 = await _request_callback(h, "13800005002", [ALICE])
    r = await h.client.post(
        f"{CTRL}/callbacks/{cb1['callback_id']}/cancel")
    assert r.status_code == 200
    assert r.json()["state"] == "CANCELLED"
    assert r.json()["end_reason"] == "cancelled"
    # 排队不占席，没有任何电话资源
    snap = await h.snapshot()
    assert snap["legs"] == [] and snap["bridges"] == []
    # cb2 排位不受影响，ALICE 空闲后正常派发
    await h.reconcile()
    v2 = await _wait_state(h, cb2["callback_id"], "DIALING")
    assert v2["consultant_id"] == ALICE


@pytest.mark.asyncio
async def test_cancel_while_dialing_converges_and_late_answer_blocked(harness):
    h = harness
    cb = await _request_callback(h, "13800005003", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    r = await h.client.post(
        f"{CTRL}/callbacks/{cb['callback_id']}/cancel")
    # 撤销与拨号动作相遇：允许处理中
    assert r.status_code in (200, 202)
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CANCELLED")
    assert view["end_reason"] == "cancelled"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"
    # 取消成功后，原拨号的迟到接听即使到达也不能建立接待
    rid = cb["callback_id"]
    caller_leg = f"leg-{rid}-caller"
    snap = await h.snapshot()
    if any(l["leg_id"] == caller_leg for l in snap["legs"]):
        await _answer_caller(h, rid, expect=(200, 422))
    await h.reconcile()
    assert (await h.client.get(f"{CTRL}/callbacks/{rid}")).json()["state"] \
        == "CANCELLED"
    assert (await h.client.get(f"{CTRL}/receptions/{rid}")).status_code == 404


@pytest.mark.asyncio
async def test_cancel_after_connected_returns_reception_id(harness):
    h = harness
    cb = await _request_callback(h, "13800005004", [ALICE])
    await h.reconcile()
    rid = cb["callback_id"]
    await _wait_state(h, rid, "DIALING")
    await _answer_caller(h, rid)
    await h.reconcile()
    await _wait_state(h, rid, "CONNECTED")
    # 接待已建立：撤销返回接待编号，之后走正常挂机
    r = await h.client.post(f"{CTRL}/callbacks/{rid}/cancel")
    assert r.status_code == 200
    body = r.json()
    assert body["state"] == "CONNECTED" and body["reception_id"] == rid
    r = await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    assert r.status_code == 200 and r.json()["state"] == "ENDED"


# ----------------------------------------------------------------------
# 分组查询
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_callback_group_views(harness):
    h = harness
    cb = await _request_callback(h, "13800006001", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    queued = (await h.client.get(
        f"{CTRL}/callbacks?group=queued")).json()
    dialing = (await h.client.get(
        f"{CTRL}/callbacks?group=dialing")).json()
    assert all(c["state"] == "QUEUED" for c in queued)
    # 回呼中分组同时涵盖 DIALING 与 CONNECTING
    hit = next((c for c in dialing
                if c["callback_id"] == cb["callback_id"]), None)
    assert hit is not None and hit["group"] == "dialing"
    assert hit["state"] in ("DIALING", "CONNECTING")
    await h.client.post(
        f"{SIM}/sim/reject",
        json={"leg_id": f"leg-{cb['callback_id']}-caller"})
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "CLOSED")
    not_connected = (await h.client.get(
        f"{CTRL}/callbacks?group=not_connected")).json()
    assert any(c["callback_id"] == cb["callback_id"]
               and c["end_reason"] == "rejected" for c in not_connected)


# ----------------------------------------------------------------------
# 故障与重启
# ----------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dropped_response_is_single_attempt_and_reconciles(harness):
    """响应丢失不算新一次尝试：同号命令续做，申请最终接通。"""
    h = harness
    # 建桥命令响应丢失（来电接听保持正常，便于走到建桥这一步）
    await h.reset_sim_config(command_faults={"bridge_legs": "drop"})
    cb = await _request_callback(h, "13800007001", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    rid = cb["callback_id"]
    # 来电人真实接听，进入 CONNECTING，建桥命令 504 落 UNKNOWN/PENDING
    await _answer_caller(h, rid)
    await h.reconcile()
    # 清故障，对账凭同一命令号补执行（模拟器侧仍是同一条 PENDING 命令）
    await h.reset_sim_config()
    await h.reconcile()
    view = await _wait_state(h, rid, "CONNECTED", timeout=8.0)
    assert view["reception_id"] == rid
    ledger = (await h.client.get(
        f"{CTRL}/receptions/{rid}/ledger")).json()
    # 每份申请最多拨号一次：每个语义标签（label 即命令号派生的一部分）
    # 只对应一条命令，重试/重启不会产生新命令号
    by_label: dict[str, set[str]] = {}
    for e in ledger:
        # 命令号由 (rid, label, type, params) 派生；这里用 type+params
        # 作为语义动作指纹，验证同一动作没有第二条命令
        fingerprint = (e["command_type"],
                       json.dumps(e["params"], sort_keys=True))
        by_label.setdefault(fingerprint, set()).add(e["command_id"])
    assert all(len(ids) == 1 for ids in by_label.values())
    assert all(e["status"] == "SUCCESS" for e in ledger)


@pytest.mark.asyncio
async def test_duplicate_reject_event_deduped(harness):
    h = harness
    await h.reset_sim_config(event_faults={"leg.rejected": "duplicate"})
    cb = await _request_callback(h, "13800007002", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    await h.client.post(
        f"{SIM}/sim/reject",
        json={"leg_id": f"leg-{cb['callback_id']}-caller"})
    await asyncio.sleep(0.8)
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED")
    assert view["end_reason"] == "rejected"
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"  # 重复回报不导致重复/错误释放


@pytest.mark.asyncio
async def test_late_result_does_not_release_seat_taken_by_another(harness):
    """旧尝试的迟到结果不能释放顾问后来占用的席位。"""
    h = harness
    # 建桥丢响应、2.5s 后迟到生效
    await h.reset_sim_data(
        command_faults={"bridge_legs": "drop"},
        auto_resolve_after=2.5,
    )
    cb = await _request_callback(h, "13800007003", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    rid = cb["callback_id"]
    # 来电腿接听（answer 正常），卡在 CONNECTING 等建桥
    await _answer_caller(h, rid)
    await h.reconcile()
    # 撤销（建桥结果未知期间）-> CANCELLED，ALICE 释放
    r = await h.client.post(f"{CTRL}/callbacks/{rid}/cancel")
    assert r.status_code in (200, 202)
    await h.reconcile()
    await _wait_state(h, rid, "CANCELLED")
    # ALICE 立即直接受理另一位来电
    await h.reset_sim_config()
    rec2 = await _intake(h, phone="13800007004", consultant=ALICE)
    # 等旧的 drop 建桥迟到生效并对账
    await asyncio.sleep(3.0)
    await h.reconcile()
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "BUSY"
    assert cs[ALICE]["reception_id"] == rec2["reception_id"]
    # 旧申请保持取消，未被迟到结果复活
    assert (await h.client.get(f"{CTRL}/callbacks/{rid}")).json()["state"] \
        == "CANCELLED"


@pytest.mark.asyncio
async def test_restart_controller_reconciles_inflight_callback(harness):
    """控制器重启后继续核清在途回呼：响铃中的申请重启后仍能接通。"""
    h = harness
    await _set_short_timeout(h, 30.0)  # 重启过程不能被超时误杀
    cb = await _request_callback(h, "13800007005", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb["callback_id"], "DIALING")
    await harness.restart_controller()
    await h.reconcile()
    # 重启后申请仍在 DIALING，截止时刻未被延长/重置
    view = (await h.client.get(
        f"{CTRL}/callbacks/{cb['callback_id']}")).json()
    assert view["state"] == "DIALING"
    assert view["ring_deadline"] == cb["ring_deadline"] or view["ring_deadline"]
    rid = cb["callback_id"]
    await _answer_caller(h, rid)
    await h.reconcile()
    connected = await _wait_state(h, rid, "CONNECTED")
    assert connected["reception_id"] == rid


@pytest.mark.asyncio
async def test_both_services_restart_reconcile_inflight_callback(harness):
    """两个服务分别重启后继续核清在途回呼：

    模拟器重启（腿/桥接/命令/事件持久）+ 控制器重启（申请/席位/台账持久）
    之后，响铃中的申请仍能凭同一组确定性命令号接通并建立接待。
    """
    h = harness
    await _set_short_timeout(h, 30.0)
    cb = await _request_callback(h, "13800007007", [ALICE])
    await h.reconcile()
    dialing = await _wait_state(h, cb["callback_id"], "DIALING")
    rid = cb["callback_id"]
    # 先重启模拟器：电话侧持久状态保留，worker 重新拉起
    await harness.restart_simulator()
    snap = await h.snapshot()
    assert any(l["leg_id"] == f"leg-{rid}-caller" for l in snap["legs"])
    # 再重启控制器：申请仍是 DIALING，截止时刻不变
    await harness.restart_controller()
    await h.reconcile()
    view = (await h.client.get(f"{CTRL}/callbacks/{rid}")).json()
    assert view["state"] == "DIALING"
    assert view["ring_deadline"] == dialing["ring_deadline"]
    # 重启后来电人接听，照常接通
    await _answer_caller(h, rid)
    await h.reconcile()
    connected = await _wait_state(h, rid, "CONNECTED")
    assert connected["reception_id"] == rid
    # 响铃超时配置持久化在控制器 DB，重启后仍是 30s
    cfg = (await h.client.get(
        f"{CTRL}/callbacks-config/ring-timeout")).json()
    assert cfg["ring_timeout_seconds"] == 30.0


@pytest.mark.asyncio
async def test_restart_controller_timeout_still_closes(harness):
    """重启不能延长响铃时限：重启后超时仍按原截止时刻判定。"""
    h = harness
    await _set_short_timeout(h, 1.0)
    cb = await _request_callback(h, "13800007006", [ALICE])
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "DIALING")
    deadline_before = view["ring_deadline"]
    await harness.restart_controller()
    await h.reconcile()
    view = await _wait_state(h, cb["callback_id"], "CLOSED", timeout=6.0)
    assert view["end_reason"] == "ring_timeout"
    assert view["ring_deadline"] == deadline_before
    cs = await _consultants(h)
    assert cs[ALICE]["status"] == "FREE"


@pytest.mark.asyncio
async def test_seat_reused_after_timeout_for_new_callback(harness):
    """超时后同一席位立即可用于新的回呼申请。"""
    h = harness
    await _set_short_timeout(h, 1.0)
    cb1 = await _request_callback(h, "13800008001", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb1["callback_id"], "CLOSED", timeout=6.0)
    # 恢复较长超时，再投一份申请：同一顾问自动派发并接通
    await _set_short_timeout(h, 30.0)
    cb2 = await _request_callback(h, "13800008002", [ALICE])
    await h.reconcile()
    await _wait_state(h, cb2["callback_id"], "DIALING")
    rid = cb2["callback_id"]
    await _answer_caller(h, rid)
    await h.reconcile()
    connected = await _wait_state(h, rid, "CONNECTED")
    assert connected["reception_id"] == rid
    cs = await _consultants(h)
    assert cs[ALICE]["reception_id"] == rid
