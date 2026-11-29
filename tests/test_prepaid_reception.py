"""预付费接待集成测试（进程内双 ASGI，与现有测试同一套 harness）。

覆盖规格要点：
* 账户充值、并发预留不超过已购时长；
* 请求号幂等（同号同内容回原结果、不同内容 409，充值与接待互串也冲突）；
* 受理同时确认顾问可用并预留完整上限；余额不足/席位占用拒绝且无痕迹；
* 计费只认「来电腿 + 一条顾问腿」的唯一两人桥；暖转接等待/私聊暂停，
  恢复或交接后继续用同一预留；
* 按模拟器实际音路生效时刻累计，媒体片段与回报时间不影响计费；
* 耗尽后模拟器自行停音路，迟到桥接/重送不能复通、不形成合格片段；
* 接待结束按模拟器确认用量结算，只退未用时长；从未通话退全部预留；
* 控制器/模拟器重启后继续收尾，重复回报不重复扣费或退款。
"""
from __future__ import annotations

import asyncio

import pytest

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"
CTRL = "http://controller"
SIM = "http://sim"


# ---------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------
async def _topup(h, account, request_id, amount_ms, status=201):
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/{account}/topups",
        json={"request_id": request_id, "amount_ms": amount_ms})
    assert r.status_code == status, r.text
    return r.json()


async def _open(h, account, request_id, phone="13800000001",
                consultant=ALICE, limit_ms=1000, status=201):
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/{account}/receptions",
        json={"request_id": request_id, "caller_phone": phone,
              "consultant_id": consultant, "limit_ms": limit_ms})
    assert r.status_code == status, r.text
    return r.json()


async def _account(h, account):
    r = await h.client.get(f"{CTRL}/prepaid/accounts/{account}")
    assert r.status_code == 200, r.text
    return r.json()


async def _prec(h, rid):
    r = await h.client.get(f"{CTRL}/prepaid/receptions/{rid}")
    assert r.status_code == 200, r.text
    return r.json()


async def _sim_prepaid(h, rid):
    r = await h.client.get(f"{SIM}/prepaid/receptions/{rid}")
    return r.json() if r.status_code == 200 else None


async def _snapshot(h):
    return (await h.client.get(f"{SIM}/snapshot")).json()


async def _reconcile(h):
    await h.reconcile()


async def _wait_settled(h, rid, timeout=8.0):
    deadline = asyncio.get_running_loop().time() + timeout
    last = None
    while asyncio.get_running_loop().time() < deadline:
        last = await _prec(h, rid)
        if last["settlement"]["state"] == "SETTLED":
            return last
        await _reconcile(h)
        await asyncio.sleep(0.15)
    raise AssertionError(f"{rid} 未结算：{last}")


# ---------------------------------------------------------------------
# 1. 账户、幂等、并发预留
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_topup_idempotent_and_conflict(harness):
    h = harness
    first = await _topup(h, "acct-a", "topup-1", 1000)
    assert first["balance_after_ms"] == 1000 and first["replayed"] is False
    again = await _topup(h, "acct-a", "topup-1", 1000)
    assert again["topup_id"] == first["topup_id"] and again["replayed"] is True
    # 同号不同金额 -> 409
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-a/topups",
        json={"request_id": "topup-1", "amount_ms": 2000})
    assert r.status_code == 409
    # 充值与接待请求号互串也冲突
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-a/receptions",
        json={"request_id": "topup-1", "caller_phone": "1",
              "consultant_id": ALICE, "limit_ms": 500})
    assert r.status_code == 409
    # 非正整数毫秒
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-a/topups",
        json={"request_id": "topup-x", "amount_ms": 0})
    assert r.status_code == 422


@pytest.mark.asyncio
async def test_concurrent_reservations_never_exceed_purchased_time(harness):
    h = harness
    await _topup(h, "acct-b", "t1", 1000)
    r1 = await _open(h, "acct-b", "r1", phone="1001", consultant=ALICE,
                     limit_ms=600)
    assert r1["state"] == "ACTIVE"
    acc = await _account(h, "acct-b")
    assert acc["available_ms"] == 400
    assert acc["reserved_ms"] == 600
    # 第二通想预留 600 > 剩余 400：拒绝，且不产生新腿/新桥
    before = await _snapshot(h)
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-b/receptions",
        json={"request_id": "r2", "caller_phone": "1002",
              "consultant_id": BOB, "limit_ms": 600})
    assert r.status_code == 409
    after = await _snapshot(h)
    assert len(after["legs"]) == len(before["legs"])
    assert len(after["bridges"]) == len(before["bridges"])
    acc = await _account(h, "acct-b")
    assert acc["available_ms"] == 400 and acc["reserved_ms"] == 600
    # 第二通预留 400 恰好可用（同一账户可同时给多通付费）
    r2 = await _open(h, "acct-b", "r2", phone="1002", consultant=BOB,
                     limit_ms=400)
    assert r2["state"] == "ACTIVE"
    acc = await _account(h, "acct-b")
    assert acc["available_ms"] == 0 and acc["reserved_ms"] == 1000
    # 第三通没有可用余额 -> 拒绝
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-b/receptions",
        json={"request_id": "r3", "caller_phone": "1003",
              "consultant_id": CAROL, "limit_ms": 1})
    assert r.status_code == 409
    ids = {x["reception_id"] for x in acc["receptions"]}
    assert ids == {r1["reception_id"], r2["reception_id"]}


@pytest.mark.asyncio
async def test_busy_consultant_rejected_without_reservation_or_legs(harness):
    h = harness
    await _topup(h, "acct-c", "t1", 5000)
    # 席位被普通接待占用（不纳入预付费）
    normal = await h.client.post(
        f"{CTRL}/receptions",
        json={"caller_phone": "2001", "consultant_id": ALICE})
    assert normal.status_code == 201
    before = await _snapshot(h)
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-c/receptions",
        json={"request_id": "r1", "caller_phone": "2002",
              "consultant_id": ALICE, "limit_ms": 1000})
    assert r.status_code == 409
    after = await _snapshot(h)
    assert len(after["legs"]) == len(before["legs"])
    acc = await _account(h, "acct-c")
    assert acc["available_ms"] == 5000 and acc["reserved_ms"] == 0
    # 不存在的顾问 -> 404，同样不预留
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-c/receptions",
        json={"request_id": "r2", "caller_phone": "2003",
              "consultant_id": "c-nobody", "limit_ms": 1000})
    assert r.status_code == 404
    assert (await _account(h, "acct-c"))["available_ms"] == 5000


@pytest.mark.asyncio
async def test_reception_request_idempotent(harness):
    h = harness
    await _topup(h, "acct-d", "t1", 5000)
    body = {"request_id": "r1", "caller_phone": "3001",
            "consultant_id": ALICE, "limit_ms": 800}
    r = await h.client.post(f"{CTRL}/prepaid/accounts/acct-d/receptions", json=body)
    assert r.status_code == 201, r.text
    rid = r.json()["reception_id"]
    again = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-d/receptions", json=body)
    assert again.status_code == 201
    assert again.json()["reception_id"] == rid
    assert again.json()["replayed"] is True
    # 同号不同内容 -> 409，不产生第二通
    conflict = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-d/receptions",
        json={**body, "limit_ms": 900})
    assert conflict.status_code == 409
    acc = await _account(h, "acct-d")
    assert len(acc["receptions"]) == 1
    assert acc["reserved_ms"] == 800 and acc["available_ms"] == 4200
    # 同号重试不会重复预留
    assert acc["reserved_ms"] == 800


@pytest.mark.asyncio
async def test_topup_does_not_raise_existing_reservation_limit(harness):
    h = harness
    await _topup(h, "acct-e", "t1", 1000)
    r1 = await _open(h, "acct-e", "r1", phone="4001", consultant=ALICE,
                     limit_ms=700)
    rid = r1["reception_id"]
    # 再来一笔充值：可用余额增加，但已受理的上限不变
    await _topup(h, "acct-e", "t2", 1000)
    acc = await _account(h, "acct-e")
    assert acc["available_ms"] == 1300
    assert acc["reserved_ms"] == 700
    assert (await _prec(h, rid))["limit_ms"] == 700
    # 充值后可再受理另一通（并发预留）
    r2 = await _open(h, "acct-e", "r2", phone="4002", consultant=BOB,
                     limit_ms=1200)
    assert r2["state"] == "ACTIVE"


# ---------------------------------------------------------------------
# 2. 计费规则：只认唯一两人桥；暖转接暂停与恢复
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_warm_transfer_pauses_billing_then_resumes_same_reservation(
        harness):
    h = harness
    await _topup(h, "acct-f", "t1", 60000)
    rec = await _open(h, "acct-f", "r1", phone="5001", consultant=ALICE,
                      limit_ms=60000)
    rid = rec["reception_id"]
    await asyncio.sleep(0.4)
    s1 = await _sim_prepaid(h, rid)
    assert s1["billing_active"] is True
    assert s1["used_ms"] > 0

    # 发起转接（DIALING）：原接待桥仍在 -> 继续计费
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers",
                        json={"successor_consultant": BOB})
    await asyncio.sleep(0.3)
    dialing = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert dialing["stage"] == "DIALING"
    s2 = await _sim_prepaid(h, rid)
    assert s2["billing_active"] is True

    # 接任接通 -> CONSULT 私聊：来电人不在任何顾问桥 -> 暂停
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/accept")
    await asyncio.sleep(0.4)
    consult = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert consult["stage"] == "CONSULT"
    s3 = await _sim_prepaid(h, rid)
    assert s3["billing_active"] is False
    paused_used = s3["used_ms"]
    await asyncio.sleep(0.6)
    s4 = await _sim_prepaid(h, rid)
    assert s4["billing_active"] is False
    # 私聊期间不累计（允许极小调度抖动，但不得按停顿长度增长）
    assert s4["used_ms"] - paused_used <= 50

    # 交接完成 -> 新桥 [来电, 接任] -> 继续用同一预留上限
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/complete")
    await asyncio.sleep(0.5)
    done = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert done["stage"] == "NONE" and done["original_consultant"] == BOB
    s5 = await _sim_prepaid(h, rid)
    assert s5["billing_active"] is True
    assert s5["limit_ms"] == 60000
    assert s5["used_ms"] > s4["used_ms"]

    # 挂机结算：实际用量 + 退回
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    settled = await _wait_settled(h, rid)
    used = settled["settlement"]["used_ms"]
    assert 0 < used < 60000
    assert settled["settlement"]["returned_ms"] == 60000 - used
    acc = await _account(h, "acct-f")
    assert acc["reserved_ms"] == 0
    assert acc["available_ms"] == 60000 - used


@pytest.mark.asyncio
async def test_cancel_transfer_restores_billing_same_reservation(harness):
    h = harness
    await _topup(h, "acct-g", "t1", 60000)
    rid = (await _open(h, "acct-g", "r1", phone="6001", consultant=ALICE,
                       limit_ms=60000))["reception_id"]
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers",
                        json={"successor_consultant": BOB})
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/accept")
    await asyncio.sleep(0.3)
    assert (await _sim_prepaid(h, rid))["billing_active"] is False
    # 取消转接 -> 恢复原接待桥 -> 继续计费
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/cancel")
    await asyncio.sleep(0.4)
    status = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    s = await _sim_prepaid(h, rid)
    assert s["billing_active"] is True
    assert s["limit_ms"] == 60000
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    await _wait_settled(h, rid)
    assert (await _account(h, "acct-g"))["reserved_ms"] == 0


@pytest.mark.asyncio
async def test_media_and_report_time_do_not_affect_billing(harness):
    """计费按模拟器音路生效时刻累计；媒体片段有无、控制器收到回报的
    时间都不影响用量。"""
    h = harness
    await _topup(h, "acct-h", "t1", 60000)
    rid = (await _open(h, "acct-h", "r1", phone="7001", consultant=ALICE,
                       limit_ms=60000))["reception_id"]
    # 让片段事件延迟很久送达控制器，并注入大量片段
    await h.client.put(f"{SIM}/config", json={
        "callback_url": f"{CTRL}/sim/events",
        "event_faults": {"media.fragment": "delay"},
        "event_delay_seconds": 5.0,
    })
    for seq in range(1, 6):
        r = await h.client.post(f"{SIM}/media/fragments", json={
            "reception_id": rid, "seq": seq,
            "leg_id": f"leg-{rid}-caller", "text": f"片段{seq}"})
        assert r.status_code == 200
    await asyncio.sleep(0.8)
    s = await _sim_prepaid(h, rid)
    assert s["billing_active"] is True
    # 用量由墙上时钟与音路决定，而非片段数量
    assert 0 < s["used_ms"] < 5000
    await h.client.put(f"{SIM}/config", json={"event_faults": {}})
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    settled = await _wait_settled(h, rid)
    assert settled["settlement"]["used_ms"] < 60000


# ---------------------------------------------------------------------
# 3. 耗尽：模拟器自停、迟到操作不能复通、无合格片段
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_exhaustion_simulator_self_stops_and_blocks_late_bridge(harness):
    h = harness
    await _topup(h, "acct-i", "t1", 500)
    rid = (await _open(h, "acct-i", "r1", phone="8001", consultant=ALICE,
                       limit_ms=500))["reception_id"]
    caller = f"leg-{rid}-caller"
    orig = f"leg-{rid}-original"
    # 让控制器暂时联系不上：停掉控制器对账不影响模拟器自停
    await h.ctrl_app.state.service.stop_reconciler()
    try:
        # 等模拟器自己累计到耗尽（预留 500ms）
        deadline = asyncio.get_running_loop().time() + 6.0
        s = None
        while asyncio.get_running_loop().time() < deadline:
            s = await _sim_prepaid(h, rid)
            if s["state"] == "EXHAUSTED":
                break
            await asyncio.sleep(0.1)
        assert s["state"] == "EXHAUSTED"
        assert s["used_ms"] == 500 and s["remaining_ms"] == 0
        assert s["billing_active"] is False
        # 音路已被模拟器自行切断
        snap = await _snapshot(h)
        assert all(caller not in b["members"] and orig not in b["members"]
                   for b in snap["bridges"])
        # 迟到桥接不能复通
        r = await h.client.post(f"{SIM}/commands", json={
            "command_id": "cmd-late-bridge",
            "type": "bridge_legs",
            "params": {"bridge_id": f"br-{rid}-reception",
                       "leg_ids": [caller, orig]}})
        assert r.status_code == 422
        # 迟到重送/接通也不能复通
        r = await h.client.post(f"{SIM}/sim/answer", json={"leg_id": caller})
        # 腿可能已断开：无论返回什么，桥不得重建
        snap = await _snapshot(h)
        assert all(caller not in b["members"] for b in snap["bridges"])
        # 耗尽后不形成合格片段
        frag = await h.client.post(f"{SIM}/media/fragments", json={
            "reception_id": rid, "seq": 1, "leg_id": caller, "text": "耗尽后"})
        if frag.status_code == 200:
            assert frag.json()["fragment"]["eligible"] is False
    finally:
        h.ctrl_app.state.service.start_reconciler()
    # 控制器恢复后收尾：接待结束、结算为用满、无退回
    await asyncio.sleep(0.5)
    await _reconcile(h)
    settled = await _wait_settled(h, rid)
    assert settled["settlement"]["used_ms"] == 500
    assert settled["settlement"]["returned_ms"] == 0
    assert settled["state"] == "ENDED"
    acc = await _account(h, "acct-i")
    assert acc["available_ms"] == 0 and acc["reserved_ms"] == 0
    cs = {c["consultant_id"]: c for c in
          (await h.client.get(f"{CTRL}/consultants")).json()}
    assert cs[ALICE]["status"] == "FREE"


@pytest.mark.asyncio
async def test_exhaustion_settles_once_after_controller_recovers(harness):
    """控制器停摆期间耗尽：恢复后按模拟器已确认用量只结算一次。"""
    h = harness
    await _topup(h, "acct-j", "t1", 400)
    rid = (await _open(h, "acct-j", "r1", phone="9001", consultant=ALICE,
                       limit_ms=400))["reception_id"]
    await h.ctrl_app.state.service.stop_reconciler()
    try:
        for _ in range(60):
            s = await _sim_prepaid(h, rid)
            if s["state"] == "EXHAUSTED":
                break
            await asyncio.sleep(0.1)
        assert s["state"] == "EXHAUSTED"
    finally:
        h.ctrl_app.state.service.start_reconciler()
    await asyncio.sleep(0.4)
    await _reconcile(h)
    first = await _wait_settled(h, rid)
    assert first["settlement"]["used_ms"] == 400
    # 重复对账 + 重复关闭命令不重复扣费/退款
    for _ in range(3):
        await _reconcile(h)
    again = await _prec(h, rid)
    assert again["settlement"]["used_ms"] == 400
    acc = await _account(h, "acct-j")
    assert acc["available_ms"] == 0 and acc["reserved_ms"] == 0


# ---------------------------------------------------------------------
# 4. 结算：只退未用；未通话退全部
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_settlement_returns_only_unused_time(harness):
    h = harness
    await _topup(h, "acct-k", "t1", 10000)
    rid = (await _open(h, "acct-k", "r1", phone="1101", consultant=ALICE,
                       limit_ms=10000))["reception_id"]
    await asyncio.sleep(0.6)
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    settled = await _wait_settled(h, rid)
    used = settled["settlement"]["used_ms"]
    assert 0 < used <= 10000
    assert settled["settlement"]["returned_ms"] == 10000 - used
    acc = await _account(h, "acct-k")
    assert acc["available_ms"] == 10000 - used
    assert acc["reserved_ms"] == 0 and acc["total_ms"] == 10000 - used


@pytest.mark.asyncio
async def test_failure_without_any_talk_returns_full_reservation(harness):
    h = harness
    await _topup(h, "acct-l", "t1", 5000)
    # 注入建腿明确失败：受理仍预留，但从未建立任何音路
    await h.reset_sim_config(command_faults={"create_leg": "fail"})
    rid = (await _open(h, "acct-l", "r1", phone="1201", consultant=ALICE,
                       limit_ms=5000))["reception_id"]
    # 从未建立任何音路，操作员挂机结束
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    status = (await h.client.get(f"{CTRL}/receptions/{rid}")).json()
    assert status["state"] == "ENDED"
    settled = await _wait_settled(h, rid)
    assert settled["settlement"]["used_ms"] == 0
    assert settled["settlement"]["returned_ms"] == 5000
    acc = await _account(h, "acct-l")
    assert acc["available_ms"] == 5000 and acc["reserved_ms"] == 0


# ---------------------------------------------------------------------
# 5. 重启与幂等
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_simulator_restart_counts_downtime_until_exhaustion(harness):
    """模拟器重启时按停机前最后确认的音路计入停机期间，最多计到耗尽。"""
    h = harness
    await _topup(h, "acct-m", "t1", 1000)
    rid = (await _open(h, "acct-m", "r1", phone="1301", consultant=ALICE,
                       limit_ms=1000))["reception_id"]
    await asyncio.sleep(0.3)
    before = await _sim_prepaid(h, rid)
    assert before["billing_active"] is True
    assert before["state"] == "ACTIVE"
    # 让模拟器真正停机一段时间（音路仍成立），再以同一 DB 重启
    await _restart_sim_with_gap(h, gap=1.2)
    after = await _sim_prepaid(h, rid)
    assert after["used_ms"] >= before["used_ms"]
    assert after["state"] == "EXHAUSTED" and after["used_ms"] == 1000
    # 重新接受电话操作前切断已落实
    snap = await _snapshot(h)
    assert all(f"leg-{rid}" not in m
               for b in snap["bridges"] for m in b["members"])
    await _reconcile(h)
    settled = await _wait_settled(h, rid)
    assert settled["settlement"]["used_ms"] == 1000
    assert settled["settlement"]["returned_ms"] == 0


async def _restart_sim_with_gap(h, gap):
    from simulator.app import create_app as create_simulator
    old = h.sim_app
    await old.state.service.stop_workers()
    await old.state.store.close()
    await asyncio.sleep(gap)
    new_app = create_simulator(h.sim_db, event_transport=h.transport)
    await h._start_asgi(new_app)
    h.transport.apps["sim"] = new_app
    h.sim_app = new_app
    h._extra_apps.append(new_app)


@pytest.mark.asyncio
async def test_simulator_restart_while_paused_stays_paused(harness):
    """停机前处于暂停（私聊）则重启后继续暂停，不补计停机时长。"""
    h = harness
    await _topup(h, "acct-n", "t1", 60000)
    rid = (await _open(h, "acct-n", "r1", phone="1401", consultant=ALICE,
                       limit_ms=60000))["reception_id"]
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers",
                        json={"successor_consultant": BOB})
    await h.client.post(f"{CTRL}/receptions/{rid}/transfers/accept")
    await asyncio.sleep(0.3)
    before = await _sim_prepaid(h, rid)
    assert before["billing_active"] is False
    await h.restart_simulator()
    after = await _sim_prepaid(h, rid)
    assert after["billing_active"] is False
    assert after["used_ms"] - before["used_ms"] <= 50
    assert after["state"] == "ACTIVE"


@pytest.mark.asyncio
async def test_controller_restart_finishes_settlement_without_double_charge(
        harness):
    h = harness
    await _topup(h, "acct-o", "t1", 8000)
    rid = (await _open(h, "acct-o", "r1", phone="1501", consultant=ALICE,
                       limit_ms=8000))["reception_id"]
    await asyncio.sleep(0.5)
    # 挂机前重启控制器：重启后继续按模拟器确认用量结算
    await h.restart_controller()
    await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
    settled = await _wait_settled(h, rid)
    used = settled["settlement"]["used_ms"]
    assert 0 < used <= 8000
    # 再次重启 + 多次对账：用量与余额保持不变
    await h.restart_controller()
    await _reconcile(h)
    await _reconcile(h)
    again = await _prec(h, rid)
    assert again["settlement"]["used_ms"] == used
    acc = await _account(h, "acct-o")
    assert acc["available_ms"] == 8000 - used
    assert acc["reserved_ms"] == 0


@pytest.mark.asyncio
async def test_unreachable_simulator_holds_reservation_until_confirmed(harness):
    """电话结果未明（结算时联系不到模拟器）时保留预留；
    恢复后按模拟器已确认用量完成一次结算。"""
    h = harness
    await _topup(h, "acct-p", "t1", 3000)
    rid = (await _open(h, "acct-p", "r1", phone="1701", consultant=ALICE,
                       limit_ms=3000))["reception_id"]
    await asyncio.sleep(0.4)
    await h.ctrl_app.state.service.stop_reconciler()
    sim = h.ctrl_app.state.sim_client

    async def _down_dispatch(*args, **kwargs):
        return {"outcome": "unknown", "record": None,
                "http_status": 0, "detail": "simulator down"}

    async def _down_report(*args, **kwargs):
        return None

    sim.dispatch, old_dispatch = _down_dispatch, sim.dispatch
    sim.prepaid_report, old_report = _down_report, sim.prepaid_report
    try:
        await h.client.post(f"{CTRL}/receptions/{rid}/hangup")
        view = await _prec(h, rid)
        assert view["state"] == "ENDED"
        assert view["settlement"]["state"] == "HELD"
        assert view["settlement"]["used_ms"] is None
        acc = await _account(h, "acct-p")
        # 预留仍然保留在账户上，未臆测用量、未退款
        assert acc["reserved_ms"] == 3000
        assert acc["available_ms"] == 0
    finally:
        sim.dispatch, sim.prepaid_report = old_dispatch, old_report
        h.ctrl_app.state.service.start_reconciler()
    await asyncio.sleep(0.4)
    await _reconcile(h)
    settled = await _wait_settled(h, rid)
    used = settled["settlement"]["used_ms"]
    assert 0 < used <= 3000
    assert settled["settlement"]["returned_ms"] == 3000 - used
    acc = await _account(h, "acct-p")
    assert acc["reserved_ms"] == 0
    assert acc["available_ms"] == 3000 - used


@pytest.mark.asyncio
async def test_simulator_rejecting_registration_rolls_back_admission(harness):
    """模拟器明确拒绝预付费登记：受理回滚，不留预留、不产生电话腿。"""
    h = harness
    await _topup(h, "acct-q", "t1", 2000)
    await h.reset_sim_config(command_faults={"prepaid_open": "fail"})
    r = await h.client.post(
        f"{CTRL}/prepaid/accounts/acct-q/receptions",
        json={"request_id": "r1", "caller_phone": "1801",
              "consultant_id": ALICE, "limit_ms": 1000})
    assert r.status_code == 409
    acc = await _account(h, "acct-q")
    assert acc["available_ms"] == 2000 and acc["reserved_ms"] == 0
    assert acc["receptions"] == []
    snap = await _snapshot(h)
    assert snap["legs"] == [] and snap["bridges"] == []
    cs = {c["consultant_id"]: c for c in
          (await h.client.get(f"{CTRL}/consultants")).json()}
    assert cs[ALICE]["status"] == "FREE"
    # 故障恢复后同一请求号可以重新受理
    await h.reset_sim_config()
    ok = await _open(h, "acct-q", "r1", phone="1801", consultant=ALICE,
                     limit_ms=1000)
    assert ok["state"] == "ACTIVE"


@pytest.mark.asyncio
async def test_plain_reception_and_callback_not_prepaid(harness):
    """普通接待与排队回呼不纳入预付费：无预付费记录、不产生计费。"""
    h = harness
    normal = await h.client.post(
        f"{CTRL}/receptions", json={"caller_phone": "1601",
                                    "consultant_id": ALICE})
    assert normal.status_code == 201
    rid = normal.json()["reception_id"]
    r = await h.client.get(f"{CTRL}/prepaid/receptions/{rid}")
    assert r.status_code == 404
    assert await _sim_prepaid(h, rid) is None
    # 排队回呼同样不进入预付费账本
    cb = await h.client.post(f"{CTRL}/callbacks",
                             json={"caller_phone": "1602",
                                   "consultant_pool": [BOB]})
    assert cb.status_code == 201
    assert await _sim_prepaid(h, cb.json()["callback_id"]) is None
