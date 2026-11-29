"""质检回放与录制授权集成测试（进程内双 ASGI）。

覆盖规格中的每条规则：
* 片段资格按**模拟器接收当时**的真实音路判定（两人桥、两腿在线、无跨桥）；
* 暖转接前后接待片段接成同一份记录；等待与两位顾问私聊期间片段不进入；
* 片段号首写不可变：同号重送不改变归属、不重复计入，同号异内容拒绝；
* 来电默认未授权；授权编号幂等；撤回立即生效且可跨重启/重放保持；
* 通话中可再授权（先撤回旧轮），新旧轮互不影响，旧授权不能恢复旧片段；
* 接待结束后只能撤回、不能再授权；
* 质检接口凭配置的凭证访问，未授权/私聊/已撤回内容一律取不到；
* 历史无媒体记录的接待明确显示无可用记录，原有接待与暖转接行为不变。
"""
from __future__ import annotations

import asyncio

import pytest

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"
QA_AUTH = ("qa", "qa-password")


# ---------------------------------------------------------------------
# 辅助
# ---------------------------------------------------------------------
async def _intake(h, phone="13800001111", consultant=ALICE):
    r = await h.client.post(
        "http://controller/receptions",
        json={"caller_phone": phone, "consultant_id": consultant},
    )
    assert r.status_code == 201, r.text
    return r.json()


async def _send_fragment(h, rid, seq, leg_id, text, status=200):
    r = await h.client.post("http://sim/media/fragments", json={
        "reception_id": rid, "seq": seq, "leg_id": leg_id, "text": text,
    })
    assert r.status_code == status, r.text
    return r.json() if status < 300 else r


async def _grant(h, rid, status=200):
    r = await h.client.post(
        f"http://controller/receptions/{rid}/recording/consent")
    assert r.status_code == status, r.text
    return r.json()


async def _withdraw(h, rid, cid, status=200):
    r = await h.client.post(
        f"http://controller/receptions/{rid}/recording/withdraw",
        json={"consent_id": cid})
    assert r.status_code == status, r.text
    return r.json()


async def _qa(h, rid, auth=QA_AUTH, status=200):
    r = await h.client.get(
        f"http://controller/receptions/{rid}/qa/replay", auth=auth)
    assert r.status_code == status, r.text
    return r.json()


async def _wait_fragments(h, rid, expected, auth=QA_AUTH, tries=50):
    """等模拟器事件队列把片段回报全部送达控制器。"""
    for _ in range(tries):
        await asyncio.sleep(0.1)
        body = await _qa(h, rid, auth=auth)
        if body["counts"]["received"] >= expected:
            return body
    raise AssertionError(f"片段未在预期时间内全部入账：{body}")


async def _leg_ids(h, rec):
    snap = await h.snapshot()
    legs = {l["leg_type"]: l["leg_id"] for l in snap["legs"]}
    return rec["caller"]["leg_id"], legs["consultant"]


# ---------------------------------------------------------------------
# 1. 授权与片段可见性基础
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_default_not_authorized_and_history_no_record(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    # 没有任何媒体记录的历史接待：明确显示无可用记录
    body = await _qa(h, rid)
    assert body["record_available"] is False
    assert body["reason"] == "no_media_record"
    assert body["fragments"] == []

    caller, orig = await _leg_ids(h, rec)
    # 未授权先来几条合格片段
    await _send_fragment(h, rid, 1, orig, "未授权时的问候")
    await _send_fragment(h, rid, 2, caller, "未授权时的来电发言")
    body = await _wait_fragments(h, rid, 2)
    assert body["counts"] == {"received": 2, "eligible": 2,
                              "visible": 0, "withheld": 2}
    assert body["record_available"] is False
    assert body["reason"] == "not_authorized"


@pytest.mark.asyncio
async def test_grant_makes_later_fragments_visible_with_speakers(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    caller, orig = await _leg_ids(h, rec)

    await _send_fragment(h, rid, 1, orig, "授权前")
    grant = await _grant(h, rid)
    assert grant["state"] == "GRANTED" and grant["replayed"] is False
    await _send_fragment(h, rid, 2, orig, "顾问授权后发言")
    await _send_fragment(h, rid, 3, caller, "来电人授权后发言")

    body = await _wait_fragments(h, rid, 3)
    assert body["counts"]["visible"] == 2
    assert [f["seq"] for f in body["fragments"]] == [2, 3]
    speakers = {f["seq"]: f["speaker"] for f in body["fragments"]}
    assert speakers[2]["role"] == "consultant"
    assert speakers[2]["consultant_id"] == ALICE
    assert speakers[3]["role"] == "caller"
    assert speakers[3]["consultant_id"] is None
    # 顺序为模拟器接收顺序
    assert [f["sim_received_at"] for f in body["fragments"]] == sorted(
        f["sim_received_at"] for f in body["fragments"])


@pytest.mark.asyncio
async def test_grant_is_idempotent_returns_same_consent_id(harness):
    h = harness
    rid = (await _intake(h))["reception_id"]
    first = await _grant(h, rid)
    second = await _grant(h, rid)
    assert first["consent_id"] == second["consent_id"]
    assert second["replayed"] is True
    consents = (await h.client.get(
        f"http://controller/receptions/{rid}/recording/consents")).json()
    assert len(consents) == 1


@pytest.mark.asyncio
async def test_withdraw_immediately_hides_entire_scope(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    cid = (await _grant(h, rid))["consent_id"]
    await _send_fragment(h, rid, 1, orig, "授权内容一")
    await _send_fragment(h, rid, 2, orig, "授权内容二")
    body = await _wait_fragments(h, rid, 2)
    assert body["counts"]["visible"] == 2

    await _withdraw(h, rid, cid)
    body = await _qa(h, rid)
    assert body["record_available"] is False
    assert body["reason"] == "all_withdrawn"
    assert body["fragments"] == []
    # 撤回后仍接收的片段：资格可能合格，但授权已失效，不可见
    await _send_fragment(h, rid, 3, orig, "撤回后的发言")
    body = await _wait_fragments(h, rid, 3)
    assert body["counts"]["received"] == 3
    assert body["counts"]["visible"] == 0
    # 重复撤回幂等
    again = await _withdraw(h, rid, cid)
    assert again["state"] == "WITHDRAWN" and again["replayed"] is True


@pytest.mark.asyncio
async def test_withdraw_unknown_or_foreign_consent_rejected(harness):
    h = harness
    rid = (await _intake(h))["reception_id"]
    r = await h.client.post(
        f"http://controller/receptions/{rid}/recording/withdraw",
        json={"consent_id": "consent-nope"})
    assert r.status_code == 404
    # 别的接待的授权编号不能撤回本接待
    other = (await _intake(h, phone="13700000001", consultant=BOB))[
        "reception_id"]
    cid = (await _grant(h, other))["consent_id"]
    r = await h.client.post(
        f"http://controller/receptions/{rid}/recording/withdraw",
        json={"consent_id": cid})
    assert r.status_code == 404


@pytest.mark.asyncio
async def test_re_grant_after_withdraw_starts_new_round_old_stays_gone(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    cid1 = (await _grant(h, rid))["consent_id"]
    await _send_fragment(h, rid, 1, orig, "第一轮内容")
    await _wait_fragments(h, rid, 1)
    await _withdraw(h, rid, cid1)

    # 旧轮已撤回，才能开启新一轮
    grant2 = await _grant(h, rid)
    cid2 = grant2["consent_id"]
    assert cid2 != cid1 and grant2["replayed"] is False
    await _send_fragment(h, rid, 2, orig, "第二轮内容")
    body = await _wait_fragments(h, rid, 2)
    assert [f["seq"] for f in body["fragments"]] == [2]
    assert body["fragments"][0]["consent_id"] == cid2

    # 撤回旧编号不影响新一轮
    again = await _withdraw(h, rid, cid1)
    assert again["state"] == "WITHDRAWN"
    body = await _qa(h, rid)
    assert [f["seq"] for f in body["fragments"]] == [2]

    # 重送旧授权操作不能恢复旧片段（旧编号再撤回仍是撤回态；
    # 新一轮在录时授权接口只返回当前轮编号）
    replay_grant = await _grant(h, rid)
    assert replay_grant["consent_id"] == cid2
    body = await _qa(h, rid)
    assert [f["seq"] for f in body["fragments"]] == [2]

    # 撤回新一轮后全部消失
    await _withdraw(h, rid, cid2)
    body = await _qa(h, rid)
    assert body["record_available"] is False
    assert body["fragments"] == []


@pytest.mark.asyncio
async def test_cannot_grant_after_reception_ended_but_can_withdraw(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    cid = (await _grant(h, rid))["consent_id"]
    await _send_fragment(h, rid, 1, orig, "通话中的内容")
    await _wait_fragments(h, rid, 1)
    # 来电挂机，接待结束
    r = await h.client.post(f"http://controller/receptions/{rid}/hangup")
    assert r.json()["state"] == "ENDED"
    # 结束后不能再授权
    r = await h.client.post(
        f"http://controller/receptions/{rid}/recording/consent")
    assert r.status_code == 409
    # 结束后仍可撤回，撤回后质检取不到
    body = await _qa(h, rid)
    assert body["counts"]["visible"] == 1
    await _withdraw(h, rid, cid)
    body = await _qa(h, rid)
    assert body["fragments"] == []
    assert body["reason"] == "all_withdrawn"


# ---------------------------------------------------------------------
# 2. 片段号幂等与冲突
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_duplicate_fragment_resend_keeps_first_and_no_double_count(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    await _grant(h, rid)
    first = await _send_fragment(h, rid, 1, orig, "原文")
    assert first["replayed"] is False
    again = await _send_fragment(h, rid, 1, orig, "原文")
    assert again["replayed"] is True
    # 模拟器侧只有一条
    sim_frags = (await h.client.get(
        f"http://sim/media/fragments?reception_id={rid}")).json()
    assert len(sim_frags) == 1
    body = await _wait_fragments(h, rid, 1)
    assert body["counts"]["received"] == 1
    assert len(body["fragments"]) == 1
    assert body["fragments"][0]["text"] == "原文"


@pytest.mark.asyncio
async def test_same_seq_different_content_rejected(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    await _send_fragment(h, rid, 1, orig, "第一条")
    conflict = await _send_fragment(
        h, rid, 1, orig, "偷换的内容", status=409)
    assert "片段编号" in conflict.json()["detail"]["message"]
    # 换说话腿复用编号同样拒绝
    conflict = await _send_fragment(
        h, rid, 1, rec["caller"]["leg_id"], "第一条", status=409)
    assert conflict.status_code == 409
    sim_frags = (await h.client.get(
        f"http://sim/media/fragments?reception_id={rid}")).json()
    assert len(sim_frags) == 1 and sim_frags[0]["text"] == "第一条"


@pytest.mark.asyncio
async def test_fragment_for_unknown_or_foreign_leg_rejected(harness):
    h = harness
    rid = (await _intake(h))["reception_id"]
    # 不属于任何接待的腿（先在模拟器创建出来，再挂到别的接待编号下提交）
    foreign = "leg-rec-foreign000-caller"
    r = await h.client.post("http://sim/commands", json={
        "command_id": "cmd-foreign-leg", "type": "create_leg",
        "params": {"leg_id": foreign, "leg_type": "caller"}})
    assert r.status_code == 200
    r = await h.client.post("http://sim/media/fragments", json={
        "reception_id": rid, "seq": 1,
        "leg_id": foreign, "text": "x"})
    assert r.status_code == 422
    assert "不属于接待" in r.json()["detail"]["message"]
    # 从未创建过的未知腿
    r = await h.client.post("http://sim/media/fragments", json={
        "reception_id": rid, "seq": 2,
        "leg_id": f"leg-{rid}-ghost", "text": "x"})
    assert r.status_code == 422


# ---------------------------------------------------------------------
# 3. 按接收当时真实音路判定资格
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_consultation_and_waiting_fragments_are_ineligible(harness):
    """暖转接全过程：等待期与两位顾问私聊期间的片段一律不合格，
    转接前后合格片段接成同一份记录。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    caller = rec["caller"]["leg_id"]
    orig = caller.replace("caller", "original")
    await _grant(h, rid)

    # 转接前稳定接待：合格
    await _send_fragment(h, rid, 1, orig, "转接前原顾问")
    await _send_fragment(h, rid, 2, caller, "转接前来电人")

    # 发起转接 -> DIALING：来电人等待（接待桥被拆前仍在桥里，
    # 但接任腿 RINGING 未接通，拓扑未变；进入 CONSULT 后接待桥拆掉）
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    succ = f"leg-{rid}-successor"
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "CONSULT"

    # 私聊期间：两位顾问在咨询桥（无来电腿），来电人不在任何桥
    f_consult = await _send_fragment(h, rid, 3, orig, "顾问私聊内容")
    assert f_consult["fragment"]["eligible"] is False
    assert f_consult["fragment"]["reason"] in (
        "speaking_leg_not_bridged", "bridge_not_caller_consultant_pair")
    f_wait = await _send_fragment(h, rid, 4, caller, "来电人等待中的自语")
    assert f_wait["fragment"]["eligible"] is False
    assert f_wait["fragment"]["reason"] == "speaking_leg_not_bridged"
    # 咨询桥里两顾问之间的片段也不合格（桥里没有来电腿）
    f_two_consultants = await _send_fragment(
        h, rid, 5, succ, "接任顾问私聊")
    assert f_two_consultants["fragment"]["eligible"] is False

    # 正式交接 -> 新桥 [来电人, 接任顾问]
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/complete")
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    assert status["original_consultant"] == BOB

    # 转接后：接任顾问成为接待者，片段仍属于同一份接待记录
    f_after = await _send_fragment(h, rid, 6, succ, "转接后接任顾问接待")
    assert f_after["fragment"]["eligible"] is True
    f_after_caller = await _send_fragment(
        h, rid, 7, caller, "转接后来电人继续说")
    assert f_after_caller["fragment"]["eligible"] is True

    body = await _wait_fragments(h, rid, 7)
    counts = body["counts"]
    assert counts["received"] == 7
    # 合格的只有 1,2,6,7；3,4,5 因当时音路不合格被挡
    assert counts["eligible"] == 4
    assert counts["visible"] == 4
    visible = body["fragments"]
    assert [f["seq"] for f in visible] == [1, 2, 6, 7]
    speakers = {f["seq"]: f["speaker"] for f in visible}
    assert speakers[1]["consultant_id"] == ALICE
    assert speakers[6]["consultant_id"] == BOB
    assert speakers[7]["role"] == "caller"
    # 私聊文本绝不出现在回放里
    assert all("私聊" not in f["text"] and "等待" not in f["text"]
               for f in visible)


@pytest.mark.asyncio
async def test_eligibility_uses_receipt_time_not_later_topology(harness):
    """片段在等待期被判不合格；即使之后恢复接待桥，首次结论不变。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    caller = rec["caller"]["leg_id"]
    await _grant(h, rid)

    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/accept")
    # CONSULT：来电人不在桥里，此时片段不合格
    bad = await _send_fragment(h, rid, 1, caller, "等待期内容")
    assert bad["fragment"]["eligible"] is False
    # 取消转接，恢复 [来电人, 原顾问] 接待桥
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers/cancel")
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "NONE"
    good = await _send_fragment(h, rid, 2, caller, "恢复后内容")
    assert good["fragment"]["eligible"] is True

    body = await _wait_fragments(h, rid, 2)
    assert [f["seq"] for f in body["fragments"]] == [2]
    assert body["counts"]["eligible"] == 1


@pytest.mark.asyncio
async def test_dialing_bridge_still_eligible_and_multi_bridge_ambiguous(harness):
    """资格只看接收当时真实音路：
    * DIALING 时接待桥 [来电人, 原顾问] 仍在，仍是合法两人桥 -> 合格；
    * 人工让一条腿同时落在两座 ESTABLISHED 桥 -> 音路不明确 -> 不合格。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    caller = rec["caller"]["leg_id"]
    orig = caller.replace("caller", "original")
    await _grant(h, rid)

    # 发起转接但不接通：接任腿 RINGING，接待桥仍是 [caller, original]
    await h.client.post(
        f"http://controller/receptions/{rid}/transfers",
        json={"successor_consultant": BOB})
    status = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert status["stage"] == "DIALING"
    dialing = await _send_fragment(h, rid, 1, orig, "DIALING 中原顾问")
    assert dialing["fragment"]["eligible"] is True
    assert dialing["fragment"]["reason"] == "ok"

    # 人工制造音路不明确：把来电腿再加进第二座桥
    extra_bridge = f"br-{rid}-extra"
    extra_leg = f"leg-{rid}-extra"
    await h.client.post("http://sim/commands", json={
        "command_id": "cmd-extra-leg", "type": "create_leg",
        "params": {"leg_id": extra_leg, "leg_type": "consultant"}})
    await h.client.post("http://sim/commands", json={
        "command_id": "cmd-extra-answer", "type": "answer_leg",
        "params": {"leg_id": extra_leg}})
    await h.client.post("http://sim/commands", json={
        "command_id": "cmd-extra-bridge", "type": "bridge_legs",
        "params": {"bridge_id": extra_bridge,
                   "leg_ids": [caller, extra_leg]}})
    ambiguous = await _send_fragment(
        h, rid, 2, caller, "来电腿同时在两座桥")
    assert ambiguous["fragment"]["eligible"] is False
    assert ambiguous["fragment"]["reason"] in (
        "speaking_leg_in_multiple_bridges", "leg_in_another_bridge")
    # 证据里保留了接收当时的多座桥信息
    assert len(ambiguous["fragment"]["evidence"][
        "established_bridges_of_speaker"]) >= 2


@pytest.mark.asyncio
async def test_fragment_after_hangup_is_ineligible(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    caller, orig = await _leg_ids(h, rec)
    await _grant(h, rid)
    await h.client.post(f"http://controller/receptions/{rid}/hangup")
    await h.reconcile()
    frag = await _send_fragment(h, rid, 1, orig, "挂机后迟到片段")
    assert frag["fragment"]["eligible"] is False
    body = await _wait_fragments(h, rid, 1)
    assert body["counts"]["received"] == 1
    assert body["counts"]["visible"] == 0


# ---------------------------------------------------------------------
# 4. 事件重放 / 重启 / 重试下撤回结果保持
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_dropped_fragment_event_replay_does_not_revive_withdrawn(harness):
    """片段回报被丢弃 -> 手动重放后入账；撤回后的新请求仍取不到旧内容，
    重放不会让旧内容重新出现。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    cid = (await _grant(h, rid))["consent_id"]
    # 让片段回报丢弃（模拟器仍持久化片段与证据）
    await h.reset_sim_config(event_faults={"media.fragment": "drop"})
    frag = await _send_fragment(h, rid, 1, orig, "授权内片段")
    assert frag["fragment"]["eligible"] is True
    event_id = frag["fragment"]["event_id"]
    await asyncio.sleep(0.4)
    # 回报被跳过，控制器没有入账
    body = await _qa(h, rid)
    assert body["counts"]["received"] == 0
    # 先撤回，再重放旧回报
    await _withdraw(h, rid, cid)
    await h.reset_sim_config()
    r = await h.client.post(
        "http://sim/events/replay", json={"event_id": event_id})
    assert r.status_code == 200
    body = await _wait_fragments(h, rid, 1)
    # 片段已入账（留痕完整），但授权已撤回，质检仍不可见
    assert body["counts"]["received"] == 1
    assert body["counts"]["visible"] == 0
    assert body["reason"] == "all_withdrawn"


@pytest.mark.asyncio
async def test_duplicate_fragment_event_deduped(harness):
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    await _grant(h, rid)
    await h.reset_sim_config(event_faults={"media.fragment": "duplicate"})
    await _send_fragment(h, rid, 1, orig, "重复回报片段")
    await asyncio.sleep(0.8)
    body = await _wait_fragments(h, rid, 1)
    # 模拟器发了两条同语义事件，控制器只入账一次
    assert body["counts"]["received"] == 1
    assert len(body["fragments"]) == 1


@pytest.mark.asyncio
async def test_restart_keeps_consent_withdrawal_and_fragments(harness):
    """控制器重启：片段、授权与撤回状态全部持久化，旧内容不会复活。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    cid1 = (await _grant(h, rid))["consent_id"]
    await _send_fragment(h, rid, 1, orig, "第一轮片段")
    await _wait_fragments(h, rid, 1)
    await _withdraw(h, rid, cid1)
    cid2 = (await _grant(h, rid))["consent_id"]
    await _send_fragment(h, rid, 2, orig, "第二轮片段")
    await _wait_fragments(h, rid, 2)

    await harness.restart_controller()
    body = await _qa(h, rid)
    # 第一轮片段永久退出，第二轮仍可见
    assert [f["seq"] for f in body["fragments"]] == [2]
    assert body["fragments"][0]["consent_id"] == cid2
    # 重启后撤回第二轮依然生效
    await _withdraw(h, rid, cid2)
    body = await _qa(h, rid)
    assert body["fragments"] == []
    # 再重启一次，撤回结果保持
    await harness.restart_controller()
    body = await _qa(h, rid)
    assert body["fragments"] == []
    assert body["reason"] == "all_withdrawn"


@pytest.mark.asyncio
async def test_simulator_restart_keeps_fragment_verdicts(harness, tmp_path):
    """模拟器重启：片段首写记录与接收当时的资格结论持久化、不可变。"""
    h = harness
    rec = await _intake(h)
    rid = rec["reception_id"]
    _, orig = await _leg_ids(h, rec)
    await _grant(h, rid)
    sent = await _send_fragment(h, rid, 1, orig, "重启前片段")
    event_id = sent["fragment"]["event_id"]

    from simulator.app import create_app as create_simulator
    from asgi_lifespan import LifespanManager
    await h.sim_app.state.service.stop_workers()
    new_sim = create_simulator(h.sim_db, event_transport=h.transport)
    mgr = LifespanManager(new_sim)
    await mgr.__aenter__()
    h.transport.apps["sim"] = new_sim
    h.sim_app = new_sim
    try:
        stored = (await h.client.get(
            f"http://sim/media/fragments?reception_id={rid}")).json()
        assert len(stored) == 1
        assert stored[0]["event_id"] == event_id
        assert stored[0]["eligible"] is True
        # 同号重送仍是首条、不重新判定
        again = await _send_fragment(h, rid, 1, orig, "重启前片段")
        assert again["replayed"] is True
        assert again["fragment"]["event_id"] == event_id
    finally:
        await mgr.__aexit__(None, None, None)


# ---------------------------------------------------------------------
# 5. 质检凭证
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_qa_endpoint_requires_configured_credentials(harness):
    h = harness
    rid = (await _intake(h))["reception_id"]
    assert (await h.client.get(
        f"http://controller/receptions/{rid}/qa/replay"
    )).status_code == 401
    assert (await h.client.get(
        f"http://controller/receptions/{rid}/qa/replay",
        auth=("qa", "wrong-password"),
    )).status_code == 401
    ok = await h.client.get(
        f"http://controller/receptions/{rid}/qa/replay", auth=QA_AUTH)
    assert ok.status_code == 200


@pytest.mark.asyncio
async def test_qa_unknown_reception_404(harness):
    r = await harness.client.get(
        "http://controller/receptions/rec-nope/qa/replay", auth=QA_AUTH)
    assert r.status_code == 404


# ---------------------------------------------------------------------
# 6. 原有行为保持
# ---------------------------------------------------------------------
@pytest.mark.asyncio
async def test_legacy_reception_without_media_still_works(harness):
    """没有任何媒体操作的接待，暖转接与挂机行为完全保持。"""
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
    assert status["stage"] == "NONE" and status["original_consultant"] == BOB
    await h.client.post(f"http://controller/receptions/{rid}/hangup")
    await h.reconcile()
    ended = (await h.client.get(
        f"http://controller/receptions/{rid}")).json()
    assert ended["state"] == "ENDED"
    body = await _qa(h, rid)
    assert body["record_available"] is False
    assert body["reason"] == "no_media_record"
