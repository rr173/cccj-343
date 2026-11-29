"""运行示例：预付费通话时长——并发预留、暖转接暂停/恢复、耗尽与结算。

覆盖需求要点
============
* 账户充值（请求号幂等）；同一账户可同时给多通咨询付费，各通预留之和
  不超过已购时长；充值不提高已受理接待的上限。
* 受理时同时确认顾问可用并一次性预留完整上限；余额不足或席位被占用时
  拒绝，且不产生预留或电话腿。
* 计费只认「来电腿 + 一条顾问腿」的唯一两人桥：暖转接响铃继续计费，
  顾问私聊暂停，交接后继续用同一预留余额继续计费。
* 耗尽时模拟器即便联系不到控制器也自行停止音路；迟到桥接不得复通。
* 结束按模拟器确认的实际用量结算，只退未用时长；用尽则无退回。

用法：  .venv/bin/python -I scripts/demo_prepaid_reception.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _services import Services  # noqa: E402

ALICE, BOB, CAROL = "c-alice", "c-bob", "c-carol"


def banner(title: str) -> None:
    print("\n" + "=" * 72)
    print(f"  {title}")
    print("=" * 72)


def wait_until(fn, target_key, value, timeout=12.0):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last.get(target_key) == value:
            return last
        time.sleep(0.15)
    raise AssertionError(f"未在 {timeout}s 内等到达 {target_key}={value}：{last}")


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    try:
        with httpx.Client(timeout=15.0) as client:
            account = "acct-corp"
            # ----------------------------------------------------------
            banner("① 充值：请求号幂等，同号同内容返回原结果")
            r = client.post(f"{ctrl}/prepaid/accounts/{account}/topups", json={
                "request_id": "topup-001", "amount_ms": 6000})
            r.raise_for_status()
            topup = r.json()
            print(f"  充值 {topup['amount_ms']}ms -> 可用 {topup['balance_after_ms']}ms")
            again = client.post(f"{ctrl}/prepaid/accounts/{account}/topups", json={
                "request_id": "topup-001", "amount_ms": 6000}).json()
            assert again["topup_id"] == topup["topup_id"] and again["replayed"]
            print("  ✓ 同号同内容重试返回原充值（replayed=true）")
            conflict = client.post(f"{ctrl}/prepaid/accounts/{account}/topups", json={
                "request_id": "topup-001", "amount_ms": 5000})
            assert conflict.status_code == 409
            print("  ✓ 同号不同金额 -> HTTP 409 拒绝")

            # ----------------------------------------------------------
            banner("② 同一账户并发预留：各通之和不超过已购时长")
            rec1 = client.post(f"{ctrl}/prepaid/accounts/{account}/receptions", json={
                "request_id": "call-001", "caller_phone": "13800000001",
                "consultant_id": ALICE, "limit_ms": 4000}).json()
            rid1 = rec1["reception_id"]
            print(f"  接待 1（Alice）：预留 {rec1['limit_ms']}ms -> {rid1}")
            acc = client.get(f"{ctrl}/prepaid/accounts/{account}").json()
            print(f"  账户：可用 {acc['available_ms']}ms，在途预留 "
                  f"{acc['reserved_ms']}ms")
            # 再来一通想预留 3000 > 剩余 2000：拒绝，且无任何电话腿
            snap_before = client.get(f"{sim}/snapshot").json()
            denied = client.post(
                f"{ctrl}/prepaid/accounts/{account}/receptions", json={
                    "request_id": "call-002", "caller_phone": "13800000002",
                    "consultant_id": BOB, "limit_ms": 3000})
            assert denied.status_code == 409
            snap_after = client.get(f"{sim}/snapshot").json()
            assert len(snap_after["legs"]) == len(snap_before["legs"])
            print("  ✓ 余额不足 -> 409，未产生预留、未建立任何电话腿")
            rec2 = client.post(f"{ctrl}/prepaid/accounts/{account}/receptions", json={
                "request_id": "call-002", "caller_phone": "13800000002",
                "consultant_id": BOB, "limit_ms": 1000}).json()
            rid2 = rec2["reception_id"]
            acc = client.get(f"{ctrl}/prepaid/accounts/{account}").json()
            print(f"  ✓ 第二通（Bob）预留 1000ms -> {rid2}；账户可用 "
                  f"{acc['available_ms']}ms，预留 {acc['reserved_ms']}ms")

            # ----------------------------------------------------------
            banner("③ 暖转接：响铃继续计费，私聊暂停，交接后继续同一预留")
            time.sleep(0.4)
            s0 = client.get(f"{sim}/prepaid/receptions/{rid1}").json()
            print(f"  稳定接待计费中：已用 {s0['used_ms']}ms，"
                  f"billing={s0['billing_active']}")
            assert s0["billing_active"] is True
            client.post(f"{ctrl}/receptions/{rid1}/transfers",
                        json={"successor_consultant": CAROL}).raise_for_status()
            time.sleep(0.3)
            s1 = client.get(f"{sim}/prepaid/receptions/{rid1}").json()
            print(f"  暖转接响铃（DIALING）：已用 {s1['used_ms']}ms，"
                  f"billing={s1['billing_active']}（原音路仍在，继续计费）")
            client.post(
                f"{ctrl}/receptions/{rid1}/transfers/accept").raise_for_status()
            time.sleep(0.4)
            s2 = client.get(f"{sim}/prepaid/receptions/{rid1}").json()
            print(f"  顾问私聊（CONSULT）：已用 {s2['used_ms']}ms，"
                  f"billing={s2['billing_active']}（暂停计费）")
            assert s2["billing_active"] is False
            paused = s2["used_ms"]
            time.sleep(0.5)
            s3 = client.get(f"{sim}/prepaid/receptions/{rid1}").json()
            print(f"  私聊再等 0.5s：已用 {s3['used_ms']}ms（几乎不增长）")
            assert s3["used_ms"] - paused <= 50
            client.post(
                f"{ctrl}/receptions/{rid1}/transfers/complete").raise_for_status()
            time.sleep(0.4)
            s4 = client.get(f"{sim}/prepaid/receptions/{rid1}").json()
            print(f"  交接完成：已用 {s4['used_ms']}ms，"
                  f"billing={s4['billing_active']}（同一预留继续计费）")
            assert s4["billing_active"] is True and s4["limit_ms"] == 4000

            # ----------------------------------------------------------
            banner("④ 挂机结算：按实际用量扣费，只退未用时长")
            client.post(f"{ctrl}/receptions/{rid1}/hangup").raise_for_status()
            deadline = time.time() + 10
            view1 = None
            while time.time() < deadline:
                view1 = client.get(
                    f"{ctrl}/prepaid/receptions/{rid1}").json()
                if view1["settlement"]["state"] == "SETTLED":
                    break
                client.post(f"{ctrl}/internal/reconcile")
                time.sleep(0.15)
            assert view1 is not None
            st = view1["settlement"]
            print(f"  接待 1 结算：实际用量 {st['used_ms']}ms，"
                  f"退回 {st['returned_ms']}ms（上限 {view1['limit_ms']}ms）")
            assert st["state"] == "SETTLED"
            assert st["used_ms"] + st["returned_ms"] == view1["limit_ms"]
            acc = client.get(f"{ctrl}/prepaid/accounts/{account}").json()
            print(f"  账户：可用 {acc['available_ms']}ms，在途预留 "
                  f"{acc['reserved_ms']}ms（接待 2 仍在计费）")

            # ----------------------------------------------------------
            banner("⑤ 耗尽：模拟器自行停音路，迟到桥接不能复通，结算无退回")
            # 接待 2 只预留 1000ms，等它自然用尽。
            # 控制器先停摆，证明模拟器即使联系不到控制器也会自行停音路。
            controller = svc.procs[1]
            controller.send_signal(__import__("signal").SIGSTOP)
            try:
                deadline = time.time() + 8
                s = None
                while time.time() < deadline:
                    s = client.get(
                        f"{sim}/prepaid/receptions/{rid2}").json()
                    if s["used_ms"] >= 1000:
                        break
                    time.sleep(0.1)
                s = client.get(f"{sim}/prepaid/receptions/{rid2}").json()
                print(f"  接待 2（控制器已停摆）：已用 {s['used_ms']}ms，"
                      f"billing={s['billing_active']}")
                assert s["used_ms"] == 1000 and s["billing_active"] is False
                snap = client.get(f"{sim}/snapshot").json()
                members = {m for b in snap["bridges"] for m in b["members"]}
                assert f"leg-{rid2}-caller" not in members
                print("  ✓ 额度用尽：模拟器自行切断该接待音路（不依赖控制器）")
                late = client.post(f"{sim}/commands", json={
                    "command_id": "cmd-late-bridge-demo",
                    "type": "bridge_legs",
                    "params": {"bridge_id": f"br-{rid2}-reception",
                               "leg_ids": [f"leg-{rid2}-caller",
                                           f"leg-{rid2}-original"]}})
                print(f"  迟到桥接命令返回 HTTP {late.status_code}"
                      "（拒绝，音路不复通）")
                assert late.status_code == 422
            finally:
                controller.send_signal(__import__("signal").SIGCONT)
            # 控制器恢复后继续收尾并结算
            for _ in range(60):
                view2 = client.get(
                    f"{ctrl}/prepaid/receptions/{rid2}").json()
                if view2["settlement"]["state"] == "SETTLED":
                    break
                client.post(f"{ctrl}/internal/reconcile")
                time.sleep(0.15)
            st2 = view2["settlement"]
            print(f"  接待 2 结算：实际用量 {st2['used_ms']}ms，"
                  f"退回 {st2['returned_ms']}ms")
            assert st2["used_ms"] == 1000 and st2["returned_ms"] == 0
            acc = client.get(f"{ctrl}/prepaid/accounts/{account}").json()
            print(f"  账户最终：可用 {acc['available_ms']}ms，在途预留 "
                  f"{acc['reserved_ms']}ms")
            assert acc["reserved_ms"] == 0
            # 重复结算不重复扣费/退款
            for _ in range(3):
                client.post(f"{ctrl}/internal/reconcile")
            again = client.get(f"{ctrl}/prepaid/accounts/{account}").json()
            assert again["available_ms"] == acc["available_ms"]
            print("  ✓ 重复对账不会重复扣费或退款")

            banner("⑥ 每通接待的结算状态")
            for item in client.get(f"{ctrl}/prepaid/receptions").json():
                st = item["settlement"]
                print(f"  {item['reception_id']}  上限={item['limit_ms']}ms  "
                      f"结算={st['state']}  用量={st['used_ms']}  "
                      f"退回={st['returned_ms']}")

            print("\n全部断言通过：并发预留、暖转接暂停/恢复、耗尽自停、"
                  "按实际用量结算均符合预期。")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
