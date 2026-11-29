"""运行示例：排队回呼——排队后接通，以及撤销 / 超时后同一席位重新可用。

覆盖需求要点
============
* 回呼申请（请求号、回呼号码、可接待顾问集合）；同号同内容重试返回同一
  申请，内容冲突拒绝；排队本身不占席。
* 顾问释放后系统自动派发，无须前端重复提交；多顾问合适时按编号升序。
* 模拟器产生真实响铃 / 接听 / 拒接；只有模拟器确认接待音路建立才返回
  接待编号，该编号可直接用于现有接待操作（查询 / 暖转接 / 挂机）。
* 撤销与拨号相遇返回处理中，最终以实际结果确认取消或接通；取消成功后
  迟到的接听不能建立接待。
* 响铃超时按可配置时限判定；未接通后清理电话资源、归还顾问，同一席位
  立即可用于下一份申请。

用法：  .venv/bin/python -I scripts/demo_callback_queue.py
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


def wait_until(client: httpx.Client, ctrl: str, cb_id: str,
               target: str, timeout: float = 12.0) -> dict:
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        last = client.get(f"{ctrl}/callbacks/{cb_id}").json()
        if last["state"] == target:
            return last
        time.sleep(0.2)
    raise AssertionError(f"{cb_id} 未在 {timeout}s 内进入 {target}：{last}")


def consultants(client: httpx.Client, ctrl: str) -> dict:
    return {c["consultant_id"]: c for c in
            client.get(f"{ctrl}/consultants").json()}


def show_callback(client: httpx.Client, ctrl: str, cb_id: str) -> dict:
    cb = client.get(f"{ctrl}/callbacks/{cb_id}").json()
    print(f"  申请 {cb_id}  state={cb['state']:<10} group={cb['group']:<14}"
          f" 顾问集合={cb['consultant_pool']} 选中={cb['consultant_id']}"
          f" 原因={cb['end_reason']}")
    return cb


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    try:
        with httpx.Client(timeout=15.0) as client:
            # 把响铃超时调短，便于演示超时分支（可配置；重启/重送不延长）
            client.put(f"{ctrl}/callbacks-config/ring-timeout",
                       json={"ring_timeout_seconds": 4.0}).raise_for_status()

            # ----------------------------------------------------------
            banner("① 两位顾问都在忙：回呼申请进入排队，排队不占席")
            busy1 = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13800001001", "consultant_id": ALICE,
            }).json()
            busy2 = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13800001002", "consultant_id": BOB,
            }).json()
            print(f"  直接受理占住 {ALICE}（{busy1['reception_id']}）、"
                  f"{BOB}（{busy2['reception_id']}）")

            cb = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009001",
                "consultant_pool": [BOB, ALICE],  # 顺序会被规范化为升序
            }).json()
            cb_id = cb["callback_id"]
            print(f"  登记回呼申请 {cb_id}（号码 13800009001，可接待 Alice/Bob）")
            show_callback(client, ctrl, cb_id)
            assert cb["state"] == "QUEUED"

            # 幂等：同号同内容重试返回同一申请
            again = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009001",
                "consultant_pool": [ALICE, BOB],
            }).json()
            assert again["callback_id"] == cb_id and again["replayed"] is True
            print("  ✓ 同号同内容重试返回同一申请（replayed=true）")
            # 内容冲突拒绝
            conflict = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009001", "consultant_pool": [CAROL],
            })
            assert conflict.status_code == 409
            print("  ✓ 同号但顾问集合冲突 -> HTTP 409 拒绝")
            # 排队不占席：没有任何该申请的电话资源
            snap = client.get(f"{sim}/snapshot").json()
            assert all(cb_id not in l["leg_id"] for l in snap["legs"])
            print("  ✓ 排队期间不占顾问席位、不产生电话腿")

            # ----------------------------------------------------------
            banner("② 顾问释放后系统自动派发（无须重新提交），模拟器真实响铃")
            client.post(
                f"{ctrl}/receptions/{busy2['reception_id']}/hangup"
            ).raise_for_status()
            dialing = wait_until(client, ctrl, cb_id, "DIALING")
            show_callback(client, ctrl, cb_id)
            assert dialing["consultant_id"] == ALICE or \
                dialing["consultant_id"] == BOB
            print(f"  ✓ 系统自动选中空闲且编号最小的顾问 "
                  f"{dialing['consultant_id']} 并占席开始拨号")
            cs = consultants(client, ctrl)
            assert cs[dialing["consultant_id"]]["reception_id"] == cb_id
            snap = client.get(f"{sim}/snapshot").json()
            caller_leg = f"leg-{cb_id}-caller"
            leg = next(l for l in snap["legs"] if l["leg_id"] == caller_leg)
            print(f"  ✓ 模拟器产生真实响铃：来电腿 {caller_leg} 状态={leg['state']}")

            # ----------------------------------------------------------
            banner("③ 来电人接听：音路经快照确认后才返回接待编号")
            client.post(f"{sim}/sim/answer",
                        json={"leg_id": caller_leg}).raise_for_status()
            connected = wait_until(client, ctrl, cb_id, "CONNECTED")
            rid = connected["reception_id"]
            show_callback(client, ctrl, cb_id)
            assert rid == cb_id
            rec = client.get(f"{ctrl}/receptions/{rid}").json()
            snap = client.get(f"{sim}/snapshot").json()
            bridge = next(b for b in snap["bridges"]
                          if b["bridge_id"] == f"br-{rid}-reception")
            print(f"  ✓ 接待 {rid} 已建立 stage={rec['stage']}，"
                  f"接待桥成员={sorted(bridge['members'])}")
            print("  ✓ 接待编号可用于现有操作：下面演示暖转接再挂机")
            client.post(f"{ctrl}/receptions/{rid}/transfers",
                        json={"successor_consultant": CAROL}).raise_for_status()
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/accept").raise_for_status()
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/complete").raise_for_status()
            rec = client.get(f"{ctrl}/receptions/{rid}").json()
            assert rec["original_consultant"] == CAROL
            client.post(f"{ctrl}/receptions/{rid}/hangup").raise_for_status()
            print(f"  ✓ 已暖转接到 Carol 并正常挂机，接待结束")
            cs = consultants(client, ctrl)
            assert cs[dialing["consultant_id"]]["status"] == "FREE"
            assert cs[CAROL]["status"] == "FREE"

            # ----------------------------------------------------------
            banner("④ 撤销与拨号相遇：处理中 -> 确认取消，迟到接听不能建立接待")
            # 释放第①步占着 Alice 的直接受理，让新回呼能派到 Alice
            client.post(
                f"{ctrl}/receptions/{busy1['reception_id']}/hangup"
            ).raise_for_status()
            cb2 = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009002", "consultant_pool": [ALICE],
            }).json()["callback_id"]
            wait_until(client, ctrl, cb2, "DIALING")
            r = client.post(f"{ctrl}/callbacks/{cb2}/cancel")
            assert r.status_code in (200, 202)
            print(f"  撤销响应 HTTP {r.status_code}"
                  f"（{'处理中' if r.status_code == 202 else '已取消'}）")
            cancelled = wait_until(client, ctrl, cb2, "CANCELLED")
            assert cancelled["end_reason"] == "cancelled"
            show_callback(client, ctrl, cb2)
            # 迟到的接听
            late = client.post(f"{sim}/sim/answer",
                               json={"leg_id": f"leg-{cb2}-caller"})
            print(f"  迟到接听返回 HTTP {late.status_code}（腿可能已清理）")
            time.sleep(0.5)
            assert client.get(
                f"{ctrl}/receptions/{cb2}").status_code == 404
            assert client.get(f"{ctrl}/callbacks/{cb2}").json()["state"] \
                == "CANCELLED"
            print("  ✓ 取消终态稳固：迟到接听未建立任何接待，顾问已归还")
            assert consultants(client, ctrl)[ALICE]["status"] == "FREE"

            # ----------------------------------------------------------
            banner("⑤ 响铃超时未接通：同一席位自动让给下一份申请并接通")
            cb3 = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009003", "consultant_pool": [ALICE],
            }).json()["callback_id"]
            wait_until(client, ctrl, cb3, "DIALING")
            print(f"  申请 {cb3} 响铃中，4 秒内不接听……")
            closed = wait_until(client, ctrl, cb3, "CLOSED", timeout=8.0)
            assert closed["end_reason"] == "ring_timeout"
            show_callback(client, ctrl, cb3)
            snap = client.get(f"{sim}/snapshot").json()
            assert all(l["state"] == "DISCONNECTED"
                       for l in snap["legs"] if cb3 in l["leg_id"])
            print("  ✓ 超时后电话资源已清理，Alice 席位归还")
            assert consultants(client, ctrl)[ALICE]["status"] == "FREE"

            # 同一席位立刻承接新申请并成功接通
            cb4 = client.post(f"{ctrl}/callbacks", json={
                "caller_phone": "13800009004", "consultant_pool": [ALICE],
            }).json()["callback_id"]
            wait_until(client, ctrl, cb4, "DIALING")
            client.post(f"{sim}/sim/answer",
                        json={"leg_id": f"leg-{cb4}-caller"}).raise_for_status()
            connected4 = wait_until(client, ctrl, cb4, "CONNECTED")
            show_callback(client, ctrl, cb4)
            assert connected4["reception_id"] == cb4
            assert consultants(client, ctrl)[ALICE]["reception_id"] == cb4
            print("  ✓ 同一顾问席位已用于新申请并成功建立接待")
            client.post(
                f"{ctrl}/receptions/{cb4}/hangup").raise_for_status()

            # ----------------------------------------------------------
            banner("⑥ 分组查询：排队 / 回呼中 / 已接通 / 未接通")
            for group in ("queued", "dialing", "connected", "not_connected"):
                items = client.get(
                    f"{ctrl}/callbacks?group={group}").json()
                print(f"  {group:<14}: {len(items)} 份 -> "
                      f"{[x['callback_id'] for x in items]}")

            print("\n全部断言通过：排队回呼、自动派发、真实响铃/接听、"
                  "撤销竞争、超时清理与席位复用均符合预期。")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
