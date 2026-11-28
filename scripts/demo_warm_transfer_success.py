"""运行示例 1：一条完整成功的暖转接。

时序：来电受理 -> 原顾问发起暖转接 -> 接任顾问明确接通 ->
两位顾问私下咨询（来电人等待，听不到私聊）-> 正式交接 ->
接任顾问成为接待者、原顾问释放并可接新来电。

用法：  .venv/bin/python scripts/demo_warm_transfer_success.py
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _services import Services  # noqa: E402

ALICE, BOB = "c-alice", "c-bob"


def banner(title: str) -> None:
    print("\n" + "=" * 68)
    print(f"  {title}")
    print("=" * 68)


def show(client: httpx.Client, ctrl: str, sim: str, rid: str) -> None:
    rec = client.get(f"{ctrl}/receptions/{rid}").json()
    snap = client.get(f"{sim}/snapshot").json()
    consultants = {c["consultant_id"]: c["status"]
                   for c in client.get(f"{ctrl}/consultants").json()}
    print(f"  接待阶段 stage={rec['stage']:<11} "
          f"来电等待={rec['caller_waiting']!s:<5} "
          f"私下咨询={rec['in_consultation']!s}")
    print(f"  顾问占用: {consultants}")
    print("  电话桥接:")
    for b in snap["bridges"]:
        print(f"    - {b['bridge_id']}: {sorted(b['members'])}")
    legs = ", ".join(f"{l['leg_id'].split('-', 2)[-1]}={l['state']}"
                     for l in snap["legs"])
    print(f"  腿状态: {legs}")


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    try:
        with httpx.Client(timeout=10.0) as client:
            banner("① 来电受理：Alice 接待来电 13800001111")
            rec = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13800001111", "consultant_id": ALICE,
            }).json()
            rid = rec["reception_id"]
            show(client, ctrl, sim, rid)
            assert rec["stage"] == "NONE"

            banner("② 原顾问 Alice 发起暖转接给 Bob（Bob 被占住但未接通）")
            client.post(f"{ctrl}/receptions/{rid}/transfers",
                        json={"successor_consultant": BOB}).raise_for_status()
            show(client, ctrl, sim, rid)

            banner("③ Bob 明确接通接任腿，进入私下咨询；来电人保持等待")
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/accept").raise_for_status()
            show(client, ctrl, sim, rid)
            rec = client.get(f"{ctrl}/receptions/{rid}").json()
            assert rec["stage"] == "CONSULT"
            # 安全不变式：私聊桥里绝不能出现来电腿
            snap = client.get(f"{sim}/snapshot").json()
            caller_leg = rec["caller"]["leg_id"]
            assert all(caller_leg not in b["members"] for b in snap["bridges"])
            print("  ✓ 来电人不在任何顾问桥中，听不到两位顾问的私聊")

            banner("④ 正式交接：新桥经快照确认后，Bob 成为接待者")
            client.post(
                f"{ctrl}/receptions/{rid}/transfers/complete").raise_for_status()
            show(client, ctrl, sim, rid)
            rec = client.get(f"{ctrl}/receptions/{rid}").json()
            assert rec["stage"] == "NONE"
            assert rec["original_consultant"] == BOB
            print("  ✓ 接任顾问 Bob 已成为接待者，原顾问 Alice 释放")

            banner("⑤ 原顾问 Alice 现在可以接待新的来电")
            rec2 = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13900002222", "consultant_id": ALICE,
            }).json()
            print(f"  ✓ 新接待 {rec2['reception_id']} 由空闲的 Alice 受理")
            show(client, ctrl, sim, rec2["reception_id"])
            print("\n全部断言通过：暖转接成功，且无两份接待、无私聊泄漏。")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
