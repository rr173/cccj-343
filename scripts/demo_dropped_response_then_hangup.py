"""运行示例 2：命令响应丢失，随后「来电人先挂机」。

演示要点
--------
* 模拟器对 create_leg / answer_leg 注入 drop：命令已被接收并落 PENDING 台账，
  但 HTTP 响应丢失（504）。控制器不臆测结果，全部记入自己的 UNKNOWN 台账。
* 来电人在命令延迟生效前主动挂机：接待立即终止，清理所有腿/桥，释放顾问。
* 已发未决命令继续凭命令号核清；drop 命令在模拟器内部延迟到期后「迟到生效」，
  但接待已是终态——迟到的接通回报不会重新挂起来电，也不会释放该顾问
  后来接待的另一个人。

用法：  .venv/bin/python scripts/demo_dropped_response_then_hangup.py
"""
from __future__ import annotations

import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _services import Services  # noqa: E402

ALICE = "c-alice"


def banner(title: str) -> None:
    print("\n" + "=" * 68)
    print(f"  {title}")
    print("=" * 68)


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    try:
        with httpx.Client(timeout=15.0) as client:
            banner("① 注入故障：建腿/接通命令响应丢失，2.5s 后模拟器内部才生效")
            client.put(f"{sim}/config", json={
                "callback_url": f"{ctrl}/sim/events",
                "command_faults": {
                    "create_leg": "drop",
                    "answer_leg": "drop",
                },
                "auto_resolve_after": 2.5,
            }).raise_for_status()

            banner("② 来电受理：命令已发出但响应全丢，控制器台账记 UNKNOWN")
            r = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13700007777", "consultant_id": ALICE,
            })
            rid = r.json()["reception_id"]
            print(f"  接待 {rid} 当前阶段：{r.json()['stage']}（等待对账收敛）")
            ledger = client.get(f"{ctrl}/receptions/{rid}/ledger").json()
            for e in ledger:
                print(f"    台账 {e['command_type']:<14} -> {e['status']}"
                      f"（http={e['http_status']}）")
            # 被注入 drop 的建腿/接通命令响应丢失，记 UNKNOWN；
            # 桥接可能因腿尚未接通而被模拟器明确拒绝（FAILED），对账期会重试。
            dropped = [e for e in ledger if e["command_type"] in
                       ("create_leg", "answer_leg")]
            assert dropped and all(e["status"] == "UNKNOWN" for e in dropped)
            sim_cmds = client.get(f"{sim}/commands").json()
            pending = [c for c in sim_cmds if c["status"] == "PENDING"]
            assert pending, "模拟器侧应有已接收但响应丢失的 PENDING 命令"
            print(f"  ✓ 模拟器侧 {len(pending)} 条命令 PENDING"
                  "（已接收、响应丢失）")

            banner("③ 来电人在迟到回报到期前主动挂机")
            h = client.post(f"{ctrl}/receptions/{rid}/hangup").json()
            print(f"  接待状态：{h['state']}，结束原因：{h['end_reason']}")
            assert h["state"] == "ENDED"
            consultants = {c["consultant_id"]: c["status"]
                           for c in client.get(f"{ctrl}/consultants").json()}
            print(f"  顾问占用：{consultants}（Alice 已释放）")

            banner("④ 恢复正常链路，Alice 立即接待另一位来电")
            client.put(f"{sim}/config", json={
                "callback_url": f"{ctrl}/sim/events",
                "command_faults": {},
            }).raise_for_status()
            rec2 = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13600009999", "consultant_id": ALICE,
            }).json()
            rid2 = rec2["reception_id"]
            print(f"  新接待 {rid2} 由 Alice 持有，阶段 {rec2['stage']}")

            banner("⑤ 等待旧的 drop 命令迟到生效，并触发对账核清")
            time.sleep(3.2)  # 晚于 auto_resolve_after=2.5s
            client.post(f"{ctrl}/internal/reconcile").raise_for_status()

            old = client.get(f"{ctrl}/receptions/{rid}").json()
            print(f"  旧接待 {rid}：state={old['state']}（终态未被迟到回报改变）")
            assert old["state"] == "ENDED"

            consultants = {c["consultant_id"]: c
                           for c in client.get(f"{ctrl}/consultants").json()}
            alice = consultants[ALICE]
            print(f"  Alice 当前占用：status={alice['status']} "
                  f"reception={alice['reception_id']}")
            assert alice["status"] == "BUSY"
            assert alice["reception_id"] == rid2
            print("  ✓ 迟到的接通回报没有重新挂起旧来电，也没释放 Alice 的新接待")

            old_ledger = client.get(
                f"{ctrl}/receptions/{rid}/ledger").json()
            unresolved = [e for e in old_ledger
                          if e["status"] not in ("SUCCESS", "FAILED")]
            print(f"  旧接待台账 {len(old_ledger)} 条命令，"
                  f"未核清 {len(unresolved)} 条")
            assert not unresolved
            print("  ✓ 已发未决命令全部核清收尾，无悬空命令")
            print("\n全部断言通过：丢响应 + 来电先挂机场景正确收敛。")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
