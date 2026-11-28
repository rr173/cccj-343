"""运行示例 3（附加）：控制器进程真实重启后继续核清未决命令。

制造一个 drop 的建桥命令 -> 杀掉控制器进程 -> 重新启动（同一份 SQLite）->
重启后的首轮对账凭命令号查到模拟器里的 PENDING 命令并补执行，接待自动收敛。
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent))
from _services import Services, VENV_PY, ROOT  # noqa: E402

ALICE = "c-alice"


def main() -> None:
    svc = Services()
    svc.start()
    ctrl, sim = svc.ctrl_url, svc.sim_url
    ctrl_proc = svc.procs[1]
    try:
        with httpx.Client(timeout=15.0) as client:
            print("① 注入 bridge_legs 响应丢失并受理来电")
            client.put(f"{sim}/config", json={
                "callback_url": f"{ctrl}/sim/events",
                "command_faults": {"bridge_legs": "drop"},
            }).raise_for_status()
            rec = client.post(f"{ctrl}/receptions", json={
                "caller_phone": "13800005555", "consultant_id": ALICE,
            }).json()
            rid = rec["reception_id"]
            print(f"   接待 {rid} 阶段={rec['stage']}（建桥响应丢失）")
            assert rec["stage"] == "INIT"

            print("② 杀掉控制器进程（模拟器与两份 SQLite 保留）")
            ctrl_proc.send_signal(signal.SIGTERM)
            ctrl_proc.wait(timeout=8)

            print("③ 清除故障，并以同一份控制器 DB 重新启动控制器")
            client.put(f"{sim}/config", json={
                "callback_url": f"{ctrl}/sim/events",
                "command_faults": {},
            }).raise_for_status()
            new_proc = subprocess.Popen(
                [str(VENV_PY), "-m", "uvicorn", "controller.app:app",
                 "--host", "127.0.0.1", "--port", str(svc.ctrl_port)],
                cwd=ROOT,
                env={**os.environ, "CONTROLLER_DB": str(svc.ctrl_db),
                     "SIMULATOR_URL": sim},
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            svc.procs[1] = new_proc
            Services._wait_ready(ctrl + "/status")
            print("   控制器已重启，后台对账自动核清未决命令…")

            deadline = time.time() + 12
            stage = "INIT"
            while time.time() < deadline:
                stage = client.get(
                    f"{ctrl}/receptions/{rid}").json()["stage"]
                if stage == "NONE":
                    break
                time.sleep(0.4)
            assert stage == "NONE", f"重启后未收敛，stage={stage}"
            ledger = client.get(f"{ctrl}/receptions/{rid}/ledger").json()
            assert all(e["status"] in ("SUCCESS", "FAILED") for e in ledger)
            print(f"④ 重启后接待自动收敛 stage={stage}，"
                  f"台账 {len(ledger)} 条全部核清")
            print("✓ 服务重启后继续核清未决命令，验证通过")
    finally:
        svc.stop()


if __name__ == "__main__":
    main()
