"""共享工具：以子进程方式拉起模拟器与控制器两个真实 HTTP 服务。

两个服务各自持有独立的 SQLite 文件，通过 127.0.0.1 上的 HTTP 交互，
不接任何真实电话网。脚本仅用于演示/手工验证，测试用的是进程内 ASGI。
"""
from __future__ import annotations

import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
VENV_PY = ROOT / ".venv" / "bin" / "python"
WORKDIR = Path("/tmp/warm-transfer-demo")


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Services:
    def __init__(self) -> None:
        WORKDIR.mkdir(parents=True, exist_ok=True)
        self.sim_port = _free_port()
        self.ctrl_port = _free_port()
        self.sim_db = WORKDIR / "simulator.db"
        self.ctrl_db = WORKDIR / "controller.db"
        for db in (self.sim_db, self.ctrl_db):
            db.unlink(missing_ok=True)
        self.procs: list[subprocess.Popen] = []
        self.sim_url = f"http://127.0.0.1:{self.sim_port}"
        self.ctrl_url = f"http://127.0.0.1:{self.ctrl_port}"

    def start(self) -> None:
        env = dict(os.environ)
        sim_env = {**env, "SIMULATOR_DB": str(self.sim_db)}
        ctrl_env = {
            **env,
            "CONTROLLER_DB": str(self.ctrl_db),
            "SIMULATOR_URL": self.sim_url,
        }
        self.procs.append(subprocess.Popen(
            [str(VENV_PY), "-m", "uvicorn", "simulator.app:app",
             "--host", "127.0.0.1", "--port", str(self.sim_port)],
            cwd=ROOT, env=sim_env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))
        self.procs.append(subprocess.Popen(
            [str(VENV_PY), "-m", "uvicorn", "controller.app:app",
             "--host", "127.0.0.1", "--port", str(self.ctrl_port)],
            cwd=ROOT, env=ctrl_env,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        ))
        self._wait_ready(self.sim_url + "/config")
        self._wait_ready(self.ctrl_url + "/status")
        # 注册模拟器事件回调地址
        httpx.put(self.sim_url + "/config", json={
            "callback_url": self.ctrl_url + "/sim/events",
        }).raise_for_status()

    @staticmethod
    def _wait_ready(url: str, timeout: float = 15.0) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                if httpx.get(url, timeout=1.0).status_code == 200:
                    return
            except httpx.HTTPError:
                time.sleep(0.2)
        raise RuntimeError(f"服务未在 {timeout}s 内就绪：{url}")

    def stop(self) -> None:
        for proc in self.procs:
            proc.send_signal(signal.SIGINT)
        for proc in self.procs:
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
        self.procs.clear()
