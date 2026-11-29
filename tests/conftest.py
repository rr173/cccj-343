"""pytest 夹具：在同一进程内挂载模拟器 + 控制器两个 ASGI 应用，
用自定义 ASGI 传输按 host 分发，无需真实端口/子进程即可测全链路；
重启场景则重新 create_app，复用同一个数据库文件验证持久化对账。
"""
from __future__ import annotations

import asyncio
import os
import sys

import httpx
import pytest_asyncio
from asgi_lifespan import LifespanManager

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from controller.app import create_app as create_controller  # noqa: E402
from simulator.app import create_app as create_simulator  # noqa: E402
from simulator.client import SimClient  # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    """按 URL host 把请求分发到不同的 ASGI 应用（sim / controller）。"""

    def __init__(self, apps: dict[str, object]):
        self.apps = apps

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        host = request.url.host
        app = self.apps[host]
        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": request.method,
            "scheme": "http",
            "path": request.url.raw_path.decode().split("?", 1)[0],
            "raw_path": request.url.raw_path.split(b"?", 1)[0],
            "query_string": request.url.query,
            "headers": [(k.lower(), v) for k, v in request.headers.raw],
            "client": ("testclient", 50000),
            "server": (host, 80),
        }
        body = request.content
        status_code = 500
        response_headers: list[tuple[bytes, bytes]] = []
        chunks: list[bytes] = []

        async def receive():
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message):
            nonlocal status_code, response_headers
            if message["type"] == "http.response.start":
                status_code = message["status"]
                response_headers = list(message.get("headers", []))
            elif message["type"] == "http.response.body":
                chunks.append(message.get("body", b""))

        await app(scope, receive, send)
        return httpx.Response(
            status_code, headers=response_headers, content=b"".join(chunks),
            request=request,
        )


class Harness:
    def __init__(self, client, transport, sim_app, ctrl_app, sim_db, ctrl_db):
        self.client = client
        self.transport = transport
        self.sim_app = sim_app
        self.ctrl_app = ctrl_app
        self.sim_db = sim_db
        self.ctrl_db = ctrl_db
        self._extra_apps: list = []
        self._extra_lifespan: list = []

    async def reset_sim_config(self, **overrides):
        """只改故障注入配置，不清数据（清库请显式调 reset_sim_data）。

        未显式给出的故障 dict 显式重置为空，避免上一个测试的注入残留。
        """
        body = {
            "callback_url": "http://controller/sim/events",
            "command_faults": {},
            "event_faults": {},
            **overrides,
        }
        r = await self.client.put("http://sim/config", json=body)
        r.raise_for_status()

    async def reset_sim_data(self, **overrides):
        r = await self.client.post("http://sim/test/reset")
        r.raise_for_status()
        await self.reset_sim_config(**overrides)

    async def reconcile(self):
        r = await self.client.post("http://controller/internal/reconcile")
        r.raise_for_status()

    async def snapshot(self):
        return (await self.client.get("http://sim/snapshot")).json()

    async def restart_controller(self):
        """模拟控制器重启：新应用 + 同一份 SQLite，验证未决命令续核。

        旧应用不手动拆解——它仍由外层 LifespanManager 在夹具 teardown 时
        统一关闭；这里只停掉它的后台对账任务，避免两个 reconciler 同时跑。
        新应用用原生 ASGI lifespan 驱动，避免两个 LifespanManager 嵌套冲突。
        """
        await self.ctrl_app.state.service.stop_reconciler()
        # 关闭旧应用的数据库连接，避免新旧连接并发写同一 SQLite 文件
        await self.ctrl_app.state.store.close()
        new_app = create_controller(
            self.ctrl_db, sim_base_url="http://sim",
            sim_transport=self.transport,
        )
        await self._start_asgi(new_app)
        self.ctrl_app = new_app
        self.transport.apps["controller"] = new_app
        self._extra_apps.append(new_app)

    async def restart_simulator(self):
        """模拟模拟器重启：新应用 + 同一份 SQLite（腿/桥接/命令/事件持久）。

        必须先停 worker 并关闭旧应用的数据库连接，否则新旧两个连接并发
        写同一个 SQLite 文件会触发 "database is locked"。
        """
        old = self.sim_app
        await old.state.service.stop_workers()
        await old.state.store.close()
        new_app = create_simulator(
            self.sim_db, event_transport=self.transport)
        await self._start_asgi(new_app)
        self.sim_app = new_app
        self.transport.apps["sim"] = new_app
        self._extra_apps.append(new_app)

    async def _start_asgi(self, app):
        q: asyncio.Queue = asyncio.Queue()
        started = asyncio.Event()

        async def receive():
            return await q.get()

        async def send(message):
            if message["type"] == "lifespan.startup.complete":
                started.set()
            elif message["type"] == "lifespan.startup.failed":
                started.set()
                raise RuntimeError(f"startup failed: {message}")

        task = asyncio.create_task(app({"type": "lifespan"}, receive, send))
        await q.put({"type": "lifespan.startup"})
        await asyncio.wait_for(started.wait(), timeout=10)
        self._extra_lifespan.append((task, q))

    async def _stop_extra_asgi(self):
        for task, q in getattr(self, "_extra_lifespan", []):
            await q.put({"type": "lifespan.shutdown"})
            try:
                await asyncio.wait_for(task, timeout=5)
            except Exception:
                task.cancel()


@pytest_asyncio.fixture
async def harness(tmp_path):
    sim_db = str(tmp_path / "simulator.db")
    ctrl_db = str(tmp_path / "controller.db")

    # 先建共享传输（应用尚未创建，用占位 dict）
    transport = RoutingTransport({})
    sim_app = create_simulator(sim_db, event_transport=transport)
    ctrl_app = create_controller(
        ctrl_db, sim_base_url="http://sim", sim_transport=transport
    )
    transport.apps.update({"sim": sim_app, "controller": ctrl_app})

    async with LifespanManager(sim_app) as ls_sim, LifespanManager(ctrl_app) as ls_ctrl:
        async with httpx.AsyncClient(transport=transport) as client:
            h = Harness(client, transport, sim_app, ctrl_app, sim_db, ctrl_db)
            h._lifespan = ls_ctrl
            await h.reset_sim_data()
            yield h
            await h._stop_extra_asgi()
