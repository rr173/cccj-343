"""控制器访问模拟器的客户端。

传输层可替换：测试中用进程内 ASGI 直连，生产中走真实 HTTP。
所有 dispatch 都把「传输失败/超时」与「模拟器明确失败」区分开：
前者返回 status=UNKNOWN，交给命令台账对账，绝不臆测结果。
"""
from __future__ import annotations

from typing import Any

import httpx


class SimClient:
    def __init__(self, transport: httpx.AsyncBaseTransport, base_url: str = "http://sim"):
        # transport 为 None 时使用真实网络传输
        self._client = httpx.AsyncClient(
            base_url=base_url, transport=transport, timeout=8.0
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    async def dispatch(
        self, command_id: str, command_type: str, params: dict[str, Any]
    ) -> dict[str, Any]:
        """发送命令，返回统一结构：

        {"outcome": "success"|"failed"|"unknown", "record": {...}|None,
         "http_status": int, "detail": str}
        """
        try:
            resp = await self._client.post(
                "/commands",
                json={"command_id": command_id, "type": command_type, "params": params},
            )
        except httpx.HTTPError as exc:
            # 连接错误/超时：命令可能已生效，结果未知
            return {"outcome": "unknown", "record": None,
                    "http_status": 0, "detail": f"transport: {exc!r}"}

        if resp.status_code == 200:
            body = resp.json()
            rec = body["command"]
            return {"outcome": "success", "record": rec,
                    "http_status": 200, "detail": ""}
        if resp.status_code == 422:
            detail = resp.json().get("detail", {})
            return {"outcome": "failed", "record": None,
                    "http_status": 422, "detail": str(detail.get("message", detail))}
        if resp.status_code == 504:
            # 模拟器明确告知：命令已接收但响应丢失，台账里是 PENDING
            return {"outcome": "unknown", "record": None,
                    "http_status": 504, "detail": "simulator response dropped"}
        return {"outcome": "unknown", "record": None,
                "http_status": resp.status_code, "detail": resp.text[:300]}

    async def query_command(self, command_id: str) -> dict[str, Any] | None:
        try:
            resp = await self._client.get(f"/commands/{command_id}")
        except httpx.HTTPError:
            return None
        if resp.status_code == 404:
            return None
        if resp.status_code != 200:
            return None
        return resp.json()

    async def snapshot(self) -> dict[str, Any]:
        resp = await self._client.get("/snapshot")
        resp.raise_for_status()
        return resp.json()

    async def leg_events(self, leg_id: str) -> list[dict[str, Any]]:
        """查询某条腿在模拟器侧的事件台账（持久事实，独立于 webhook 投递）。

        用于在快照只看到 DISCONNECTED 时区分"明确拒接"与"物理掉线"：
        webhook 可能延迟或被故障丢弃，但事件一旦产生就落库可查。
        """
        try:
            resp = await self._client.get("/events")
        except httpx.HTTPError:
            return []
        if resp.status_code != 200:
            return []
        return [e for e in resp.json() if e.get("leg_id") == leg_id]

    async def prepaid_report(
        self, reception_id: str
    ) -> dict[str, Any] | None:
        """模拟器侧预付费账本：已确认用量、剩余、是否仍在计费。

        模拟器不可达时返回 None（用量未知，控制器保留预留不结算）。
        404 表示该接待不是预付费接待（模拟器无此记录）。
        """
        try:
            resp = await self._client.get(
                f"/prepaid/receptions/{reception_id}")
        except httpx.HTTPError:
            return None
        if resp.status_code == 404:
            return {"state": "absent", "reception_id": reception_id}
        if resp.status_code != 200:
            return None
        return resp.json()
