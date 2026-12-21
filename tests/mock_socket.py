"""A mock Cortadis socket server for the realtime and runtime tests."""

from __future__ import annotations

import asyncio
import json
import socket
from collections.abc import Iterable
from typing import cast

from pydantic import JsonValue
from websockets.asyncio.server import Server, ServerConnection, serve
from websockets.http11 import Request, Response

Frame = dict[str, JsonValue]
STREAMED = "msg_01JF8ZS1D2E3F4G5H6J7K8M9N0"


class MockSocket:
    """Accepts connections, records what clients send and lets a test push frames.

    Pings are answered with pongs unless ``answer_pings`` is False. A ``subscribe`` is
    answered with ``backlog`` events for that room after ``after``, then ``subscribed``,
    the way the real server catches a client up.
    """

    def __init__(self) -> None:
        self.received: asyncio.Queue[Frame] = asyncio.Queue()
        self.connections: list[ServerConnection] = []
        self.auth: list[str | None] = []
        self.answer_pings = True
        self.backlog: dict[str, list[Frame]] = {}
        self.reject_with: int | None = None
        self.answer_sends = False
        """Answer ``send`` with ``sent`` and ``update`` with ``updated``, like the server."""
        self.connected = asyncio.Event()
        self._server: Server | None = None
        self.url = ""

    async def __aenter__(self) -> MockSocket:
        server: Server = await serve(self._handle, "127.0.0.1", 0, process_request=self._check)  # pyright: ignore[reportUnknownVariableType]
        self._server = server
        # websockets 17 types `sockets` loosely; it is the listening sockets.
        sockets = cast("Iterable[socket.socket]", server.sockets)  # pyright: ignore[reportUnknownMemberType]
        port: int = next(iter(sockets)).getsockname()[1]
        self.url = f"ws://127.0.0.1:{port}/v1/socket"
        return self

    async def __aexit__(self, *_: object) -> None:
        assert self._server is not None
        self._server.close()
        await self._server.wait_closed()

    def _check(self, connection: ServerConnection, request: Request) -> Response | None:
        if self.reject_with is not None:
            return connection.respond(self.reject_with, "no\n")
        return None

    async def _handle(self, ws: ServerConnection) -> None:
        self.connections.append(ws)
        self.auth.append(ws.request.headers.get("Authorization") if ws.request else None)
        self.connected.set()
        async for raw in ws:
            frame = cast(Frame, json.loads(raw))
            await self.received.put(frame)
            if frame.get("op") == "ping" and self.answer_pings:
                await ws.send(json.dumps({"op": "pong"}))
            if self.answer_sends and frame.get("op") == "send":
                await ws.send(json.dumps({"op": "sent", "client_id": frame["client_id"], "id": STREAMED}))
            if self.answer_sends and frame.get("op") == "update":
                streaming = frame.get("done") is not True
                await ws.send(
                    json.dumps(
                        {"op": "updated", "client_id": frame["client_id"], "id": frame["id"], "streaming": streaming}
                    )
                )
            if frame.get("op") == "subscribe":
                room = cast(str, frame["room"])
                after = frame.get("after")
                last = after if isinstance(after, int) else 0
                for event in self.backlog.get(room, []):
                    message = cast(dict[str, JsonValue], event["message"])
                    seq = cast(int, message["seq"])
                    if seq > last:
                        await ws.send(json.dumps(event))
                        last = seq
                await ws.send(json.dumps({"op": "subscribed", "room": room, "seq": last}))

    async def next(self, op: str | None = None, timeout: float = 5.0) -> Frame:
        """The next frame a client sent (with this ``op``, skipping others)."""
        while True:
            frame = await asyncio.wait_for(self.received.get(), timeout)
            if op is None or frame.get("op") == op:
                return frame

    async def push(self, frame: Frame) -> None:
        await self.connections[-1].send(json.dumps(frame))

    async def drop(self, code: int = 1011) -> None:
        await self.connections[-1].close(code=code)

    async def wait_connections(self, n: int, timeout: float = 5.0) -> None:
        async def until() -> None:
            while len(self.connections) < n:  # noqa: ASYNC110
                await asyncio.sleep(0.01)

        await asyncio.wait_for(until(), timeout)


def text_event(
    room: str, seq: int, text: str, *, sender: str = "usr_01JF8Z5A1B2C3D4E5F6G7H8J9K", trust: str = "connected"
) -> Frame:
    return {
        "op": "event",
        "message": {
            "v": 1,
            "id": f"msg_{seq:026d}",
            "room": room,
            "from": sender,
            "type": "text",
            "trust": trust,
            "seq": seq,
            "at": "2026-12-17T09:00:00Z",
            "summary": text,
            "thread_id": "t_1",
            "body": {"text": text},
        },
    }
