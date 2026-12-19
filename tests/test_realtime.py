"""The socket client against a mock server: subscribe, typed frames, keepalive,
reconnect with resume, and 4401."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator

import pytest

from cortadis import CortadisError, ErrorCode, MessageId, Realtime, RoomId, Unauthenticated, text_draft
from cortadis.types import ServerFrame, ServerFrameEvent, ServerFrameSubscribed, ServerFrameUnknown, TextMessage

from .mock_socket import MockSocket, text_event

ROOM = RoomId("room_01JF8Z7K2C3D4E5F6G7H8J9K0M")


@pytest.fixture
async def server() -> AsyncIterator[MockSocket]:
    async with MockSocket() as s:
        yield s


def realtime(server: MockSocket, *, ping_every: float = 30.0, pong_timeout: float = 10.0) -> Realtime:
    return Realtime(
        "cta_test",
        url=server.url,
        backoff_min=0.01,
        backoff_max=0.05,
        ping_every=ping_every,
        pong_timeout=pong_timeout,
    )


class Reader:
    """Iterates a Realtime in the background, collecting frames."""

    def __init__(self, rt: Realtime) -> None:
        self.frames: asyncio.Queue[ServerFrame] = asyncio.Queue()
        self.error: BaseException | None = None
        self.task = asyncio.create_task(self._run(rt))

    async def _run(self, rt: Realtime) -> None:
        try:
            async for frame in rt:
                await self.frames.put(frame)
        except BaseException as e:
            self.error = e
            raise

    async def next(self, kind: type[ServerFrame] | None = None) -> ServerFrame:
        while True:
            frame = await asyncio.wait_for(self.frames.get(), 5)
            if kind is None or isinstance(frame, kind):
                return frame

    async def stop(self) -> None:
        self.task.cancel()
        try:
            await self.task
        except (asyncio.CancelledError, Exception):
            pass


async def test_subscribes_with_the_token_and_yields_typed_events(server: MockSocket) -> None:
    server.backlog[ROOM] = [text_event(ROOM, 1, "hello")]
    rt = realtime(server)
    await rt.subscribe(ROOM)
    reader = Reader(rt)
    assert await server.next("subscribe") == {"op": "subscribe", "room": ROOM}
    assert server.auth == ["Bearer cta_test"]
    event = await reader.next(ServerFrameEvent)
    assert isinstance(event, ServerFrameEvent)
    assert isinstance(event.message, TextMessage)
    assert event.message.body.text == "hello"
    assert await reader.next(ServerFrameSubscribed) == ServerFrameSubscribed(room=ROOM, seq=1)
    assert rt.last_seq[ROOM] == 1
    await rt.close()
    await reader.stop()


async def test_unknown_frames_decode_to_the_unknown_variant(server: MockSocket) -> None:
    rt = realtime(server)
    reader = Reader(rt)
    await server.wait_connections(1)
    await server.push({"op": "presence", "who": ["ag_1"]})
    frame = await reader.next()
    assert isinstance(frame, ServerFrameUnknown)
    assert frame.op == "presence"
    await rt.close()
    await reader.stop()


async def test_reconnects_and_resumes_from_the_last_seq(server: MockSocket) -> None:
    server.backlog[ROOM] = [text_event(ROOM, 1, "one"), text_event(ROOM, 2, "two")]
    rt = realtime(server)
    await rt.subscribe(ROOM)
    reader = Reader(rt)
    await reader.next(ServerFrameSubscribed)
    server.backlog[ROOM].append(text_event(ROOM, 3, "three"))
    await server.drop(1013)
    await server.wait_connections(2)
    sub = await server.next("subscribe")
    sub = await server.next("subscribe")
    assert sub == {"op": "subscribe", "room": ROOM, "after": 2}
    event = await reader.next(ServerFrameEvent)
    assert isinstance(event, ServerFrameEvent) and event.message.seq == 3
    await rt.close()
    await reader.stop()


async def test_duplicate_events_are_dropped(server: MockSocket) -> None:
    rt = realtime(server)
    await rt.subscribe(ROOM)
    reader = Reader(rt)
    await reader.next(ServerFrameSubscribed)
    await server.push(text_event(ROOM, 5, "five"))
    await server.push(text_event(ROOM, 5, "five again"))
    await server.push(text_event(ROOM, 6, "six"))
    first = await reader.next(ServerFrameEvent)
    second = await reader.next(ServerFrameEvent)
    assert isinstance(first, ServerFrameEvent) and isinstance(second, ServerFrameEvent)
    assert [first.message.seq, second.message.seq] == [5, 6]
    await rt.close()
    await reader.stop()


async def test_pings_and_reconnects_when_no_pong_comes(server: MockSocket) -> None:
    server.answer_pings = False
    rt = realtime(server, ping_every=0.05, pong_timeout=0.05)
    reader = Reader(rt)
    assert await server.next("ping") == {"op": "ping"}
    await server.wait_connections(2)
    await rt.close()
    await reader.stop()


async def test_4401_raises_instead_of_reconnecting(server: MockSocket) -> None:
    rt = realtime(server)
    reader = Reader(rt)
    await server.wait_connections(1)
    await server.drop(4401)
    with pytest.raises(Unauthenticated):
        await asyncio.wait_for(reader.task, 5)
    assert len(server.connections) == 1


async def test_a_refused_token_raises(server: MockSocket) -> None:
    server.reject_with = 401
    rt = realtime(server)
    with pytest.raises(Unauthenticated):
        async for _ in rt:
            pass


async def test_send_and_wait_resolves_on_sent_and_raises_on_error(server: MockSocket) -> None:
    rt = realtime(server)
    reader = Reader(rt)
    await server.wait_connections(1)
    await rt.connected.wait()

    async def answer(ok: bool) -> None:
        frame = await server.next("send")
        assert frame["type"] == "text" and frame["room"] == ROOM and frame["body"] == {"text": "hi"}
        if ok:
            await server.push({"op": "sent", "client_id": frame["client_id"], "id": "msg_01JF8ZC1D2E3F4G5H6J7K8M9N0"})
        else:
            await server.push(
                {"op": "error", "code": "forbidden", "message": "no", "op_ref": "send", "client_id": frame["client_id"]}
            )

    answering = asyncio.create_task(answer(True))
    assert await rt.send_and_wait(ROOM, text_draft("hi")) == MessageId("msg_01JF8ZC1D2E3F4G5H6J7K8M9N0")
    await answering
    answering = asyncio.create_task(answer(False))
    with pytest.raises(CortadisError) as raised:
        await rt.send_and_wait(ROOM, text_draft("hi"))
    assert raised.value.code is ErrorCode.FORBIDDEN
    await answering
    await rt.close()
    await reader.stop()


async def test_typing_and_ack_frames(server: MockSocket) -> None:
    rt = realtime(server)
    reader = Reader(rt)
    await rt.connected.wait()
    await rt.typing(ROOM, "x" * 200)
    await rt.ack(ROOM, 7)
    typing = await server.next("typing")
    assert typing["room"] == ROOM and typing["text"] == "x" * 120
    assert await server.next("ack") == {"op": "ack", "room": ROOM, "seq": 7}
    await rt.close()
    await reader.stop()
