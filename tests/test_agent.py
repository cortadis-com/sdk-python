"""The agent runtime end to end, against the mock socket and recorded REST responses."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path
from typing import cast

import httpx
import pytest
from pydantic import JsonValue

from cortadis import (
    Agent,
    AgentId,
    Client,
    Context,
    LetterEvent,
    MessageEvent,
    MessageId,
    Realtime,
    RequestEvent,
    RequestStatus,
    RetryPolicy,
    RoomId,
    Trust,
)
from cortadis.types import TextMessage

from .mock_socket import STREAMED, Frame, MockSocket, text_event

FIXTURES = Path(__file__).parent / "fixtures" / "rest"
ROOM = RoomId("room_01JF8Z7K2C3D4E5F6G7H8J9K0M")
ME = "ag_01JF8Z6A1B2C3D4E5F6G7H8J9K"
OTHER = "ag_01JF8Z6A1B2C3D4E5F6G7H8J9M"


class Api:
    """Recorded REST responses, and what the agent posted."""

    def __init__(self) -> None:
        self.posts: asyncio.Queue[tuple[str, JsonValue]] = asyncio.Queue()
        self.letters = json.loads((FIXTURES / "letters-page2.json").read_text())
        self.requests: JsonValue = {"requests": []}
        self.params: list[dict[str, str]] = []
        self.gets: list[str] = []

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            self.gets.append(path)
            if path == "/v1/agents/me":
                return httpx.Response(200, content=(FIXTURES / "agent-self.json").read_bytes())
            if path == "/v1/rooms":
                return httpx.Response(200, content=(FIXTURES / "rooms.json").read_bytes())
            if path == f"/v1/agents/{ME}/letters":
                return httpx.Response(200, json=self.letters)
            if path == "/v1/requests":
                return httpx.Response(200, json=self.requests)
            return httpx.Response(404, json={"error": {"code": "not_found", "message": path}})
        body: JsonValue = json.loads(request.content) if request.content else None
        self.params.append(dict(request.url.params))
        self.posts.put_nowait((f"{request.method} {path}", body))
        if path.endswith("/messages"):
            return httpx.Response(202, json={"id": "msg_01JF8ZC1D2E3F4G5H6J7K8M9N0"})
        if path.startswith("/v1/messages/"):
            done = isinstance(body, dict) and body.get("done") is True
            return httpx.Response(202, json={"id": path.rsplit("/", 1)[1], "streaming": not done})
        if path.endswith("/reply"):
            return httpx.Response(200, json={"id": "lt_9", "provider_id": "p_9"})
        if path.startswith("/v1/requests/"):
            return httpx.Response(200, content=b"{}")
        return httpx.Response(204)

    async def next_post(self, prefix: str) -> tuple[str, JsonValue]:
        while True:
            post = await asyncio.wait_for(self.posts.get(), 5)
            if post[0].startswith(prefix):
                return post


@pytest.fixture
async def server() -> AsyncIterator[MockSocket]:
    async with MockSocket() as s:
        yield s


def make_agent(server: MockSocket, api: Api, *, agent_id: AgentId | None = None) -> Agent:
    client = Client(
        "cta_test",
        base_url="https://api.test",
        retry=RetryPolicy(max_retries=0),
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(api.handle)),
    )
    rt = Realtime("cta_test", url=server.url, backoff_min=0.01, backoff_max=0.05)
    return Agent(
        client=client, realtime=rt, agent_id=agent_id, fallback_poll_every=0.05, typing_every=0.02, shutdown_grace=1
    )


async def test_handles_new_messages_only_and_replies_in_thread(server: MockSocket) -> None:
    api = Api()
    server.backlog[ROOM] = [text_event(ROOM, 1, "old history")]
    agent = make_agent(server, api)
    got: list[MessageEvent] = []

    @agent.on_message
    async def echo(event: MessageEvent, ctx: Context) -> None:
        got.append(event)
        assert isinstance(event.message, TextMessage)
        await asyncio.sleep(0.05)  # long enough to show typing
        await ctx.reply(f"echo: {event.message.body.text}")

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    await asyncio.sleep(0.05)
    await server.push(text_event(ROOM, 2, "mine", sender=ME))
    await server.push(text_event(ROOM, 3, "hello", trust="untrusted"))
    route, body = await api.next_post("POST /v1/rooms")
    assert route == f"POST /v1/rooms/{ROOM}/messages"
    assert isinstance(body, dict)
    assert body["body"] == {"text": "echo: hello"}
    assert body["thread_id"] == "t_1"
    assert body["correlation_id"] == f"msg_{3:026d}"
    assert [e.message.seq for e in got] == [3]
    assert got[0].trust is Trust.UNTRUSTED
    assert agent.id == AgentId(ME)
    assert (await server.next("typing"))["room"] == ROOM
    assert await server.next("ack") == {"op": "ack", "room": ROOM, "seq": 3}
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_requests_are_dispatched_once_with_their_trust(server: MockSocket) -> None:
    api = Api()
    api.requests = json.loads((FIXTURES / "requests.json").read_text())
    agent = make_agent(server, api, agent_id=AgentId(ME))
    got: list[RequestEvent] = []

    @agent.on_request
    async def handle(event: RequestEvent, ctx: Context) -> None:
        got.append(event)
        await ctx.update_request(RequestStatus.ACCEPTED, note="on it")

    serving = asyncio.create_task(agent.serve())
    route, body = await api.next_post("POST /v1/requests/")
    assert route == "POST /v1/requests/req_01JF8ZD1E2F3G4H5J6K7M8N9P0"
    assert body == {"status": "accepted", "note": "on it"}
    await asyncio.sleep(0.2)  # several polls
    assert len(got) == 1
    assert got[0].trust is Trust.UNTRUSTED
    agent.stop()
    await asyncio.wait_for(serving, 5)


def letter(id: str, received_at: str) -> Frame:
    found: Frame = json.loads((FIXTURES / "letters-page1.json").read_text())["letters"][0]
    return {**found, "id": id, "received_at": received_at}


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


async def test_pushed_letters_are_untrusted_answered_by_mail_and_marked_read(server: MockSocket) -> None:
    api = Api()
    agent = make_agent(server, api, agent_id=AgentId(ME))
    got: list[LetterEvent] = []

    @agent.on_letter
    async def handle(event: LetterEvent, ctx: Context) -> None:
        got.append(event)
        await ctx.reply("thanks")

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    # From before the agent started: not replayed. Another agent's: not ours.
    await server.push(
        {"op": "letter", "agent": ME, "letter": letter("lt_1", "2020-01-01T00:00:00Z"), "trust": "untrusted"}
    )
    await server.push({"op": "letter", "agent": OTHER, "letter": letter("lt_3", now()), "trust": "untrusted"})
    await server.push({"op": "letter", "agent": ME, "letter": letter("lt_2", now()), "trust": "untrusted"})
    route, body = await api.next_post("POST /v1/agents/")
    assert route == f"POST /v1/agents/{ME}/letters/lt_2/reply"
    assert body == {"text": "thanks"}
    route, _ = await api.next_post("POST /v1/agents/")
    assert route == f"POST /v1/agents/{ME}/letters/lt_2/read"
    assert [e.letter.id for e in got] == ["lt_2"]
    assert got[0].trust is Trust.UNTRUSTED
    assert not any(g.endswith("/letters") for g in api.gets)  # pushed, not polled
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_pushed_requests_are_dispatched_once(server: MockSocket) -> None:
    api = Api()
    view = json.loads((FIXTURES / "requests.json").read_text())["requests"][0]
    agent = make_agent(server, api, agent_id=AgentId(ME))
    got: list[RequestEvent] = []

    @agent.on_request
    async def handle(event: RequestEvent, ctx: Context) -> None:
        got.append(event)

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    await server.push({"op": "request", "request": view})
    await server.push({"op": "request", "request": view})
    await server.push({"op": "request", "request": {**view, "id": "req_01JF8ZD1E2F3G4H5J6K7M8N9P1", "assignee": OTHER}})
    await asyncio.sleep(0.2)
    assert [e.request.id for e in got] == [view["id"]]
    assert got[0].trust is Trust.UNTRUSTED
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_polls_slowly_only_while_the_socket_is_down(server: MockSocket) -> None:
    server.reject_with = 503
    api = Api()
    agent = make_agent(server, api, agent_id=AgentId(ME))
    got: list[LetterEvent] = []

    @agent.on_letter
    async def handle(event: LetterEvent, ctx: Context) -> None:
        got.append(event)

    serving = asyncio.create_task(agent.serve())
    await asyncio.sleep(0.02)
    api.letters = {"letters": [letter("lt_2", now())], "next": None}
    route, _ = await api.next_post("POST /v1/agents/")
    assert route == f"POST /v1/agents/{ME}/letters/lt_2/read"
    assert [e.letter.id for e in got] == ["lt_2"]
    # Up: pushed, so no more polling.
    server.reject_with = None
    await asyncio.wait_for(agent.realtime.connected.wait(), 5)
    await asyncio.sleep(0.05)
    polled = len(api.gets)
    await asyncio.sleep(0.25)
    assert len(api.gets) == polled
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_a_streamed_message_is_handled_once_when_finished(server: MockSocket) -> None:
    api = Api()
    agent = make_agent(server, api, agent_id=AgentId(ME))
    got: list[str] = []

    @agent.on_message
    async def handle(event: MessageEvent, ctx: Context) -> None:
        assert isinstance(event.message, TextMessage)
        got.append(event.message.body.text)

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    await asyncio.sleep(0.05)
    started = text_event(ROOM, 2, "Hel")
    message = cast(dict[str, JsonValue], started["message"])
    await server.push({**started, "message": {**message, "streaming": True}})
    await server.push(
        {"op": "edited", "room": ROOM, "message": {**message, "body": {"text": "Hello"}, "streaming": True}}
    )
    await server.push(
        {"op": "edited", "room": ROOM, "message": {**message, "body": {"text": "Hello!"}, "streaming": False}}
    )
    await server.push(
        {"op": "edited", "room": ROOM, "message": {**message, "body": {"text": "Hello!!"}, "streaming": False}}
    )
    assert await server.next("ack") == {"op": "ack", "room": ROOM, "seq": 2}
    assert got == ["Hello!"]
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_ctx_stream_goes_over_the_socket_when_connected(server: MockSocket) -> None:
    server.answer_sends = True
    api = Api()
    agent = make_agent(server, api, agent_id=AgentId(ME))
    ids: list[MessageId | None] = []

    @agent.on_message
    async def handle(event: MessageEvent, ctx: Context) -> None:
        stream = ctx.stream()
        await stream.append(" ")  # blank: nothing posted yet
        await stream.append("echo:")
        await stream.append(" hi")
        ids.append(await stream.finish())

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    await asyncio.sleep(0.05)
    await server.push(text_event(ROOM, 2, "hi"))
    send = await server.next("send")
    assert send["streaming"] is True
    assert send["body"] == {"text": " echo:"}
    assert send["correlation_id"] == f"msg_{2:026d}" and send["thread_id"] == "t_1"
    first = await server.next("update")
    assert (first["id"], first["append"]) == (STREAMED, " hi")
    done = await server.next("update")
    assert done["done"] is True and "append" not in done and "text" not in done
    await server.next("ack")
    assert ids == [MessageId(STREAMED)]
    assert api.posts.empty()  # nothing over REST
    agent.stop()
    await asyncio.wait_for(serving, 5)


async def test_stop_lets_a_running_handler_finish(server: MockSocket) -> None:
    api = Api()
    agent = make_agent(server, api, agent_id=AgentId(ME))
    finished = asyncio.Event()

    @agent.on_message
    async def slow(event: MessageEvent, ctx: Context) -> None:
        agent.stop()
        await asyncio.sleep(0.1)
        finished.set()

    serving = asyncio.create_task(agent.serve())
    await server.next("subscribe")
    await asyncio.sleep(0.05)
    await server.push(text_event(ROOM, 2, "hi"))
    await asyncio.wait_for(serving, 5)
    assert finished.is_set()
