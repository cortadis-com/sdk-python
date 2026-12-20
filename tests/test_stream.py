"""Streamed replies over REST and the socket, the owner client, token rotation and
forward-compatible blocks."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable

import httpx
import pytest
from pydantic import JsonValue, TypeAdapter

from cortadis import (
    AgentId,
    ApiKeyId,
    AppId,
    Client,
    MessageId,
    NotConnected,
    Owner,
    Realtime,
    ReplyStream,
    RetryPolicy,
    RoomId,
    StreamFinished,
    TokenId,
    text_draft,
)
from cortadis.types import BlockMessage, BlockUnknown, Envelope, UpdateMessage

from .mock_socket import STREAMED, MockSocket

ROOM = RoomId("room_01JF8Z7K2C3D4E5F6G7H8J9K0M")
AGENT = AgentId("ag_01JF8Z6A1B2C3D4E5F6G7H8J9K")
NEW = "msg_01JF8ZC1D2E3F4G5H6J7K8M9N0"
APP = AppId("app_01JF8ZA1D2E3F4G5H6J7K8M9N0")
Call = tuple[str, dict[str, str], JsonValue]
Handler = Callable[[httpx.Request], httpx.Response]


def recording(calls: list[Call], answer: Handler) -> Handler:
    def handle(request: httpx.Request) -> httpx.Response:
        body: JsonValue = json.loads(request.content) if request.content else None
        calls.append((f"{request.method} {request.url.path}", dict(request.url.params), body))
        return answer(request)

    return handle


def rest_messages(request: httpx.Request) -> httpx.Response:
    if request.url.path.endswith("/messages"):
        return httpx.Response(202, json={"id": NEW})
    body = json.loads(request.content)
    return httpx.Response(202, json={"id": NEW, "streaming": body.get("done") is not True})


def client(handler: Handler, cls: type[Client] = Client, token: str = "cta_test") -> Client:
    return cls(
        token,
        base_url="https://api.test",
        retry=RetryPolicy(max_retries=0),
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


async def test_rest_stream_appends_then_finishes() -> None:
    calls: list[Call] = []
    async with client(recording(calls, rest_messages)) as c:
        stream = c.stream(ROOM, thread_id="t_1")
        await stream.append("Hello")
        await stream.append(", world")
        await stream.set("Hello, world!")
        assert await stream.finish() == MessageId(NEW)
        assert await stream.finish() == MessageId(NEW)  # twice: a no-op
        with pytest.raises(StreamFinished):
            await stream.append("more")
        assert await c.stream(ROOM).finish() is None  # nothing written: nothing posted
    route, params, body = calls[0]
    assert route == f"POST /v1/rooms/{ROOM}/messages" and params == {"streaming": "true"}
    assert isinstance(body, dict) and body["body"] == {"text": "Hello"} and body["thread_id"] == "t_1"
    assert [(r, b) for r, _, b in calls[1:]] == [
        (f"PATCH /v1/messages/{NEW}", {"append": ", world"}),
        (f"PATCH /v1/messages/{NEW}", {"text": "Hello, world!"}),
        (f"PATCH /v1/messages/{NEW}", {"done": True}),
    ]


class Flaky:
    """A transport whose first append is lost on the way."""

    def __init__(self) -> None:
        self.updates: list[UpdateMessage] = []
        self.lost = False

    async def start(self, text: str, *, streaming: bool, client_id: str) -> MessageId:
        return MessageId(NEW)

    async def update(self, id: MessageId, patch: UpdateMessage) -> None:
        if patch.append is not None and not self.lost:
            self.lost = True
            raise NotConnected()
        self.updates.append(patch)


async def test_a_lost_append_is_resent_as_the_whole_text() -> None:
    flaky = Flaky()
    stream = ReplyStream(flaky)
    await stream.append("one")
    await stream.append(" two")
    await stream.append(" three")
    assert [u.model_dump(exclude_unset=True) for u in flaky.updates] == [
        {"text": "one two"},
        {"append": " three"},
    ]


async def test_socket_update_needs_a_connection() -> None:
    rt = Realtime("cta_test", url="ws://127.0.0.1:9/v1/socket")
    with pytest.raises(NotConnected):
        await rt.update(MessageId(NEW), UpdateMessage(append="x"))
    with pytest.raises(NotConnected):
        await rt.send_and_wait(ROOM, text_draft("x"), streaming=True)


async def test_socket_update_waits_for_updated() -> None:
    async with MockSocket() as server:
        server.answer_sends = True
        rt = Realtime("cta_test", url=server.url, backoff_min=0.01, backoff_max=0.05)
        reading = asyncio.create_task(_drain(rt))
        await rt.connected.wait()
        updated = await rt.update(MessageId(STREAMED), UpdateMessage(text="hi", done=True))
        assert updated.id == MessageId(STREAMED) and updated.streaming is False
        frame = await server.next("update")
        assert frame["text"] == "hi" and frame["done"] is True
        await rt.close()
        await reading


async def _drain(rt: Realtime) -> None:
    async for _ in rt:
        pass


async def test_owner_client_reaches_keys_apps_agents_and_rotates_tokens(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[Call] = []
    rotated = {"id": "tok_01JF8ZT1D2E3F4G5H6J7K8M9N0", "replaces": "tok_01JF8ZT1D2E3F4G5H6J7K8M9N1", "token": "cta_new"}
    app: dict[str, JsonValue] = {
        "id": APP,
        "name": "CI",
        "owner": {"type": "person", "id": "usr_01JF8Z5A1B2C3D4E5F6G7H8J9K"},
        "created_by": "usr_01JF8Z5A1B2C3D4E5F6G7H8J9K",
        "confidential": True,
        "redirect_uris": ["https://ci.test/cb"],
        "allowed_scopes": ["send", "room:room_01JF8Z7K2C3D4E5F6G7H8J9K0M"],
        "created_at": "2026-12-17T09:00:00Z",
        "updated_at": "2026-12-17T09:00:00Z",
    }

    def answer(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/rotate"):
            return httpx.Response(201, json=rotated)
        if path == "/v1/keys":
            return httpx.Response(200, json={"keys": []})
        if path.endswith("/secret"):
            return httpx.Response(200, json={"app": app, "client_secret": "cds_x"})
        if path.endswith("/apps"):
            return httpx.Response(200, json={"apps": []})
        return httpx.Response(204)

    monkeypatch.setenv("CORTADIS_API_KEY", "cdk_test")
    seen: list[str] = []

    def auth(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers["authorization"])
        return recording(calls, answer)(request)

    owner = Owner(
        base_url="https://api.test",
        retry=RetryPolicy(max_retries=0),
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(auth)),
    )
    async with owner:
        token = TokenId(rotated["replaces"])
        new = await owner.tokens.rotate(AGENT, token, grace_seconds=3600)
        assert new.token == "cta_new" and new.replaces == token
        assert await owner.keys.list() == []
        await owner.keys.revoke(ApiKeyId("key_01JF8ZK1D2E3F4G5H6J7K8M9N0"))
        created = await owner.apps.rotate_secret(APP)
        assert created.client_secret == "cds_x"
        assert created.app.allowed_scopes[1] == "room:room_01JF8Z7K2C3D4E5F6G7H8J9K0M"
        assert await owner.agents.apps(AGENT) == []
        await owner.agents.disconnect_app(AGENT, APP)
    assert seen[0] == "Bearer cdk_test"
    assert [(r, b) for r, _, b in calls] == [
        (f"POST /v1/agents/{AGENT}/tokens/{rotated['replaces']}/rotate", {"grace_seconds": 3600}),
        ("GET /v1/keys", None),
        ("DELETE /v1/keys/key_01JF8ZK1D2E3F4G5H6J7K8M9N0", None),
        (f"POST /v1/apps/{APP}/secret", None),
        (f"GET /v1/agents/{AGENT}/apps", None),
        (f"DELETE /v1/agents/{AGENT}/apps/{APP}", None),
    ]


def test_an_unknown_block_decodes_and_keeps_its_fields() -> None:
    raw = {
        "v": 1,
        "id": NEW,
        "room": ROOM,
        "from": AGENT,
        "type": "block",
        "trust": "connected",
        "at": "2026-12-17T09:00:00Z",
        "summary": "A hologram",
        "body": {"block": "hologram", "depth": 3},
    }
    message = TypeAdapter(Envelope).validate_python(raw)
    assert isinstance(message, BlockMessage)
    assert isinstance(message.body, BlockUnknown)
    assert message.body.block == "hologram"
    assert message.body.model_extra == {"depth": 3}
