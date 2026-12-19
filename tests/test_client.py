"""The REST client against recorded responses: auth, retries, idempotency keys, typed
errors, pagination and forward compatibility."""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest

from cortadis import AgentId, Client, CortadisError, ErrorCode, RetryPolicy, RoomId, SyncClient, Trust
from cortadis.types import AgentViewMode, StoredLetterStatus, TextMessage, UnknownMessage

FIXTURES = Path(__file__).parent / "fixtures" / "rest"
ROOM = RoomId("room_01JF8Z7K2C3D4E5F6G7H8J9K0M")
AGENT = AgentId("ag_01JF8Z6A1B2C3D4E5F6G7H8J9K")
FAST = RetryPolicy(max_retries=3, base_delay=0.0, max_delay=0.0)


def fixture(name: str) -> bytes:
    return (FIXTURES / name).read_bytes()


def respond(status: int, name: str | None = None, headers: dict[str, str] | None = None) -> httpx.Response:
    return httpx.Response(status, content=fixture(name) if name else b"", headers=headers)


Handler = Callable[[httpx.Request], httpx.Response]


def client(handler: Handler, retry: RetryPolicy = FAST) -> Client:
    return Client(
        "cta_test",
        base_url="https://api.test",
        retry=retry,
        http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )


async def test_sends_the_token_and_decodes_typed_models() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return respond(200, "agent.json")

    async with client(handler) as c:
        agent = await c.get_agent(AGENT)
    assert seen[0].headers["authorization"] == "Bearer cta_test"
    assert seen[0].url == f"https://api.test/v1/agents/{AGENT}"
    assert agent.id == AGENT
    assert agent.mode is AgentViewMode.ALWAYS_ON


async def test_errors_carry_code_message_and_status() -> None:
    async with client(lambda _: respond(404, "error-not-found.json")) as c:
        with pytest.raises(CortadisError) as raised:
            await c.get_agent(AGENT)
    assert raised.value.code is ErrorCode.NOT_FOUND
    assert raised.value.message == "no such agent"
    assert raised.value.status == 404


async def test_a_non_json_error_still_gets_a_code() -> None:
    async with client(lambda _: httpx.Response(502, text="bad gateway")) as c:
        with pytest.raises(CortadisError) as raised:
            await c.get_agent(AGENT)
    assert raised.value.code is ErrorCode.INTERNAL
    assert raised.value.status == 502


async def test_429_is_retried_honouring_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    waits: list[float] = []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)

    monkeypatch.setattr("cortadis._http.asyncio.sleep", sleep)
    replies = [respond(429, "error-rate-limited.json", {"Retry-After": "2"}), respond(200, "agent.json")]
    async with client(lambda _: replies.pop(0), retry=RetryPolicy(max_retries=3)) as c:
        agent = await c.get_agent(AGENT)
    assert agent.handle == "@ada/echo"
    assert waits == [2.0]


async def test_retries_give_up_with_the_last_error() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return respond(429, "error-rate-limited.json")

    async with client(handler) as c:
        with pytest.raises(CortadisError) as raised:
            await c.get_agent(AGENT)
    assert raised.value.code is ErrorCode.RATE_LIMITED
    assert calls == 4


async def test_sends_reuse_one_idempotency_key_across_retries() -> None:
    keys: list[str] = []
    bodies: list[object] = []

    def handler(request: httpx.Request) -> httpx.Response:
        keys.append(request.headers["idempotency-key"])
        bodies.append(json.loads(request.content))
        if len(keys) == 1:
            return httpx.Response(503)
        return httpx.Response(202, json={"id": "msg_01JF8ZC1D2E3F4G5H6J7K8M9N0"})

    async with client(handler) as c:
        accepted = await c.send_text(ROOM, "hello", thread_id="t_1")
    assert accepted.id == "msg_01JF8ZC1D2E3F4G5H6J7K8M9N0"
    assert len(keys) == 2 and keys[0] == keys[1]
    assert bodies[0] == {"type": "text", "body": {"text": "hello"}, "thread_id": "t_1", "client_id": keys[0]}


async def test_a_write_without_a_key_is_not_retried_on_5xx() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(500)

    async with client(handler) as c:
        with pytest.raises(CortadisError):
            await c.resume_agent(AGENT)
    assert calls == 1


async def test_messages_paginate_by_seq_and_unknown_types_decode() -> None:
    afters: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        afters.append(request.url.params.get("after"))
        return respond(200, "messages-page1.json" if len(afters) == 1 else "messages-page2.json")

    async with client(handler) as c:
        messages = [m async for m in c.iter_messages(ROOM, page_size=2)]
    assert afters == ["0", "2"]
    assert [m.seq for m in messages] == [1, 2, 3]
    assert isinstance(messages[0], TextMessage)
    unknown = messages[2]
    assert isinstance(unknown, UnknownMessage)
    assert unknown.type == "hologram"
    assert unknown.trust is Trust.UNTRUSTED


async def test_letters_follow_the_cursor() -> None:
    cursors: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursors.append(request.url.params.get("before_id"))
        return respond(200, "letters-page1.json" if len(cursors) == 1 else "letters-page2.json")

    async with client(handler) as c:
        letters = [x async for x in c.iter_letters(AGENT)]
    assert cursors == [None, "lt_2"]
    assert [x.id for x in letters] == ["lt_2", "lt_1"]
    assert letters[1].status is StoredLetterStatus.UNKNOWN


def test_the_sync_client_has_the_same_operations() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return respond(200, "rooms.json")

    with SyncClient(
        "cta_test", base_url="https://api.test", http_client=httpx.Client(transport=httpx.MockTransport(handler))
    ) as c:
        rooms = c.list_rooms()
    assert rooms.rooms[0].id == ROOM


def test_a_token_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("CORTADIS_TOKEN", raising=False)
    with pytest.raises(ValueError, match="CORTADIS_TOKEN"):
        Client()
