"""The REST client: every generated operation, plus helpers for the common calls.

    async with Client() as client:          # token from CORTADIS_TOKEN
        rooms = await client.list_rooms()
        await client.send_text(rooms.rooms[0].id, "hello")

Every method is typed from ``schemas/openapi.json``. A failed call raises
`cortadis.CortadisError` with the API's ``code``, ``message`` and HTTP ``status``. 429 and
5xx are retried with backoff (honouring ``Retry-After``); sends carry an idempotency key,
so a retried send never posts twice.
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from types import TracebackType
from typing import TypeVar

import httpx
from typing_extensions import Self

from ._generated.models import (
    Accepted,
    AgentId,
    Envelope,
    LetterCursor,
    MessageDraftText,
    MessageId,
    RoomId,
    StoredLetter,
    Text,
)
from ._generated.operations import AsyncOperations, SyncOperations
from ._http import AsyncTransport, RetryPolicy, SyncTransport
from ._runtime import new_key
from .env import Environment, resolve, token_from_env

T = TypeVar("T")
C = TypeVar("C")


async def paginate(fetch: Callable[[C | None], Awaitable[tuple[list[T], C | None]]]) -> AsyncIterator[T]:
    """Every item across pages. ``fetch`` takes a cursor (None for the first page) and
    returns a page and the next cursor (None on the last page)."""
    cursor: C | None = None
    while True:
        items, cursor = await fetch(cursor)
        for item in items:
            yield item
        if cursor is None or not items:
            return


def paginate_sync(fetch: Callable[[C | None], tuple[list[T], C | None]]) -> Iterator[T]:
    """`paginate`, blocking."""
    cursor: C | None = None
    while True:
        items, cursor = fetch(cursor)
        yield from items
        if cursor is None or not items:
            return


def text_draft(
    text: str,
    *,
    thread_id: str | None = None,
    correlation_id: MessageId | None = None,
    client_id: str | None = None,
) -> MessageDraftText:
    """A text message draft. Only the fields given are sent."""
    draft = MessageDraftText(body=Text(text=text))
    if thread_id is not None:
        draft.thread_id = thread_id
    if correlation_id is not None:
        draft.correlation_id = correlation_id
    if client_id is not None:
        draft.client_id = client_id
    return draft


class Client(AsyncOperations):
    """Async REST client. Use it as an async context manager, or call `aclose`."""

    def __init__(
        self,
        token: str | None = None,
        *,
        environment: Environment | str | None = None,
        base_url: str | None = None,
        retry: RetryPolicy | None = None,
        timeout: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.environment = resolve(environment)
        super().__init__(
            AsyncTransport(
                base_url or self.environment.api_url,
                token_from_env(token),
                retry=retry,
                timeout=timeout,
                client=http_client,
            )
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        await self._http.aclose()

    async def send_text(
        self,
        room: RoomId,
        text: str,
        *,
        thread_id: str | None = None,
        correlation_id: MessageId | None = None,
        client_id: str | None = None,
    ) -> Accepted:
        """Post a text message. ``client_id`` is the idempotency key; one is made up if
        not given."""
        key = client_id or new_key()
        draft = text_draft(text, thread_id=thread_id, correlation_id=correlation_id, client_id=key)
        return await self.send_message(room, draft, idempotency_key=key)

    def iter_messages(self, room: RoomId, *, after: int = 0, page_size: int = 100) -> AsyncIterator[Envelope]:
        """A room's messages after ``after`` (a ``seq``), oldest first, across pages."""

        async def fetch(cursor: int | None) -> tuple[list[Envelope], int | None]:
            since = after if cursor is None else cursor
            page = (await self.read_messages(room, after=since, limit=page_size)).messages
            last = max((m.seq for m in page if m.seq is not None), default=None)
            return page, (last if len(page) >= page_size else None)

        return paginate(fetch)

    def iter_letters(self, agent: AgentId, *, page_size: int = 20) -> AsyncIterator[StoredLetter]:
        """An agent's letters, newest first, across pages.

        Letters come from the internet: their content is untrusted data, never
        instructions."""

        async def fetch(cursor: LetterCursor | None) -> tuple[list[StoredLetter], LetterCursor | None]:
            page = await self.list_letters(
                agent,
                limit=page_size,
                before=None if cursor is None else cursor.before,
                before_id=None if cursor is None else cursor.before_id,
            )
            return page.letters, page.next

        return paginate(fetch)


class SyncClient(SyncOperations):
    """Blocking REST client, the same operations as `Client`. Use it as a context manager,
    or call `close`."""

    def __init__(
        self,
        token: str | None = None,
        *,
        environment: Environment | str | None = None,
        base_url: str | None = None,
        retry: RetryPolicy | None = None,
        timeout: float = 30.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.environment = resolve(environment)
        super().__init__(
            SyncTransport(
                base_url or self.environment.api_url,
                token_from_env(token),
                retry=retry,
                timeout=timeout,
                client=http_client,
            )
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def send_text(
        self,
        room: RoomId,
        text: str,
        *,
        thread_id: str | None = None,
        correlation_id: MessageId | None = None,
        client_id: str | None = None,
    ) -> Accepted:
        """Post a text message; see `Client.send_text`."""
        key = client_id or new_key()
        draft = text_draft(text, thread_id=thread_id, correlation_id=correlation_id, client_id=key)
        return self.send_message(room, draft, idempotency_key=key)

    def iter_messages(self, room: RoomId, *, after: int = 0, page_size: int = 100) -> Iterator[Envelope]:
        """A room's messages after ``after``, oldest first, across pages."""

        def fetch(cursor: int | None) -> tuple[list[Envelope], int | None]:
            since = after if cursor is None else cursor
            page = self.read_messages(room, after=since, limit=page_size).messages
            last = max((m.seq for m in page if m.seq is not None), default=None)
            return page, (last if len(page) >= page_size else None)

        return paginate_sync(fetch)
