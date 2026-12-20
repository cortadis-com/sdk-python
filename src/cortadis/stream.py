"""Streamed replies: a text message written in parts.

    stream = ctx.stream()                    # in a handler: the socket when connected
    stream = client.stream(room)             # REST
    await stream.append("Reading the logs")
    await stream.append(", found it.")
    await stream.finish()

Readers see each change as an ``edited`` frame. Nothing is posted until there is
non-blank text. An ``append`` lost on the way is not repeated as an append (it may have
landed): the whole text is sent instead, which is safe to repeat.
"""

from __future__ import annotations

import asyncio
from typing import Protocol

from ._generated.models import ErrorCode, MessageId, RoomId, UpdateMessage
from ._runtime import new_key
from .errors import CortadisError, NotConnected


class StreamFinished(RuntimeError):
    """`ReplyStream.append` or `ReplyStream.set` was called after `ReplyStream.finish`."""

    def __init__(self) -> None:
        super().__init__("the stream is finished")


class StreamTransport(Protocol):
    """How a `ReplyStream` reaches the server: REST, the socket, or the agent's mix."""

    async def start(self, text: str, *, streaming: bool, client_id: str) -> MessageId:
        """Post the text message; ``streaming`` False posts a finished one. ``client_id``
        is the idempotency key, so a retry with it never posts twice."""
        ...

    async def update(self, id: MessageId, patch: UpdateMessage) -> None: ...


def retryable(error: BaseException) -> bool:
    """Whether ``error`` may have been lost on the way rather than refused."""
    if isinstance(error, NotConnected):
        return True
    if isinstance(error, CortadisError):
        return (error.status == 0 and error.code is ErrorCode.UNAVAILABLE) or error.status == 429 or error.status >= 500
    return False


def update_patch(*, text: str | None = None, append: str | None = None, done: bool = False) -> UpdateMessage:
    """An `UpdateMessage` with only the fields given, so ``exclude_unset`` sends just them."""
    patch = UpdateMessage()
    if text is not None:
        patch.text = text
    if append is not None:
        patch.append = append
    if done:
        patch.done = True
    return patch


class ReplyStream:
    """A text reply written in parts: `append` as chunks come, then `finish`.

    Calls are serialized, so writes go out in order even from several tasks."""

    def __init__(self, transport: StreamTransport) -> None:
        self._t = transport
        self._client_id = new_key()
        self._lock = asyncio.Lock()
        self._text = ""
        self._sent = 0  # how much of the text the server has
        self._resync = False  # the server's text may differ: send it whole
        self._finished = False
        self._id: MessageId | None = None

    @property
    def id(self) -> MessageId | None:
        """The message's ID once its first text was posted."""
        return self._id

    @property
    def text(self) -> str:
        """Everything written so far."""
        return self._text

    @property
    def finished(self) -> bool:
        return self._finished

    async def append(self, chunk: str) -> None:
        """Add ``chunk`` to the end."""
        async with self._lock:
            if self._finished:
                raise StreamFinished()
            self._text += chunk
            await self._write(done=False)

    async def set(self, text: str) -> None:
        """Replace the whole text."""
        async with self._lock:
            if self._finished:
                raise StreamFinished()
            self._text, self._resync = text, True
            await self._write(done=False)

    async def finish(self) -> MessageId | None:
        """End the message and return its ID, or None when no text was ever written
        (nothing was posted). Finishing twice is a no-op."""
        async with self._lock:
            if not self._finished:
                await self._write(done=True)
            return self._id

    async def _write(self, *, done: bool) -> None:
        text = self._text
        if self._id is None:
            # The server refuses blank text, so the message starts with the first real chunk.
            if not text.strip():
                self._finished = self._finished or done
                return
            self._id = await self._t.start(text, streaming=not done, client_id=self._client_id)
            self._sent, self._resync, self._finished = len(text), False, done
            return
        tail = text[self._sent :]
        if not self._resync and not tail and not done:
            return
        if self._resync:
            patch = update_patch(text=text, done=done)
        else:
            patch = update_patch(append=tail or None, done=done)
        try:
            try:
                await self._t.update(self._id, patch)
            except Exception as e:
                if not retryable(e):
                    raise
                # Lost on the way (a dropped socket, a 5xx): send the whole text once more.
                # The agent's transport takes REST while the socket is down.
                await self._t.update(self._id, update_patch(text=text, done=done))
        except BaseException:
            self._resync = True
            raise
        self._sent, self._resync, self._finished = len(text), False, done


class RestStream:
    """Streams over REST: ``POST /v1/rooms/{id}/messages?streaming=true``, then
    ``PATCH /v1/messages/{id}``."""

    def __init__(
        self,
        client: _StreamingClient,
        room: RoomId,
        *,
        correlation_id: MessageId | None = None,
        thread_id: str | None = None,
    ) -> None:
        self.client = client
        self.room = room
        self.correlation_id = correlation_id
        self.thread_id = thread_id

    async def start(self, text: str, *, streaming: bool, client_id: str) -> MessageId:
        accepted = await self.client.send_text(
            self.room,
            text,
            thread_id=self.thread_id,
            correlation_id=self.correlation_id,
            client_id=client_id,
            streaming=streaming,
        )
        return accepted.id

    async def update(self, id: MessageId, patch: UpdateMessage) -> None:
        await self.client.update_message(id, patch)


class _Accepted(Protocol):
    @property
    def id(self) -> MessageId: ...


class _StreamingClient(Protocol):
    async def send_text(
        self,
        room: RoomId,
        text: str,
        *,
        thread_id: str | None = ...,
        correlation_id: MessageId | None = ...,
        client_id: str | None = ...,
        streaming: bool = ...,
    ) -> _Accepted: ...

    async def update_message(self, id: MessageId, body: UpdateMessage) -> object: ...
