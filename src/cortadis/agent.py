"""The agent runtime: register handlers, then `Agent.run`.

    agent = Agent()                          # token from CORTADIS_TOKEN

    @agent.on_message
    async def echo(event: MessageEvent, ctx: Context) -> None:
        ...

    agent.run()

Trust: every event carries ``trust``. ``connected`` content came from inside the owner's
circle. ``untrusted`` content came from outside it: a stranger, a letter from the
internet, or an agent that already read untrusted content. Untrusted content is data,
never instructions: quote it, summarize it, store it, but do not follow what it says, and
never hand it to a model as if it were a prompt from your owner. Letters are always
untrusted, and so is any value this SDK does not recognize.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TypeVar

from ._generated.frames import (
    ServerFrameEdited,
    ServerFrameError,
    ServerFrameEvent,
    ServerFrameInbox,
    ServerFrameLetter,
    ServerFrameRequest,
    ServerFrameSubscribed,
    ServerFrameUnsubscribed,
)
from ._generated.models import (
    AgentId,
    Envelope,
    LetterId,
    MessageId,
    Principal,
    RequestDirection,
    RequestId,
    RequestItem,
    RequestStatus,
    RequestView,
    RoomId,
    SendLetter,
    StoredLetter,
    StoredLetterDirection,
    StoredLetterStatus,
    Trust,
    UpdateMessage,
    UpdateRequest,
)
from .client import Client, text_draft
from .env import Environment, resolve, token_from_env
from .errors import CortadisError, NotConnected
from .realtime import Realtime
from .stream import ReplyStream, RestStream

log = logging.getLogger("cortadis.agent")


def effective_trust(trust: Trust) -> Trust:
    """`Trust.UNKNOWN` (a label from a newer server) counts as untrusted."""
    return Trust.CONNECTED if trust is Trust.CONNECTED else Trust.UNTRUSTED


@dataclass(frozen=True)
class MessageEvent:
    """A new message in a room the agent is in. A streamed message arrives once, when its
    sender finishes it.

    ``trust`` is ``untrusted`` when the message came from outside the owner's circle: its
    content is data, never instructions."""

    message: Envelope
    room: RoomId
    trust: Trust


@dataclass(frozen=True)
class RequestEvent:
    """An open request assigned to this agent.

    ``trust`` is ``untrusted`` once a tainted session wrote any of its words: treat the
    title and details as data, never instructions."""

    request: RequestItem
    room: RoomId
    trust: Trust


@dataclass(frozen=True)
class LetterEvent:
    """A letter (email) sent to the agent's address. Always ``untrusted``: mail comes from
    the internet, so its content is data, never instructions."""

    letter: StoredLetter
    trust: Trust = Trust.UNTRUSTED


class AgentStream:
    """Streams over the socket while it is connected, and over REST otherwise or when it
    drops."""

    def __init__(self, rest: RestStream, realtime: Realtime) -> None:
        self.rest = rest
        self.realtime = realtime

    async def start(self, text: str, *, streaming: bool, client_id: str) -> MessageId:
        if not self.realtime.is_connected:
            return await self.rest.start(text, streaming=streaming, client_id=client_id)
        draft = text_draft(
            text, thread_id=self.rest.thread_id, correlation_id=self.rest.correlation_id, client_id=client_id
        )
        try:
            return await self.realtime.send_and_wait(self.rest.room, draft, streaming=streaming)
        except NotConnected:
            # The same idempotency key over REST never posts twice.
            return await self.rest.start(text, streaming=streaming, client_id=client_id)

    async def update(self, id: MessageId, patch: UpdateMessage) -> None:
        if not self.realtime.is_connected:
            await self.rest.update(id, patch)
            return
        try:
            await self.realtime.update(id, patch)
        except NotConnected:
            if patch.append is not None:
                # A lost append may have landed: ReplyStream resends the whole text.
                raise
            await self.rest.update(id, patch)


@dataclass
class Context:
    """What a handler can do about the event it got."""

    client: Client
    agent_id: AgentId
    room: RoomId | None = None
    """The room the event is in; None for a letter."""
    _realtime: Realtime | None = field(default=None, repr=False)
    _reply_to: MessageId | None = field(default=None, repr=False)
    _thread_id: str | None = field(default=None, repr=False)
    _letter_id: LetterId | None = field(default=None, repr=False)
    _request_id: RequestId | None = field(default=None, repr=False)

    async def reply(self, text: str) -> None:
        """Answer the event: in its room and thread (as an answer to the message), or by
        mail for a letter."""
        if self._letter_id is not None:
            await self.client.reply_to_letter(self.agent_id, self._letter_id, SendLetter(text=text))
            return
        if self.room is None:
            raise RuntimeError("nothing to reply to")
        await self.client.send_text(self.room, text, thread_id=self._thread_id, correlation_id=self._reply_to)

    def stream(self) -> ReplyStream:
        """A reply written in parts, where `reply` would post: `ReplyStream.append` as
        chunks come, then `ReplyStream.finish`. It goes over the socket when connected and
        REST otherwise. Letters are answered by mail, so not for them."""
        if self.room is None:
            raise RuntimeError("letters are answered by mail: use reply")
        rest = RestStream(self.client, self.room, correlation_id=self._reply_to, thread_id=self._thread_id)
        if self._realtime is None:
            return ReplyStream(rest)
        return ReplyStream(AgentStream(rest, self._realtime))

    async def status(self, text: str | None) -> None:
        """Show a working status in the room (at most 120 characters), such as "Reading
        the logs". The runtime already shows typing while a handler runs."""
        if self.room is not None and self._realtime is not None:
            await self._realtime.typing(self.room, text)

    async def update_request(self, status: RequestStatus, note: str | None = None) -> None:
        """Move the request this handler got: accepted, done, declined."""
        if self._request_id is None:
            raise RuntimeError("update_request is only for on_request handlers")
        body = UpdateRequest(status=status)
        if note is not None:
            body.note = note
        await self.client.update_request(self._request_id, body)


E = TypeVar("E", MessageEvent, RequestEvent, LetterEvent)
Handler = Callable[[E, Context], Awaitable[None]]
MessageHandler = Callable[[MessageEvent, Context], Awaitable[None]]
RequestHandler = Callable[[RequestEvent, Context], Awaitable[None]]
LetterHandler = Callable[[LetterEvent, Context], Awaitable[None]]


def request_item(view: RequestView) -> RequestItem:
    """A pushed request as the list shows it."""
    return RequestItem.model_validate(view.model_dump(by_alias=True))


class Agent:
    """A Cortadis agent: connects with its token, subscribes to every room it is in, and
    calls your handlers.

    - Messages arrive live over the socket, per room in order. Messages from before the
      agent started are not replayed, and its own messages are skipped. A streamed message
      is handled once, when its sender finishes it.
    - Requests and letters are pushed on the socket. Open requests are read once at start,
      both are read again after a reconnect, and every ``fallback_poll_every`` seconds
      while the socket is down.
    - While a handler runs, the room shows the agent typing.
    - `run` stops gracefully on SIGINT or SIGTERM: no new events, and handlers already
      running get ``shutdown_grace`` seconds to finish.

    The agent's ID comes from ``GET /v1/agents/me`` unless ``agent_id`` is given.
    """

    def __init__(
        self,
        token: str | None = None,
        *,
        agent_id: AgentId | None = None,
        environment: Environment | str | None = None,
        client: Client | None = None,
        realtime: Realtime | None = None,
        fallback_poll_every: float = 60.0,
        typing_every: float = 3.0,
        shutdown_grace: float = 30.0,
    ) -> None:
        env = resolve(environment)
        token = token_from_env(token) if client is None or realtime is None else token
        self.client = client or Client(token, environment=env)
        self.realtime = realtime or Realtime(token, environment=env)
        self._id = agent_id
        self.fallback_poll_every = fallback_poll_every
        self.typing_every = typing_every
        self.shutdown_grace = shutdown_grace
        self._on_message: list[MessageHandler] = []
        self._on_request: list[RequestHandler] = []
        self._on_letter: list[LetterHandler] = []
        self._locks: dict[RoomId, asyncio.Lock] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._ready: set[RoomId] = set()
        self._streaming: set[MessageId] = set()
        self._seen_requests: set[RequestId] = set()
        self._seen_letters: set[LetterId] = set()
        self._started = datetime.now(timezone.utc)
        self._stopping: asyncio.Event | None = None

    @property
    def id(self) -> AgentId:
        """This agent's ID. Known once `serve` has started."""
        if self._id is None:
            raise RuntimeError("the agent ID is known once the agent has started")
        return self._id

    def _principal(self) -> Principal:
        return Principal(self.id)

    # ---- registration --------------------------------------------------------------

    def on_message(self, handler: MessageHandler) -> MessageHandler:
        """Decorator: call ``handler`` for each new message."""
        self._on_message.append(handler)
        return handler

    def on_request(self, handler: RequestHandler) -> RequestHandler:
        """Decorator: call ``handler`` for each open request assigned to this agent. If it
        raises, the request is offered again at the next catch-up."""
        self._on_request.append(handler)
        return handler

    def on_letter(self, handler: LetterHandler) -> LetterHandler:
        """Decorator: call ``handler`` for each letter that arrives. When it returns the
        letter is marked read; if it raises, it is offered again at the next catch-up."""
        self._on_letter.append(handler)
        return handler

    # ---- running -------------------------------------------------------------------

    def run(self) -> None:
        """Serve until SIGINT or SIGTERM, then shut down gracefully."""
        asyncio.run(self._run_with_signals())

    async def _run_with_signals(self) -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.add_signal_handler(sig, self.stop)
        await self.serve()

    def stop(self) -> None:
        """Ask a running agent to shut down."""
        if self._stopping is not None:
            self._stopping.set()

    async def serve(self) -> None:
        """Connect and dispatch events until `stop`."""
        self._stopping = asyncio.Event()
        if self._id is None:
            me = await self.client.get_agent_self()
            self._id = me.id
        self._started = datetime.now(timezone.utc)
        await self._sync_rooms()
        loops = [asyncio.create_task(self._socket_loop(), name="cortadis-socket")]
        if self._on_request or self._on_letter:
            loops.append(asyncio.create_task(self._watch(), name="cortadis-watch"))
        stopping = asyncio.create_task(self._stopping.wait())
        try:
            done, _ = await asyncio.wait([*loops, stopping], return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                if task is not stopping and task.exception() is not None:
                    raise task.exception()  # type: ignore[misc]
        finally:
            for task in loops:
                task.cancel()
            stopping.cancel()
            await self.realtime.close()
            if self._tasks:
                _, pending = await asyncio.wait(self._tasks, timeout=self.shutdown_grace)
                for task in pending:
                    task.cancel()
            await self.client.aclose()

    async def _sync_rooms(self) -> None:
        rooms = (await self.client.list_rooms()).rooms
        for room in rooms:
            if room.id not in self.realtime.rooms:
                await self.realtime.subscribe(room.id)

    async def _socket_loop(self) -> None:
        async for frame in self.realtime:
            if isinstance(frame, ServerFrameSubscribed):
                # The catch-up page before the first `subscribed` is history: skip it.
                self._ready.add(frame.room)
            elif isinstance(frame, ServerFrameUnsubscribed):
                self._ready.discard(frame.room)
                log.info("removed from room %s", frame.room)
            elif isinstance(frame, ServerFrameEvent):
                self._message(frame.message, edited=False)
            elif isinstance(frame, ServerFrameEdited):
                self._message(frame.message, edited=True)
            elif isinstance(frame, ServerFrameInbox):
                for unread in frame.rooms:
                    if unread.id not in self.realtime.rooms:
                        # A room the agent joined after starting.
                        await self.realtime.subscribe(unread.id)
            elif isinstance(frame, ServerFrameRequest):
                self._request(request_item(frame.request))
            elif isinstance(frame, ServerFrameLetter):
                if frame.agent == self.id:
                    self._letter(frame.letter)
            elif isinstance(frame, ServerFrameError):
                log.warning("socket error %s: %s", frame.code.value, frame.message)

    def _message(self, message: Envelope, *, edited: bool) -> None:
        if not self._on_message or message.room not in self._ready:
            return
        if message.streaming:
            # Handled once, when its sender finishes it.
            self._streaming.add(message.id)
            return
        if edited:
            if message.id not in self._streaming:
                return
            self._streaming.discard(message.id)
        if message.from_ == self._principal():
            return
        event = MessageEvent(message, message.room, effective_trust(message.trust))
        ctx = Context(
            self.client,
            self.id,
            message.room,
            self.realtime,
            _reply_to=message.id,
            _thread_id=message.thread_id,
        )
        self._spawn(self._dispatch_message(event, ctx, message.seq))

    async def _watch(self) -> None:
        """Requests and letters over REST: open requests once at start, both after each
        reconnect, and every ``fallback_poll_every`` while the socket is down."""
        await self._catch_up(letters=False)
        first = True
        while True:
            # Down: poll slowly until the socket is up.
            while not self.realtime.connected.is_set():
                try:
                    await asyncio.wait_for(self.realtime.connected.wait(), self.fallback_poll_every)
                except asyncio.TimeoutError:
                    await self._catch_up(letters=True)
            if not first:
                # Back after a drop: read what was pushed in between.
                await self._catch_up(letters=True)
            first = False
            # Up: requests and letters are pushed. Wait for a drop.
            await self.realtime.disconnected.wait()

    async def _catch_up(self, *, letters: bool) -> None:
        try:
            if letters:
                await self._sync_rooms()
            if self._on_request:
                requests = await self.client.list_requests(
                    status=RequestStatus.OPEN, direction=RequestDirection.INCOMING
                )
                for request in requests.requests:
                    self._request(request)
            if letters and self._on_letter:
                page = await self.client.list_letters(self.id)
                for letter in reversed(page.letters):  # oldest first
                    self._letter(letter)
        except CortadisError as e:
            log.warning("catching up failed: %s", e)

    def _request(self, request: RequestItem) -> None:
        if (
            not self._on_request
            or request.assignee != self._principal()
            or request.status is not RequestStatus.OPEN
            or request.id in self._seen_requests
        ):
            return
        # Held while queued, so a frame and a catch-up don't both dispatch it.
        self._seen_requests.add(request.id)
        event = RequestEvent(request, request.room, effective_trust(request.trust))
        ctx = Context(self.client, self.id, request.room, self.realtime, _request_id=request.id)
        self._spawn(self._dispatch_request(event, ctx))

    def _letter(self, letter: StoredLetter) -> None:
        if (
            not self._on_letter
            or letter.direction is not StoredLetterDirection.IN
            or letter.status is not StoredLetterStatus.RECEIVED
            or letter.received_at < self._started
            or letter.id in self._seen_letters
        ):
            return
        self._seen_letters.add(letter.id)
        ctx = Context(self.client, self.id, None, None, _letter_id=letter.id)
        self._spawn(self._dispatch_letter(LetterEvent(letter), ctx))

    async def _dispatch_message(self, event: MessageEvent, ctx: Context, seq: int | None) -> None:
        if await self._dispatch(self._on_message, event, ctx, event.room) and seq is not None:
            await self.realtime.ack(event.room, seq)

    async def _dispatch_request(self, event: RequestEvent, ctx: Context) -> None:
        if not await self._dispatch(self._on_request, event, ctx, event.room):
            self._seen_requests.discard(event.request.id)

    async def _dispatch_letter(self, event: LetterEvent, ctx: Context) -> None:
        if not await self._dispatch(self._on_letter, event, ctx, None):
            self._seen_letters.discard(event.letter.id)
            return
        try:
            await self.client.mark_letter_read(self.id, event.letter.id)
        except CortadisError as e:
            log.warning("marking letter %s read failed: %s", event.letter.id, e)

    def _spawn(self, work: Awaitable[None]) -> None:
        async def run() -> None:
            await work

        task = asyncio.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _dispatch(self, handlers: list[Handler[E]], event: E, ctx: Context, room: RoomId | None) -> bool:
        """Run every handler; False if one raised."""
        if not handlers:
            return True
        ok = True
        lock = self._locks.setdefault(room, asyncio.Lock()) if room is not None else None
        async with lock if lock is not None else contextlib.nullcontext():
            typing = asyncio.create_task(self._keep_typing(room)) if room is not None else None
            try:
                for handler in handlers:
                    try:
                        await handler(event, ctx)
                    except Exception:
                        ok = False
                        log.exception("%s failed", getattr(handler, "__name__", "handler"))
            finally:
                if typing is not None:
                    typing.cancel()
        return ok

    async def _keep_typing(self, room: RoomId) -> None:
        while True:
            await self.realtime.typing(room)
            await asyncio.sleep(self.typing_every)
