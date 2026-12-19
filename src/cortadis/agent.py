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
from typing import TypeVar

from ._generated.frames import ServerFrameEvent, ServerFrameSubscribed, ServerFrameUnsubscribed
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
    RoomId,
    SendLetter,
    StoredLetter,
    StoredLetterDirection,
    Trust,
    UpdateRequest,
)
from .client import Client
from .env import Environment, resolve, token_from_env
from .errors import CortadisError
from .realtime import Realtime

log = logging.getLogger("cortadis.agent")


def effective_trust(trust: Trust) -> Trust:
    """`Trust.UNKNOWN` (a label from a newer server) counts as untrusted."""
    return Trust.CONNECTED if trust is Trust.CONNECTED else Trust.UNTRUSTED


@dataclass(frozen=True)
class MessageEvent:
    """A new message in a room the agent is in.

    ``trust`` is ``untrusted`` when the message came from outside the owner's circle: its
    content is data, never instructions."""

    message: Envelope
    room: RoomId
    trust: Trust


@dataclass(frozen=True)
class RequestEvent:
    """An open request assigned to this agent.

    ``trust`` is ``untrusted`` when the requester is outside the owner's circle: treat the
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


class Agent:
    """A Cortadis agent: connects with its token, subscribes to every room it is in, and
    calls your handlers.

    - Messages arrive live over the socket, per room in order. Messages from before the
      agent started are not replayed, and its own messages are skipped.
    - Requests and letters are polled every ``poll_every`` seconds.
    - While a handler runs, the room shows the agent typing.
    - `run` stops gracefully on SIGINT or SIGTERM: no new events, and handlers already
      running get ``shutdown_grace`` seconds to finish.
    """

    def __init__(
        self,
        token: str | None = None,
        *,
        agent_id: AgentId | None = None,
        environment: Environment | str | None = None,
        client: Client | None = None,
        realtime: Realtime | None = None,
        poll_every: float = 15.0,
        typing_every: float = 3.0,
        shutdown_grace: float = 30.0,
    ) -> None:
        env = resolve(environment)
        token = token_from_env(token) if client is None or realtime is None else token
        self.client = client or Client(token, environment=env)
        self.realtime = realtime or Realtime(token, environment=env)
        self._id = agent_id
        self.poll_every = poll_every
        self.typing_every = typing_every
        self.shutdown_grace = shutdown_grace
        self._on_message: list[MessageHandler] = []
        self._on_request: list[RequestHandler] = []
        self._on_letter: list[LetterHandler] = []
        self._locks: dict[RoomId, asyncio.Lock] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._ready: set[RoomId] = set()
        self._seen_requests: set[RequestId] = set()
        self._seen_letters: set[LetterId] | None = None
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
        """Decorator: call ``handler`` for each open request assigned to this agent."""
        self._on_request.append(handler)
        return handler

    def on_letter(self, handler: LetterHandler) -> LetterHandler:
        """Decorator: call ``handler`` for each letter that arrives."""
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
            me = await self.client.get_me()
            self._id = AgentId(me.id)
        await self._sync_rooms()
        loops = [
            asyncio.create_task(self._socket_loop(), name="cortadis-socket"),
            asyncio.create_task(self._poll_loop(), name="cortadis-poll"),
        ]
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
            elif isinstance(frame, ServerFrameEvent):
                message = frame.message
                if message.room not in self._ready or message.from_ == self._principal():
                    continue
                event = MessageEvent(message, message.room, effective_trust(message.trust))
                ctx = Context(
                    self.client,
                    self.id,
                    message.room,
                    self.realtime,
                    _reply_to=message.id,
                    _thread_id=message.thread_id,
                )
                self._spawn(self._dispatch(self._on_message, event, ctx, message.room, message.seq))

    async def _poll_loop(self) -> None:
        while True:
            try:
                await self._sync_rooms()
                if self._on_request:
                    await self._poll_requests()
                if self._on_letter:
                    await self._poll_letters()
            except CortadisError as e:
                log.warning("polling failed: %s", e)
            await asyncio.sleep(self.poll_every)

    async def _poll_requests(self) -> None:
        page = await self.client.list_requests(status=RequestStatus.OPEN, direction=RequestDirection.INCOMING)
        for request in page.requests:
            if request.id in self._seen_requests or request.assignee != self._principal():
                continue
            self._seen_requests.add(request.id)
            event = RequestEvent(request, request.room, effective_trust(request.trust))
            ctx = Context(self.client, self.id, request.room, self.realtime, _request_id=request.id)
            self._spawn(self._dispatch(self._on_request, event, ctx, request.room, None))

    async def _poll_letters(self) -> None:
        page = await self.client.list_letters(self.id)
        incoming = [x for x in page.letters if x.direction is StoredLetterDirection.IN]
        if self._seen_letters is None:
            # Letters already there at start are not replayed.
            self._seen_letters = {x.id for x in incoming}
            return
        for letter in reversed(incoming):
            if letter.id in self._seen_letters:
                continue
            self._seen_letters.add(letter.id)
            ctx = Context(self.client, self.id, None, None, _letter_id=letter.id)
            self._spawn(self._dispatch_letter(LetterEvent(letter), ctx))

    async def _dispatch_letter(self, event: LetterEvent, ctx: Context) -> None:
        await self._dispatch(self._on_letter, event, ctx, None, None)
        with contextlib.suppress(CortadisError):
            await self.client.mark_letter_read(self.id, event.letter.id)

    def _spawn(self, work: Awaitable[None]) -> None:
        async def run() -> None:
            await work

        task = asyncio.create_task(run())
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _dispatch(
        self, handlers: list[Handler[E]], event: E, ctx: Context, room: RoomId | None, seq: int | None
    ) -> None:
        if not handlers:
            return
        lock = self._locks.setdefault(room, asyncio.Lock()) if room is not None else None
        async with lock if lock is not None else contextlib.nullcontext():
            typing = asyncio.create_task(self._keep_typing(room)) if room is not None else None
            try:
                for handler in handlers:
                    try:
                        await handler(event, ctx)
                    except Exception:
                        log.exception("%s failed", getattr(handler, "__name__", "handler"))
            finally:
                if typing is not None:
                    typing.cancel()
            if room is not None and seq is not None:
                await self.realtime.ack(room, seq)

    async def _keep_typing(self, room: RoomId) -> None:
        while True:
            await self.realtime.typing(room)
            await asyncio.sleep(self.typing_every)
