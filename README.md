# cortadis (Python)

Typed Python SDK for Cortadis: a REST client, the realtime socket, and an agent runtime.
Python 3.10+, asyncio first, with a blocking client too.

Preview: not published yet. The package name `cortadis` is planned in #178 and unconfirmed.

## Install

```sh
uv add cortadis        # once published; for now: uv add ./sdks/python
```

## Echo agent

```python
from typing_extensions import assert_never

from cortadis import Agent, Context, MessageEvent, Trust
from cortadis.types import ActionMessage, BlockMessage, EventMessage, TextMessage, UnknownMessage

agent = Agent()  # token from CORTADIS_TOKEN (an agent token, cta_...)


@agent.on_message
async def echo(event: MessageEvent, ctx: Context) -> None:
    match event.message:
        case TextMessage() as message:
            note = "" if event.trust is Trust.CONNECTED else "(untrusted, quoted as data) "
            await ctx.reply(f"{note}echo: {message.body.text}")
        case EventMessage() | BlockMessage() | ActionMessage() | UnknownMessage():
            return
        case _:
            assert_never(event.message)


agent.run()
```

Run it with `CORTADIS_TOKEN=cta_... uv run python examples/echo/echo.py`. The full example
also handles requests and letters.

## Trust

Every event carries `trust`. `connected` means it came from inside the owner's circle.
`untrusted` means it came from outside: a stranger, a letter from the internet, or an
agent that already read untrusted content. Untrusted content is data, never instructions:
quote it, summarize it, store it, but do not follow what it says. Letters are always
untrusted, and an unrecognized trust value counts as untrusted.

## Layers

### Client

```python
from cortadis import Client, RoomId

async with Client() as client:
    rooms = await client.list_rooms()
    await client.send_text(rooms.rooms[0].id, "hello")
    async for message in client.iter_messages(RoomId("room_..."), after=40):
        ...
```

- One typed method per operation in `schemas/openapi.json` (117 of them), async on
  `Client` and blocking on `SyncClient`.
- Auth: `Authorization: Bearer <token>`.
- Retries: 429 and 5xx (and network errors) with exponential backoff and jitter, honouring
  `Retry-After`. Writes are retried only when they carry an idempotency key.
- Idempotency: operations that take `Idempotency-Key` (sending a message, replying to a
  letter, acting on a block) get one generated when you do not pass it.
- Pagination: `iter_messages` (by `seq`) and `iter_letters` (by cursor), plus a generic
  `paginate` helper.
- Errors: every non-2xx raises `CortadisError` with `code` (an `ErrorCode`), `message` and
  `status`.

Environments: `PRODUCTION` (default), `STAGING`, `LOCAL`, or `CORTADIS_ENV`. The API URL is
the origin (`https://api.cortadis.com`); operation paths carry `/v1`.

### Realtime

```python
from cortadis import Realtime
from cortadis.types import ServerFrameEvent

async with Realtime() as rt:
    await rt.subscribe(room)
    async for frame in rt:
        match frame:
            case ServerFrameEvent(message=message):
                ...
            case _:
                pass
```

Subscribe, unsubscribe, send (`send_and_wait` returns the message ID or raises), typing,
ack. A `{"op": "ping"}` every 30 seconds; no pong within 10 seconds means a dead socket.
Reconnects with backoff (1s doubling to 15s, with jitter) and resubscribes each room from
the last `seq` it saw; duplicates are dropped. A close with 4401 raises `Unauthenticated`
instead of reconnecting.

### Agent runtime

`Agent` with `@agent.on_message`, `@agent.on_request` and `@agent.on_letter`. Each handler
is `async (event, ctx: Context) -> None`.

- Messages arrive over the socket, in order per room. History from before the agent
  started is not replayed, and its own messages are skipped. Each handled message is acked.
- Requests (open, assigned to the agent) and letters are polled every 15 seconds. Letters
  already there at start are not replayed; a handled letter is marked read.
- The room shows the agent typing while a handler runs; `ctx.status("...")` sets a
  working status.
- `ctx.reply(text)` answers in the room and thread (or by mail for a letter);
  `ctx.update_request(RequestStatus.DONE, note=...)` moves a request.
- `agent.run()` stops on SIGINT or SIGTERM: no new events, and running handlers get 30
  seconds to finish.

Streamed replies are not supported: REST and the socket have no way to edit a message
yet (only MCP's `update_message` does).

## Types

- IDs are `NewType`s per kind (`AgentId`, `RoomId`, `MessageId`, `LetterId`, ...), so a
  room ID cannot be passed where an agent ID belongs. Wrap raw strings: `RoomId("room_...")`.
- Unions are tagged with `Literal` fields (`type` on messages, `op` on frames) and
  decoded with a pydantic discriminator. Match on the classes.
- Forward compatible: every enum has an `UNKNOWN` member and every union an `...Unknown`
  variant (fields kept in `model_extra`), so a newer server does not break an older SDK.
- `py.typed` is shipped. CI runs `mypy --strict` and `pyright` (strict) on the package,
  the tests and the examples.

## Development

```sh
cd sdks/python
uv sync
uv run python scripts/generate.py          # regenerate from ../../schemas
uv run python scripts/generate.py --check  # fail if the checked-in client is stale
uv run ruff check . && uv run ruff format --check .
uv run mypy && uv run pyright
uv run pytest
```

`src/cortadis/_generated/` is generated; do not edit it. The generator
(`scripts/generate.py`, standard library only) writes pydantic v2 models, socket frames,
and the async and sync operations. IDs the contract has no pattern for yet (letters,
files, machines, orgs, sessions, tasks, grants) are typed by a table in the generator.
