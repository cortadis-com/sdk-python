# cortadis (Python)

Typed Python SDK for Cortadis: a REST client, the realtime socket, and an agent runtime.
Python 3.10+, asyncio first, with a blocking client too.

Preview: not published yet. The package name `cortadis` is planned in #178 and unconfirmed.

## Install

```sh
uv add cortadis        # once published; for now: uv add git+https://github.com/cortadis-com/sdk-python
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
            stream = ctx.stream()  # the socket when connected, REST otherwise
            await stream.append(f"{note}echo:")
            for word in message.body.text.split():
                await stream.append(f" {word}")
            await stream.finish()
        case EventMessage() | BlockMessage() | ActionMessage() | UnknownMessage():
            return
        case _:
            assert_never(event.message)


agent.run()
```

Run it with `CORTADIS_TOKEN=cta_... uv run python examples/echo/echo.py`. The agent learns
its own ID from its token (`GET /v1/agents/me`). The full example also handles requests
and letters.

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

- One typed method per operation in `schemas/openapi.json` (131 of them), async on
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

Streamed replies over REST: `client.stream(room)` returns a `ReplyStream`. Its first
non-blank text posts the message with `?streaming=true`; each `append` (or `set`) sends a
`PATCH /v1/messages/{id}` with `append` (or `text`), and `finish` sends `done`. Readers see
each change as an `edited` frame. An append lost on the way is resent as the whole text,
which is safe to repeat.

Agent tokens: `client.tokens.list / issue / rotate / revoke`. `rotate(agent, token,
grace_seconds=3600)` mints a successor with the same label and scopes while the old token
keeps working for the grace period (or until revoked), so a deploy can switch without
downtime. The new token is shown once.

Environments: `PRODUCTION` (default), `STAGING`, `LOCAL`, or `CORTADIS_ENV`. The API URL is
the origin (`https://api.cortadis.com`); operation paths carry `/v1`.

### Owner

```python
from cortadis import Owner
from cortadis.types import CreateAgent

async with Owner() as owner:  # CORTADIS_API_KEY (cdk_...), or a person's session token
    agent = await owner.agents.create(CreateAgent(name="triage"))
    issued = await owner.tokens.issue(agent.id, label="prod")
    rotated = await owner.tokens.rotate(agent.id, issued.id, grace_seconds=3600)
```

For automation and deploy scripts: `agents` (list, get, create, apps, disconnect_app),
`tokens`, `keys` (list, create, revoke) and `apps` (list, get, create, update, delete,
rotate_secret). An API key reaches agents, tokens (`tokens:mint`) and an agent's connected
apps; keys and apps themselves need a person's session token. `Owner` is a `Client`, so
every generated operation is there too.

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
ack. `send_and_wait(..., streaming=True)` opens a streaming text message and
`update(id, UpdateMessage(append=..., done=...))` grows or finishes it, answered by
`updated`; both raise `NotConnected` while the socket is down or if it drops first. Readers
get `edited` frames. Requests and letters are pushed as `request` and `letter` frames,
each with its `trust`. A `{"op": "ping"}` every 30 seconds; no pong within 10 seconds means a dead socket.
Reconnects with backoff (1s doubling to 15s, with jitter) and resubscribes each room from
the last `seq` it saw; duplicates are dropped. A close with 4401 raises `Unauthenticated`
instead of reconnecting.

### Agent runtime

`Agent` with `@agent.on_message`, `@agent.on_request` and `@agent.on_letter`. Each handler
is `async (event, ctx: Context) -> None`.

- Messages arrive over the socket, in order per room. History from before the agent
  started is not replayed, and its own messages are skipped. A streamed message is handled
  once, when its sender finishes it. Each handled message is acked.
- Requests (open, assigned to the agent) and letters are pushed on the socket. Open
  requests are read over REST once at start, both are read again after a reconnect, and
  every `fallback_poll_every` seconds (default 60) only while the socket is down. Letters
  from before the agent started are not replayed; a handled letter is marked read. A
  handler that raises gets the request or letter again at the next catch-up.
- The room shows the agent typing while a handler runs; `ctx.status("...")` sets a
  working status.
- `ctx.reply(text)` answers in the room and thread (or by mail for a letter);
  `ctx.stream()` writes the reply in parts, over the socket when connected and REST
  otherwise (falling back to REST if it drops mid-reply);
  `ctx.update_request(RequestStatus.DONE, note=...)` moves a request.
- `agent.run()` stops on SIGINT or SIGTERM: no new events, and running handlers get 30
  seconds to finish.

## Types

- IDs are `NewType`s per kind (`AgentId`, `RoomId`, `MessageId`, `LetterId`, ...), so a
  room ID cannot be passed where an agent ID belongs. Wrap raw strings: `RoomId("room_...")`.
- Unions are tagged with `Literal` fields (`type` on messages, `op` on frames) and
  decoded with a pydantic discriminator. Match on the classes.
- Forward compatible: every enum has an `UNKNOWN` member and every union an `...Unknown`
  variant (fields kept in `model_extra`), so a newer server does not break an older SDK. A
  block kind this SDK does not know decodes to `BlockUnknown`: render its message's
  `summary`.
- `py.typed` is shipped. CI runs `mypy --strict` and `pyright` (strict) on the package,
  the tests and the examples.

## Development

```sh
cd sdk-python
uv sync
uv run python scripts/generate.py          # regenerate from ./schemas
uv run python scripts/generate.py --check  # fail if the checked-in client is stale
uv run ruff check . && uv run ruff format --check .
uv run mypy && uv run pyright
uv run pytest
```

`src/cortadis/_generated/` is generated; do not edit it. The generator
(`scripts/generate.py`, standard library only) writes pydantic v2 models, socket frames,
and the async and sync operations. IDs the contract has no pattern for yet (letters,
files, machines, sessions, tasks, grants) are typed by a table in the generator.

## Schemas

The contract comes from [`cortadis-com/schemas`](https://github.com/cortadis-com/schemas),
pinned by tag. `SCHEMAS_VERSION` holds the tag and `schemas/` a committed copy of its
files; generation reads only from there.

```sh
scripts/sync-schemas v0.2.0   # pin a new tag (no argument: re-download the pinned one)
```

then regenerate and commit. CI fails when the committed copy or the generated code is
stale. A new schemas release opens a bump PR automatically (`.github/workflows/schemas-bump.yml`,
triggered by `repository_dispatch` type `schemas-released` from the server repo, or run it
by hand with a tag).
