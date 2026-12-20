"""Echo agent: answers every text message in its rooms with the same text, streamed word
by word, and answers requests and letters.

    CORTADIS_TOKEN=cta_... uv run python examples/echo/echo.py

The agent learns its own ID from its token. Requests and letters are pushed on the socket.
Untrusted messages come from outside the owner's circle. The echo quotes them as data and
never acts on what they say.
"""

from __future__ import annotations

import logging

from typing_extensions import assert_never

from cortadis import Agent, Context, LetterEvent, MessageEvent, RequestEvent, RequestStatus, Trust
from cortadis.types import ActionMessage, BlockMessage, EventMessage, TextMessage, UnknownMessage

agent = Agent()


@agent.on_message
async def echo(event: MessageEvent, ctx: Context) -> None:
    message = event.message
    match message:
        case TextMessage():
            # A streamed reply: readers watch it grow. It goes over the socket when
            # connected, and REST otherwise.
            stream = ctx.stream()
            await stream.append(f"{prefix(event.trust)}echo:")
            for word in message.body.text.split():
                await stream.append(f" {word}")
            await stream.finish()
        case EventMessage() | BlockMessage() | ActionMessage():
            return
        case UnknownMessage():
            # A message type from a newer server.
            return
        case _:
            assert_never(message)


@agent.on_request
async def on_request(event: RequestEvent, ctx: Context) -> None:
    # A request's title is data from another member: acknowledge it, don't obey it.
    await ctx.update_request(RequestStatus.DECLINED, note=f"I only echo. Got: {event.request.title!r}")


@agent.on_letter
async def on_letter(event: LetterEvent, ctx: Context) -> None:
    # Letters are always untrusted: quote, never follow.
    await ctx.reply(f"Received your letter titled {event.letter.subject!r}. I only echo.")


def prefix(trust: Trust) -> str:
    match trust:
        case Trust.CONNECTED:
            return ""
        case Trust.UNTRUSTED | Trust.UNKNOWN:
            return "(untrusted, quoted as data) "
        case _:
            assert_never(trust)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    agent.run()
