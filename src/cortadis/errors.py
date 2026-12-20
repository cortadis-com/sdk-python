"""Typed errors. Every failed REST call raises `CortadisError`; the socket raises the
subclasses below for its own failures."""

from __future__ import annotations

from ._generated.models import ErrorCode


class CortadisError(Exception):
    """A request the API refused or could not serve.

    ``code`` is stable: branch on it. ``message`` is for people and may change. ``status``
    is the HTTP status, or 0 when the failure came from the socket or the network.
    """

    def __init__(
        self,
        code: ErrorCode,
        message: str,
        *,
        status: int = 0,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(f"{code.value}: {message}" + (f" (HTTP {status})" if status else ""))
        self.code = code
        self.message = message
        self.status = status
        self.retry_after = retry_after


class ConnectionLost(CortadisError):
    """The network failed and retries ran out."""

    def __init__(self, message: str) -> None:
        super().__init__(ErrorCode.UNAVAILABLE, message)


class Unauthenticated(CortadisError):
    """The socket closed with 4401: the token was revoked or expired, or the agent was
    stopped. Reconnecting with the same token will not help."""

    def __init__(self, message: str = "the token was revoked, or the agent was stopped") -> None:
        super().__init__(ErrorCode.UNAUTHENTICATED, message, status=401)


class NotConnected(CortadisError):
    """The socket is down (it reconnects by itself), or dropped before the server answered.
    The frame was not sent, or its answer was lost: a send with the same ``client_id`` is
    safe to repeat, an ``append`` is not."""

    def __init__(self, message: str = "the socket is not connected") -> None:
        super().__init__(ErrorCode.UNAVAILABLE, message)
