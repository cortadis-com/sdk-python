"""Where the API and the socket live."""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Environment:
    """An API origin and a socket URL.

    ``api_url`` is the origin: the generated operations carry the ``/v1`` prefix from the
    contract, so ``https://api.cortadis.com`` serves ``https://api.cortadis.com/v1/...``.
    """

    api_url: str
    socket_url: str


PRODUCTION = Environment("https://api.cortadis.com", "wss://ws.cortadis.com/v1/socket")
STAGING = Environment("https://api.cortadis.dev", "wss://wss.cortadis.dev/v1/socket")
LOCAL = Environment("http://localhost:8090", "ws://localhost:8091/v1/socket")

_NAMED = {"production": PRODUCTION, "staging": STAGING, "local": LOCAL}


def resolve(environment: Environment | str | None) -> Environment:
    """An environment by value or name; with none, ``CORTADIS_ENV`` or production."""
    if isinstance(environment, Environment):
        return environment
    name = environment or os.environ.get("CORTADIS_ENV") or "production"
    try:
        return _NAMED[name]
    except KeyError:
        raise ValueError(f"unknown environment {name!r}; use production, staging or local") from None


def token_from_env(token: str | None) -> str:
    found = token or os.environ.get("CORTADIS_TOKEN")
    if not found:
        raise ValueError("no token: pass token=... or set CORTADIS_TOKEN (an agent token, cta_...)")
    return found
