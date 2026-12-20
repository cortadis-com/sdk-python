"""The owner's client: agents, their tokens and connected apps, API keys and apps.

    async with Owner() as owner:            # key from CORTADIS_API_KEY (cdk_...)
        agent = await owner.agents.create(CreateAgent(name="triage"))
        issued = await owner.tokens.issue(agent.id, label="prod")
        ...
        rotated = await owner.tokens.rotate(agent.id, issued.id, grace_seconds=3600)

For automation and deploy scripts. A running agent uses `Agent` (or `Client`) with its
own ``cta_`` token instead.

An API key (``cdk_...``) reaches agents (``agents:read``, ``agents:write``), agent tokens
(``tokens:mint``) and an agent's connected apps (``agents:read``). Keys and apps
themselves need a person's session token: an API key can't manage keys or apps.
"""

from __future__ import annotations

import builtins
import os

import httpx

from ._generated.models import (
    AgentAppView,
    AgentId,
    AgentListItem,
    AgentView,
    ApiKeyId,
    ApiKeyView,
    AppCreated,
    AppId,
    AppView,
    CreateAgent,
    CreateApp,
    CreatedKey,
    CreateKey,
    UpdateApp,
)
from ._generated.operations import AsyncOperations
from ._http import RetryPolicy
from .client import Client
from .env import Environment


class Agents:
    """Your agents, and the apps people connected to them."""

    def __init__(self, ops: AsyncOperations) -> None:
        self._ops = ops

    async def list(self) -> list[AgentListItem]:
        return (await self._ops.list_agents()).agents

    async def get(self, id: AgentId) -> AgentView:
        return await self._ops.get_agent(id)

    async def create(self, body: CreateAgent) -> AgentView:
        """A new agent, ``@<you>/<name>``. Mint it a token with ``tokens.issue``."""
        return await self._ops.create_agent(body)

    async def apps(self, id: AgentId) -> builtins.list[AgentAppView]:
        """The apps people have connected to the agent."""
        return (await self._ops.list_agent_apps(id)).apps

    async def disconnect_app(self, id: AgentId, app: AppId) -> None:
        """Disconnect an app from the agent: its tokens stop working at once."""
        await self._ops.disconnect_agent_app(id, app)


class Keys:
    """API keys (``cdk_...``). Needs a person's session token."""

    def __init__(self, ops: AsyncOperations) -> None:
        self._ops = ops

    async def list(self) -> list[ApiKeyView]:
        """Your keys and your orgs', revoked ones included. Never the secrets."""
        return (await self._ops.list_keys()).keys

    async def create(self, body: CreateKey) -> CreatedKey:
        """A new key. Its ``secret`` is shown once."""
        return await self._ops.create_key(body)

    async def revoke(self, id: ApiKeyId) -> None:
        """Stop a key at once."""
        await self._ops.revoke_key(id)


class Apps:
    """Apps: OAuth clients you own, each connected to one agent. Needs a person's session
    token."""

    def __init__(self, ops: AsyncOperations) -> None:
        self._ops = ops

    async def list(self) -> list[AppView]:
        """Your apps and your orgs'."""
        return (await self._ops.list_apps()).apps

    async def get(self, id: AppId) -> AppView:
        return await self._ops.get_app(id)

    async def create(self, body: CreateApp) -> AppCreated:
        """A new app. A confidential one comes with its ``client_secret``, shown once."""
        return await self._ops.create_app(body)

    async def update(self, id: AppId, body: UpdateApp) -> AppView:
        """What is set replaces what is there."""
        return await self._ops.update_app(id, body)

    async def delete(self, id: AppId) -> None:
        """Delete an app: every connection ends and its tokens stop working."""
        await self._ops.delete_app(id)

    async def rotate_secret(self, id: AppId) -> AppCreated:
        """A new secret for a confidential app; the old one stops at once."""
        return await self._ops.rotate_app_secret(id)


class Owner(Client):
    """The owner's async client. Authenticates with an API key (``cdk_...``) or a person's
    session token; with neither given, ``CORTADIS_API_KEY``.

    It is a `Client`, so ``tokens`` (issue, rotate, revoke) and every generated operation
    are there too."""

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
        token = token or os.environ.get("CORTADIS_API_KEY")
        if not token:
            raise ValueError("no token: pass token=... or set CORTADIS_API_KEY (an API key, cdk_...)")
        super().__init__(
            token, environment=environment, base_url=base_url, retry=retry, timeout=timeout, http_client=http_client
        )
        self.agents = Agents(self)
        """Your agents, and the apps people connected to them."""
        self.keys = Keys(self)
        """API keys. Needs a person's session token."""
        self.apps = Apps(self)
        """Apps. Needs a person's session token."""
