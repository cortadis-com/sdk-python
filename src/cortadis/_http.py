"""HTTP transport under the generated operations: auth, retries with backoff, idempotency
keys and typed errors."""

from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx
from pydantic import JsonValue, ValidationError

from ._generated.models import Error, ErrorCode
from ._version import __version__
from .errors import ConnectionLost, CortadisError

IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "PUT", "DELETE", "OPTIONS"})


@dataclass(frozen=True)
class RetryPolicy:
    """Retries on 429 and 5xx (and network errors), with exponential backoff and jitter.

    A ``Retry-After`` header wins over the computed delay. Writes are retried only when
    they carry an idempotency key, so a retry never posts twice.
    """

    max_retries: int = 3
    base_delay: float = 0.5
    max_delay: float = 15.0

    def delay(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None:
            return min(retry_after, 60.0)
        return min(self.max_delay, self.base_delay * 2**attempt) * random.uniform(0.5, 1.0)


def retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("retry-after")
    if raw is None:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(raw)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())


def should_retry(method: str, status: int | None, keyed: bool) -> bool:
    """`status` is None for a network error."""
    if status == 429:
        return True  # refused before doing anything
    if status is not None and status < 500:
        return False
    return method in IDEMPOTENT_METHODS or keyed


def error_from(response: httpx.Response) -> CortadisError:
    after = retry_after(response)
    try:
        body = Error.model_validate_json(response.content)
        return CortadisError(body.error.code, body.error.message, status=response.status_code, retry_after=after)
    except ValidationError:
        code = {
            401: ErrorCode.UNAUTHENTICATED,
            403: ErrorCode.FORBIDDEN,
            404: ErrorCode.NOT_FOUND,
            409: ErrorCode.CONFLICT,
            429: ErrorCode.RATE_LIMITED,
            503: ErrorCode.UNAVAILABLE,
        }.get(response.status_code, ErrorCode.INTERNAL if response.status_code >= 500 else ErrorCode.INVALID)
        text = response.text.strip()[:500] or response.reason_phrase
        return CortadisError(code, text, status=response.status_code, retry_after=after)


@dataclass(frozen=True)
class _Request:
    method: str
    url: str
    params: Mapping[str, str] | None
    headers: dict[str, str]
    json: JsonValue | None
    form: Mapping[str, str] | None
    text: str | None

    @property
    def keyed(self) -> bool:
        return "Idempotency-Key" in self.headers

    def build(self, client: httpx.Client | httpx.AsyncClient) -> httpx.Request:
        content: str | None = self.text
        return client.build_request(
            self.method,
            self.url,
            params=self.params,
            headers=self.headers,
            json=self.json,
            data=self.form,
            content=content,
        )


class _Base:
    def __init__(
        self,
        base_url: str,
        token: str | None,
        retry: RetryPolicy | None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.retry = retry or RetryPolicy()

    def prepare(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None,
        headers: Mapping[str, str | None] | None,
        json: JsonValue | None,
        form: JsonValue | None,
        text: str | None,
        idempotency_key: str | None,
    ) -> _Request:
        out: dict[str, str] = {"User-Agent": f"cortadis-python/{__version__}", "Accept": "application/json"}
        if self.token:
            out["Authorization"] = f"Bearer {self.token}"
        for k, v in (headers or {}).items():
            if v is not None:
                out[k] = v
        if idempotency_key is not None:
            out["Idempotency-Key"] = idempotency_key
        form_fields: dict[str, str] | None = None
        if isinstance(form, dict):
            form_fields = {k: str(v) for k, v in form.items() if v is not None}
        return _Request(method, self.base_url + path, params, out, json, form_fields, text)


class AsyncTransport(_Base):
    """Async HTTP with auth and retries. Owns its `httpx.AsyncClient` unless given one."""

    def __init__(
        self,
        base_url: str,
        token: str | None,
        *,
        retry: RetryPolicy | None = None,
        timeout: float = 30.0,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__(base_url, token, retry)
        self._owned = client is None
        self.client = client or httpx.AsyncClient(timeout=timeout)

    async def aclose(self) -> None:
        if self._owned:
            await self.client.aclose()

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str | None] | None = None,
        json: JsonValue | None = None,
        form: JsonValue | None = None,
        text: str | None = None,
        idempotency_key: str | None = None,
    ) -> httpx.Response:
        req = self.prepare(
            method,
            path,
            params=params,
            headers=headers,
            json=json,
            form=form,
            text=text,
            idempotency_key=idempotency_key,
        )
        attempt = 0
        while True:
            try:
                response = await self.client.send(req.build(self.client))
            except httpx.TransportError as e:
                if attempt >= self.retry.max_retries or not should_retry(method, None, req.keyed):
                    raise ConnectionLost(f"{method} {path}: {e}") from e
                await asyncio.sleep(self.retry.delay(attempt, None))
                attempt += 1
                continue
            if response.status_code < 400:
                return response
            if attempt < self.retry.max_retries and should_retry(method, response.status_code, req.keyed):
                await asyncio.sleep(self.retry.delay(attempt, retry_after(response)))
                attempt += 1
                continue
            raise error_from(response)


class SyncTransport(_Base):
    """Blocking HTTP with auth and retries. Owns its `httpx.Client` unless given one."""

    def __init__(
        self,
        base_url: str,
        token: str | None,
        *,
        retry: RetryPolicy | None = None,
        timeout: float = 30.0,
        client: httpx.Client | None = None,
    ) -> None:
        super().__init__(base_url, token, retry)
        self._owned = client is None
        self.client = client or httpx.Client(timeout=timeout)

    def close(self) -> None:
        if self._owned:
            self.client.close()

    def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, str] | None = None,
        headers: Mapping[str, str | None] | None = None,
        json: JsonValue | None = None,
        form: JsonValue | None = None,
        text: str | None = None,
        idempotency_key: str | None = None,
    ) -> httpx.Response:
        req = self.prepare(
            method,
            path,
            params=params,
            headers=headers,
            json=json,
            form=form,
            text=text,
            idempotency_key=idempotency_key,
        )
        attempt = 0
        while True:
            try:
                response = self.client.send(req.build(self.client))
            except httpx.TransportError as e:
                if attempt >= self.retry.max_retries or not should_retry(method, None, req.keyed):
                    raise ConnectionLost(f"{method} {path}: {e}") from e
                time.sleep(self.retry.delay(attempt, None))
                attempt += 1
                continue
            if response.status_code < 400:
                return response
            if attempt < self.retry.max_retries and should_retry(method, response.status_code, req.keyed):
                time.sleep(self.retry.delay(attempt, retry_after(response)))
                attempt += 1
                continue
            raise error_from(response)
