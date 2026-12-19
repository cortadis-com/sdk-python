"""Support code for the generated models in ``cortadis._generated``.

Nothing here is public API. The generated modules import it so they stay small and so
behaviour shared by every model (forward compatible enums and unions, request
serialization) lives in one place.
"""

from __future__ import annotations

import enum
from collections.abc import Callable, Mapping
from datetime import date, datetime
from typing import ClassVar, cast

from pydantic import BaseModel, ConfigDict

UNKNOWN_TAG = "__unknown__"
"""The tag a discriminated union routes a variant it does not know to."""


class Model(BaseModel):
    """Base of every generated model.

    Unknown fields from a newer server are ignored, so adding a field never breaks an
    older SDK. Python keywords (``from``) get a trailing underscore (``from_``) and keep
    their wire name as an alias.
    """

    model_config = ConfigDict(
        populate_by_name=True,
        extra="ignore",
        use_attribute_docstrings=True,
    )

    __consts__: ClassVar[tuple[str, ...]] = ()

    def model_post_init(self, context: object, /) -> None:
        # Tags (`type`, `op`) have defaults so callers need not pass them, but they must
        # always be serialized, including under `exclude_unset`.
        for name in self.__consts__:
            self.__pydantic_fields_set__.add(name)


class UnknownModel(Model):
    """A union variant this SDK does not know yet. Every field the server sent is kept in
    ``model_extra``."""

    model_config = ConfigDict(extra="allow")


class OpenEnum(str, enum.Enum):
    """A string enum that decodes values it does not know to ``UNKNOWN`` instead of
    failing, so a newer server can add values."""

    @classmethod
    def _missing_(cls, value: object) -> OpenEnum | None:
        if isinstance(value, str):
            return cls.__members__.get("UNKNOWN")
        return None

    def __str__(self) -> str:
        return str(self.value)


def discriminate(field: str, known: frozenset[str]) -> Callable[[object], str]:
    """A pydantic callable discriminator: the variant's tag if this SDK knows it, else
    ``UNKNOWN_TAG``."""

    def pick(value: object) -> str:
        if isinstance(value, Mapping):
            tag: object = cast("Mapping[str, object]", value).get(field)
        else:
            tag = getattr(value, field, None)
        if isinstance(tag, enum.Enum):
            tag = tag.value
        if isinstance(tag, str) and tag in known:
            return tag
        return UNKNOWN_TAG

    return pick


QueryValue = str | int | float | bool | datetime | date | enum.Enum | None


def query(params: Mapping[str, QueryValue]) -> dict[str, str]:
    """Query parameters as strings, leaving out the ones not set."""
    out: dict[str, str] = {}
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            out[key] = "true" if value else "false"
        elif isinstance(value, enum.Enum):
            out[key] = str(value.value)
        elif isinstance(value, (datetime, date)):
            out[key] = value.isoformat()
        else:
            out[key] = str(value)
    return out


def path(value: str | int | enum.Enum) -> str:
    """One path segment, percent-encoded."""
    from urllib.parse import quote

    raw = value.value if isinstance(value, enum.Enum) else value
    return quote(str(raw), safe="")


def new_key() -> str:
    """A fresh idempotency key."""
    import uuid

    return uuid.uuid4().hex
