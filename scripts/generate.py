"""Generate the typed low-level client from the Cortadis contract.

    uv run python scripts/generate.py [--openapi PATH] [--socket PATH] [--out DIR] [--check]

Reads ``schemas/openapi.json`` and ``schemas/socket.schema.json`` (OpenAPI 3.1 and JSON
Schema 2020-12, both generated from the Rust types) and writes three modules:

- ``models.py``: a pydantic v2 model per REST schema, a ``NewType`` per ID kind, an open
  ``Enum`` per string enum, and a ``Literal``-tagged discriminated union per ``oneOf``
  with a ``discriminator``.
- ``frames.py``: the same for socket frames, reusing ``models.py`` for shared schemas.
- ``operations.py``: one typed method per ``operationId``, async and sync.

Forward compatibility: every enum has an ``UNKNOWN`` member and every discriminated union
an ``...Unknown`` variant, so values from a newer server decode instead of failing.

Standard library only, so it runs anywhere ``uv run`` does. ``--check`` fails if the
checked-in output differs from what the schemas give (the staleness test).
"""

from __future__ import annotations

import argparse
import json
import keyword
import re
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
PACKAGE = HERE.parent / "src" / "cortadis" / "_generated"
REPO = HERE.parent  # the pinned contract is in ./schemas (SCHEMAS_VERSION, scripts/sync-schemas)

Schema = dict[str, Any]

# Field names that would shadow pydantic's BaseModel attributes.
RESERVED = {"json", "dict", "copy", "schema", "validate", "construct", "fields", "model_config"}

# IDs the contract types as plain strings (no pattern yet). The SDK still gives each its
# own NewType so one kind cannot be passed where another belongs.
EXTRA_IDS = {
    "LetterId": "A letter's ID.",
    "FileId": "A file's ID.",
    "MachineId": "A machine's ID.",
    "SessionId": "A session's ID.",
    "TaskId": "A task's ID.",
    "GrantId": "A connected app's grant ID.",
    "MailApprovalId": "A held letter's approval ID.",
    "ConsentId": "An OAuth consent request's ID.",
}
FIELD_IDS = {
    "StoredLetter.id": "LetterId",
    "LetterSent.id": "LetterId",
    "LetterCursor.before_id": "LetterId",
    "FileResource.id": "FileId",
    "UploadStarted.id": "FileId",
    "MachineView.id": "MachineId",
    "OrgView.id": "OrgId",
    "OrgDetail.id": "OrgId",
    "SessionView.id": "SessionId",
    "TaskView.id": "TaskId",
    "TaskStarted.id": "TaskId",
    "GrantView.id": "GrantId",
    "MailApproval.id": "MailApprovalId",
    "Consent.id": "ConsentId",
}
PATH_IDS = {
    ("/v1/agents/{id}/letters/", "letter_id"): "LetterId",
    ("/v1/files/", "id"): "FileId",
    ("/v1/machines/", "id"): "MachineId",
    ("/v1/orgs/", "id"): "OrgId",
    ("/v1/sessions/", "id"): "SessionId",
    ("/v1/tasks/", "id"): "TaskId",
    ("/v1/connections/", "grant"): "GrantId",
    ("/v1/mail/approvals/", "id"): "MailApprovalId",
    ("/v1/oauth/requests/", "id"): "ConsentId",
}
QUERY_IDS = {("/v1/agents/{id}/letters", "before_id"): "LetterId"}

ID_PATTERN = re.compile(r"^\^\(?[a-z|]+\)?_")


def pascal(name: str) -> str:
    parts = re.split(r"[^0-9A-Za-z]+", name)
    out = "".join(p[:1].upper() + p[1:] for p in parts if p)
    if not out or out[0].isdigit():
        out = "V" + out
    return out


def snake(name: str) -> str:
    s = re.sub(r"[^0-9A-Za-z]+", "_", name)
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", s)
    s = s.strip("_").lower()
    if not s or s[0].isdigit():
        s = "v_" + s
    if keyword.iskeyword(s) or s in RESERVED:
        s += "_"
    return s


def member_name(value: str) -> str:
    s = re.sub(r"[^0-9A-Za-z]+", "_", value).strip("_").upper()
    if not s or s[0].isdigit():
        s = "V_" + s
    if s == "UNKNOWN":
        s = "UNKNOWN_"
    return s


def doc(text: str | None, indent: str) -> list[str]:
    if not text:
        return []
    text = text.strip().replace("\\", "\\\\").replace('"""', '\\"\\"\\"')
    if text.endswith('"'):
        text += " "
    lines = text.splitlines()
    if len(lines) == 1:
        return [f'{indent}"""{lines[0]}"""']
    return [f'{indent}"""{lines[0]}', *[f"{indent}{ln}".rstrip() for ln in lines[1:]], f'{indent}"""']


def types_of(schema: Schema) -> list[str]:
    t = schema.get("type")
    if t is None:
        return []
    return list(t) if isinstance(t, list) else [t]


@dataclass
class Prop:
    schema: Schema
    required: bool


@dataclass
class Alt:
    """One concrete object shape: what a schema means once `$ref` siblings, `allOf` and
    a base's shared properties are merged in."""

    props: dict[str, Prop] = field(default_factory=dict)
    description: str | None = None
    closed: bool = False

    def merged(self, other: Alt) -> Alt:
        props = dict(self.props)
        for k, p in other.props.items():
            if k in props:
                props[k] = Prop(p.schema, p.required or props[k].required)
            else:
                props[k] = p
        return Alt(props, other.description or self.description, self.closed or other.closed)

    def const(self, key: str) -> str | None:
        p = self.props.get(key)
        if p is None:
            return None
        c = p.schema.get("const")
        return c if isinstance(c, str) else None


class Module:
    """Emits one Python module of models from a set of named JSON Schemas."""

    def __init__(self, schemas: dict[str, Schema], ref_prefix: str, imported: set[str]) -> None:
        self.schemas = schemas
        self.ref_prefix = ref_prefix
        self.imported = imported  # names taken from models.py instead of generated here
        self.newtypes: list[str] = []
        self.enums: list[str] = []
        self.classes: list[str] = []
        self.aliases: dict[str, tuple[str, set[str]]] = {}  # name -> (code, alias deps)
        self.emitted: set[str] = set()
        self.shadowed: dict[str, str] = {}  # variant component -> the union that replaced it
        self.used_imports: set[str] = set()
        self.alias_names: set[str] = set()
        self._plan_shadows()

    # ---- references ----------------------------------------------------------------

    def ref_name(self, ref: str) -> str:
        if not ref.startswith(self.ref_prefix):
            raise ValueError(f"unsupported $ref {ref}")
        return ref[len(self.ref_prefix) :]

    def resolve(self, schema: Schema) -> Schema:
        while "$ref" in schema and len(schema) == 1:
            schema = self.schemas[self.ref_name(schema["$ref"])]
        return schema

    # ---- classification ------------------------------------------------------------

    def is_id(self, name: str, schema: Schema) -> bool:
        if types_of(schema) != ["string"] or "pattern" not in schema:
            return False
        return bool(ID_PATTERN.match(schema["pattern"])) and (name.endswith("Id") or name == "Principal")

    def is_enum(self, schema: Schema) -> bool:
        return "enum" in schema and all(isinstance(v, str) for v in schema["enum"])

    def is_pure_union(self, schema: Schema) -> bool:
        variants = schema.get("oneOf") or schema.get("anyOf")
        return (
            variants is not None
            and all("$ref" in v and len(v) == 1 for v in variants)
            and "properties" not in schema
            and "$ref" not in schema
        )

    def is_object_like(self, schema: Schema) -> bool:
        return bool(
            "properties" in schema
            or "allOf" in schema
            or ("$ref" in schema and len(schema) > 1 and ("properties" in schema or "oneOf" in schema))
            or ("oneOf" in schema and "properties" in schema)
        )

    # ---- expansion -----------------------------------------------------------------

    def expand(self, schema: Schema) -> tuple[list[Alt], str | None]:
        """The object shapes a schema can take, and the property that tells them apart."""
        own = Alt(
            {k: Prop(v, k in schema.get("required", [])) for k, v in schema.get("properties", {}).items()},
            schema.get("description"),
            schema.get("additionalProperties") is False,
        )
        alts = [Alt()]
        disc: str | None = None
        if "$ref" in schema:
            target = self.schemas[self.ref_name(schema["$ref"])]
            sub, disc = self.expand(target)
            alts = sub
        for part in schema.get("allOf", []):
            sub, d = self.expand(self.resolve(part) if "$ref" in part and len(part) == 1 else part)
            disc = disc or d
            alts = [a.merged(b) for a in alts for b in sub]
        variants = schema.get("oneOf") or schema.get("anyOf")
        if variants and ("properties" in schema or "$ref" in schema):
            expanded: list[Alt] = []
            for v in variants:
                target = self.resolve(v)
                sub, _ = self.expand(target)
                expanded.extend(sub)
            alts = [a.merged(b) for a in alts for b in expanded]
            disc = (schema.get("discriminator") or {}).get("propertyName") or disc
        alts = [a.merged(own) for a in alts]
        if len(alts) > 1:
            disc = self.find_disc(alts, disc)
        return alts, disc

    def find_disc(self, alts: list[Alt], hint: str | None) -> str:
        candidates = ([hint] if hint else []) + sorted({k for a in alts for k in a.props})
        for key in candidates:
            values = [a.const(key) for a in alts]
            if all(values) and len(set(values)) == len(values):
                return key
        raise ValueError("union without a discriminating const property")

    def _plan_shadows(self) -> None:
        """A union with shared properties (`oneOf` beside `properties`) replaces each
        variant component with a merged class of the same tag. Those components must not
        be used anywhere else."""
        for name, schema in self.schemas.items():
            if name in self.imported:
                continue
            if "oneOf" in schema and "properties" in schema and "$ref" not in schema:
                for v in schema["oneOf"]:
                    if "$ref" in v:
                        self.shadowed[self.ref_name(v["$ref"])] = name
        text = json.dumps(self.schemas)
        for variant, union in self.shadowed.items():
            uses = text.count(f'"$ref": "{self.ref_prefix}{variant}"')
            if uses != 1:
                raise ValueError(f"{variant} is a variant of {union} but is also used elsewhere")

    # ---- emission ------------------------------------------------------------------

    def emit_all(self) -> None:
        for name in self.schemas:
            if name in self.imported or name in self.shadowed:
                continue
            self.emit(name, self.schemas[name])

    def emit(self, name: str, schema: Schema) -> None:
        if name in self.emitted:
            return
        self.emitted.add(name)
        if self.is_id(name, schema):
            pattern = schema["pattern"]
            described = schema.get("description") or f"A `{pattern}` ID."
            self.newtypes.append("\n".join([f'{name} = NewType("{name}", str)', *doc(described, "")]))
            return
        if self.is_enum(schema):
            self.emit_enum(name, schema)
            return
        if self.is_pure_union(schema):
            self.emit_union_of_refs(name, schema)
            return
        if self.is_object_like(schema):
            alts, disc = self.expand(schema)
            if disc is None:
                self.emit_class(name, alts[0], schema.get("description"))
            else:
                self.emit_union(name, alts, disc, schema.get("description"), self.base_keys(schema))
            return
        if types_of(schema) == ["object"] and "additionalProperties" not in schema:
            # An object with no fields: a class, so new fields can be added later.
            self.emit_class(name, Alt(description=schema.get("description")), None)
            return
        deps: set[str] = set()
        code = self.type_of(schema, name, deps)
        self.add_alias(name, code, deps, schema.get("description"))

    def add_alias(self, name: str, code: str, deps: set[str], description: str | None) -> None:
        self.alias_names.add(name)
        lines = [f"{name}: TypeAlias = {code}", *doc(description, "")]
        self.aliases[name] = ("\n".join(lines), deps)

    def emit_enum(self, name: str, schema: Schema) -> None:
        lines = [f"class {name}(OpenEnum):"]
        lines += doc(schema.get("description"), "    ")
        for value in schema["enum"]:
            lines.append(f"    {member_name(value)} = {value!r}")
        lines.append('    UNKNOWN = "__unknown__"')
        lines.append('    """A value this SDK does not know yet, from a newer server."""')
        self.enums.append("\n".join(lines))

    def emit_union_of_refs(self, name: str, schema: Schema) -> None:
        refs = [self.ref_name(v["$ref"]) for v in schema.get("oneOf") or schema["anyOf"]]
        for r in refs:
            self.need(r)
        disc = (schema.get("discriminator") or {}).get("propertyName")
        if disc is None:
            # Not tagged: pydantic tries each in turn.
            self.add_alias(name, " | ".join(refs), {r for r in refs if self.is_alias(r)}, schema.get("description"))
            return
        mapping: dict[str, str] = {}
        for value, ref in (schema.get("discriminator", {}).get("mapping") or {}).items():
            mapping[self.ref_name(ref)] = value
        tags: list[tuple[str, str]] = []
        for r in refs:
            tag = mapping.get(r) or self.const_of(r, disc)
            if tag is None:
                raise ValueError(f"{name}: no tag for {r}")
            tags.append((r, tag))
        base = self.common_props([self.expand(self.schemas[r])[0][0] for r in refs if not self.is_union_name(r)], disc)
        self.emit_unknown(name, base, disc)
        self.emit_tagged_alias(name, tags, disc, schema.get("description"))

    def is_union_name(self, name: str) -> bool:
        schema = self.schemas.get(name, {})
        return self.is_pure_union(schema) or (self.is_object_like(schema) and self.expand(schema)[1] is not None)

    def is_alias(self, name: str) -> bool:
        if name in self.imported:
            return False
        if name not in self.schemas:
            return name in self.alias_names
        schema = self.schemas[name]
        if self.is_id(name, schema) or self.is_enum(schema):
            return False
        if self.is_object_like(schema):
            return self.expand(schema)[1] is not None
        return not (types_of(schema) == ["object"] and "additionalProperties" not in schema)

    def const_of(self, name: str, key: str) -> str | None:
        alts, _ = self.expand(self.schemas[name])
        values = {a.const(key) for a in alts}
        if len(values) == 1:
            return values.pop()
        return None

    def common_props(self, alts: list[Alt], disc: str) -> Alt:
        if not alts:
            return Alt()
        keys = [
            k for k in alts[0].props if k != disc and all(k in a.props and a.props[k] == alts[0].props[k] for a in alts)
        ]
        return Alt({k: alts[0].props[k] for k in keys})

    def emit_unknown(self, name: str, base: Alt, disc: str) -> None:
        props = dict(base.props)
        props[disc] = Prop({"type": "string"}, True)
        self.emit_class(
            f"{name}Unknown",
            Alt(props),
            f"A `{name}` variant this SDK does not know yet, from a newer server. Every field it "
            f"sent is kept in `model_extra`.",
            unknown=True,
        )

    def emit_tagged_alias(self, name: str, tags: list[tuple[str, str]], disc: str, description: str | None) -> None:
        members = [f'Annotated[{r}, Tag("{t}")]' for r, t in tags]
        members.append(f"Annotated[{name}Unknown, Tag(UNKNOWN_TAG)]")
        known = ", ".join(repr(t) for _, t in tags)
        code = (
            "Annotated[\n    "
            + "\n    | ".join(members)
            + f",\n    Discriminator(discriminate({disc!r}, frozenset({{{known}}}))),\n]"
        )
        self.add_alias(name, code, {r for r, _ in tags if self.is_alias(r)}, description)

    def base_keys(self, schema: Schema) -> set[str]:
        """The properties a union declares beside its `oneOf`, shared by every variant
        (a variant's own fields are not)."""
        keys = set(schema.get("properties", {}))
        if "$ref" in schema:
            keys |= self.base_keys(self.schemas[self.ref_name(schema["$ref"])])
        return keys

    def emit_union(self, name: str, alts: list[Alt], disc: str, description: str | None, base: set[str]) -> None:
        tags: list[tuple[str, str]] = []
        for alt in alts:
            tag = alt.const(disc)
            assert tag is not None
            cls = name + pascal(tag)
            self.emitted.add(cls)
            self.emit_class(cls, alt, alt.description)
            tags.append((cls, tag))
        common = self.common_props(alts, disc)
        self.emit_unknown(name, Alt({k: p for k, p in common.props.items() if k in base}), disc)
        self.emit_tagged_alias(name, tags, disc, description)

    def need(self, name: str) -> None:
        if name in self.imported:
            self.used_imports.add(name)
        elif name not in self.emitted and name not in self.shadowed:
            self.emit(name, self.schemas[name])

    def emit_class(self, name: str, alt: Alt, description: str | None, unknown: bool = False) -> None:
        base = "UnknownModel" if unknown else "Model"
        lines = [f"class {name}({base}):"]
        lines += doc(description, "    ")
        consts: list[str] = []
        body: list[str] = []
        ordered = sorted(alt.props.items(), key=lambda kv: (not kv[1].required, 0))
        for key, prop in ordered:
            schema = prop.schema if isinstance(prop.schema, dict) else {}
            attr = snake(key) if not key.isidentifier() or keyword.iskeyword(key) or key in RESERVED else key
            if attr != key and not (keyword.iskeyword(key) or key in RESERVED):
                attr = snake(key)
            if keyword.iskeyword(attr) or attr in RESERVED:
                attr += "_"
            deps: set[str] = set()
            const = schema.get("const")
            if isinstance(const, str) and not unknown:
                annotation = f"Literal[{const!r}]"
                default: str | None = repr(const)
                consts.append(attr)
            elif f"{name}.{key}" in FIELD_IDS and not unknown:
                annotation = FIELD_IDS[f"{name}.{key}"]
                self.used_imports.add(annotation)
                default = None
                if "null" in types_of(schema):
                    annotation += " | None"
                if not prop.required:
                    annotation += "" if annotation.endswith("None") else " | None"
                    default = "None"
            else:
                annotation = self.type_of(schema, name + pascal(key), deps)
                default = None
                nullable = "null" in types_of(schema) or self.is_nullable(schema)
                if "default" in schema and schema["default"] is not None:
                    d = schema["default"]
                    if isinstance(d, (list, dict)):
                        default = f"Field(default_factory=lambda: {d!r})"
                    elif isinstance(d, str) and self.is_enum(self.resolve(schema)):
                        enum_name = self.ref_name(schema["$ref"]) if "$ref" in schema else annotation
                        default = f"{enum_name}.{member_name(d)}"
                    else:
                        default = repr(d)
                elif not prop.required:
                    if not nullable:
                        annotation = f"{annotation} | None"
                    default = "None"
            if attr != key:
                default = f"Field({'default=' + default + ', ' if default and not default.startswith('Field(') else ''}alias={key!r})"
            line = f"    {attr}: {annotation}"
            if default is not None:
                line += f" = {default}"
            body.append(line)
            body += doc(schema.get("description"), "    ")
        if consts:
            body.insert(0, f"    __consts__: ClassVar[tuple[str, ...]] = ({', '.join(repr(c) for c in consts)},)")
        if not body:
            body = ["    pass"] if not description else []
        lines += body
        self.classes.append("\n".join(lines))

    def is_nullable(self, schema: Schema) -> bool:
        variants = schema.get("anyOf") or schema.get("oneOf") or []
        return any(v.get("type") == "null" for v in variants)

    def type_of(self, schema: Schema, context: str, deps: set[str]) -> str:
        """The Python type of an inline schema. Inline enums and objects become named
        classes `context`."""
        if schema is True or schema == {}:
            self.used_imports.add("JsonValue")
            return "JsonValue"
        if "$ref" in schema and len(schema) <= 2 and "properties" not in schema:
            name = self.ref_name(schema["$ref"])
            if name in self.shadowed:
                raise ValueError(f"{name} is shadowed but referenced from {context}")
            self.need(name)
            if self.is_alias(name):
                deps.add(name)
            return name
        variants = schema.get("anyOf") or schema.get("oneOf")
        if variants and "properties" not in schema and "discriminator" not in schema:
            strings = [v for v in variants if v.get("type") != "null"]
            if all(types_of(v) == ["string"] and "$ref" not in v for v in strings) and any(
                not self.is_enum(v) for v in strings
            ):
                # Known values or any other string (`AgentScope`: a tool name or
                # `room:<id>`): a plain `str`, so an open enum cannot swallow the rest.
                return "str" + (" | None" if len(strings) < len(variants) else "")
            parts: list[str] = []
            for i, v in enumerate(variants):
                if v.get("type") == "null":
                    parts.append("None")
                else:
                    parts.append(self.type_of(v, f"{context}{i}" if len(variants) > 2 else context, deps))
            return " | ".join(dict.fromkeys(parts))
        if self.is_object_like(schema) or "discriminator" in schema:
            self.emit(context, schema)
            if self.is_alias(context) if context in self.schemas else context in self.alias_names:
                deps.add(context)
            return context
        if self.is_enum(schema):
            values = [v for v in schema["enum"] if v is not None]
            if context not in self.emitted:
                self.emitted.add(context)
                self.emit_enum(context, {**schema, "enum": values})
            return context + (" | None" if None in schema["enum"] else "")
        if "const" in schema and isinstance(schema["const"], str):
            return f"Literal[{schema['const']!r}]"
        ts = types_of(schema) or (["array"] if "items" in schema else [])
        parts = []
        for t in ts:
            if t == "null":
                parts.append("None")
            elif t == "string":
                fmt = schema.get("format")
                parts.append({"date-time": "datetime", "date": "date"}.get(fmt or "", "str"))
            elif t == "integer":
                parts.append("int")
            elif t == "number":
                parts.append("float")
            elif t == "boolean":
                parts.append("bool")
            elif t == "array":
                items = schema.get("items", {})
                parts.append(f"list[{self.type_of(items, context + 'Item', deps)}]")
            elif t == "object":
                extra = schema.get("additionalProperties")
                if isinstance(extra, dict):
                    parts.append(f"dict[str, {self.type_of(extra, context + 'Value', deps)}]")
                else:
                    self.used_imports.add("JsonValue")
                    parts.append("dict[str, JsonValue]")
            else:
                raise ValueError(f"{context}: unsupported type {t}")
        if not parts:
            raise ValueError(f"{context}: untyped schema {json.dumps(schema)[:200]}")
        return " | ".join(parts)

    # ---- output --------------------------------------------------------------------

    def sorted_aliases(self) -> list[str]:
        out: list[str] = []
        seen: set[str] = set()

        def visit(n: str, stack: tuple[str, ...]) -> None:
            if n in seen or n not in self.aliases:
                return
            if n in stack:
                raise ValueError(f"alias cycle: {' -> '.join((*stack, n))}")
            for d in sorted(self.aliases[n][1]):
                visit(d, (*stack, n))
            seen.add(n)
            out.append(self.aliases[n][0])

        for n in self.aliases:
            visit(n, ())
        return out

    def render(self, header: str, extra_imports: list[str]) -> str:
        parts = [
            header,
            "from __future__ import annotations",
            "",
            "from datetime import date, datetime",
            "from typing import Annotated, ClassVar, Literal, NewType",
            "",
            "from pydantic import Discriminator, Field, JsonValue, Tag",
            "from typing_extensions import TypeAlias",
            "",
            "from .._runtime import UNKNOWN_TAG, Model, OpenEnum, UnknownModel, discriminate",
            *extra_imports,
            "",
            "# ---- IDs --------------------------------------------------------------------------",
            "",
            *[n + "\n" for n in self.newtypes],
            "# ---- Enums ------------------------------------------------------------------------",
            "",
            *[e + "\n\n" for e in self.enums],
            "# ---- Models -----------------------------------------------------------------------",
            "",
            *[c + "\n\n" for c in self.classes],
            "# ---- Unions and aliases -------------------------------------------------------------",
            "",
            *[a + "\n" for a in self.sorted_aliases()],
            "",
            "for _model in list(globals().values()):",
            "    if isinstance(_model, type) and issubclass(_model, Model) and _model is not Model:",
            "        _model.model_rebuild()",
            "",
        ]
        return "\n".join(parts)


# ---- operations ------------------------------------------------------------------------


@dataclass
class Param:
    name: str
    wire: str
    where: str
    annotation: str
    required: bool
    description: str | None


def operations(spec: Schema, models: Module) -> str:
    adapters: dict[str, str] = {}
    async_methods: list[str] = []
    sync_methods: list[str] = []
    used: set[str] = set()

    def adapter(type_name: str) -> str:
        key = "_A_" + re.sub(r"[^0-9A-Za-z]+", "_", type_name)
        adapters[key] = type_name
        return key

    def typ(schema: Schema, ctx: str) -> str:
        deps: set[str] = set()
        t = models.type_of(schema, ctx, deps)
        for n in re.findall(r"[A-Z][A-Za-z0-9]*", t):
            if n not in {"None", "JsonValue"} and (n in models.emitted or n in models.schemas):
                used.add(n)
        if "JsonValue" in t:
            used.add("JsonValue")
        return t

    for route, item in spec["paths"].items():
        for method, op in item.items():
            if method not in {"get", "post", "put", "patch", "delete"}:
                continue
            op_id = op.get("operationId") or f"{method}_{route}"
            name = snake(op_id)
            params: list[Param] = []
            for p in [*item.get("parameters", []), *op.get("parameters", [])]:
                pname = "idempotency_key" if p["name"] == "Idempotency-Key" else snake(p["name"])
                override = next(
                    (
                        t
                        for (prefix, n), t in PATH_IDS.items()
                        if p["in"] == "path" and n == p["name"] and route.startswith(prefix)
                    ),
                    None,
                ) or QUERY_IDS.get((route, p["name"]) if p["in"] == "query" else ("", ""))
                if override is not None:
                    used.add(override)
                    params.append(
                        Param(pname, p["name"], p["in"], override, p.get("required", False), p.get("description"))
                    )
                    continue
                params.append(
                    Param(
                        pname,
                        p["name"],
                        p["in"],
                        typ(p.get("schema", {"type": "string"}), pascal(op_id) + pascal(p["name"])),
                        p.get("required", False),
                        p.get("description"),
                    )
                )
            body = op.get("requestBody")
            body_kind: str | None = None
            body_type: str | None = None
            if body:
                content = body.get("content", {})
                for kind in ("application/json", "application/x-www-form-urlencoded", "text/plain"):
                    if kind in content:
                        body_kind = kind
                        body_type = typ(content[kind].get("schema", {}), pascal(op_id) + "Body")
                        break
            ok = sorted(c for c in op.get("responses", {}) if c[0] in "23")
            ret = "None"
            for code in ok:
                content = op["responses"][code].get("content") or {}
                if "application/json" in content:
                    ret = typ(content["application/json"]["schema"], pascal(op_id) + "Response")
                    break
            path_params = [p for p in params if p.where == "path"]
            other = [p for p in params if p.where != "path"]
            sig = ["self"] + [f"{p.name}: {p.annotation}" for p in path_params]
            if body_type is not None and body.get("required", False):
                sig.append(f"body: {body_type}")
            kw: list[str] = []
            if body_type is not None and not body.get("required", False):
                kw.append(f"body: {body_type} | None = None")
            for p in other:
                kw.append(f"{p.name}: {p.annotation}" if p.required else f"{p.name}: {p.annotation} | None = None")
            if kw:
                sig += ["*", *kw]
            fpath = re.sub(r"\{([^}]+)\}", lambda m: "{_path(" + snake(m.group(1)) + ")}", route)
            call = [f'"{method.upper()}"', f'f"{fpath}"' if "{" in fpath else f'"{fpath}"']
            q = [p for p in other if p.where == "query"]
            h = [p for p in other if p.where == "header"]
            if q:
                call.append("params=_query({" + ", ".join(f"{p.wire!r}: {p.name}" for p in q) + "})")
            if h:
                plain = [p for p in h if p.name != "idempotency_key"]
                if plain:
                    call.append("headers={" + ", ".join(f"{p.wire!r}: {p.name}" for p in plain) + "}")
                if any(p.name == "idempotency_key" for p in h):
                    call.append("idempotency_key=idempotency_key or _new_key()")
            if body_type is not None:
                a = adapter(body_type)
                dumped = f"{a}.dump_python(body, mode='json', by_alias=True, exclude_unset=True)"
                if not body.get("required", False):
                    dumped = f"None if body is None else {dumped}"
                arg = {"application/json": "json", "application/x-www-form-urlencoded": "form", "text/plain": "text"}[
                    body_kind or ""
                ]
                call.append(f"{arg}={dumped}")
            summary = op.get("summary") or op.get("description") or ""
            docs = [f"`{method.upper()} {route}`" + (f": {summary.strip()}" if summary else "")]
            for p in params:
                if p.description:
                    docs.append(f"{p.name}: {p.description.strip()}")
            docstring = doc("\n\n".join(docs), "        ")
            for is_async, out in ((True, async_methods), (False, sync_methods)):
                head = f"    {'async ' if is_async else ''}def {name}(" + ", ".join(sig) + f") -> {ret}:"
                lines = [head, *docstring]
                aw = "await " if is_async else ""
                if ret == "None":
                    lines.append(f"        {aw}self._http.request({', '.join(call)})")
                else:
                    a = adapter(ret)
                    lines.append(f"        response = {aw}self._http.request({', '.join(call)})")
                    lines.append(f"        return {a}.validate_json(response.content)")
                out.append("\n".join(lines))

    names = sorted(n for n in used if n in models.emitted or n in models.schemas)
    header = [
        '"""Generated by scripts/generate.py from schemas/openapi.json. Do not edit."""',
        "",
        "from __future__ import annotations",
        "",
        "from datetime import date, datetime",
        "",
        "from pydantic import JsonValue, TypeAdapter",
        "",
        "from .._http import AsyncTransport, SyncTransport",
        "from .._runtime import new_key as _new_key",
        "from .._runtime import path as _path",
        "from .._runtime import query as _query",
        "from .models import (",
        *[f"    {n}," for n in names if n != "JsonValue"],
        ")",
        "",
    ]
    adapter_lines = [f"{k}: TypeAdapter[{v}] = TypeAdapter({v})" for k, v in sorted(adapters.items())]
    body = [
        *adapter_lines,
        "",
        "",
        "class AsyncOperations:",
        '    """Every REST operation, one method each. Use it through `cortadis.Client`."""',
        "",
        "    def __init__(self, http: AsyncTransport) -> None:",
        "        self._http = http",
        "",
        "\n\n".join(async_methods),
        "",
        "",
        "class SyncOperations:",
        '    """Every REST operation, blocking. Use it through `cortadis.SyncClient`."""',
        "",
        "    def __init__(self, http: SyncTransport) -> None:",
        "        self._http = http",
        "",
        "\n\n".join(sync_methods),
        "",
    ]
    return "\n".join(header + body)


def normalized(schema: Any, prefix: str) -> Any:
    return json.loads(json.dumps(schema).replace(f'"{prefix}', '"#/REF/'))


def generate(openapi_path: Path, socket_path: Path | None) -> dict[str, str]:
    spec = json.loads(openapi_path.read_text())
    schemas = spec["components"]["schemas"]
    models = Module(schemas, "#/components/schemas/", set())
    models.emit_all()
    for name, described in EXTRA_IDS.items():
        if name in schemas:
            raise ValueError(f"{name} is in the contract now; drop it from EXTRA_IDS")
        models.emitted.add(name)
        models.newtypes.append(
            "\n".join(
                [
                    f'{name} = NewType("{name}", str)',
                    *doc(described + " Typed by the SDK: the contract has no pattern for it yet.", ""),
                ]
            )
        )
    ops = operations(spec, models)  # may add inline classes to models
    out = {
        "operations.py": ops,
    }
    out["models.py"] = models.render(
        '"""Generated by scripts/generate.py from schemas/openapi.json. Do not edit."""\n', []
    )
    if socket_path is not None:
        socket = json.loads(socket_path.read_text())
        defs = socket["$defs"]
        shared = {
            n
            for n, s in defs.items()
            if n in schemas and normalized(s, "#/$defs/") == normalized(schemas[n], "#/components/schemas/")
        }
        # Same name, different shape (the socket's ErrorCode): prefix it so both can be
        # imported side by side.
        clash = [n for n in defs if n in schemas and n not in shared]
        if clash:
            text = json.dumps(defs)
            for n in clash:
                text = text.replace(f'"#/$defs/{n}"', f'"#/$defs/Socket{n}"')
            defs = {("Socket" + k if k in clash else k): v for k, v in json.loads(text).items()}
        # A shared union's variants were merged into it in models.py; reuse those too.
        frames = Module(defs, "#/$defs/", shared | {v for v, u in models.shadowed.items() if u in shared})
        frames.emit_all()
        imports = sorted(frames.used_imports - {"JsonValue"})
        extra = ["from .models import (", *[f"    {n}," for n in imports], ")"] if imports else []
        out["frames.py"] = frames.render(
            '"""Generated by scripts/generate.py from schemas/socket.schema.json. Do not edit."""\n', extra
        )
    out["__init__.py"] = '"""Generated from the Cortadis contract. Do not edit."""\n'
    return out


def prune_imports(text: str) -> str:
    """Drop imported names the module does not use, so strict checkers stay quiet."""
    lines = text.split("\n")
    imports: list[tuple[int, int, str, list[str]]] = []
    i = 0
    while i < len(lines):
        m = re.match(r"^from (\S+) import (.*)$", lines[i])
        if m and m.group(1) != "__future__":
            if m.group(2).strip() == "(":
                j = i + 1
                names: list[str] = []
                while lines[j].strip() != ")":
                    names.append(lines[j].strip().rstrip(","))
                    j += 1
                imports.append((i, j, m.group(1), names))
                i = j + 1
                continue
            imports.append((i, i, m.group(1), [n.strip() for n in m.group(2).split(",")]))
        i += 1
    skip = {k for a, b, _, _ in imports for k in range(a, b + 1)}
    body = "\n".join(ln for k, ln in enumerate(lines) if k not in skip)
    body = re.sub(r'"""[\s\S]*?"""', "", body)
    body = re.sub(r'(?<![\w])"[^"\n]*"|(?<![\w])\'[^\'\n]*\'', "", body)
    out: list[str] = []
    replaced: dict[int, list[str]] = {}
    for a, b, module, names in imports:
        kept = [n for n in names if n and re.search(rf"\b{re.escape(n.split(' as ')[-1])}\b", body)]
        replaced[a] = [f"from {module} import {', '.join(kept)}"] if kept else []
        for k in range(a + 1, b + 1):
            replaced[k] = []
    for k, ln in enumerate(lines):
        out.extend(replaced.get(k, [ln]))
    return "\n".join(out)


def ruff_format(files: dict[str, Path]) -> None:
    paths = [str(p) for p in files.values()]
    subprocess.run([sys.executable, "-m", "ruff", "check", "--fix", "--quiet", "--select", "I", *paths], check=False)
    subprocess.run([sys.executable, "-m", "ruff", "format", "--quiet", *paths], check=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--openapi", type=Path, default=REPO / "schemas" / "openapi.json")
    ap.add_argument("--socket", type=Path, default=REPO / "schemas" / "socket.schema.json")
    ap.add_argument("--out", type=Path, default=PACKAGE)
    ap.add_argument("--check", action="store_true", help="fail if the output is stale")
    args = ap.parse_args()
    socket = args.socket if args.socket.exists() else None
    files = generate(args.openapi, socket)
    if args.check:
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            written = {n: Path(tmp) / n for n in files}
            for n, text in files.items():
                written[n].write_text(prune_imports(text))
            ruff_format(written)
            stale = [
                n for n in files if not (args.out / n).exists() or (args.out / n).read_text() != written[n].read_text()
            ]
        if stale:
            print(f"stale: {', '.join(stale)}; run `uv run python scripts/generate.py`", file=sys.stderr)
            return 1
        return 0
    args.out.mkdir(parents=True, exist_ok=True)
    written = {n: args.out / n for n in files}
    for n, text in files.items():
        written[n].write_text(prune_imports(text))
    ruff_format(written)
    print(f"wrote {', '.join(sorted(files))} to {args.out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
