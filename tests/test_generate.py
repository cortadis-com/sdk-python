"""The generator, run on a small hand-made spec: IDs, open enums, tagged unions with
shared properties and an Unknown variant, `$ref` merging, and typed operations."""

from __future__ import annotations

import importlib
import shutil
import subprocess
import sys
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest
from pydantic import TypeAdapter

ROOT = Path(__file__).resolve().parent.parent
SAMPLE = ROOT / "tests" / "fixtures" / "sample"
PKG = "cortadis_sample"


@pytest.fixture(scope="module")
def generated(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[ModuleType, ModuleType, ModuleType, Path]]:
    tmp = tmp_path_factory.mktemp("gen")
    pkg = tmp / PKG
    (pkg / "_generated").mkdir(parents=True)
    for name in ("_runtime.py", "_http.py", "errors.py", "_version.py"):
        shutil.copy(ROOT / "src" / "cortadis" / name, pkg / name)
    (pkg / "__init__.py").write_text("")
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "scripts" / "generate.py"),
            "--openapi",
            str(SAMPLE / "openapi.json"),
            "--socket",
            str(SAMPLE / "socket.schema.json"),
            "--out",
            str(pkg / "_generated"),
        ],
        check=True,
    )
    sys.path.insert(0, str(tmp))
    try:
        models = importlib.import_module(f"{PKG}._generated.models")
        frames = importlib.import_module(f"{PKG}._generated.frames")
        ops = importlib.import_module(f"{PKG}._generated.operations")
        yield models, frames, ops, pkg / "_generated"
    finally:
        sys.path.remove(str(tmp))
        for mod in [m for m in sys.modules if m.startswith(PKG)]:
            del sys.modules[mod]


Gen = tuple[ModuleType, ModuleType, ModuleType, Path]


def test_ids_are_newtypes(generated: Gen) -> None:
    models, _, _, out = generated
    text = (out / "models.py").read_text()
    assert 'RoomId = NewType("RoomId", str)' in text
    assert 'Principal = NewType("Principal", str)' in text
    assert models.RoomId("room_x") == "room_x"


def test_enums_are_open(generated: Gen) -> None:
    models, _, _, _ = generated
    assert models.Trust("connected") is models.Trust.CONNECTED
    assert models.Trust("telepathic") is models.Trust.UNKNOWN


def test_union_variants_carry_the_shared_fields(generated: Gen) -> None:
    models, _, _, _ = generated
    adapter: TypeAdapter[Any] = TypeAdapter(models.Envelope)
    base = {"id": "msg_1", "room": "room_1", "from": "usr_1", "trust": "connected", "seq": 4}
    text = adapter.validate_python({**base, "type": "text", "body": {"text": "hi"}})
    assert isinstance(text, models.EnvelopeText)
    assert text.from_ == "usr_1"
    assert text.kind is None


def test_an_unknown_variant_decodes_and_keeps_its_fields(generated: Gen) -> None:
    models, _, _, _ = generated
    adapter: TypeAdapter[Any] = TypeAdapter(models.Envelope)
    base = {"id": "msg_1", "room": "room_1", "from": "usr_1", "trust": "untrusted"}
    unknown = adapter.validate_python({**base, "type": "hologram", "beam": [1, 2]})
    assert isinstance(unknown, models.EnvelopeUnknown)
    assert unknown.type == "hologram"
    assert unknown.trust is models.Trust.UNTRUSTED
    assert unknown.model_extra == {"beam": [1, 2]}


def test_tags_are_serialized_even_when_defaulted(generated: Gen) -> None:
    models, _, _, _ = generated
    draft = models.MessageDraftText(body=models.Text(text="hi"))
    adapter: TypeAdapter[Any] = TypeAdapter(models.MessageDraft)
    assert adapter.dump_python(draft, mode="json", by_alias=True, exclude_unset=True) == {
        "type": "text",
        "body": {"text": "hi"},
    }


def test_socket_frames_reuse_and_rename(generated: Gen) -> None:
    models, frames, _, out = generated
    text = (out / "frames.py").read_text()
    # Same shape as REST: imported. Same name, different shape: prefixed.
    assert "from .models import RoomId" in text
    assert "class SocketErrorCode(OpenEnum)" in text
    sub = frames.ClientFrameSubscribe(room=models.RoomId("room_1"))
    assert sub.model_dump(exclude_unset=True) == {"op": "subscribe", "room": "room_1"}
    adapter: TypeAdapter[Any] = TypeAdapter(frames.ServerFrame)
    assert isinstance(adapter.validate_python({"op": "pong"}), frames.ServerFramePong)
    assert isinstance(adapter.validate_python({"op": "presence"}), frames.ServerFrameUnknown)


def test_operations_are_typed(generated: Gen) -> None:
    _, _, _, out = generated
    text = (out / "operations.py").read_text()
    assert "async def read_messages(self, id: RoomId, *, after: int | None = None) -> MessageList:" in text
    assert (
        "def send_message(self, id: RoomId, body: MessageDraft, *, idempotency_key: str | None = None) -> Accepted:"
        in text
    )
    assert "async def delete_room(self, id: RoomId) -> None:" in text
    assert "idempotency_key=idempotency_key or _new_key()" in text


def test_checked_in_client_matches_the_contract() -> None:
    repo_schemas = ROOT.parent.parent / "schemas" / "openapi.json"
    if not repo_schemas.exists():
        pytest.skip("not in the monorepo")
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "generate.py"), "--check"], capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
