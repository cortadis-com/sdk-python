"""Typed IDs, one per kind. Each is a ``NewType`` over ``str``, so a `RoomId` cannot be
passed where an `AgentId` belongs. Wrap a raw string to use it: ``RoomId("room_...")``."""

from ._generated.models import (
    AgentId,
    ArtifactId,
    ConsentId,
    FactId,
    FileId,
    GrantId,
    LetterId,
    MachineId,
    MailApprovalId,
    MessageId,
    OrgId,
    PersonId,
    Principal,
    RequestId,
    RoomId,
    SessionId,
    TaskId,
    TokenId,
)

__all__ = [
    "AgentId",
    "ArtifactId",
    "ConsentId",
    "FactId",
    "FileId",
    "GrantId",
    "LetterId",
    "MachineId",
    "MailApprovalId",
    "MessageId",
    "OrgId",
    "PersonId",
    "Principal",
    "RequestId",
    "RoomId",
    "SessionId",
    "TaskId",
    "TokenId",
]
