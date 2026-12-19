"""Every model, enum and union in the contract, plus friendlier names for messages.

Messages are a union tagged on ``type``; match on the classes::

    match message:
        case TextMessage():
            ...
        case EventMessage() | BlockMessage() | ActionMessage():
            ...
        case UnknownMessage():
            ...  # a type from a newer server
"""

from ._generated.frames import *  # noqa: F403
from ._generated.models import *  # noqa: F403
from ._generated.models import (
    EnvelopeAction as ActionMessage,
)
from ._generated.models import (
    EnvelopeBlock as BlockMessage,
)
from ._generated.models import (
    EnvelopeEvent as EventMessage,
)
from ._generated.models import (
    EnvelopeText as TextMessage,
)
from ._generated.models import (
    EnvelopeUnknown as UnknownMessage,
)

__all__ = ["ActionMessage", "BlockMessage", "EventMessage", "TextMessage", "UnknownMessage"]
