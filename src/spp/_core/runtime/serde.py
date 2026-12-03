"""Checkpoint serialization that keeps workflow values portable and safe."""

from __future__ import annotations

from typing import Any

from langgraph.checkpoint.serde.jsonplus import JsonPlusSerializer

from spp._core.state import replace_enum_values


class JsonSafeCheckpointSerializer:
    """Serialize checkpoints without persisting Python enum class identities.

    The underlying serializer runs with the strict built-in allowlist and with
    pickle fallback disabled.  Domain and core enums are first reduced to their
    JSON values, so restoring a checkpoint does not require importing the enum
    class that happened to produce a node update.
    """

    def __init__(self) -> None:
        self._delegate = JsonPlusSerializer(
            pickle_fallback=False,
            allowed_msgpack_modules=None,
        )

    def dumps_typed(self, obj: Any) -> tuple[str, bytes]:
        return self._delegate.dumps_typed(replace_enum_values(obj))

    def loads_typed(self, data: tuple[str, bytes]) -> Any:
        return self._delegate.loads_typed(data)
