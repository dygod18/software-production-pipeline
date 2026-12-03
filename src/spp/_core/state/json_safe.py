"""Normalization helpers for values that cross a workflow-state boundary."""

from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any


class StateSerializationError(ValueError):
    """A workflow value cannot be represented as portable JSON data."""


def to_json_safe(value: Any, *, path: str = "state") -> Any:
    """Return JSON-safe data, converting enums and temporal values explicitly.

    Workflow state is a long-lived wire contract.  Persisting Python enum class
    identities makes checkpoints depend on import paths, so enums are stored as
    their plain values instead.  Tuples are normalized to arrays; opaque Python
    objects and non-string mapping keys are rejected rather than pickled.
    """

    if isinstance(value, Enum):
        return to_json_safe(value.value, path=path)
    if value is None or isinstance(value, bool | int | str):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise StateSerializationError(f"non-finite number is forbidden at {path}")
        return value
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise StateSerializationError(
                f"datetime must include a timezone at {path}"
            )
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, child in value.items():
            if not isinstance(key, str):
                raise StateSerializationError(
                    f"mapping key must be a string at {path}: {key!r}"
                )
            result[key] = to_json_safe(child, path=f"{path}.{key}")
        return result
    if isinstance(value, list | tuple):
        return [
            to_json_safe(child, path=f"{path}[{index}]")
            for index, child in enumerate(value)
        ]
    raise StateSerializationError(
        f"unsupported workflow value at {path}: {type(value).__name__}"
    )


def replace_enum_values(value: Any) -> Any:
    """Recursively replace enums without reshaping LangGraph internal objects.

    The checkpoint serializer applies this to complete checkpoint envelopes and
    individual pending writes.  Containers keep their native shape because
    LangGraph itself uses tuples internally; user state has already passed the
    stricter :func:`to_json_safe` boundary on ingress.
    """

    if isinstance(value, Enum):
        return replace_enum_values(value.value)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise StateSerializationError("checkpoint datetime must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        return {
            replace_enum_values(key): replace_enum_values(child)
            for key, child in value.items()
        }
    if isinstance(value, list):
        return [replace_enum_values(child) for child in value]
    if isinstance(value, tuple):
        return tuple(replace_enum_values(child) for child in value)
    if isinstance(value, set):
        return {replace_enum_values(child) for child in value}
    if isinstance(value, frozenset):
        return frozenset(replace_enum_values(child) for child in value)
    return value
