"""Deterministic, privacy-conscious thread identifiers."""

from __future__ import annotations

import hashlib
import json
import math
import re
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any


THREAD_NAMESPACE = uuid.UUID("45da81c9-ef4d-4fa9-9b79-d73d42b47b81")
_WORKFLOW_TYPE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,63}$")
_SENSITIVE_PARTS = {
    "access_key",
    "api_key",
    "cookie",
    "credential",
    "password",
    "private_key",
    "secret",
    "session_token",
    "token",
}
_SENSITIVE_SEGMENTS = {"cookie", "credential", "password", "secret", "token"}
_SENSITIVE_COMPACT_PARTS = {
    value.replace("_", "") for value in _SENSITIVE_PARTS
}


@dataclass(frozen=True, slots=True)
class ThreadKey:
    """Stable IDs used for LangGraph threads and ingress deduplication."""

    workflow_type: str
    thread_id: str
    source_key: str
    identity_hash: str


def _assert_public_key(name: str) -> None:
    lowered = name.lower()
    segments = set(re.split(r"[^a-z0-9]+", lowered))
    compacted = re.sub(r"[^a-z0-9]+", "", lowered)
    if (
        lowered in _SENSITIVE_PARTS
        or segments.intersection(_SENSITIVE_SEGMENTS)
        or compacted in _SENSITIVE_COMPACT_PARTS
        or any(compacted.endswith(part) for part in _SENSITIVE_COMPACT_PARTS)
    ):
        raise ValueError(f"sensitive identity field is forbidden: {name}")


def _normalize(value: Any, *, field_name: str = "identity") -> Any:
    if value is None:
        raise ValueError(f"thread identity field {field_name!r} cannot be null")
    if isinstance(value, Enum):
        return _normalize(value.value, field_name=field_name)
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError(
                f"thread identity datetime {field_name!r} must be timezone-aware"
            )
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str):
        normalized = value.strip()
        if not normalized:
            raise ValueError(f"thread identity field {field_name!r} cannot be blank")
        return normalized
    if isinstance(value, bool | int):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError(f"thread identity field {field_name!r} is not finite")
        return value
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for raw_key in sorted(value, key=lambda item: str(item)):
            key = str(raw_key)
            _assert_public_key(key)
            result[key] = _normalize(value[raw_key], field_name=f"{field_name}.{key}")
        return result
    if isinstance(value, Sequence) and not isinstance(value, (bytes, bytearray)):
        return [
            _normalize(item, field_name=f"{field_name}[{index}]")
            for index, item in enumerate(value)
        ]
    raise TypeError(
        f"unsupported thread identity value for {field_name!r}: {type(value).__name__}"
    )


def make_thread_key(workflow_type: str, identity: Mapping[str, Any]) -> ThreadKey:
    """Build a stable UUID thread ID and opaque source key.

    Raw identity values do not appear in either returned identifier.  Callers
    should persist the non-secret business identity separately in frozen state.
    """

    normalized_workflow = workflow_type.strip().lower()
    if not _WORKFLOW_TYPE.fullmatch(normalized_workflow):
        raise ValueError("workflow_type must contain only lowercase letters, digits, ._- ")
    if not identity:
        raise ValueError("thread identity cannot be empty")
    normalized_identity = _normalize(identity)
    canonical = json.dumps(
        {
            "version": 1,
            "workflow_type": normalized_workflow,
            "identity": normalized_identity,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    identity_hash = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    thread_id = str(uuid.uuid5(THREAD_NAMESPACE, canonical))
    return ThreadKey(
        workflow_type=normalized_workflow,
        thread_id=thread_id,
        source_key=f"{normalized_workflow}:sha256:{identity_hash}",
        identity_hash=identity_hash,
    )
