"""Reducers used by shared LangGraph state channels."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, TypeVar


class StateConflictError(ValueError):
    """Raised when two state updates violate an immutable state contract."""


T = TypeVar("T")


def _record_identity(record: Mapping[str, Any]) -> str:
    for key in ("id", "evidence_id", "decision_id", "sha256", "uri"):
        value = record.get(key)
        if value:
            return f"{key}:{value}"
    raise StateConflictError(
        "append-only records need one of id, evidence_id, decision_id, sha256, or uri"
    )


def append_unique_records(
    current: Iterable[Mapping[str, Any]] | None,
    update: Iterable[Mapping[str, Any]] | None,
) -> list[dict[str, Any]]:
    """Append records while deduplicating identical identities.

    A repeated identity with different content is rejected instead of silently
    replacing audit evidence.
    """

    result: list[dict[str, Any]] = []
    positions: dict[str, int] = {}
    for collection in (current or (), update or ()):
        for source in collection:
            item = deepcopy(dict(source))
            identity = _record_identity(item)
            existing_position = positions.get(identity)
            if existing_position is None:
                positions[identity] = len(result)
                result.append(item)
                continue
            if result[existing_position] != item:
                raise StateConflictError(f"conflicting append-only record: {identity}")
    return result


def merge_immutable_map(
    current: Mapping[str, T] | None,
    update: Mapping[str, T] | None,
) -> dict[str, T]:
    """Merge immutable keyed objects, rejecting key reuse with new content."""

    result: dict[str, T] = deepcopy(dict(current or {}))
    for key, value in (update or {}).items():
        copied = deepcopy(value)
        if key in result and result[key] != copied:
            raise StateConflictError(f"immutable state key was redefined: {key}")
        result[key] = copied
    return result


_ACTION_TRANSITIONS = {
    "PREPARED": {"PREPARED", "RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"},
    "RUNNING": {"RUNNING", "SUCCEEDED", "FAILED", "UNKNOWN"},
    "UNKNOWN": {"UNKNOWN", "SUCCEEDED", "FAILED"},
    "SUCCEEDED": {"SUCCEEDED"},
    "FAILED": {"FAILED"},
}


def _text_status(value: Any) -> str:
    return str(getattr(value, "value", value))


def _receipt_timestamp(value: Any) -> datetime:
    text = str(value or "")
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise StateConflictError("action receipt updated_at must be ISO-8601") from exc
    if parsed.tzinfo is None:
        raise StateConflictError("action receipt updated_at must include a timezone")
    return parsed.astimezone(timezone.utc)


def merge_action_receipts(
    current: Mapping[str, Mapping[str, Any]] | None,
    update: Mapping[str, Mapping[str, Any]] | None,
) -> dict[str, dict[str, Any]]:
    """Merge action receipts while enforcing identity and status monotonicity."""

    result = deepcopy(dict(current or {}))
    for key, raw_receipt in (update or {}).items():
        receipt = deepcopy(dict(raw_receipt))
        if receipt.get("idempotency_key") != key:
            raise StateConflictError(
                f"receipt key {key!r} does not match its idempotency_key"
            )
        missing = [
            field
            for field in ("action_name", "request_hash", "status", "updated_at")
            if receipt.get(field) in (None, "")
        ]
        if missing:
            raise StateConflictError(
                f"action receipt {key!r} is missing: {', '.join(missing)}"
            )
        new_status = _text_status(receipt.get("status"))
        if new_status not in _ACTION_TRANSITIONS:
            raise StateConflictError(
                f"action receipt {key!r} has invalid status: {new_status}"
            )
        new_updated_at = _receipt_timestamp(receipt.get("updated_at"))
        previous = result.get(key)
        if previous is None:
            result[key] = receipt
            continue
        for immutable_field in ("idempotency_key", "action_name", "request_hash"):
            if previous.get(immutable_field) != receipt.get(immutable_field):
                raise StateConflictError(
                    f"action receipt changed {immutable_field}: {key}"
                )
        old_status = _text_status(previous.get("status"))
        if new_status not in _ACTION_TRANSITIONS.get(old_status, set()):
            raise StateConflictError(
                f"invalid action transition for {key}: {old_status} -> {new_status}"
            )
        if old_status in {"SUCCEEDED", "FAILED"} and previous != receipt:
            raise StateConflictError(f"terminal action receipt is immutable: {key}")
        if new_updated_at < _receipt_timestamp(previous.get("updated_at")):
            raise StateConflictError(f"action receipt moved backwards in time: {key}")
        previous_external_id = previous.get("external_id")
        next_external_id = receipt.get("external_id")
        if (
            previous_external_id
            and next_external_id
            and previous_external_id != next_external_id
        ):
            raise StateConflictError(f"action receipt changed external_id: {key}")
        if old_status == new_status:
            for field in ("response_ref", "error"):
                old_value = previous.get(field)
                new_value = receipt.get(field)
                if old_value and new_value and old_value != new_value:
                    raise StateConflictError(
                        f"action receipt changed {field} without a state transition: {key}"
                    )
        # Optional receipt details are append/enrichment fields.  A minimal
        # transition update must not erase the durable external identity or the
        # last evidence/error reference.
        for field in ("external_id", "response_ref", "error"):
            if not receipt.get(field) and previous.get(field):
                receipt[field] = deepcopy(previous[field])
        result[key] = receipt
    return result


def merge_latest_map(
    current: Mapping[str, T] | None,
    update: Mapping[str, T] | None,
) -> dict[str, T]:
    """Merge non-authoritative keyed results with last update winning."""

    result: dict[str, T] = deepcopy(dict(current or {}))
    result.update(deepcopy(dict(update or {})))
    return result
