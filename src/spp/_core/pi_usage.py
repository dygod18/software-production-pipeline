"""Parse and aggregate non-secret Pi usage emitted by JSONL mode.

Pi reports usage on assistant ``message_end`` events.  ``turn_end`` repeats the
same response, so it is intentionally ignored here to prevent double counting.
The stored keys are neutral usage units; the Control Panel labels them as
tokens when rendering.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from typing import Any


_USAGE_FIELDS = {
    "input": "input",
    "output": "output",
    "cacheRead": "cache_read",
    "cacheWrite": "cache_write",
    "reasoning": "reasoning",
    "totalTokens": "total",
}
_NUMERIC_FIELDS = (
    "input",
    "output",
    "cache_read",
    "cache_write",
    "reasoning",
    "total",
)


def _count(value: Any) -> int:
    """Return a safe non-negative whole usage count."""

    if isinstance(value, bool):
        return 0
    try:
        number = int(value)
    except (TypeError, ValueError):
        return 0
    return max(0, number)


def pi_usage_from_jsonl(text: str) -> dict[str, int] | None:
    """Extract usage from unique successful assistant message completions."""

    totals = {field: 0 for field in _NUMERIC_FIELDS}
    turn_count = 0
    response_ids: set[str] = set()
    for line in text.splitlines():
        try:
            event = json.loads(line)
        except json.JSONDecodeError:
            continue
        if not isinstance(event, Mapping) or event.get("type") != "message_end":
            continue
        message = event.get("message")
        if not isinstance(message, Mapping) or message.get("role") != "assistant":
            continue
        response_id = str(message.get("responseId") or "")
        if response_id and response_id in response_ids:
            continue
        if response_id:
            response_ids.add(response_id)
        usage = message.get("usage")
        if not isinstance(usage, Mapping):
            continue
        counts = {
            target: _count(usage.get(source))
            for source, target in _USAGE_FIELDS.items()
        }
        if not counts["total"]:
            counts["total"] = (
                counts["input"]
                + counts["output"]
                + counts["cache_read"]
                + counts["cache_write"]
            )
        for field, value in counts.items():
            totals[field] += value
        turn_count += 1
    if not turn_count:
        return None
    return {"model_turn_count": turn_count, **totals}


def merge_pi_usage(
    values: Iterable[Mapping[str, Any] | None], *, attempt_count: int | None = None
) -> dict[str, int] | None:
    """Merge usage of several Pi invocations without inventing missing data."""

    totals = {field: 0 for field in _NUMERIC_FIELDS}
    turn_count = 0
    recorded = False
    for value in values:
        if not isinstance(value, Mapping):
            continue
        recorded = True
        turn_count += _count(value.get("model_turn_count"))
        for field in _NUMERIC_FIELDS:
            totals[field] += _count(value.get(field))
    if not recorded:
        return None
    result = {"model_turn_count": turn_count, **totals}
    if attempt_count is not None:
        result["attempt_count"] = max(0, int(attempt_count))
    return result
