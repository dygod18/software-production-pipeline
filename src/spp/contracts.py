"""Public identity types and acceptance checks."""

from __future__ import annotations

import re
from datetime import datetime, timezone
from pathlib import PurePosixPath

SHA = re.compile(r"[0-9a-f]{40}\Z")
IMAGE = re.compile(r"ghcr\.io/[a-z0-9._/-]+@sha256:[0-9a-f]{64}\Z")
GRAPH = "software-production"
TERMINAL = frozenset({"SUCCEEDED", "FAILED", "BLOCKED", "CANCELLED", "SUPERSEDED", "FIX_DISPATCHED", "ROLLED_BACK"})
REPAIR_SUFFIX = frozenset({".py", ".js", ".ts", ".go", ".java", ".rs", ".rb"})


def instant(value: str) -> datetime:
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if stamp.tzinfo is None:
        raise ValueError("timestamp has no time zone")
    return stamp.astimezone(timezone.utc)


def is_repair_path(name: str, prefixes: list[str]) -> bool:
    if not name or "\\" in name or any(piece in {"", ".", ".."} for piece in name.split("/")):
        return False
    path = PurePosixPath(name)
    if path.suffix not in REPAIR_SUFFIX:
        return False
    if any(piece.startswith(".") or piece.lower() in {"test", "tests", "__tests__", "migrations", "auth", "security"}
           for piece in path.parts):
        return False
    if path.stem.startswith(("test_", "auth", "security")) or path.stem.endswith(("_test", ".test", ".spec")):
        return False
    return any(name.startswith(prefix.rstrip("/") + "/") for prefix in prefixes)
