"""Explicit migrations for checkpointed workflow state schemas."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from copy import deepcopy
from typing import Any

from .models import WorkflowState


class StateMigrationError(RuntimeError):
    pass


Migration = Callable[[WorkflowState], WorkflowState]


class StateMigrationRegistry:
    """Registers one-version-at-a-time migrations for paused threads."""

    def __init__(self) -> None:
        self._migrations: dict[int, Migration] = {}

    def register(self, from_version: int, migration: Migration) -> None:
        if from_version < 1:
            raise ValueError("from_version must be positive")
        if from_version in self._migrations:
            raise StateMigrationError(
                f"migration from version {from_version} is already registered"
            )
        self._migrations[from_version] = migration

    def migrate(
        self,
        state: Mapping[str, Any],
        target_version: int,
    ) -> WorkflowState:
        result = deepcopy(dict(state))
        identity = result.get("identity")
        if not isinstance(identity, dict):
            raise StateMigrationError("state identity is missing")
        version = identity.get("graph_schema_version")
        if not isinstance(version, int) or version < 1:
            raise StateMigrationError("state graph_schema_version is invalid")
        if target_version < version:
            raise StateMigrationError("downgrade migrations are not supported")

        while version < target_version:
            migration = self._migrations.get(version)
            if migration is None:
                raise StateMigrationError(
                    f"missing migration from version {version} to {version + 1}"
                )
            result = migration(WorkflowState(**result))
            next_identity = result.get("identity")
            next_version = (
                next_identity.get("graph_schema_version")
                if isinstance(next_identity, dict)
                else None
            )
            if next_version != version + 1:
                raise StateMigrationError(
                    f"migration from version {version} must produce version {version + 1}"
                )
            version = next_version
        return WorkflowState(**result)


state_migrations = StateMigrationRegistry()
