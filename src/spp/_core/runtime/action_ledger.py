"""Durable action intent and receipt ledger for non-idempotent integrations."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from spp._core.nodes.shared.validators import (
    validate_action_intent,
    validate_artifact_uri,
)
from spp._core.state import ActionIntent, ActionReceiptRef, ActionStatus, utc_now_iso


class ActionLedgerError(RuntimeError):
    pass


class ActionNotFoundError(ActionLedgerError):
    pass


class ActionConflictError(ActionLedgerError):
    pass


_TRANSITIONS = {
    ActionStatus.PREPARED: {
        ActionStatus.RUNNING,
        ActionStatus.SUCCEEDED,
        ActionStatus.FAILED,
        ActionStatus.UNKNOWN,
    },
    ActionStatus.RUNNING: {
        ActionStatus.SUCCEEDED,
        ActionStatus.FAILED,
        ActionStatus.UNKNOWN,
    },
    ActionStatus.UNKNOWN: {ActionStatus.SUCCEEDED, ActionStatus.FAILED},
    ActionStatus.SUCCEEDED: set(),
    ActionStatus.FAILED: set(),
}


class SQLiteActionLedger:
    """SQLite implementation with immutable idempotency-key identity.

    A request that timed out should be marked UNKNOWN and reconciled.  The same
    key cannot transition from UNKNOWN back to RUNNING, which prevents a blind
    resubmission.  Requests must contain no secrets; store only a safe artifact
    reference when the complete request needs to be audited.
    """

    def __init__(self, database: str | Path, *, timeout_seconds: float = 10.0) -> None:
        self.database = str(Path(database).expanduser().resolve())
        self.timeout_seconds = timeout_seconds

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.database, timeout=self.timeout_seconds)
        connection.row_factory = sqlite3.Row
        connection.execute(
            f"PRAGMA busy_timeout={max(1, int(self.timeout_seconds * 1000))}"
        )
        connection.execute("PRAGMA synchronous=NORMAL")
        try:
            yield connection
        finally:
            connection.close()

    def initialize(self) -> None:
        path = Path(self.database)
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS pi_graph_action_ledger (
                    idempotency_key TEXT PRIMARY KEY,
                    workflow_task_id TEXT NOT NULL,
                    action_name TEXT NOT NULL,
                    request_hash TEXT NOT NULL,
                    request_ref TEXT,
                    resource_key TEXT,
                    status TEXT NOT NULL,
                    external_id TEXT,
                    response_ref TEXT,
                    error TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_pi_graph_action_task
                ON pi_graph_action_ledger(workflow_task_id, created_at)
                """
            )
            connection.commit()

    def prepare(self, intent: ActionIntent) -> ActionReceiptRef:
        self._validate_intent(intent)
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (intent["idempotency_key"],),
            ).fetchone()
            if row is None:
                connection.execute(
                    """
                    INSERT INTO pi_graph_action_ledger (
                        idempotency_key, workflow_task_id, action_name,
                        request_hash, request_ref, resource_key, status,
                        created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        intent["idempotency_key"],
                        intent["workflow_task_id"],
                        intent["action_name"],
                        intent["request_hash"],
                        intent.get("request_ref"),
                        intent.get("resource_key"),
                        ActionStatus.PREPARED.value,
                        intent["created_at"],
                        intent["created_at"],
                    ),
                )
                connection.commit()
                return self._receipt_from_values(
                    idempotency_key=intent["idempotency_key"],
                    action_name=intent["action_name"],
                    request_hash=intent["request_hash"],
                    status=ActionStatus.PREPARED,
                    updated_at=intent["created_at"],
                )

            self._assert_same_intent(row, intent)
            connection.commit()
            return self._row_to_receipt(row)

    def get(self, idempotency_key: str) -> ActionReceiptRef | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
        return self._row_to_receipt(row) if row else None

    def mark_running(
        self,
        idempotency_key: str,
        *,
        external_id: str | None = None,
        response_ref: str | None = None,
    ) -> ActionReceiptRef:
        if response_ref is not None:
            validate_artifact_uri(response_ref, field="action response_ref")
        return self._transition(
            idempotency_key,
            ActionStatus.RUNNING,
            external_id=external_id,
            response_ref=response_ref,
        )

    def claim_execution(
        self, idempotency_key: str
    ) -> tuple[ActionReceiptRef, bool]:
        """Atomically claim the one allowed initial external invocation.

        Multiple coordinators can all observe a freshly prepared intent.  Only
        the caller that commits ``PREPARED -> RUNNING`` may invoke the remote
        side effect; every other caller receives the current receipt and must
        reuse, poll, or reconcile it.
        """

        now = utc_now_iso()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                raise ActionNotFoundError(idempotency_key)
            if ActionStatus(row["status"]) is not ActionStatus.PREPARED:
                connection.commit()
                return self._row_to_receipt(row), False
            cursor = connection.execute(
                """
                UPDATE pi_graph_action_ledger
                SET status = ?, updated_at = ?
                WHERE idempotency_key = ? AND status = ?
                """,
                (
                    ActionStatus.RUNNING.value,
                    now,
                    idempotency_key,
                    ActionStatus.PREPARED.value,
                ),
            )
            updated = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            connection.commit()
        assert updated is not None
        return self._row_to_receipt(updated), cursor.rowcount == 1

    def resolve(
        self,
        idempotency_key: str,
        status: ActionStatus,
        *,
        external_id: str | None = None,
        response_ref: str | None = None,
        error: str | None = None,
    ) -> ActionReceiptRef:
        if status not in {
            ActionStatus.SUCCEEDED,
            ActionStatus.FAILED,
            ActionStatus.UNKNOWN,
        }:
            raise ValueError("resolve status must be SUCCEEDED, FAILED, or UNKNOWN")
        if response_ref is not None:
            validate_artifact_uri(response_ref, field="action response_ref")
        return self._transition(
            idempotency_key,
            status,
            external_id=external_id,
            response_ref=response_ref,
            error=error,
        )

    def list_for_task(self, workflow_task_id: str) -> list[ActionReceiptRef]:
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM pi_graph_action_ledger
                WHERE workflow_task_id = ? ORDER BY created_at, idempotency_key
                """,
                (workflow_task_id,),
            ).fetchall()
        return [self._row_to_receipt(row) for row in rows]

    def _transition(
        self,
        idempotency_key: str,
        new_status: ActionStatus,
        *,
        external_id: str | None = None,
        response_ref: str | None = None,
        error: str | None = None,
    ) -> ActionReceiptRef:
        now = utc_now_iso()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            row = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            if row is None:
                raise ActionNotFoundError(idempotency_key)
            old_status = ActionStatus(row["status"])
            if old_status == new_status:
                next_details, changed = self._merge_repeat_details(
                    row,
                    allow_enrichment=old_status
                    not in {ActionStatus.SUCCEEDED, ActionStatus.FAILED},
                    external_id=external_id,
                    response_ref=response_ref,
                    error=error,
                )
                if changed:
                    connection.execute(
                        """
                        UPDATE pi_graph_action_ledger
                        SET external_id = ?, response_ref = ?, error = ?, updated_at = ?
                        WHERE idempotency_key = ?
                        """,
                        (
                            next_details["external_id"],
                            next_details["response_ref"],
                            next_details["error"],
                            now,
                            idempotency_key,
                        ),
                    )
                    row = connection.execute(
                        "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                        (idempotency_key,),
                    ).fetchone()
                    assert row is not None
                connection.commit()
                return self._row_to_receipt(row)
            if new_status not in _TRANSITIONS[old_status]:
                raise ActionConflictError(
                    f"invalid action transition {old_status.value} -> {new_status.value}"
                )
            next_external_id = external_id or row["external_id"]
            if external_id and row["external_id"] and external_id != row["external_id"]:
                raise ActionConflictError("external_id cannot change")
            connection.execute(
                """
                UPDATE pi_graph_action_ledger
                SET status = ?, external_id = ?, response_ref = ?, error = ?, updated_at = ?
                WHERE idempotency_key = ?
                """,
                (
                    new_status.value,
                    next_external_id,
                    response_ref or row["response_ref"],
                    error or row["error"],
                    now,
                    idempotency_key,
                ),
            )
            updated = connection.execute(
                "SELECT * FROM pi_graph_action_ledger WHERE idempotency_key = ?",
                (idempotency_key,),
            ).fetchone()
            connection.commit()
        assert updated is not None
        return self._row_to_receipt(updated)

    @staticmethod
    def _validate_intent(intent: ActionIntent) -> None:
        validate_action_intent(intent)
        if len(str(intent["idempotency_key"])) > 512:
            raise ValueError("action intent idempotency_key is too long")

    @staticmethod
    def _assert_same_intent(row: sqlite3.Row, intent: ActionIntent) -> None:
        for field in (
            "workflow_task_id",
            "action_name",
            "request_hash",
            "request_ref",
            "resource_key",
        ):
            if row[field] != intent.get(field):
                raise ActionConflictError(
                    f"idempotency key reused with different {field}: "
                    f"{intent['idempotency_key']}"
                )

    @staticmethod
    def _merge_repeat_details(
        row: sqlite3.Row,
        *,
        allow_enrichment: bool,
        external_id: str | None,
        response_ref: str | None,
        error: str | None,
    ) -> tuple[dict[str, str | None], bool]:
        merged: dict[str, str | None] = {}
        changed = False
        for field, supplied in (
            ("external_id", external_id),
            ("response_ref", response_ref),
            ("error", error),
        ):
            current = row[field]
            if supplied is None or supplied == current:
                merged[field] = current
                continue
            if current is None and allow_enrichment:
                merged[field] = supplied
                changed = True
                continue
            if supplied != current:
                raise ActionConflictError(
                    f"cannot change {field} while repeating the same action state"
                )
        return merged, changed

    @staticmethod
    def _receipt_from_values(
        *,
        idempotency_key: str,
        action_name: str,
        request_hash: str,
        status: ActionStatus,
        updated_at: str,
        external_id: str | None = None,
        response_ref: str | None = None,
        error: str | None = None,
    ) -> ActionReceiptRef:
        receipt: ActionReceiptRef = {
            "idempotency_key": idempotency_key,
            "action_name": action_name,
            "request_hash": request_hash,
            "status": status.value,
            "updated_at": updated_at,
        }
        if external_id:
            receipt["external_id"] = external_id
        if response_ref:
            receipt["response_ref"] = response_ref
        if error:
            receipt["error"] = error
        return receipt

    @classmethod
    def _row_to_receipt(cls, row: sqlite3.Row) -> ActionReceiptRef:
        return cls._receipt_from_values(
            idempotency_key=row["idempotency_key"],
            action_name=row["action_name"],
            request_hash=row["request_hash"],
            status=ActionStatus(row["status"]),
            updated_at=row["updated_at"],
            external_id=row["external_id"],
            response_ref=row["response_ref"],
            error=row["error"],
        )
