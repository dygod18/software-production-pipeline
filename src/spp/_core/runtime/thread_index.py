"""Business task to LangGraph thread index.

The checkpointer owns execution state.  This small domain index only provides
cross-thread lookup and source-event deduplication for the Control Panel and
trigger adapters.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from spp._core.state import utc_now_iso


class ThreadConflictError(RuntimeError):
    pass


class ThreadBusyError(RuntimeError):
    """Another process is currently mutating the same workflow thread."""


class SQLiteThreadIndex:
    def __init__(
        self,
        database: str | Path,
        *,
        timeout_seconds: float = 30.0,
        mutation_lock_timeout_seconds: float = 30.0,
    ) -> None:
        self.database = str(Path(database).expanduser().resolve())
        self.timeout_seconds = timeout_seconds
        self.mutation_lock_timeout_seconds = mutation_lock_timeout_seconds
        self._lock_directory = Path(f"{self.database}.locks")

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = sqlite3.connect(self.database, timeout=self.timeout_seconds)
        try:
            connection.row_factory = sqlite3.Row
            connection.execute(
                f"PRAGMA busy_timeout={max(1, int(self.timeout_seconds * 1000))}"
            )
            connection.execute("PRAGMA synchronous=NORMAL")
            yield connection
        except Exception:
            connection.rollback()
            raise
        else:
            connection.commit()
        finally:
            connection.close()

    def initialize(self) -> None:
        path = Path(self.database)
        path.parent.mkdir(parents=True, exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS pi_graph_threads (
                    thread_id TEXT PRIMARY KEY,
                    graph_id TEXT NOT NULL,
                    graph_version TEXT NOT NULL,
                    workflow_type TEXT NOT NULL,
                    business_task_id TEXT NOT NULL UNIQUE,
                    source_key TEXT NOT NULL UNIQUE,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    metadata_json TEXT NOT NULL DEFAULT '{}'
                )
                """
            )
            connection.execute(
                """
                CREATE TABLE IF NOT EXISTS pi_graph_node_executions (
                    execution_id TEXT PRIMARY KEY,
                    thread_id TEXT NOT NULL,
                    node_name TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    completed_at TEXT,
                    duration_ms INTEGER,
                    input_summary_json TEXT NOT NULL DEFAULT '{}',
                    output_summary_json TEXT NOT NULL DEFAULT '{}',
                    error TEXT,
                    timing_accuracy TEXT NOT NULL DEFAULT 'exact'
                )
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_pi_graph_node_executions_thread
                ON pi_graph_node_executions(thread_id, started_at ASC)
                """
            )
            connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_pi_graph_threads_updated
                ON pi_graph_threads(updated_at DESC)
                """
            )

    @contextmanager
    def mutation_lock(
        self,
        thread_id: str,
        *,
        timeout_seconds: float | None = None,
    ) -> Iterator[None]:
        """Serialize one thread across runtime instances and local processes.

        SQLite serializes individual checkpoint writes, but a LangGraph resume is
        a multi-step compare-and-mutate operation: read the active wait, validate
        the event, invoke the graph, then update the projection status.  A lock
        scoped to the deterministic thread id makes that sequence atomic with
        respect to other local runtimes.  ``flock`` is released by the kernel if
        a process crashes, so there is no stale lease to repair.
        """

        if not isinstance(thread_id, str) or not thread_id.strip():
            raise ValueError("thread_id is required for a mutation lock")
        wait_seconds = (
            self.mutation_lock_timeout_seconds
            if timeout_seconds is None
            else float(timeout_seconds)
        )
        if wait_seconds < 0:
            raise ValueError("mutation lock timeout cannot be negative")
        self._lock_directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        lock_name = hashlib.sha256(thread_id.encode("utf-8")).hexdigest() + ".lock"
        lock_path = self._lock_directory / lock_name
        flags = os.O_CREAT | os.O_RDWR
        if hasattr(os, "O_CLOEXEC"):
            flags |= os.O_CLOEXEC
        descriptor = os.open(lock_path, flags, 0o600)
        deadline = time.monotonic() + wait_seconds
        try:
            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError as exc:
                    if time.monotonic() >= deadline:
                        raise ThreadBusyError(
                            f"thread mutation is already in progress: {thread_id}"
                        ) from exc
                    time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))
            try:
                yield
            finally:
                fcntl.flock(descriptor, fcntl.LOCK_UN)
        finally:
            os.close(descriptor)

    def register(
        self,
        *,
        thread_id: str,
        graph_id: str,
        graph_version: str,
        workflow_type: str,
        business_task_id: str,
        source_key: str,
        status: str = "PENDING",
        metadata_json: str = "{}",
    ) -> tuple[dict[str, Any], bool]:
        now = utc_now_iso()
        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            existing = connection.execute(
                "SELECT * FROM pi_graph_threads WHERE source_key=? OR business_task_id=?",
                (source_key, business_task_id),
            ).fetchone()
            if existing is not None:
                if (
                    existing["source_key"] != source_key
                    or existing["business_task_id"] != business_task_id
                    or existing["graph_id"] != graph_id
                ):
                    raise ThreadConflictError("task identity collides with an existing thread")
                return dict(existing), False
            connection.execute(
                """
                INSERT INTO pi_graph_threads
                (thread_id, graph_id, graph_version, workflow_type,
                 business_task_id, source_key, status, created_at, updated_at,
                 metadata_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    thread_id,
                    graph_id,
                    graph_version,
                    workflow_type,
                    business_task_id,
                    source_key,
                    status,
                    now,
                    now,
                    metadata_json,
                ),
            )
            row = connection.execute(
                "SELECT * FROM pi_graph_threads WHERE thread_id=?", (thread_id,)
            ).fetchone()
        assert row is not None
        return dict(row), True

    def update_status(self, thread_id: str, status: str) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                "UPDATE pi_graph_threads SET status=?, updated_at=? WHERE thread_id=?",
                (status, utc_now_iso(), thread_id),
            )
            if cursor.rowcount != 1:
                raise KeyError(thread_id)

    def start_node_execution(
        self,
        *,
        execution_id: str,
        thread_id: str,
        node_name: str,
        started_at: str,
        input_summary: Mapping[str, Any],
    ) -> None:
        with self._connection() as connection:
            connection.execute(
                """
                INSERT OR IGNORE INTO pi_graph_node_executions
                (execution_id, thread_id, node_name, status, started_at,
                 input_summary_json)
                VALUES (?, ?, ?, 'RUNNING', ?, ?)
                """,
                (
                    execution_id,
                    thread_id,
                    node_name,
                    started_at,
                    json.dumps(
                        input_summary,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                ),
            )

    def finish_node_execution(
        self,
        *,
        execution_id: str,
        status: str,
        completed_at: str,
        duration_ms: int,
        output_summary: Mapping[str, Any],
        error: str | None = None,
    ) -> None:
        with self._connection() as connection:
            cursor = connection.execute(
                """
                UPDATE pi_graph_node_executions
                SET status=?, completed_at=?, duration_ms=?,
                    output_summary_json=?, error=?
                WHERE execution_id=?
                """,
                (
                    status,
                    completed_at,
                    max(0, int(duration_ms)),
                    json.dumps(
                        output_summary,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ),
                    error,
                    execution_id,
                ),
            )
            if cursor.rowcount != 1:
                raise KeyError(execution_id)

    def list_node_executions(
        self, thread_id: str, *, limit: int = 500
    ) -> list[dict[str, Any]]:
        bounded = max(1, min(int(limit), 500))
        with self._connection() as connection:
            rows = connection.execute(
                """
                SELECT * FROM pi_graph_node_executions
                WHERE thread_id=?
                ORDER BY started_at ASC, execution_id ASC
                LIMIT ?
                """,
                (thread_id, bounded),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            item["input_summary"] = json.loads(
                item.pop("input_summary_json") or "{}"
            )
            item["output_summary"] = json.loads(
                item.pop("output_summary_json") or "{}"
            )
            result.append(item)
        return result

    def delete_if_status(self, thread_id: str, *, status: str) -> bool:
        """Delete an index-only registration using a status compare-and-swap."""

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            cursor = connection.execute(
                "DELETE FROM pi_graph_threads WHERE thread_id=? AND status=?",
                (thread_id, status),
            )
            if cursor.rowcount == 1:
                connection.execute(
                    "DELETE FROM pi_graph_node_executions WHERE thread_id=?",
                    (thread_id,),
                )
            return cursor.rowcount == 1

    def get(self, thread_id: str) -> dict[str, Any]:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM pi_graph_threads WHERE thread_id=?", (thread_id,)
            ).fetchone()
        if row is None:
            raise KeyError(thread_id)
        return dict(row)

    def find_source(self, source_key: str) -> dict[str, Any] | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM pi_graph_threads WHERE source_key=?", (source_key,)
            ).fetchone()
        return dict(row) if row else None

    def list(self, *, limit: int = 100, status: str | None = None) -> list[dict[str, Any]]:
        limit = max(1, min(int(limit), 500))
        query = "SELECT * FROM pi_graph_threads"
        values: list[Any] = []
        if status:
            query += " WHERE status=?"
            values.append(status)
        query += " ORDER BY updated_at DESC LIMIT ?"
        values.append(limit)
        with self._connection() as connection:
            rows = connection.execute(query, values).fetchall()
        return [dict(row) for row in rows]

    def iter_wait_candidates(self) -> Iterator[dict[str, Any]]:
        """Page active records whose checkpoint may contain a wait."""
        cursor: tuple[str, str] | None = None
        while True:
            query = """
                SELECT * FROM pi_graph_threads
                WHERE status IN ('PENDING', 'RUNNING', 'WAITING_HUMAN', 'WAITING_EXTERNAL')
            """
            if cursor is not None:
                query += " AND (updated_at, thread_id) < (?, ?)"
            query += " ORDER BY updated_at DESC, thread_id DESC LIMIT 500"
            with self._connection() as connection:
                rows = connection.execute(query, cursor or ()).fetchall()
            if not rows:
                return
            yield from (dict(row) for row in rows)
            cursor = (rows[-1]["updated_at"], rows[-1]["thread_id"])
