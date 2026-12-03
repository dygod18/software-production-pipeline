"""Local durable LangGraph runtime used by triggers and the Control Panel."""

from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.types import Command

from spp._core.nodes.shared import assert_no_secret_fields, validate_workflow_state
from spp._core.state import WaitKind, WorkflowStatus, patch_runtime, utc_now_iso
from spp._core.state.json_safe import to_json_safe

from .thread_index import SQLiteThreadIndex
from .thread_keys import make_thread_key
from .serde import JsonSafeCheckpointSerializer
from .observability import (
    summarize_node_input,
    summarize_node_output,
    summarize_task_failure,
)


GraphFactory = Callable[[Any], Any]
StartStateValidator = Callable[[str, Mapping[str, Any]], Any]
RETIRED_GRAPH_IDS = {"task-feedback"}
_LOGGER = logging.getLogger(__name__)


def _timestamp(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("runtime timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


class UnknownGraphError(KeyError):
    pass


class InvalidResumeEventError(ValueError):
    """A resume event does not match the thread's active durable wait."""


class LangGraphRuntime:
    """One execution source of truth backed by LangGraph checkpoints.

    SQLite serializes individual checkpoint writes, while a per-thread kernel
    lock serializes complete start/resume mutations across local processes.  A
    production Agent Server deployment can use the same graph registry with
    PostgreSQL; this local runtime keeps the project executable without a
    second custom task state machine.
    """

    def __init__(
        self,
        *,
        checkpoint_database: str | Path,
        index: SQLiteThreadIndex,
        graph_factories: Mapping[str, GraphFactory],
        graph_versions: Mapping[str, str] | None = None,
        start_state_validator: StartStateValidator | None = None,
    ) -> None:
        checkpoint_path = Path(checkpoint_database).expanduser().resolve()
        checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        self._connection = sqlite3.connect(
            checkpoint_path,
            check_same_thread=False,
            timeout=30.0,
        )
        self._connection.execute("PRAGMA busy_timeout=30000")
        self._connection.execute("PRAGMA journal_mode=WAL")
        self._connection.execute("PRAGMA synchronous=NORMAL")
        self._checkpointer = SqliteSaver(
            self._connection,
            serde=JsonSafeCheckpointSerializer(),
        )
        self._checkpointer.setup()
        self._index = index
        self._index.initialize()
        self._factories = dict(graph_factories)
        self._versions = dict(graph_versions or {})
        self._start_state_validator = start_state_validator
        self._graphs: dict[str, Any] = {}
        # SqliteSaver serializes access to its shared connection internally.
        # This lock protects only lazy graph construction; thread mutations use
        # the index-owned cross-process lock and therefore do not block unrelated
        # workflows while a long-running node executes.
        self._graph_lock = threading.Lock()

    def close(self) -> None:
        """Close the shared checkpoint connection without racing live queries.

        ``self._connection`` uses ``check_same_thread=False`` and is read
        concurrently by Control Panel HTTP handler threads.  ``SqliteSaver``
        serializes its own statements with ``self.lock``; closing outside that
        lock lets CPython free the connection's statement cache while another
        thread is inside ``_pysqlite_query_execute``, which segfaults the whole
        process (observed as SIGSEGV at ``PyObject_Vectorcall`` during a Panel
        restart).  Holding the same lock makes shutdown wait for in-flight
        queries; a query arriving afterwards raises a catchable
        ``sqlite3.ProgrammingError`` instead of crashing the interpreter.
        """
        lock = getattr(self._checkpointer, "lock", None)
        if lock is None:
            self._connection.close()
            return
        with lock:
            self._connection.close()

    def graph(self, graph_id: str) -> Any:
        if graph_id not in self._factories:
            raise UnknownGraphError(graph_id)
        cached = self._graphs.get(graph_id)
        if cached is not None:
            return cached
        with self._graph_lock:
            if graph_id not in self._graphs:
                self._graphs[graph_id] = self._factories[graph_id](self._checkpointer)
            return self._graphs[graph_id]

    def _require_current_graph_version(self, record: Mapping[str, Any]) -> None:
        graph_id = str(record["graph_id"])
        active_version = self._versions.get(graph_id, "v1")
        saved_version = record["graph_version"]
        if saved_version != active_version:
            raise InvalidResumeEventError(
                f"{graph_id} thread requires graph version {saved_version}; "
                f"the runtime provides {active_version}. Migrate the checkpoint "
                "or use its recorded graph version before continuing."
            )

    def start(self, graph_id: str, state: Mapping[str, Any]) -> dict[str, Any]:
        validated = validate_workflow_state(state)
        identity = validated["identity"]
        if identity["workflow_type"] != graph_id:
            raise ValueError("state workflow_type must equal graph_id")
        if self._start_state_validator is not None:
            self._start_state_validator(graph_id, validated)
        thread_key = make_thread_key(
            graph_id,
            {
                "source_key": identity["source_key"],
                "business_task_id": identity["business_task_id"],
            },
        )
        thread_id = thread_key.thread_id
        config = {"configurable": {"thread_id": thread_id}}
        # Compile before registering the identity.  Configuration/factory
        # failures therefore cannot leave an index-only thread behind.
        graph = self.graph(graph_id)
        with self._index.mutation_lock(thread_id):
            record, created = self._index.register(
                thread_id=thread_id,
                graph_id=graph_id,
                graph_version=self._versions.get(graph_id, "v1"),
                workflow_type=identity["workflow_type"],
                business_task_id=identity["business_task_id"],
                source_key=identity["source_key"],
                metadata_json=json.dumps({}, sort_keys=True),
            )
            if not created:
                existing, checkpoint_exists = self._snapshot_from_record(record)
                if checkpoint_exists:
                    if existing["status"] in {
                        WorkflowStatus.PENDING.value,
                        WorkflowStatus.RUNNING.value,
                    }:
                        self._require_current_graph_version(record)
                        existing = self._mark_runtime_failed(
                            record,
                            graph,
                            RuntimeError("abandoned workflow invocation"),
                            error_code="ABANDONED_INVOCATION",
                        )
                    self._index.update_status(thread_id, existing["status"])
                    return existing
                if record["status"] != WorkflowStatus.PENDING.value:
                    raise RuntimeError(
                        "thread index references a missing LangGraph checkpoint"
                    )
                # A prior process can crash after claiming the business identity
                # but before LangGraph writes its input checkpoint.  Holding the
                # per-thread kernel lock proves no live owner remains, and a
                # missing checkpoint proves no graph node could have run.
                self._require_current_graph_version(record)
            try:
                self._execute_graph(
                    graph,
                    dict(validated),
                    config=config,
                    thread_id=thread_id,
                )
            except Exception as exc:
                failed, checkpoint_exists = self._snapshot_from_record(record)
                if checkpoint_exists:
                    failed = self._mark_runtime_failed(
                        record,
                        graph,
                        exc,
                        error_code="UNHANDLED_INVOCATION_ERROR",
                    )
                    self._index.update_status(thread_id, failed["status"])
                else:
                    self._index.delete_if_status(
                        thread_id, status=WorkflowStatus.PENDING.value
                    )
                raise
            snapshot, _ = self._snapshot_from_record(record)
            self._index.update_status(thread_id, snapshot["status"])
            return snapshot

    def resume(self, thread_id: str, event: Mapping[str, Any]) -> dict[str, Any]:
        with self._index.mutation_lock(thread_id):
            record = self._index.get(thread_id)
            self._require_current_graph_version(record)
            config = {"configurable": {"thread_id": thread_id}}
            active, checkpoint_exists = self._snapshot_from_record(record)
            if not checkpoint_exists:
                raise InvalidResumeEventError(
                    "thread has no durable checkpoint to resume"
                )
            safe_event = self._validate_resume_event(active, event)
            try:
                self._execute_graph(
                    self.graph(record["graph_id"]),
                    Command(resume=safe_event),
                    config=config,
                    thread_id=thread_id,
                )
            except Exception as exc:
                failed, _ = self._snapshot_from_record(record)
                if failed["status"] not in {
                    WorkflowStatus.WAITING_EXTERNAL.value,
                    WorkflowStatus.WAITING_HUMAN.value,
                }:
                    failed = self._mark_runtime_failed(
                        record,
                        self.graph(str(record["graph_id"])),
                        exc,
                        error_code="UNHANDLED_RESUME_ERROR",
                    )
                self._index.update_status(thread_id, failed["status"])
                raise
            snapshot, _ = self._snapshot_from_record(record)
            self._index.update_status(thread_id, snapshot["status"])
            return snapshot

    @staticmethod
    def _validate_resume_event(
        snapshot: Mapping[str, Any], event: Mapping[str, Any]
    ) -> dict[str, Any]:
        values = snapshot.get("values") or {}
        runtime = values.get("runtime") or {}
        status = str(runtime.get("status") or snapshot.get("status") or "")
        if status not in {
            WorkflowStatus.WAITING_EXTERNAL.value,
            WorkflowStatus.WAITING_HUMAN.value,
        }:
            raise InvalidResumeEventError("thread has no active resumable wait")
        wait = runtime.get("wait_spec") or {}
        active_wait_id = str(wait.get("wait_id") or "")
        expected_event = str(wait.get("expected_event") or "")
        if not active_wait_id or not expected_event:
            raise InvalidResumeEventError(
                "active wait is missing wait_id or expected_event"
            )
        try:
            normalized = to_json_safe(dict(event), path="resume_event")
            assert_no_secret_fields(normalized, path="resume_event")
        except (TypeError, ValueError) as exc:
            raise InvalidResumeEventError(str(exc)) from exc
        if normalized.get("wait_id") != active_wait_id:
            raise InvalidResumeEventError("resume event does not match active wait_id")
        if normalized.get("event_type") != expected_event:
            raise InvalidResumeEventError(
                "resume event does not match active expected_event"
            )
        if normalized.get("expected_checkpoint_id"):
            checkpoint = snapshot.get("checkpoint") or {}
            checkpoint_id = (checkpoint.get("configurable") or checkpoint).get("checkpoint_id")
            if normalized["expected_checkpoint_id"] != checkpoint_id:
                raise InvalidResumeEventError("resume checkpoint changed; refresh before deciding")
        occurred_at = str(normalized.get("occurred_at") or "")
        if not occurred_at:
            raise InvalidResumeEventError("resume event occurred_at is required")
        try:
            occurred = _timestamp(occurred_at)
        except (TypeError, ValueError) as exc:
            raise InvalidResumeEventError(
                "resume event occurred_at must be timezone-aware ISO-8601"
            ) from exc
        wait_kind = wait.get("kind")
        wait_kind = getattr(wait_kind, "value", wait_kind)
        if str(wait_kind or "") == WaitKind.TIMER.value:
            next_check_at = str(wait.get("next_check_at") or "")
            if not next_check_at:
                raise InvalidResumeEventError(
                    "active timer wait is missing next_check_at"
                )
            try:
                earliest = _timestamp(next_check_at)
            except (TypeError, ValueError) as exc:
                raise InvalidResumeEventError(
                    "active timer next_check_at must be timezone-aware ISO-8601"
                ) from exc
            if occurred < earliest:
                raise InvalidResumeEventError(
                    "timer resume event occurred before next_check_at"
                )
        if str(wait_kind or "") == WaitKind.HUMAN.value and not str(
            normalized.get("actor") or ""
        ).strip():
            raise InvalidResumeEventError("human resume event actor is required")
        return normalized

    def recover(self, thread_id: str) -> dict[str, Any]:
        """Resume a checkpoint interrupted before its next node committed."""
        with self._index.mutation_lock(thread_id):
            record = self._index.get(thread_id)
            self._require_current_graph_version(record)
            active, exists = self._snapshot_from_record(record)
            if exists and active["next"] and not active["interrupts"]:
                self._execute_graph(
                    self.graph(record["graph_id"]),
                    None,
                    config={"configurable": {"thread_id": thread_id}},
                    thread_id=thread_id,
                )
                active, _ = self._snapshot_from_record(record)
            if exists:
                self._index.update_status(thread_id, active["status"])
            return active

    def snapshot(self, thread_id: str) -> dict[str, Any]:
        record = self._index.get(thread_id)
        snapshot, _ = self._snapshot_from_record(record)
        return snapshot

    def node_executions(
        self, thread_id: str, *, limit: int = 500
    ) -> list[dict[str, Any]]:
        self._index.get(thread_id)
        return self._index.list_node_executions(thread_id, limit=limit)

    def _execute_graph(
        self,
        graph: Any,
        graph_input: Any,
        *,
        config: Mapping[str, Any],
        thread_id: str,
    ) -> None:
        """Execute once while persisting bounded task-stream telemetry."""

        stream = getattr(graph, "stream", None)
        if not callable(stream):
            graph.invoke(graph_input, config=config)
            return
        invocation_id = uuid.uuid4().hex
        active: dict[str, dict[str, Any]] = {}
        try:
            events = stream(
                graph_input,
                config=config,
                stream_mode="tasks",
                version="v2",
            )
            for part in events:
                if not isinstance(part, Mapping) or part.get("type") != "tasks":
                    continue
                data = part.get("data")
                if not isinstance(data, Mapping):
                    continue
                task_id = str(data.get("id") or "")
                node_name = str(data.get("name") or "")
                if not task_id or not node_name or node_name.startswith("__"):
                    continue
                execution_id = f"{invocation_id}:{task_id}"
                if "input" in data:
                    started_at = utc_now_iso()
                    active[task_id] = {
                        "execution_id": execution_id,
                        "node_name": node_name,
                        "started_at": started_at,
                        "started_monotonic": time.monotonic(),
                    }
                    try:
                        self._index.start_node_execution(
                            execution_id=execution_id,
                            thread_id=thread_id,
                            node_name=node_name,
                            started_at=started_at,
                            input_summary=summarize_node_input(data.get("input")),
                        )
                    except Exception:
                        # Observability must never become workflow authority.
                        pass
                    continue

                record = active.pop(task_id, None)
                if record is None:
                    continue
                error = summarize_task_failure(data.get("error"))
                interrupts = data.get("interrupts")
                status = (
                    "FAILED"
                    if error
                    else "WAITING"
                    if interrupts
                    else "SUCCEEDED"
                )
                self._finish_observed_node(
                    record,
                    status=status,
                    output=data.get("result"),
                    error=error,
                )
        except Exception as exc:
            for record in active.values():
                self._finish_observed_node(
                    record,
                    status="FAILED",
                    output={},
                    error=type(exc).__name__,
                )
            raise
        else:
            for record in active.values():
                self._finish_observed_node(
                    record,
                    status="UNKNOWN",
                    output={},
                    error="task stream ended without a result event",
                )

    def _finish_observed_node(
        self,
        record: Mapping[str, Any],
        *,
        status: str,
        output: Any,
        error: str | None,
    ) -> None:
        duration_ms = int(
            max(0.0, time.monotonic() - float(record["started_monotonic"]))
            * 1000
        )
        try:
            self._index.finish_node_execution(
                execution_id=str(record["execution_id"]),
                status=status,
                completed_at=utc_now_iso(),
                duration_ms=duration_ms,
                output_summary=summarize_node_output(output),
                error=error,
            )
        except Exception:
            # A telemetry write failure cannot change business execution.
            pass

    def _snapshot_from_record(
        self, record: Mapping[str, Any]
    ) -> tuple[dict[str, Any], bool]:
        thread_id = str(record["thread_id"])
        config = {"configurable": {"thread_id": thread_id}}
        state = self.graph(str(record["graph_id"])).get_state(config)
        values = dict(state.values or {})
        runtime = values.get("runtime") or {}
        status = str(runtime.get("status") or record["status"])
        interrupts = []
        for task in state.tasks or ():
            for value in getattr(task, "interrupts", ()) or ():
                interrupts.append(getattr(value, "value", value))
        snapshot = {
            **record,
            "status": status,
            "values": values,
            "next": list(state.next or ()),
            "interrupts": interrupts,
            "checkpoint": dict(state.config or {}),
            "created_at": state.created_at or record["created_at"],
        }
        return snapshot, state.created_at is not None

    def _mark_runtime_failed(
        self,
        record: Mapping[str, Any],
        graph: Any,
        exception: Exception,
        *,
        error_code: str,
    ) -> dict[str, Any]:
        """Persist a fail-closed barrier after an abandoned or failed invoke.

        Exception messages can contain credentials or raw remote payloads, so
        only the stable exception class name crosses the checkpoint boundary.
        """

        thread_id = str(record["thread_id"])
        config = {"configurable": {"thread_id": thread_id}}
        current, checkpoint_exists = self._snapshot_from_record(record)
        if not checkpoint_exists:
            return current
        values = current.get("values") or {}
        exception_type = type(exception).__name__
        if not exception_type.isidentifier():
            exception_type = "Exception"
        update = patch_runtime(
            values,
            status=WorkflowStatus.FAILED,
            wait_spec=None,
            deadline_at=None,
            last_error={
                "error_type": error_code,
                "exception_type": exception_type[:128],
            },
        )
        graph.update_state(config, update)
        failed, _ = self._snapshot_from_record(record)
        return failed

    def history(self, thread_id: str, *, limit: int = 100) -> list[dict[str, Any]]:
        record = self._index.get(thread_id)
        config = {"configurable": {"thread_id": thread_id}}
        result: list[dict[str, Any]] = []
        snapshots = self.graph(record["graph_id"]).get_state_history(config, limit=max(1, limit))
        for snapshot in snapshots:
            values = dict(snapshot.values or {})
            result.append(
                {
                    "created_at": snapshot.created_at,
                    "next": list(snapshot.next or ()),
                    "metadata": dict(snapshot.metadata or {}),
                    # Internal-only source for the read projection's bounded
                    # historical summaries.  The API never returns raw values.
                    "values": values,
                    "runtime": values.get("runtime"),
                    "checkpoint": dict(snapshot.config or {}),
                    "parent_checkpoint": dict(snapshot.parent_config or {}),
                    "tasks": [{"id": task.id, "name": task.name} for task in snapshot.tasks or ()],
                }
            )
        return result

    def list_threads(self, *, limit: int = 100) -> list[dict[str, Any]]:
        return self.search_threads(limit=limit)

    def search_threads(self, *, limit: int = 100, status: str | None = None) -> list[dict[str, Any]]:
        """Use the checkpoint's status for wait searches, then apply the result limit."""
        wait_status = status in {WorkflowStatus.WAITING_HUMAN, WorkflowStatus.WAITING_EXTERNAL}
        records = (
            self._index.iter_wait_candidates()
            if wait_status else self._index.list(limit=500, status=status)
        )
        limit = max(1, min(limit, 500))
        items = []
        for record in records:
            if record["graph_id"] in RETIRED_GRAPH_IDS:
                continue
            try:
                snapshot, exists = self._snapshot_from_record(record)
                if not wait_status or (exists and snapshot["status"] == status):
                    items.append(snapshot)
            except Exception as exc:
                if not wait_status or record["status"] == status:
                    items.append({**record, "projection_error": str(exc)})
            if len(items) >= limit:
                break
        return items

    def due_waits(self, *, now_iso: str) -> list[dict[str, Any]]:
        now = _timestamp(now_iso)
        due: list[tuple[datetime, dict[str, Any]]] = []
        for record in self._index.iter_wait_candidates():
            if record["graph_id"] in RETIRED_GRAPH_IDS:
                continue
            try:
                snapshot, exists = self._snapshot_from_record(record)
                if not exists or snapshot["status"] != WorkflowStatus.WAITING_EXTERNAL:
                    continue
                wait = snapshot["values"]["runtime"].get("wait_spec") or {}
                next_check_at = wait.get("next_check_at")
                if not next_check_at:
                    continue
                scheduled = _timestamp(str(next_check_at))
            except Exception as exc:
                _LOGGER.warning(
                    "Cannot inspect due wait for thread %s (%s)",
                    record["thread_id"],
                    type(exc).__name__,
                )
                continue
            if scheduled <= now:
                due.append((scheduled, snapshot))
        due.sort(key=lambda item: (item[0], item[1]["thread_id"]))
        return [snapshot for _, snapshot in due]
