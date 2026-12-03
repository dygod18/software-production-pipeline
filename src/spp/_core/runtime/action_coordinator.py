"""Execute or reconcile non-idempotent tools through the durable action ledger."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from spp._core.nodes.shared import (
    action_route,
    assert_no_secret_fields,
    canonical_request_hash,
)
from spp._core.state import ActionIntent, ActionStatus, utc_now_iso

from .action_ledger import ActionConflictError, SQLiteActionLedger
from .artifact_store import LocalArtifactStore


class UnknownActionOutcome(RuntimeError):
    """The remote system may have accepted a request but did not return identity."""


ActionCall = Callable[[], Mapping[str, Any]]


class ActionCoordinator:
    def __init__(self, ledger: SQLiteActionLedger, artifacts: LocalArtifactStore) -> None:
        self.ledger = ledger
        self.artifacts = artifacts
        self.ledger.initialize()

    def perform(
        self,
        *,
        workflow_task_id: str,
        action_name: str,
        idempotency_key: str,
        request: Mapping[str, Any],
        invoke: ActionCall,
        reconcile: ActionCall | None = None,
        resource_key: str | None = None,
    ) -> dict[str, Any]:
        # The ledger and artifact store are intentionally non-secret durable
        # stores.  Enforce that boundary here as well as at graph ingress so a
        # future adapter cannot accidentally persist credentials in a request.
        assert_no_secret_fields(request, path="action_request")
        request_ref = self.artifacts.put_json(
            dict(request), logical_name=f"{action_name}-request.json"
        )
        intent: ActionIntent = {
            "idempotency_key": idempotency_key,
            "workflow_task_id": workflow_task_id,
            "action_name": action_name,
            "request_hash": canonical_request_hash(request),
            "request_ref": request_ref["uri"],
            "created_at": utc_now_iso(),
        }
        if resource_key:
            intent["resource_key"] = resource_key
        receipt = self.ledger.prepare(intent)
        route = action_route(receipt)
        if route == "reuse":
            return self._response(receipt, status="SUCCEEDED", reused=True)
        if route == "failed":
            return self._response(receipt, status="FAILED")
        if route == "reconcile":
            if reconcile is None:
                return self._response(receipt, status="UNKNOWN")
            return self._run_reconcile(receipt, reconcile)

        receipt, claimed = self.ledger.claim_execution(idempotency_key)
        if not claimed:
            route = action_route(receipt)
            if route == "reuse":
                return self._response(receipt, status="SUCCEEDED", reused=True)
            if route == "failed":
                return self._response(receipt, status="FAILED")
            if reconcile is not None:
                return self._run_reconcile(receipt, reconcile)
            return self._response(receipt, status="UNKNOWN")
        try:
            result = dict(invoke())
        except UnknownActionOutcome as exc:
            receipt = self.ledger.resolve(
                idempotency_key, ActionStatus.UNKNOWN, error=type(exc).__name__
            )
            return self._response(receipt, status="UNKNOWN")
        except (TimeoutError, ConnectionError) as exc:
            receipt = self.ledger.resolve(
                idempotency_key, ActionStatus.UNKNOWN, error=type(exc).__name__
            )
            return self._response(receipt, status="UNKNOWN")
        except Exception as exc:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                error=type(exc).__name__,
            )
            return self._response(receipt, status="UNKNOWN")

        external_status = str(result.get("status") or "SUCCEEDED").upper()
        external_id = str(result.get("external_id") or result.get("run_id") or "") or None
        try:
            assert_no_secret_fields(result, path="action_response")
        except ValueError as exc:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                error=f"unsafe action response was not persisted: {exc}",
            )
            return self._response(receipt, status="UNKNOWN")
        try:
            response_ref = self.artifacts.put_json(
                result, logical_name=f"{action_name}-response.json"
            )
        except Exception as exc:
            # The remote call already happened.  If its receipt cannot be made
            # durable, fail closed as UNKNOWN so a later invocation cannot
            # blindly submit the same non-idempotent action again.
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                error=(
                    "action response artifact could not be persisted: "
                    f"{type(exc).__name__}"
                ),
            )
            return self._response(receipt, status="UNKNOWN")
        if external_status in {"PENDING", "RUNNING", "QUEUED"}:
            receipt = self.ledger.mark_running(
                idempotency_key,
                external_id=external_id,
                response_ref=response_ref["uri"],
            )
            return self._response(
                receipt,
                status="PENDING",
                result=result,
                response_ref=response_ref,
            )
        if external_status in {"UNKNOWN", "SUBMITTING"}:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                response_ref=response_ref["uri"],
                error=str(result.get("error") or "remote outcome is unknown"),
            )
            return self._response(receipt, status="UNKNOWN", result=result)
        if external_status not in {"SUCCESS", "SUCCEEDED", "PASS", "COMPLETED"}:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.FAILED,
                external_id=external_id,
                response_ref=response_ref["uri"],
                error=str(result.get("error") or f"remote status {external_status}"),
            )
            return self._response(receipt, status="FAILED", result=result)
        receipt = self.ledger.resolve(
            idempotency_key,
            ActionStatus.SUCCEEDED,
            external_id=external_id,
            response_ref=response_ref["uri"],
        )
        return self._response(receipt, status="SUCCEEDED", result=result)

    def reconcile(
        self, idempotency_key: str, reconcile: ActionCall
    ) -> dict[str, Any]:
        receipt = self.ledger.get(idempotency_key)
        if receipt is None:
            raise KeyError(idempotency_key)
        route = action_route(receipt)
        if route == "reuse":
            return self._response(receipt, status="SUCCEEDED", reused=True)
        if route == "failed":
            return self._response(receipt, status="FAILED")
        return self._run_reconcile(receipt, reconcile)

    def poll(self, idempotency_key: str, poll_call: ActionCall) -> dict[str, Any]:
        """Poll a dispatched action without weakening UNKNOWN reconciliation.

        PREPARED is accepted for adapters that can locate a remote request by
        its idempotency key.  A pending remote result remains RUNNING in the
        durable ledger.  Once an outcome becomes UNKNOWN, only ``reconcile``
        may resolve it; polling cannot silently turn into a resubmission path.
        """

        receipt = self.ledger.get(idempotency_key)
        if receipt is None:
            raise KeyError(idempotency_key)
        route = action_route(receipt)
        if route == "reuse":
            return self._response(receipt, status="SUCCEEDED", reused=True)
        if route == "failed":
            return self._response(receipt, status="FAILED")
        if ActionStatus(receipt["status"]) is ActionStatus.UNKNOWN:
            raise ActionConflictError(
                "UNKNOWN action outcome must be resolved through reconcile"
            )
        if ActionStatus(receipt["status"]) is ActionStatus.PREPARED:
            receipt = self.ledger.mark_running(idempotency_key)

        try:
            result = dict(poll_call())
        except (TimeoutError, ConnectionError) as exc:
            error_type = type(exc).__name__
            receipt = self.ledger.resolve(
                idempotency_key, ActionStatus.UNKNOWN, error=error_type
            )
            return self._response(receipt, status="UNKNOWN", poll_error=error_type)
        except Exception as exc:
            error_type = type(exc).__name__
            receipt = self.ledger.resolve(
                idempotency_key, ActionStatus.UNKNOWN, error=error_type
            )
            return self._response(receipt, status="UNKNOWN", poll_error=error_type)

        external_status = str(result.get("status") or "UNKNOWN").upper()
        external_id = str(result.get("external_id") or result.get("run_id") or "") or None
        try:
            assert_no_secret_fields(result, path="action_poll_response")
        except ValueError as exc:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                error=f"unsafe action poll response was not persisted: {exc}",
            )
            return self._response(receipt, status="UNKNOWN")
        try:
            response_ref = self.artifacts.put_json(
                result, logical_name=f"{receipt['action_name']}-poll-response.json"
            )
        except Exception as exc:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                error=(
                    "action poll artifact could not be persisted: "
                    f"{type(exc).__name__}"
                ),
            )
            return self._response(receipt, status="UNKNOWN")
        if external_status in {"PENDING", "RUNNING", "QUEUED"}:
            receipt = self.ledger.mark_running(
                idempotency_key,
                external_id=external_id,
                response_ref=(
                    None if receipt.get("response_ref") else response_ref["uri"]
                ),
            )
            return self._response(
                receipt,
                status="PENDING",
                result=result,
                response_ref=response_ref,
            )
        if external_status in {"SUCCESS", "SUCCEEDED", "PASS", "COMPLETED"}:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.SUCCEEDED,
                external_id=external_id,
                response_ref=response_ref["uri"],
            )
            return self._response(receipt, status="SUCCEEDED", result=result)
        if external_status in {"FAIL", "FAILED", "CANCELLED", "CANCELED", "REJECTED"}:
            receipt = self.ledger.resolve(
                idempotency_key,
                ActionStatus.FAILED,
                external_id=external_id,
                response_ref=response_ref["uri"],
                error=str(result.get("error") or f"remote status {external_status}"),
            )
            return self._response(receipt, status="FAILED", result=result)

        receipt = self.ledger.resolve(
            idempotency_key,
            ActionStatus.UNKNOWN,
            external_id=external_id,
            response_ref=response_ref["uri"],
            error=str(result.get("error") or f"remote status {external_status}"),
        )
        return self._response(receipt, status="UNKNOWN", result=result)

    def _run_reconcile(self, receipt: Mapping[str, Any], reconcile: ActionCall) -> dict[str, Any]:
        idempotency_key = str(receipt["idempotency_key"])
        try:
            result = dict(reconcile())
        except Exception as exc:
            return self._response(
                receipt,
                status="UNKNOWN",
                reconcile_error=type(exc).__name__,
            )
        status = str(result.get("status") or "UNKNOWN").upper()
        external_id = str(result.get("external_id") or result.get("run_id") or "") or None
        try:
            assert_no_secret_fields(result, path="action_reconcile_response")
        except ValueError as exc:
            return self._response(
                receipt,
                status="UNKNOWN",
                reconcile_error=f"unsafe reconcile response was not persisted: {exc}",
            )
        try:
            artifact = self.artifacts.put_json(
                result, logical_name=f"{receipt['action_name']}-reconciled.json"
            )
        except Exception as exc:
            if ActionStatus(receipt["status"]) in {
                ActionStatus.PREPARED,
                ActionStatus.RUNNING,
            }:
                updated = self.ledger.resolve(
                    idempotency_key,
                    ActionStatus.UNKNOWN,
                    external_id=external_id,
                    error=(
                        "reconciliation artifact could not be persisted: "
                        f"{type(exc).__name__}"
                    ),
                )
                return self._response(updated, status="UNKNOWN")
            return self._response(
                receipt,
                status="UNKNOWN",
                reconcile_error=(
                    "reconciliation artifact could not be persisted: "
                    f"{type(exc).__name__}"
                ),
            )
        if status in {"PENDING", "RUNNING", "QUEUED"}:
            if ActionStatus(receipt["status"]) is ActionStatus.UNKNOWN:
                # UNKNOWN cannot be weakened back to RUNNING.  The caller must
                # keep using positive reconciliation until a terminal result is
                # established.
                updated = self.ledger.resolve(
                    idempotency_key,
                    ActionStatus.UNKNOWN,
                    external_id=external_id,
                    response_ref=(
                        None if receipt.get("response_ref") else artifact["uri"]
                    ),
                )
                return self._response(
                    updated,
                    status="UNKNOWN",
                    result=result,
                    response_ref=artifact,
                    reconciled=True,
                )
            updated = self.ledger.mark_running(
                idempotency_key,
                external_id=external_id,
                response_ref=(None if receipt.get("response_ref") else artifact["uri"]),
            )
            return self._response(
                updated,
                status="PENDING",
                result=result,
                response_ref=artifact,
                reconciled=True,
            )
        if status in {"UNKNOWN", "SUBMITTING"}:
            updated = self.ledger.resolve(
                idempotency_key,
                ActionStatus.UNKNOWN,
                external_id=external_id,
                response_ref=(None if receipt.get("response_ref") else artifact["uri"]),
                error=(
                    None
                    if receipt.get("error")
                    else str(result.get("error") or "remote outcome is unknown")
                ),
            )
            return self._response(
                updated, status="UNKNOWN", result=result, reconciled=True
            )
        if status in {"SUCCESS", "SUCCEEDED", "PASS", "COMPLETED"}:
            updated = self.ledger.resolve(
                idempotency_key,
                ActionStatus.SUCCEEDED,
                external_id=external_id,
                response_ref=artifact["uri"],
            )
            return self._response(updated, status="SUCCEEDED", result=result, reconciled=True)
        if status in {"FAIL", "FAILED", "CANCELLED", "CANCELED", "REJECTED"}:
            updated = self.ledger.resolve(
                idempotency_key,
                ActionStatus.FAILED,
                external_id=external_id,
                response_ref=artifact["uri"],
                error=str(result.get("error") or f"remote status {status}"),
            )
            return self._response(updated, status="FAILED", result=result, reconciled=True)
        updated = self.ledger.resolve(
            idempotency_key,
            ActionStatus.UNKNOWN,
            external_id=external_id,
            response_ref=(None if receipt.get("response_ref") else artifact["uri"]),
            error=(
                None
                if receipt.get("error")
                else str(result.get("error") or f"remote status {status}")
            ),
        )
        return self._response(updated, status="UNKNOWN", result=result, reconciled=True)

    @staticmethod
    def _response(
        receipt: Mapping[str, Any], *, status: str, **extra: Any
    ) -> dict[str, Any]:
        return {"status": status, "receipt": dict(receipt), **extra}
