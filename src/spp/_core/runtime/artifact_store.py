"""Small immutable content-addressed artifact store.

The store deliberately does not encrypt or redact content.  Callers must never
write credentials or secrets to it; workflow state should retain only returned
artifact references.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from spp._core.state import ArtifactRef


_DIGEST = re.compile(r"^[0-9a-f]{64}$")


class ArtifactStoreError(RuntimeError):
    pass


class ArtifactNotFoundError(ArtifactStoreError):
    pass


class ArtifactCorruptionError(ArtifactStoreError):
    pass


class LocalArtifactStore:
    """Store immutable blobs below an explicit local root."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root).expanduser().resolve()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)

    @staticmethod
    def _uri(digest: str) -> str:
        return f"artifact://sha256/{digest}"

    def _path_for_digest(self, digest: str) -> Path:
        if not _DIGEST.fullmatch(digest):
            raise ValueError("artifact digest must be 64 lowercase hexadecimal characters")
        return self.root / digest[:2] / digest

    def _digest_from_ref(self, reference: Mapping[str, Any] | str) -> str:
        uri = reference if isinstance(reference, str) else str(reference.get("uri", ""))
        parsed = urlparse(uri)
        digest = parsed.path.lstrip("/")
        if parsed.scheme != "artifact" or parsed.netloc != "sha256":
            raise ValueError(f"unsupported artifact URI: {uri!r}")
        if not _DIGEST.fullmatch(digest):
            raise ValueError(f"invalid artifact URI: {uri!r}")
        if not isinstance(reference, str):
            claimed = str(reference.get("sha256", ""))
            if claimed != digest:
                raise ArtifactCorruptionError("artifact URI and sha256 disagree")
        return digest

    def put_bytes(
        self,
        data: bytes,
        *,
        media_type: str = "application/octet-stream",
        logical_name: str | None = None,
    ) -> ArtifactRef:
        if not isinstance(data, bytes):
            raise TypeError("artifact data must be bytes")
        if not media_type.strip():
            raise ValueError("media_type is required")
        digest = hashlib.sha256(data).hexdigest()
        destination = self._path_for_digest(digest)
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)

        if destination.exists():
            if hashlib.sha256(destination.read_bytes()).hexdigest() != digest:
                raise ArtifactCorruptionError(
                    f"existing content does not match its digest: {destination}"
                )
        else:
            temporary_name: str | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="wb", dir=destination.parent, prefix=".artifact-", delete=False
                ) as temporary:
                    temporary.write(data)
                    temporary.flush()
                    os.fsync(temporary.fileno())
                    temporary_name = temporary.name
                try:
                    os.link(temporary_name, destination)
                except FileExistsError:
                    if hashlib.sha256(destination.read_bytes()).hexdigest() != digest:
                        raise ArtifactCorruptionError(
                            f"racing artifact write produced different content: {destination}"
                        )
            finally:
                if temporary_name and os.path.exists(temporary_name):
                    os.unlink(temporary_name)

        created_at = datetime.fromtimestamp(
            destination.stat().st_mtime, tz=timezone.utc
        ).isoformat().replace("+00:00", "Z")
        reference: ArtifactRef = {
            "uri": self._uri(digest),
            "sha256": digest,
            "size_bytes": len(data),
            "media_type": media_type,
            "created_at": created_at,
        }
        if logical_name:
            reference["logical_name"] = logical_name
        return reference

    def put_text(
        self,
        text: str,
        *,
        media_type: str = "text/plain; charset=utf-8",
        logical_name: str | None = None,
    ) -> ArtifactRef:
        return self.put_bytes(
            text.encode("utf-8"), media_type=media_type, logical_name=logical_name
        )

    def put_json(
        self,
        value: Any,
        *,
        logical_name: str | None = None,
    ) -> ArtifactRef:
        # JSON artifacts are part of the same non-secret durability boundary as
        # checkpoints and the action ledger.  Keep the check here as a backstop
        # for adapters that use the store directly instead of the coordinator.
        from spp._core.nodes.shared.validators import assert_no_secret_fields

        assert_no_secret_fields(value, path="artifact")
        encoded = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return self.put_bytes(
            encoded,
            media_type="application/json",
            logical_name=logical_name,
        )

    def read_bytes(self, reference: Mapping[str, Any] | str) -> bytes:
        digest = self._digest_from_ref(reference)
        path = self._path_for_digest(digest)
        if not path.is_file():
            raise ArtifactNotFoundError(self._uri(digest))
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ArtifactCorruptionError(f"artifact failed digest verification: {path}")
        if not isinstance(reference, str):
            claimed_size = reference.get("size_bytes")
            if claimed_size is not None and claimed_size != len(data):
                raise ArtifactCorruptionError("artifact size does not match its reference")
        return data

    def read_json(self, reference: Mapping[str, Any] | str) -> Any:
        return json.loads(self.read_bytes(reference).decode("utf-8"))

    def exists(self, reference: Mapping[str, Any] | str) -> bool:
        digest = self._digest_from_ref(reference)
        return self._path_for_digest(digest).is_file()
