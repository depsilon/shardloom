# SPDX-License-Identifier: Apache-2.0
"""File fingerprints and prepared Vortex state for explicit session preparation."""

from __future__ import annotations

from typing import Any

from . import client as _client
from . import models as _models
from ._compat import dataclass


@dataclass(frozen=True, slots=True)
class LocalFileFingerprint:
    """Evidence-safe local path fingerprint used for session reuse decisions."""

    path: str
    exists: bool
    size_bytes: int | None
    mtime_ns: int | None
    content_digest: str | None
    fingerprint_kind: str = "local_file_size_mtime"
    identity_source: str = "local_file_metadata"
    tree_walk_performed: bool = False
    files_walked: int = 0
    stats_performed: int = 0

    @property
    def reuse_digest(self) -> str:
        """Return a stable digest over the fingerprint tuple."""

        import hashlib

        parts = (
            self.fingerprint_kind,
            self.path,
            "exists" if self.exists else "missing",
            "" if self.size_bytes is None else str(self.size_bytes),
            "" if self.mtime_ns is None else str(self.mtime_ns),
            "" if self.content_digest is None else self.content_digest,
            self.identity_source,
            str(self.tree_walk_performed).lower(),
            str(self.files_walked),
            str(self.stats_performed),
        )
        payload = "\0".join(parts).encode("utf-8")
        return "sha256:" + hashlib.sha256(payload).hexdigest()


@dataclass(frozen=True, slots=True)
class SessionPreparedState:
    """Prepared-state handle returned by a `ShardLoomSession` prepare call."""

    session_id: str
    report: _client.VortexIngestSmokeReport
    reuse_hit: bool
    reuse_reason: str
    source_fingerprint: LocalFileFingerprint
    target_fingerprint: LocalFileFingerprint

    @property
    def session_state_scope(self) -> str:
        """Return the scope for this session-owned state."""

        return "in_process_python_local"

    @property
    def prepared_state_id(self) -> str:
        """Return the underlying `VortexPreparedState` identifier."""

        return self.report.prepared_state_id

    @property
    def prepared_state_digest(self) -> str:
        """Return the underlying `VortexPreparedState` digest."""

        return self.report.prepared_state_digest

    @property
    def source_state_id(self) -> str | None:
        """Return the SourceState identifier when the CLI emitted one."""

        return self.report.envelope.field("source_state_id")

    @property
    def source_state_digest(self) -> str | None:
        """Return the SourceState digest when the CLI emitted one."""

        return self.report.envelope.field("source_state_digest")

    @property
    def source_state_reuse_hit(self) -> bool:
        """Whether this session reused the source/prepared-state pair."""

        return self.reuse_hit

    @property
    def prepared_state_reuse_hit(self) -> bool:
        """Whether this session reused the prepared Vortex artifact."""

        return self.reuse_hit

    @property
    def source_state_reuse_reason(self) -> str:
        """Return the source-state reuse or invalidation reason."""

        return self.reuse_reason

    @property
    def prepared_state_reuse_reason(self) -> str:
        """Return the prepared-state reuse or invalidation reason."""

        return self.reuse_reason

    @property
    def fallback_attempted(self) -> bool:
        """Whether fallback execution was attempted."""

        return self.report.fallback_attempted

    @property
    def external_engine_invoked(self) -> bool:
        """Whether an external engine was invoked."""

        return self.report.external_engine_invoked

    @property
    def claim_gate_status(self) -> str:
        """Return the underlying claim-gate status."""

        return self.report.claim_gate_status

    @property
    def runtime_validation(self) -> _models.RuntimeEnvelopeValidationReport:
        """Validate the prepared-state envelope before using it as runtime evidence."""

        return self.report.envelope.runtime_execution_validation(
            surface_id="python_session_prepared_state",
            execution_mode=self.report.envelope.field("execution_mode") or "vortex_ingest",
        )

    def evidence(self) -> dict[str, Any]:
        """Return a compact session reuse evidence dictionary."""

        return {
            "session_id": self.session_id,
            "session_state_scope": self.session_state_scope,
            "source_state_id": self.source_state_id,
            "source_state_digest": self.source_state_digest,
            "prepared_state_id": self.prepared_state_id,
            "prepared_state_digest": self.prepared_state_digest,
            "source_state_reuse_hit": self.source_state_reuse_hit,
            "prepared_state_reuse_hit": self.prepared_state_reuse_hit,
            "reuse_reason": self.reuse_reason,
            "source_fingerprint_kind": self.source_fingerprint.fingerprint_kind,
            "source_fingerprint_identity_source": self.source_fingerprint.identity_source,
            "source_fingerprint_tree_walk_performed": (
                self.source_fingerprint.tree_walk_performed
            ),
            "source_fingerprint_files_walked": self.source_fingerprint.files_walked,
            "source_fingerprint_stats_performed": self.source_fingerprint.stats_performed,
            "source_content_digest": self.source_fingerprint.content_digest,
            "source_size": self.source_fingerprint.size_bytes,
            "source_mtime": self.source_fingerprint.mtime_ns,
            "prepared_artifact_content_digest": self.target_fingerprint.content_digest,
            "prepared_artifact_size": self.target_fingerprint.size_bytes,
            "fallback_attempted": self.fallback_attempted,
            "external_engine_invoked": self.external_engine_invoked,
            "claim_gate_status": self.claim_gate_status,
        }


@dataclass(frozen=True, slots=True)
class _PreparedCacheEntry:
    report: _client.VortexIngestSmokeReport
    source_fingerprint: LocalFileFingerprint
    target_fingerprint: LocalFileFingerprint


def _metadata_matches(
    stored: LocalFileFingerprint,
    current: LocalFileFingerprint,
) -> bool:
    return (
        stored.path == current.path
        and stored.exists == current.exists
        and stored.size_bytes == current.size_bytes
        and stored.mtime_ns == current.mtime_ns
    )


def _reuse_reason_from_metadata(
    entry: _PreparedCacheEntry,
    *,
    source_fingerprint: LocalFileFingerprint,
    target_fingerprint: LocalFileFingerprint,
) -> str:
    if not source_fingerprint.exists:
        return "source_fingerprint_missing"
    if not target_fingerprint.exists:
        return "prepared_artifact_missing"
    if not _metadata_matches(entry.source_fingerprint, source_fingerprint):
        return "source_fingerprint_changed"
    if not _metadata_matches(entry.target_fingerprint, target_fingerprint):
        return "prepared_artifact_fingerprint_changed"
    return "source_and_prepared_artifact_fingerprints_match"
