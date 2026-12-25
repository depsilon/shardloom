# SPDX-License-Identifier: Apache-2.0
"""Translate a host envelope to the existing ShardLoom allocation and spill policy."""

from __future__ import annotations

import math
import os
from pathlib import Path
from typing import Any, Callable

from ._compat import dataclass
from .execution_resources import (
    BYTES_PER_GIB,
    ExecutionResourceLimits,
    ExecutionResources,
    ShardLoomResourceConfigurationError,
)


@dataclass(frozen=True, slots=True)
class FoundryResourceProfile:
    """Mapped container allocation leaving explicit headroom for Python and exchange."""

    container_memory_bytes: int
    engine_memory_bytes: int
    reserved_headroom_bytes: int
    max_parallelism: int
    spill_dir: Path | None
    execution_resources: ExecutionResources
    engine_credit_is_container_ceiling: bool = False
    spill_quota_bytes: int | None = None
    spill_buffer_bytes: int | None = None

    def __post_init__(self) -> None:
        resource = self.execution_resources
        ceiling = ExecutionResourceLimits(self.engine_memory_bytes, self.max_parallelism)
        if (self.engine_credit_is_container_ceiling or self.reserved_headroom_bytes <= 0
                or self.engine_memory_bytes + self.reserved_headroom_bytes != self.container_memory_bytes
                or resource.memory_bytes != self.engine_memory_bytes
                or resource.max_parallelism != self.max_parallelism or resource.limits != ceiling):
            raise ShardLoomResourceConfigurationError("inconsistent Foundry container allocation")
        if self.spill_buffer_bytes is not None or self.spill_quota_bytes is not None:
            if self.spill_dir is None:
                raise ShardLoomResourceConfigurationError("native spill requires a job-owned spill_dir")
            quota = _require_pos_int("spill_quota_bytes", self.spill_quota_bytes)
            buffer = _require_pos_int("spill_buffer_bytes", self.spill_buffer_bytes)
            if not (32 << 10) <= quota < (1 << 64) or not (1 << 20) <= buffer <= self.engine_memory_bytes:
                raise ShardLoomResourceConfigurationError(
                    "native spill requires >=32 KiB disk quota and a buffer of >=1 MiB within the engine grant"
                )

    def as_dict(self) -> dict[str, Any]:
        return {
            "container_memory_bytes": self.container_memory_bytes,
            "engine_memory_bytes": self.engine_memory_bytes,
            "reserved_headroom_bytes": self.reserved_headroom_bytes,
            "max_parallelism": self.max_parallelism,
            "spill_dir": str(self.spill_dir) if self.spill_dir is not None else None,
            "spill_quota_bytes": self.spill_quota_bytes,
            "spill_buffer_bytes": self.spill_buffer_bytes,
            "engine_credit_is_container_ceiling": self.engine_credit_is_container_ceiling,
            "memory_origin": self.execution_resources.memory_origin,
            "parallelism_origin": self.execution_resources.parallelism_origin,
        }


def _require_pos_int(name: str, value: object) -> int:
    if type(value) is not int or value <= 0:
        raise ShardLoomResourceConfigurationError(
            f"{name} must be a positive integer; booleans, floats, and strings are rejected"
        )
    return value


def map_foundry_resources(
    *,
    max_parallelism: int,
    container_memory_gb: int | None = None,
    container_memory_bytes: int | None = None,
    python_headroom_bytes: int | None = None,
    python_headroom_fraction: float = 0.25,
    spill_dir: str | os.PathLike[str] | None = None,
    spill_quota_bytes: int | None = None,
    spill_buffer_bytes: int | None = None,
    limits: ExecutionResourceLimits | None = None,
) -> FoundryResourceProfile:
    """Map an explicit container allocation into ShardLoom engine resources.

    A scratch directory alone does not authorize spill. Supply a disk quota
    and retained-buffer threshold to opt in to ShardLoom's native policy.
    Leaves measured room for the Python runtime, Arrow/IPC exchange, and codec
    owners, and never consults host OS memory or CPU counts.
    """

    if container_memory_gb is not None and container_memory_bytes is not None:
        raise ShardLoomResourceConfigurationError(
            "supply only one of container_memory_gb and container_memory_bytes"
        )
    if container_memory_gb is not None:
        total_bytes = _require_pos_int("container_memory_gb", container_memory_gb) * BYTES_PER_GIB
    elif container_memory_bytes is not None:
        total_bytes = _require_pos_int("container_memory_bytes", container_memory_bytes)
    else:
        raise ShardLoomResourceConfigurationError(
            "supply container_memory_gb or container_memory_bytes"
        )

    lanes = _require_pos_int("max_parallelism", max_parallelism)

    if python_headroom_bytes is not None:
        headroom = _require_pos_int("python_headroom_bytes", python_headroom_bytes)
        if headroom >= total_bytes:
            raise ShardLoomResourceConfigurationError(
                "python_headroom_bytes must be strictly less than container_memory_bytes"
            )
    else:
        if isinstance(python_headroom_fraction, bool) or not isinstance(
            python_headroom_fraction, (int, float)
        ):
            raise ShardLoomResourceConfigurationError(
                "python_headroom_fraction must be a finite number strictly between 0 and 1"
            )
        fraction = float(python_headroom_fraction)
        if not math.isfinite(fraction) or fraction <= 0.0 or fraction >= 1.0:
            raise ShardLoomResourceConfigurationError(
                "python_headroom_fraction must be strictly between 0 and 1"
            )
        min_floor = min(64 << 20, total_bytes // 4)
        headroom = max(int(total_bytes * fraction), min_floor)
        if headroom >= total_bytes or headroom <= 0:
            raise ShardLoomResourceConfigurationError(
                "computed headroom leaves zero engine memory for ShardLoom"
            )

    engine_bytes = total_bytes - headroom
    resolved_spill: Path | None = None
    if spill_dir is not None:
        if not isinstance(spill_dir, (str, os.PathLike)) or not os.fspath(spill_dir).strip():
            raise ShardLoomResourceConfigurationError("spill_dir must be a filesystem path")
        resolved_spill = Path(spill_dir).absolute()

    ceiling = ExecutionResourceLimits(engine_bytes, lanes)
    if limits is not None:
        ceiling = ceiling.intersect(limits)
    execution_resources = ExecutionResources(
        engine_bytes,
        lanes,
        memory_origin="platform",
        parallelism_origin="platform",
        limits=ceiling,
    )
    return FoundryResourceProfile(
        container_memory_bytes=total_bytes,
        engine_memory_bytes=engine_bytes,
        reserved_headroom_bytes=headroom,
        max_parallelism=lanes,
        spill_dir=resolved_spill,
        spill_quota_bytes=spill_quota_bytes,
        spill_buffer_bytes=spill_buffer_bytes,
        execution_resources=execution_resources,
        engine_credit_is_container_ceiling=False,
    )


class JobResources:
    """One transform's host exchange and sequential native spill receipts."""

    def __init__(self, profile: FoundryResourceProfile, scratch: Path) -> None:
        self.profile = profile
        self.spill = None
        if profile.spill_quota_bytes is not None:
            directory = scratch / "spill"
            directory.mkdir()
            self.spill = {
                "workspace": str(directory.resolve()),
                "quota_bytes": profile.spill_quota_bytes, "buffer_bytes": profile.spill_buffer_bytes,
            }
        self._files: list[tuple[Any, str, float | None]] = []
        self.file_view_checks: list[Callable[[], None]] = []
        self.arrow_bytes = 0
        self.actions = self.runs = self.peak = 0

    def as_dict(self) -> dict[str, Any]:
        return dict(
            self.profile.as_dict(), arrow_exchange_bytes=self.arrow_bytes,
            spill_actions_checked=self.actions, spill_runs_written=self.runs, spill_peak_disk_bytes=self.peak,
        )

    def retain_files(self, frame: Any) -> tuple[Any, str, float | None]:
        """Hold roots and file identities, without holding a plan, result or reader."""
        from ._native_generation import local_generation
        from .foundry import FoundryBoundaryError

        generation = local_generation(frame, inspect_only=False)
        if generation is None:
            raise FoundryBoundaryError("SL_FOUNDRY_RESOURCE_MISMATCH", "missing native file generation")
        sources, digest, _, timeout = generation
        held = sources, digest, timeout
        self._files.append(held)
        return held

    def check_plan(self, frame: Any) -> None:
        from ._native_generation import files_covered_by
        from .foundry import FoundryBoundaryError

        if not files_covered_by(frame, [sources for sources, _, _ in self._files], spill=self.spill):
            raise FoundryBoundaryError(
                "SL_FOUNDRY_UNDECLARED_SOURCE", "the result plan contains an undeclared file input",
                suggested_next_step="Use the supplied relations with their declared formats and schemas.",
                category="security",
            )

    def verify_files(self) -> None:
        for check in self.file_view_checks:
            check()
        for generation in self._files:
            self.verify_generation(generation)

    @staticmethod
    def verify_generation(generation: tuple[Any, str, float | None]) -> None:
        from ._native_generation import generation_matches
        from .errors import ShardLoomCommandError
        from .foundry import FoundryBoundaryError

        try:
            if generation_matches(*generation):
                return
        except ShardLoomCommandError as exc:
            if not any(item.code == "SL_INVALID_INPUT" for item in exc.diagnostics):
                raise
        raise FoundryBoundaryError(
            "SL_FOUNDRY_RESOURCE_MISMATCH", "staged files or their membership changed"
        )

    def _check_bytes(self, size: int) -> None:
        from .foundry import FoundryBoundaryError

        if self.arrow_bytes + size > self.profile.reserved_headroom_bytes:
            raise FoundryBoundaryError(
                "SL_FOUNDRY_EXCHANGE_BUDGET", "Arrow exchange exceeds the declared job headroom",
                suggested_next_step="Use a file-backed handle or increase the declared headroom.",
                category="resource",
            )

    def admit_table(self, table: Any) -> None:
        # Count referenced backing buffers, including dictionaries and slice
        # parents. The host already allocated any table returned by arrow().
        import pyarrow as pa
        from .foundry import FoundryBoundaryError

        if not isinstance(table, (pa.Table, pa.RecordBatch)):
            raise FoundryBoundaryError("SL_FOUNDRY_INPUT_ERROR", "expected an Arrow table or record batch")
        size = table.get_total_buffer_size()
        self._check_bytes(size)
        self.arrow_bytes += size

    def export(self, result: Any) -> Any:
        # Reject an oversized native owner before allocating Arrow storage.
        # Arrow layout can differ, so check the actual handoff as well.
        retained = result.envelope.field_int("relational_output_buffer_bytes")
        if retained is not None:
            self._check_bytes(retained)
        table = result.to_arrow()
        self.admit_table(table)
        return table

    def verify(self, result: Any) -> None:
        if self.spill is None:
            return
        from .foundry import FoundryBoundaryError

        envelope = result.envelope
        peak = envelope.field_int("relational_spill_peak_disk_bytes")
        runs = envelope.field_int("relational_spill_runs_written")
        if (envelope.field_bool("relational_spill_requested") is not True
                or envelope.field_bool("relational_spill_owned_cleanup_completed") is not True
                or envelope.field("relational_spill_workspace") != self.spill["workspace"]
                or envelope.field_int("relational_spill_quota_bytes") != self.spill["quota_bytes"]
                or envelope.field_int("relational_spill_buffer_bytes") != self.spill["buffer_bytes"]
                or peak is None or not 0 <= peak <= self.spill["quota_bytes"]
                or runs is None or runs < 0):
            raise FoundryBoundaryError(
                "SL_FOUNDRY_SPILL_INVALID", "native spill policy or cleanup receipt is incomplete",
                category="execution",
            )
        self.actions += 1
        self.runs += runs
        self.peak = max(self.peak, peak)
