# SPDX-License-Identifier: Apache-2.0
"""Epoch and retained-result ownership above the shared typed batch boundary."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from contextlib import closing
import hashlib
import os
from pathlib import Path
import random
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError
from ._compat import dataclass
from ._model_batches import (
    ModelReadyBatch,
    TypedBatchSpec,
    _delivery,
    _make_model_ready_batch,
    _validate_batch_size,
    _validated_batches,
)
from .errors import ShardLoomClosedError


@dataclass(frozen=True, slots=True)
class SourceGenerationToken:
    """Snapshot of backing source paths binding epoch/index validity to a generation."""

    snapshots: tuple[tuple[str, bool, int, int], ...]

    @classmethod
    def from_paths(cls, paths: Sequence[str | os.PathLike[str]]) -> SourceGenerationToken:
        snaps: list[tuple[str, bool, int, int]] = []
        for raw in paths:
            # Retain the caller's path so replacing a symlink is observable.
            path = Path(raw).absolute()
            if not path.exists():
                snaps.append((str(path), False, 0, 0))
                continue
            digest = hashlib.sha256()
            total_size = 0
            entries = [path]
            if path.is_dir():
                entries.extend(sorted(child for child in path.rglob("*") if child.is_file()))
            for entry in entries:
                st = entry.stat()
                if entry != path or path.is_file():
                    total_size += st.st_size
                identity = (os.fspath(entry.relative_to(path)), st.st_dev, st.st_ino,
                            st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                digest.update(repr(identity).encode("utf-8", "surrogateescape"))
            snaps.append((str(path), True, total_size, int.from_bytes(digest.digest(), "big")))
        return cls(snapshots=tuple(snaps))

    def verify_unchanged(self) -> None:
        current = SourceGenerationToken.from_paths([s[0] for s in self.snapshots])
        if current.snapshots != self.snapshots:
            raise AIWorkflowBoundaryError(
                "SL_AI_SOURCE_GENERATION_CHANGED",
                "underlying source changed or disappeared during active dataset epoch/index access",
                suggested_next_step="Re-open the dataset on the new committed source generation.",
            )


class StreamingDataset:
    """Epoch-reproducible streaming loader over an executed ShardLoom query plan."""

    def __init__(
        self,
        plan_factory: Callable[[], Any],
        batch_spec: TypedBatchSpec,
        *,
        batch_size: int = 256,
        drop_last: bool = False,
        shuffle_buffer_size: int = 0,
        seed: int = 0,
        epoch: int = 0,
        worker_id: int = 0,
        num_workers: int = 1,
        source_generation: SourceGenerationToken | None = None,
    ) -> None:
        _validate_batch_size(batch_size)
        if type(shuffle_buffer_size) is not int or shuffle_buffer_size < 0:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PARAM", "shuffle_buffer_size must be >= 0")
        if type(num_workers) is not int or num_workers <= 0:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PARAM", "num_workers must be positive")
        if type(worker_id) is not int or not 0 <= worker_id < num_workers:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PARAM", "worker_id must be in 0..num_workers")

        self._plan_factory = plan_factory
        self.batch_spec = batch_spec
        self.batch_size = batch_size
        self.drop_last = drop_last
        self.shuffle_buffer_size = shuffle_buffer_size
        self.shuffle_contract = "bounded_buffer_shuffle" if shuffle_buffer_size > 0 else "none"
        self.seed = seed
        self.epoch = epoch
        self.worker_id = worker_id
        self.num_workers = num_workers
        self.source_generation = source_generation
        self._closed = False
        self._active_readers: set[Any] = set()

    def __iter__(self) -> Iterator[ModelReadyBatch]:
        if self._closed:
            raise ShardLoomClosedError()
        if self.source_generation is not None:
            self.source_generation.verify_unchanged()

        reader = _delivery(
            self._plan_factory(), self.batch_spec, self.batch_size, self.drop_last,
            worker_id=self.worker_id, num_workers=self.num_workers,
            shuffle_buffer_size=self.shuffle_buffer_size,
            rng=random.Random(f"{self.seed}:{self.epoch}:{self.worker_id}") if self.shuffle_buffer_size else None,
        )
        self._active_readers.add(reader)
        try:
            with closing(reader):
                for batch in reader:
                    if self.source_generation is not None:
                        self.source_generation.verify_unchanged()
                    yield batch
                if not self._closed and self.source_generation is not None:
                    self.source_generation.verify_unchanged()
        finally:
            self._active_readers.discard(reader)

    def close(self) -> None:
        self._closed = True
        while self._active_readers:
            self._active_readers.pop().close()

    def __enter__(self) -> StreamingDataset:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()


def _retain_batches(batches: Iterator[Any], limit: int, pa: Any) -> Any:
    retained = []
    upper_bound = 0
    for batch in batches:
        retained.append(batch)
        # Fast admission for disjoint batches. On possible overflow, let
        # Arrow deduplicate buffers shared by slices and dictionaries.
        upper_bound += batch.get_total_buffer_size()
        if upper_bound > limit:
            upper_bound = pa.Table.from_batches(retained).get_total_buffer_size()
            if upper_bound > limit:
                raise AIWorkflowBoundaryError(
                    "SL_AI_INDEX_BUDGET", "retaining this result would exceed max_retained_bytes",
                    suggested_next_step="Select fewer columns or consume a StreamingDataset.",
                )
    return pa.Table.from_batches(retained)


class IndexedDataset:
    """Retain the validated result for sorted unique reads and ordered scatter.

    max_retained_bytes caps referenced Arrow buffers, including slice parents.
    The native execution budget still applies independently of this owner.
    """

    shuffle_contract = "full_epoch_permutation"

    def __init__(
        self,
        result_or_frame: Any,
        batch_spec: TypedBatchSpec,
        *,
        source_generation: SourceGenerationToken | None = None,
        max_retained_bytes: int | None = None,
    ) -> None:
        import pyarrow as pa

        if max_retained_bytes is not None and (type(max_retained_bytes) is not int or max_retained_bytes <= 0):
            raise AIWorkflowBoundaryError("SL_AI_INDEX_BUDGET", "max_retained_bytes must be a positive int")

        if source_generation is not None:
            source_generation.verify_unchanged()
        self.batch_spec = batch_spec
        self.source_generation = source_generation
        with closing(_validated_batches(result_or_frame, batch_spec, pa)) as batches:
            if max_retained_bytes is None:
                self._table = pa.Table.from_batches(batches)
            else:
                self._table = _retain_batches(batches, max_retained_bytes, pa)
        self.retained_bytes = self._table.get_total_buffer_size()
        if source_generation is not None:
            source_generation.verify_unchanged()
        self._closed = False
        self.last_unique_sorted_read: tuple[int, ...] = ()

    def _ensure_open(self) -> None:
        if self._closed:
            raise AIWorkflowBoundaryError(
                "SL_AI_DATASET_CLOSED",
                "IndexedDataset has been closed and released",
            )
        if self.source_generation is not None:
            self.source_generation.verify_unchanged()

    def __len__(self) -> int:
        self._ensure_open()
        return int(self._table.num_rows)

    def take_batch(self, indices: Sequence[int], *, batch_index: int = 0) -> ModelReadyBatch:
        self._ensure_open()
        import pyarrow as pa

        n = int(self._table.num_rows)
        norm: list[int] = []
        for idx in indices:
            if type(idx) is not int or not 0 <= idx < n:
                raise AIWorkflowBoundaryError(
                    "SL_AI_INDEX_OUT_OF_RANGE",
                    f"sample index {idx!r} out of range for dataset length {n}",
                )
            norm.append(idx)

        # Adhere strictly to sorted unique index contract before scattering to requested order.
        unique_sorted = sorted(set(norm))
        self.last_unique_sorted_read = tuple(unique_sorted)
        if not unique_sorted:
            empty_batch = pa.RecordBatch.from_pylist([], schema=self._table.schema)
            return _make_model_ready_batch(batch_index, empty_batch, self.batch_spec)

        unique_tbl = self._table.take(unique_sorted)
        if norm != unique_sorted:
            positions = {orig: pos for pos, orig in enumerate(unique_sorted)}
            unique_tbl = unique_tbl.take([positions[i] for i in norm])
        scattered = unique_tbl.combine_chunks().to_batches()[0]
        return _make_model_ready_batch(batch_index, scattered, self.batch_spec)

    def __getitem__(self, item: int | Sequence[int]) -> ModelReadyBatch:
        if type(item) is int:
            return self.take_batch([item])
        return self.take_batch(item)

    def epoch_indices(
        self,
        epoch: int = 0,
        *,
        seed: int = 0,
        shuffle: bool = True,
        worker_id: int = 0,
        num_workers: int = 1,
    ) -> list[int]:
        self._ensure_open()
        if type(num_workers) is not int or num_workers <= 0 or type(worker_id) is not int or not 0 <= worker_id < num_workers:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PARAM", "invalid worker_id/num_workers")
        all_indices = list(range(self._table.num_rows))
        if shuffle:
            random.Random(f"{seed}:{epoch}").shuffle(all_indices)
        return [idx for pos, idx in enumerate(all_indices) if pos % num_workers == worker_id]

    def iter_epoch_batches(
        self,
        batch_size: int,
        *,
        epoch: int = 0,
        seed: int = 0,
        shuffle: bool = True,
        drop_last: bool = False,
        worker_id: int = 0,
        num_workers: int = 1,
    ) -> Iterator[ModelReadyBatch]:
        _validate_batch_size(batch_size)
        indices = self.epoch_indices(
            epoch=epoch, seed=seed, shuffle=shuffle, worker_id=worker_id, num_workers=num_workers
        )
        b_idx = 0
        for pos in range(0, len(indices), batch_size):
            chunk = indices[pos : pos + batch_size]
            if len(chunk) < batch_size and drop_last:
                break
            yield self.take_batch(chunk, batch_index=b_idx)
            b_idx += 1

    def close(self) -> None:
        self._closed = True
        self._table = None
        self.retained_bytes = 0

    def __enter__(self) -> IndexedDataset:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
