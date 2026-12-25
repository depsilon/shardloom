# SPDX-License-Identifier: Apache-2.0
"""Optional AI data preparation, dataset delivery, and retrieval module.

This submodule connects ShardLoom's native SQL/DataFrame execution, native
Arrow C stream export, ASOF point-in-time joins, and vector expressions to
CPU model-ready batches, streaming/indexed dataset loaders, persisted fitted
feature preparation, exact filtered retrieval, lexical/hybrid search, and
evaluated compact int8 vector representations.

Importing this module is lazy and side-effect-free: ``pyarrow``, ``numpy``,
``pandas``, ``torch``, ``datasets``, ``shardloom._native``, and query modules are
imported only when requested at execution boundaries. No Spark, DataFusion,
DuckDB, Polars, or other external engine fallback is ever attempted.
"""

from __future__ import annotations

from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, AIWorkflowError, _validate_identifier
from ._compact_vectors import COMPACT_VECTOR_EVAL_SCHEMA_VERSION, evaluate_scalar_quantized_retrieval
from ._feature_pipeline import FITTED_PIPELINE_SCHEMA_VERSION, FeaturePipelineSpec, FittedFeaturePipeline
from ._lexical_index import LEXICAL_INDEX_SCHEMA_VERSION, LexicalIndex
from ._model_batches import ModelReadyBatch, TypedBatchSpec, deliver_typed_batches
from ._model_datasets import IndexedDataset, StreamingDataset
from ._source_generation import SourceGenerationToken
from ._retrieval import VectorRetrievalSpec, exact_vector_search, hybrid_search


def as_torch_iterable_dataset(streaming_ds: StreamingDataset) -> Any:
    """Yield model batches with DataLoader(batch_size=None).

    Each stream has one producer. Spawned workers require a serializable
    factory that creates the plan in the worker. Use num_workers=0 for live
    native handles, or an indexed dataset for parallel sampling.
    """
    try:
        from ._torch_datasets import TorchStream
    except ImportError as error:
        raise AIWorkflowBoundaryError(
            "SL_AI_OPTIONAL_DEPENDENCY_MISSING", "as_torch_iterable_dataset requires torch"
        ) from error
    return TorchStream(streaming_ds)


def as_torch_map_dataset(indexed_ds: IndexedDataset) -> Any:
    """Sample retained results with DataLoader(batch_size=None) and scalar or grouped indices."""
    try:
        from ._torch_datasets import TorchIndex
    except ImportError as error:
        raise AIWorkflowBoundaryError(
            "SL_AI_OPTIONAL_DEPENDENCY_MISSING", "as_torch_map_dataset requires torch"
        ) from error
    return TorchIndex(indexed_ds)


def _model_tables(source: StreamingDataset):
    from contextlib import closing
    import pyarrow as pa

    with closing(iter(source)) as batches:
        for batch in batches:
            yield batch.batch_index, pa.Table.from_batches([batch.record_batch])


def as_hf_iterable_dataset(streaming_ds: StreamingDataset) -> Any:
    """Deliver Arrow tables with dataset.iter(batch_size=...) including ids and labels."""
    try:
        from datasets import IterableDataset
        from datasets.iterable_dataset import ArrowExamplesIterable
    except ImportError as error:
        raise AIWorkflowBoundaryError(
            "SL_AI_OPTIONAL_DEPENDENCY_MISSING",
            "as_hf_iterable_dataset requires datasets with an ArrowExamplesIterable provider",
        ) from error
    # The generator builder fingerprints its closure, including any live Rust
    # plan. Use the Arrow provider directly and leave conversion to the caller.
    tables = ArrowExamplesIterable(_model_tables, {"source": streaming_ds})
    return IterableDataset(tables).with_format("arrow")


# ---------------------------------------------------------------------------
# Group 3: Persisted fitted feature prep, splits, and point-in-time joins
# ---------------------------------------------------------------------------


def assign_deterministic_splits(
    ctx: Any,
    frame: Any,
    *,
    id_column: str,
    group_column: str | None = None,
    time_column: str | None = None,
    train_ratio: float = 0.7,
    val_ratio: float = 0.15,
    train_end: Any = None,
    validation_end: Any = None,
    seed: str = "shardloom-v1",
    split_column: str = "split",
) -> Any:
    """Lazily assign rows by cutoff or by a versioned, stable group bucket.

    Group nulls share one bucket. Time nulls go to test. Group assignments
    use ShardLoom's v1 typed key encoding. Regenerate persisted splits made
    with the previous Python representation before combining populations.
    """

    import shardloom as sl

    _validate_identifier(id_column, "id_column")
    _validate_identifier(split_column, "split_column")

    def invalid(message: str) -> AIWorkflowBoundaryError:
        return AIWorkflowBoundaryError("SL_AI_INVALID_SPLIT_CONFIG", message)

    if ctx.client is not frame.client:
        raise invalid("the input must belong to the supplied context")
    if (group_column is None) == (time_column is None):
        raise invalid("supply exactly one of group_column= or time_column=")
    if time_column is not None:
        _validate_identifier(time_column, "time_column")
    else:
        _validate_identifier(group_column, "group_column")
    if split_column in (id_column, group_column, time_column):
        raise invalid("split_column would replace the ID or split key")

    if time_column is not None:
        if train_end is None or validation_end is None:
            raise invalid("time_column splits require both train_end and validation_end cutoffs")
        try:
            ordered = train_end <= validation_end
        except TypeError as exc:
            raise invalid("time cutoffs must be comparable") from exc
        if not ordered:
            raise invalid("train_end must not be later than validation_end")
        time = sl.col(time_column)
        train, validation = time <= train_end, time <= validation_end
    else:
        from fractions import Fraction
        from .functions import stable_bucket

        if not isinstance(seed, str):
            raise invalid("seed must be a string")
        ratios = (train_ratio, val_ratio)
        if not all(type(x) in (int, float) and 0 <= x <= 1 for x in ratios):
            raise invalid("train_ratio and val_ratio must be finite numbers in [0, 1]")
        # Derive both cutoffs from decimal input, independent of binary
        # floating point rounding and the caller's decimal context.
        training, validating = (Fraction(str(x)) for x in ratios)
        if training + validating > 1:
            raise invalid("train_ratio and val_ratio cannot sum to more than 1")
        buckets = 10_000
        frame = frame.with_column(split_column, stable_bucket(group_column, buckets, seed))
        bucket = sl.col(split_column)
        train = bucket < int(training * buckets)
        validation = bucket < int((training + validating) * buckets)

    return frame.with_column(
        split_column,
        sl.case_when(train, "train", sl.case_when(validation, "validation", "test")),
    )


def point_in_time_feature_join(
    observations_frame: Any,
    features_frame: Any,
    *,
    entity_column: str,
    decision_time_column: str,
    availability_time_column: str,
    effective_time_column: str | None = None,
) -> Any:
    """Take the latest available feature whose optional effective date has arrived."""

    _validate_identifier(entity_column, "entity_column")
    _validate_identifier(decision_time_column, "decision_time_column")
    _validate_identifier(availability_time_column, "availability_time_column")
    if effective_time_column is not None:
        _validate_identifier(effective_time_column, "effective_time_column")
        if availability_time_column == effective_time_column:
            raise AIWorkflowBoundaryError(
                "SL_AI_AVAILABILITY_TIME_CONFLICT",
                "availability_time_column must represent when information became available, distinct from economic effective_time_column",
            )
    return observations_frame.join_asof(
        features_frame,
        left_on=decision_time_column,
        right_on=availability_time_column,
        right_valid_from=effective_time_column,
        by=entity_column,
    )


__all__ = (
    "AIWorkflowBoundaryError",
    "AIWorkflowError",
    "COMPACT_VECTOR_EVAL_SCHEMA_VERSION",
    "FITTED_PIPELINE_SCHEMA_VERSION",
    "FeaturePipelineSpec",
    "FittedFeaturePipeline",
    "IndexedDataset",
    "LEXICAL_INDEX_SCHEMA_VERSION",
    "LexicalIndex",
    "ModelReadyBatch",
    "SourceGenerationToken",
    "StreamingDataset",
    "TypedBatchSpec",
    "VectorRetrievalSpec",
    "as_hf_iterable_dataset",
    "as_torch_iterable_dataset",
    "as_torch_map_dataset",
    "assign_deterministic_splits",
    "deliver_typed_batches",
    "evaluate_scalar_quantized_retrieval",
    "exact_vector_search",
    "hybrid_search",
    "point_in_time_feature_join",
)
