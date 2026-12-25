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

from collections.abc import Mapping, Sequence, Set as AbstractSet
import hashlib
import json
import math
import os
from pathlib import Path
import re
import statistics
import tempfile
from typing import Any

from ._compat import dataclass
from ._vector import normalize_metadata as normalize_vector_metadata
from ._ai_contract import AIWorkflowBoundaryError, AIWorkflowError, _validate_identifier
from ._model_batches import ModelReadyBatch, TypedBatchSpec, deliver_typed_batches
from ._model_datasets import IndexedDataset, SourceGenerationToken, StreamingDataset

FITTED_PIPELINE_SCHEMA_VERSION = "shardloom.ai_fitted_feature_pipeline.v1"
LEXICAL_INDEX_SCHEMA_VERSION = "shardloom.ai_lexical_index.v1"
COMPACT_VECTOR_EVAL_SCHEMA_VERSION = "shardloom.ai_compact_vector_evaluation.v1"

_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_ALLOWED_VECTOR_METRICS = frozenset({"cosine", "l2", "dot"})
_ALLOWED_IMPUTE = frozenset({"mean", "median", "constant"})
_ALLOWED_SCALE = frozenset({"standard", "minmax", "none"})
_ALLOWED_FUSION = frozenset({"rrf", "weighted_sum"})


def _normalize_finite_vector(vector: Sequence[float]) -> tuple[float, ...]:
    if isinstance(vector, (str, bytes, bytearray)) or not isinstance(vector, Sequence) or not vector:
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_QUERY_VECTOR",
            "query_vector must be a non-empty sequence of finite numeric values",
        )
    values: list[float] = []
    for item in vector:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_QUERY_VECTOR",
                f"query_vector contains non-numeric element {item!r}",
            )
        fval = float(item)
        if not math.isfinite(fval):
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_QUERY_VECTOR",
                "query_vector must contain only finite floating-point numbers",
            )
        values.append(fval)
    return tuple(values)


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(payload, indent=2, sort_keys=True) + "\n"
    fd, tmp_name = tempfile.mkstemp(prefix=".sl-ai-", suffix=".json", dir=path.parent)
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_path, path)
    finally:
        tmp_path.unlink(missing_ok=True)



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


@dataclass(frozen=True, slots=True)
class FeaturePipelineSpec:
    """Declared numeric & categorical feature preparation contract."""

    numeric_columns: tuple[str, ...] = ()
    categorical_columns: tuple[str, ...] = ()
    impute_strategy: str = "mean"
    impute_constant: float = 0.0
    scale_strategy: str = "standard"
    unknown_category_id: int = 0
    null_category_id: int = -1
    algorithm_version: str = "shardloom.feature_prep.v1"

    def __post_init__(self) -> None:
        if not self.numeric_columns and not self.categorical_columns:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_FEATURE_SPEC",
                "FeaturePipelineSpec requires at least one numeric or categorical column",
            )
        for col in (*self.numeric_columns, *self.categorical_columns):
            _validate_identifier(col, "feature column")
        if self.impute_strategy not in _ALLOWED_IMPUTE:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_IMPUTE", f"invalid impute_strategy={self.impute_strategy!r}")
        if self.scale_strategy not in _ALLOWED_SCALE:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_SCALE", f"invalid scale_strategy={self.scale_strategy!r}")

    @property
    def feature_order(self) -> tuple[str, ...]:
        return (*self.numeric_columns, *self.categorical_columns)


@dataclass(frozen=True, slots=True)
class FittedFeaturePipeline:
    """Immutable fitted feature state saved/reopened across training and inference."""

    schema_version: str
    algorithm_version: str
    spec: FeaturePipelineSpec
    feature_order: tuple[str, ...]
    input_schema: tuple[tuple[str, str], ...]
    numeric_params: Mapping[str, Mapping[str, float]]
    category_vocabularies: Mapping[str, Mapping[str, int]]

    @classmethod
    def fit(cls, ctx: Any, train_frame: Any, spec: FeaturePipelineSpec) -> FittedFeaturePipeline:
        _ = ctx
        tbl = train_frame.collect(check=True).to_arrow()
        input_schema = tuple((field.name, str(field.type)) for field in tbl.schema)

        numeric_params: dict[str, dict[str, float]] = {}
        for col in spec.numeric_columns:
            raw_vals = [float(v) for v in tbl.column(col).to_pylist() if v is not None]
            if any(not math.isfinite(v) for v in raw_vals):
                raise AIWorkflowBoundaryError(
                    "SL_AI_NONFINITE_FEATURE",
                    f"training column {col!r} contains non-finite values",
                )
            if not raw_vals:
                fill_val = float(spec.impute_constant)
                center = fill_val
                scale = 1.0
            else:
                if spec.impute_strategy == "mean":
                    fill_val = float(statistics.fmean(raw_vals))
                elif spec.impute_strategy == "median":
                    fill_val = float(statistics.median(raw_vals))
                else:
                    fill_val = float(spec.impute_constant)

                imputed = [float(v) if v is not None else fill_val for v in tbl.column(col).to_pylist()]
                if spec.scale_strategy == "standard":
                    center = float(statistics.fmean(imputed))
                    std = float(statistics.pstdev(imputed))
                    scale = std if std > 0.0 else 1.0
                elif spec.scale_strategy == "minmax":
                    lo, hi = min(imputed), max(imputed)
                    center = float(lo)
                    scale = float(hi - lo) if hi > lo else 1.0
                else:
                    center = 0.0
                    scale = 1.0
            numeric_params[col] = {
                "impute_value": float(fill_val),
                "center": float(center),
                "scale": float(scale),
            }

        vocabs: dict[str, dict[str, int]] = {}
        for col in spec.categorical_columns:
            distinct_vals = sorted(
                {str(v) for v in tbl.column(col).to_pylist() if v is not None}
            )
            vocabs[col] = {val: idx + 1 for idx, val in enumerate(distinct_vals)}

        return cls(
            schema_version=FITTED_PIPELINE_SCHEMA_VERSION,
            algorithm_version=spec.algorithm_version,
            spec=spec,
            feature_order=spec.feature_order,
            input_schema=input_schema,
            numeric_params=numeric_params,
            category_vocabularies=vocabs,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "algorithm_version": self.algorithm_version,
            "spec": {
                "numeric_columns": list(self.spec.numeric_columns),
                "categorical_columns": list(self.spec.categorical_columns),
                "impute_strategy": self.spec.impute_strategy,
                "impute_constant": self.spec.impute_constant,
                "scale_strategy": self.spec.scale_strategy,
                "unknown_category_id": self.spec.unknown_category_id,
                "null_category_id": self.spec.null_category_id,
                "algorithm_version": self.spec.algorithm_version,
            },
            "feature_order": list(self.feature_order),
            "input_schema": [
                {"name": name, "type": dtype} for name, dtype in self.input_schema
            ],
            "numeric_params": {k: dict(v) for k, v in self.numeric_params.items()},
            "category_vocabularies": {k: dict(v) for k, v in self.category_vocabularies.items()},
        }

    def save(self, path: str | os.PathLike[str]) -> Path:
        target = Path(path)
        _atomic_write_json(target, self.to_dict())
        return target

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> FittedFeaturePipeline:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if payload.get("schema_version") != FITTED_PIPELINE_SCHEMA_VERSION:
            raise AIWorkflowBoundaryError(
                "SL_AI_CORRUPT_PIPELINE",
                f"unexpected fitted pipeline schema_version={payload.get('schema_version')!r}",
            )
        raw_spec = payload["spec"]
        spec = FeaturePipelineSpec(
            numeric_columns=tuple(raw_spec["numeric_columns"]),
            categorical_columns=tuple(raw_spec["categorical_columns"]),
            impute_strategy=raw_spec["impute_strategy"],
            impute_constant=float(raw_spec["impute_constant"]),
            scale_strategy=raw_spec["scale_strategy"],
            unknown_category_id=int(raw_spec["unknown_category_id"]),
            null_category_id=int(raw_spec["null_category_id"]),
            algorithm_version=str(raw_spec["algorithm_version"]),
        )
        return cls(
            schema_version=payload["schema_version"],
            algorithm_version=payload["algorithm_version"],
            spec=spec,
            feature_order=tuple(payload["feature_order"]),
            input_schema=tuple((row["name"], row["type"]) for row in payload["input_schema"]),
            numeric_params=payload["numeric_params"],
            category_vocabularies=payload["category_vocabularies"],
        )

    def transform(self, ctx: Any, frame: Any) -> Any:
        """Apply frozen parameters cleanly through ShardLoom without refitting."""

        import shardloom as sl

        cur = frame
        # 1. Numeric imputation (single-branch SQL CASE WHEN)
        if self.spec.numeric_columns:
            for col in self.spec.numeric_columns:
                p = self.numeric_params[col]
                cur = cur.with_column(
                    f"__imp_{col}",
                    sl.case_when(sl.col(col).is_null(), p["impute_value"], sl.col(col)),
                )
            # 2. Deterministic scaling over imputed column
            for col in self.spec.numeric_columns:
                p = self.numeric_params[col]
                center, scale = p["center"], p["scale"]
                cur = cur.with_column(col, (sl.col(f"__imp_{col}") - center) / scale)

        # 3. Deterministic semantic categorical encoding via chained single-branch case_when
        for col in self.spec.categorical_columns:
            vocab = self.category_vocabularies[col]
            out_col = f"__cat_{col}"
            cur = cur.with_column(
                out_col,
                sl.case_when(
                    sl.col(col).is_null(),
                    self.spec.null_category_id,
                    self.spec.unknown_category_id,
                ),
            )
            for cat_val, cat_id in vocab.items():
                cur = cur.with_column(
                    out_col,
                    sl.case_when(sl.col(col) == cat_val, cat_id, sl.col(out_col)),
                )
            cur = cur.with_column(col, sl.col(out_col))

        return cur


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
    """Assign reproducible leakage-free train/validation/test splits via ShardLoom."""

    import shardloom as sl

    _validate_identifier(id_column, "id_column")
    _validate_identifier(split_column, "split_column")
    if (group_column is None) == (time_column is None):
        raise AIWorkflowBoundaryError(
            "SL_AI_INVALID_SPLIT_CONFIG",
            "supply exactly one of group_column= or time_column=",
        )

    if time_column is not None:
        _validate_identifier(time_column, "time_column")
        if train_end is None or validation_end is None:
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_SPLIT_CONFIG",
                "time_column splits require both train_end and validation_end cutoffs",
            )
        cur = frame.with_column(
            split_column,
            sl.case_when(sl.col(time_column) <= train_end, "train", "test"),
        )
        return cur.with_column(
            split_column,
            sl.case_when(
                (sl.col(time_column) > train_end) & (sl.col(time_column) <= validation_end),
                "validation",
                sl.col(split_column),
            ),
        )

    assert group_column is not None
    _validate_identifier(group_column, "group_column")
    distinct_groups = (
        ctx.sql(f"SELECT DISTINCT {group_column} AS __g FROM s", relations={"s": frame})
        .collect(check=True)
        .to_arrow()
        .column("__g")
        .to_pylist()
    )
    import pyarrow as pa

    assigned: list[dict[str, Any]] = []
    train_cut = int(train_ratio * 10_000)
    val_cut = int((train_ratio + val_ratio) * 10_000)
    for gval in distinct_groups:
        digest = hashlib.sha256(f"{seed}:{gval!r}".encode("utf-8")).hexdigest()
        bucket = int(digest[:8], 16) % 10_000
        if bucket < train_cut:
            label = "train"
        elif bucket < val_cut:
            label = "validation"
        else:
            label = "test"
        assigned.append({"__g": gval, split_column: label})

    if not assigned:
        return frame.with_column(split_column, sl.case_when(sl.col(id_column).is_null(), "train", "train"))

    sample_tbl = frame.limit(0).collect(check=True).to_arrow()
    g_type = sample_tbl.schema.field(group_column).type
    map_table = pa.Table.from_pylist(
        assigned,
        schema=pa.schema([pa.field("__g", g_type), pa.field(split_column, pa.string())]),
    )
    map_frame = ctx.from_arrow_table(map_table)
    # Build explicit projection preserving all source columns cleanly.
    src_cols = ", ".join(f"s.{c} AS {c}" for c in sample_tbl.schema.names if c != split_column)
    return ctx.sql(
        f"SELECT {src_cols}, m.{split_column} AS {split_column} "
        f"FROM s AS s JOIN m AS m ON s.{group_column} = m.__g",
        relations={"s": frame, "m": map_frame},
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
    """Point-in-time ASOF join keyed strictly on application availability time."""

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
        by=entity_column,
    )


# ---------------------------------------------------------------------------
# Group 4: Exact filtered vector retrieval + late payload fetch
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class VectorRetrievalSpec:
    """Exact vector search specification over an eligible population."""

    id_column: str
    vector_column: str
    query_vector: Sequence[float]
    k: int
    metric: str = "cosine"
    dimensions: int | None = None
    embedding_space: str | None = None
    expected_embedding_space: str | None = None
    eligibility_predicate: Any = None
    payload_columns: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _validate_identifier(self.id_column, "id_column")
        _validate_identifier(self.vector_column, "vector_column")
        norm_vec = _normalize_finite_vector(self.query_vector)
        object.__setattr__(self, "query_vector", norm_vec)

        if type(self.k) is not int or self.k <= 0:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_K", "k must be a positive integer")
        metric = str(self.metric).strip().lower()
        if metric not in _ALLOWED_VECTOR_METRICS:
            raise AIWorkflowBoundaryError(
                "SL_AI_UNSUPPORTED_METRIC",
                f"unsupported metric={self.metric!r}; expected one of {sorted(_ALLOWED_VECTOR_METRICS)}",
            )
        object.__setattr__(self, "metric", metric)

        if self.dimensions is not None:
            if type(self.dimensions) is not int or self.dimensions <= 0:
                raise AIWorkflowBoundaryError("SL_AI_INVALID_DIMENSIONS", "dimensions must be positive")
            if len(norm_vec) != self.dimensions:
                raise AIWorkflowBoundaryError(
                    "SL_AI_DIMENSION_MISMATCH",
                    f"query_vector has {len(norm_vec)} dimensions, expected {self.dimensions}",
                )

        if (
            self.embedding_space is not None
            and self.expected_embedding_space is not None
            and self.embedding_space != self.expected_embedding_space
        ):
            raise AIWorkflowBoundaryError(
                "SL_AI_EMBEDDING_SPACE_MISMATCH",
                f"embedding_space={self.embedding_space!r} does not match expected={self.expected_embedding_space!r}",
            )

        if metric == "cosine" and math.fsum(x * x for x in norm_vec) == 0.0:
            raise AIWorkflowBoundaryError(
                "SL_AI_ZERO_NORM_QUERY",
                "cosine similarity query_vector must have non-zero Euclidean norm",
            )

        for col in self.payload_columns:
            _validate_identifier(col, "payload column")


def exact_vector_search(
    ctx: Any,
    frame: Any,
    spec: VectorRetrievalSpec,
) -> tuple[Any, dict[str, Any]]:
    """Run exact filtered native vector scoring, deterministic top-K, and late payload fetch."""

    import shardloom as sl
    from shardloom import functions as F

    eligible = frame if spec.eligibility_predicate is None else frame.filter(spec.eligibility_predicate)
    query_arr = F.array(list(spec.query_vector))
    if spec.metric == "cosine":
        score_expr = F.vector_cosine_similarity(sl.col(spec.vector_column), query_arr)
        order_dir = "DESC"
    elif spec.metric == "l2":
        score_expr = F.vector_l2_distance(sl.col(spec.vector_column), query_arr)
        order_dir = "ASC"
    else:
        score_expr = F.vector_dot(sl.col(spec.vector_column), query_arr)
        order_dir = "DESC"

    # Score only (id, score) over the eligible population; payloads stay unmaterialized until after top-K.
    scored = eligible.select(sl.col(spec.id_column), score_expr.alias("__score"))
    topk_frame = ctx.sql(
        f"SELECT {spec.id_column}, __score AS score FROM s "
        f"WHERE __score IS NOT NULL ORDER BY __score {order_dir}, {spec.id_column} ASC LIMIT {spec.k}",
        relations={"s": scored},
    )

    if spec.payload_columns:
        payload_select = ", ".join(f"p.{col} AS {col}" for col in spec.payload_columns)
        payload_source = eligible.select(spec.id_column, *(sl.col(c) for c in spec.payload_columns))
        final_frame = ctx.sql(
            f"SELECT t.{spec.id_column} AS {spec.id_column}, t.score AS score, {payload_select} "
            f"FROM t AS t JOIN p AS p ON t.{spec.id_column} = p.{spec.id_column} "
            f"ORDER BY t.score {order_dir}, t.{spec.id_column} ASC",
            relations={"t": topk_frame, "p": payload_source},
        )
    else:
        final_frame = topk_frame

    result = final_frame.collect(check=True)
    report = {
        "exact": True,
        "metric": spec.metric,
        "k": spec.k,
        "dimensions": len(spec.query_vector),
        "embedding_space": spec.embedding_space,
        "eligibility_applied_before_topk": True,
        "late_payload_fetch": bool(spec.payload_columns),
        "fallback_attempted": False,
        "external_engine_invoked": False,
    }
    return result, report


# ---------------------------------------------------------------------------
# Group 5: Lexical BM25, hybrid retrieval, and compact int8 evaluation
# ---------------------------------------------------------------------------


def _tokenize_text(text: str, *, lowercase: bool = True) -> list[str]:
    normalized = text.lower() if lowercase else text
    return _TOKEN_RE.findall(normalized)


class LexicalIndex:
    """Generation-bound inverted BM25 index with declared tokenization & eligibility filter."""

    def __init__(
        self,
        *,
        index_id: str,
        id_column: str,
        text_column: str,
        lowercase: bool,
        doc_lengths: Mapping[Any, int],
        inverted_postings: Mapping[str, Mapping[Any, int]],
        avg_doc_length: float,
        source_generation: SourceGenerationToken | None = None,
    ) -> None:
        self.index_id = index_id
        self.id_column = id_column
        self.text_column = text_column
        self.lowercase = lowercase
        self.doc_lengths = dict(doc_lengths)
        self.inverted_postings = {term: dict(p) for term, p in inverted_postings.items()}
        self.avg_doc_length = float(avg_doc_length)
        self.source_generation = source_generation

    @classmethod
    def build(
        cls,
        ctx: Any,
        frame: Any,
        *,
        id_column: str,
        text_column: str,
        index_id: str = "default",
        lowercase: bool = True,
        source_generation: SourceGenerationToken | None = None,
    ) -> LexicalIndex:
        import shardloom as sl

        _ = ctx
        _validate_identifier(id_column, "id_column")
        _validate_identifier(text_column, "text_column")
        if source_generation is not None:
            source_generation.verify_unchanged()

        tbl = frame.select(sl.col(id_column), sl.col(text_column)).collect(check=True).to_arrow()
        doc_lengths: dict[Any, int] = {}
        postings: dict[str, dict[Any, int]] = {}
        total_len = 0
        for row in tbl.to_pylist():
            doc_id = row[id_column]
            raw_text = row[text_column]
            tokens = _tokenize_text("" if raw_text is None else str(raw_text), lowercase=lowercase)
            doc_lengths[doc_id] = len(tokens)
            total_len += len(tokens)
            for tok in tokens:
                term_map = postings.setdefault(tok, {})
                term_map[doc_id] = term_map.get(doc_id, 0) + 1

        avg_len = (total_len / len(doc_lengths)) if doc_lengths else 0.0
        return cls(
            index_id=index_id,
            id_column=id_column,
            text_column=text_column,
            lowercase=lowercase,
            doc_lengths=doc_lengths,
            inverted_postings=postings,
            avg_doc_length=avg_len,
            source_generation=source_generation,
        )

    def save(self, path: str | os.PathLike[str]) -> Path:
        payload = {
            "schema_version": LEXICAL_INDEX_SCHEMA_VERSION,
            "index_id": self.index_id,
            "id_column": self.id_column,
            "text_column": self.text_column,
            "tokenizer": "alnum_tokens.v1",
            "lowercase": self.lowercase,
            "avg_doc_length": self.avg_doc_length,
            "doc_lengths": [[k, v] for k, v in self.doc_lengths.items()],
            "inverted_postings": {
                term: [[doc_id, tf] for doc_id, tf in postings.items()]
                for term, postings in self.inverted_postings.items()
            },
            "source_snapshots": (
                [list(s) for s in self.source_generation.snapshots]
                if self.source_generation is not None
                else None
            ),
        }
        target = Path(path)
        _atomic_write_json(target, payload)
        return target

    @classmethod
    def load(cls, path: str | os.PathLike[str]) -> LexicalIndex:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if payload.get("schema_version") != LEXICAL_INDEX_SCHEMA_VERSION:
            raise AIWorkflowBoundaryError(
                "SL_AI_CORRUPT_INDEX",
                f"unexpected lexical index schema_version={payload.get('schema_version')!r}",
            )
        snaps = payload.get("source_snapshots")
        gen = (
            SourceGenerationToken(
                snapshots=tuple((str(s[0]), bool(s[1]), int(s[2]), int(s[3])) for s in snaps)
            )
            if snaps is not None
            else None
        )
        return cls(
            index_id=str(payload["index_id"]),
            id_column=str(payload["id_column"]),
            text_column=str(payload["text_column"]),
            lowercase=bool(payload["lowercase"]),
            doc_lengths={k: int(v) for k, v in payload["doc_lengths"]},
            inverted_postings={
                term: {k: int(tf) for k, tf in postings}
                for term, postings in payload["inverted_postings"].items()
            },
            avg_doc_length=float(payload["avg_doc_length"]),
            source_generation=gen,
        )

    def search(
        self,
        query: str,
        *,
        k: int,
        eligible_ids: AbstractSet[Any] | None = None,
        k1: float = 1.5,
        b: float = 0.75,
    ) -> list[dict[str, Any]]:
        if type(k) is not int or k <= 0:
            raise AIWorkflowBoundaryError("SL_AI_INVALID_K", "k must be a positive integer")
        if self.source_generation is not None:
            self.source_generation.verify_unchanged()

        terms = _tokenize_text(query, lowercase=self.lowercase)
        if not terms or not self.doc_lengths:
            return []

        n_docs = len(self.doc_lengths)
        avg_dl = self.avg_doc_length if self.avg_doc_length > 0.0 else 1.0
        scores: dict[Any, float] = {}

        for term in set(terms):
            postings = self.inverted_postings.get(term)
            if not postings:
                continue
            df = len(postings)
            idf = math.log((n_docs - df + 0.5) / (df + 0.5) + 1.0)
            for doc_id, tf in postings.items():
                if eligible_ids is not None and doc_id not in eligible_ids:
                    continue
                dl = self.doc_lengths[doc_id]
                denom = tf + k1 * (1.0 - b + b * (dl / avg_dl))
                bm25 = idf * ((tf * (k1 + 1.0)) / denom) if denom > 0.0 else 0.0
                scores[doc_id] = scores.get(doc_id, 0.0) + bm25

        ranked = sorted(scores.items(), key=lambda pair: (-pair[1], pair[0]))[:k]
        return [{self.id_column: doc_id, "bm25_score": float(sc)} for doc_id, sc in ranked]


def hybrid_search(
    ctx: Any,
    frame: Any,
    *,
    vector_spec: VectorRetrievalSpec,
    lexical_index: LexicalIndex,
    lexical_query: str,
    fusion: str = "rrf",
    rrf_k: int = 60,
    vector_weight: float = 0.5,
    lexical_weight: float = 0.5,
    k: int | None = None,
) -> tuple[Any, dict[str, Any]]:
    """Fuse exact eligible vector retrieval and generation-checked lexical BM25 with late payloads."""

    import pyarrow as pa
    import shardloom as sl

    if fusion not in _ALLOWED_FUSION:
        raise AIWorkflowBoundaryError(
            "SL_AI_UNSUPPORTED_FUSION",
            f"unsupported fusion={fusion!r}; expected one of {sorted(_ALLOWED_FUSION)}",
        )
    top_k = vector_spec.k if k is None else k
    eligible = frame if vector_spec.eligibility_predicate is None else frame.filter(vector_spec.eligibility_predicate)
    eligible_ids_tbl = eligible.select(sl.col(vector_spec.id_column)).collect(check=True).to_arrow()
    eligible_ids = set(eligible_ids_tbl.column(vector_spec.id_column).to_pylist())

    candidate_k = max(top_k, len(eligible_ids)) if eligible_ids else top_k
    vec_only_spec = VectorRetrievalSpec(
        id_column=vector_spec.id_column,
        vector_column=vector_spec.vector_column,
        query_vector=vector_spec.query_vector,
        k=candidate_k,
        metric=vector_spec.metric,
        dimensions=vector_spec.dimensions,
        embedding_space=vector_spec.embedding_space,
        expected_embedding_space=vector_spec.expected_embedding_space,
        eligibility_predicate=vector_spec.eligibility_predicate,
        payload_columns=(),
    )
    vec_res, _ = exact_vector_search(ctx, frame, vec_only_spec)
    vec_rows = vec_res.to_arrow().to_pylist()
    lex_rows = lexical_index.search(lexical_query, k=candidate_k, eligible_ids=eligible_ids)

    fused: dict[Any, float] = {}
    if fusion == "rrf":
        for rank, row in enumerate(vec_rows, start=1):
            doc_id = row[vector_spec.id_column]
            fused[doc_id] = fused.get(doc_id, 0.0) + vector_weight / (rrf_k + rank)
        for rank, row in enumerate(lex_rows, start=1):
            doc_id = row[lexical_index.id_column]
            fused[doc_id] = fused.get(doc_id, 0.0) + lexical_weight / (rrf_k + rank)
    else:
        max_v = max((abs(float(r["score"])) for r in vec_rows), default=1.0) or 1.0
        max_l = max((abs(float(r["bm25_score"])) for r in lex_rows), default=1.0) or 1.0
        for row in vec_rows:
            doc_id = row[vector_spec.id_column]
            val = float(row["score"])
            norm_v = (1.0 / (1.0 + val)) if vector_spec.metric == "l2" else (val / max_v)
            fused[doc_id] = fused.get(doc_id, 0.0) + vector_weight * norm_v
        for row in lex_rows:
            doc_id = row[lexical_index.id_column]
            norm_l = float(row["bm25_score"]) / max_l
            fused[doc_id] = fused.get(doc_id, 0.0) + lexical_weight * norm_l

    winners = sorted(fused.items(), key=lambda pair: (-pair[1], pair[0]))[:top_k]
    id_type = eligible_ids_tbl.schema.field(vector_spec.id_column).type
    win_tbl = pa.Table.from_pylist(
        [{vector_spec.id_column: wid, "hybrid_score": float(wscore)} for wid, wscore in winners],
        schema=pa.schema([pa.field(vector_spec.id_column, id_type), pa.field("hybrid_score", pa.float64())]),
    )
    win_frame = ctx.from_arrow_table(win_tbl)
    if vector_spec.payload_columns:
        payload_select = ", ".join(f"p.{c} AS {c}" for c in vector_spec.payload_columns)
        payload_src = eligible.select(vector_spec.id_column, *(sl.col(c) for c in vector_spec.payload_columns))
        final_frame = ctx.sql(
            f"SELECT w.{vector_spec.id_column} AS {vector_spec.id_column}, w.hybrid_score AS hybrid_score, {payload_select} "
            f"FROM w AS w JOIN p AS p ON w.{vector_spec.id_column} = p.{vector_spec.id_column} "
            f"ORDER BY w.hybrid_score DESC, w.{vector_spec.id_column} ASC",
            relations={"w": win_frame, "p": payload_src},
        )
    else:
        final_frame = win_frame

    result = final_frame.collect(check=True)
    return result, {
        "fusion": fusion,
        "k": top_k,
        "eligible_population": len(eligible_ids),
        "vector_hits": len(vec_rows),
        "lexical_hits": len(lex_rows),
        "late_payload_fetch": bool(vector_spec.payload_columns),
        "fallback_attempted": False,
        "external_engine_invoked": False,
    }


def _score_pair(a: Sequence[float], b: Sequence[float], metric: str) -> float:
    if metric == "dot":
        return math.fsum(x * y for x, y in zip(a, b))
    if metric == "l2":
        return math.sqrt(math.fsum((x - y) * (x - y) for x, y in zip(a, b)))
    na = math.sqrt(math.fsum(x * x for x in a))
    nb = math.sqrt(math.fsum(y * y for y in b))
    if na == 0.0 or nb == 0.0:
        return float("nan")
    return math.fsum(x * y for x, y in zip(a, b)) / (na * nb)


def evaluate_scalar_quantized_retrieval(
    ctx: Any,
    frame: Any,
    *,
    spec: VectorRetrievalSpec,
    rescore_candidates: int | None = None,
) -> dict[str, Any]:
    """Evaluate opt-in per-vector int8 affine quantization recall vs exact eligible search."""

    import shardloom as sl

    # Validate quantization representation contract via shared _vector metadata validator.
    normalize_vector_metadata(
        "quantized_vector",
        {
            "version": 1,
            "uniform_size": len(spec.query_vector),
            "parameter_mode": "per_vector",
        },
    )

    exact_res, _ = exact_vector_search(
        ctx,
        frame,
        VectorRetrievalSpec(
            id_column=spec.id_column,
            vector_column=spec.vector_column,
            query_vector=spec.query_vector,
            k=spec.k,
            metric=spec.metric,
            dimensions=spec.dimensions,
            embedding_space=spec.embedding_space,
            expected_embedding_space=spec.expected_embedding_space,
            eligibility_predicate=spec.eligibility_predicate,
            payload_columns=(),
        ),
    )
    exact_ids = [row[spec.id_column] for row in exact_res.to_arrow().to_pylist()]

    eligible = frame if spec.eligibility_predicate is None else frame.filter(spec.eligibility_predicate)
    rows = eligible.select(sl.col(spec.id_column), sl.col(spec.vector_column)).collect(check=True).to_arrow().to_pylist()

    raw_bytes = 0
    quant_bytes = 0
    q_scores: list[tuple[Any, float]] = []
    vectors_by_id: dict[Any, list[float]] = {}

    for row in rows:
        vec = row[spec.vector_column]
        if vec is None:
            continue
        fvec = [float(v) for v in vec]
        if any(not math.isfinite(v) for v in fvec):
            continue
        raw_bytes += len(fvec) * 4
        lo, hi = min(fvec), max(fvec)
        if hi > lo:
            scale = (hi - lo) / 254.0
            zero_pt = max(-127, min(127, round(-127.0 - lo / scale)))
            codes = [max(-127, min(127, round(v / scale) + zero_pt)) for v in fvec]
        else:
            scale = 1.0
            zero_pt = 0
            codes = [0] * len(fvec)
        # int8 codes + float32 scale (4B) + int8 zero_point (1B)
        quant_bytes += len(codes) + 5
        reconstructed = [(c - zero_pt) * scale for c in codes]
        sc = _score_pair(reconstructed, spec.query_vector, spec.metric)
        if math.isfinite(sc):
            doc_id = row[spec.id_column]
            vectors_by_id[doc_id] = fvec
            q_scores.append((doc_id, sc))

    descending = spec.metric != "l2"
    q_scores.sort(key=lambda pair: (-pair[1] if descending else pair[1], pair[0]))
    q_topk_ids = [doc_id for doc_id, _ in q_scores[: spec.k]]

    rescored_ids = q_topk_ids
    if rescore_candidates is not None and rescore_candidates > 0:
        cand_ids = [doc_id for doc_id, _ in q_scores[:rescore_candidates]]
        rescored_pairs = [
            (doc_id, _score_pair(vectors_by_id[doc_id], spec.query_vector, spec.metric))
            for doc_id in cand_ids
        ]
        rescored_pairs.sort(key=lambda pair: (-pair[1] if descending else pair[1], pair[0]))
        rescored_ids = [doc_id for doc_id, _ in rescored_pairs[: spec.k]]

    exact_set = set(exact_ids)
    denom = max(len(exact_set), 1)
    recall_q = len(exact_set & set(q_topk_ids)) / denom
    recall_r = len(exact_set & set(rescored_ids)) / denom

    return {
        "schema_version": COMPACT_VECTOR_EVAL_SCHEMA_VERSION,
        "scheme": "shardloom.compact_vector_int8_affine.v1",
        "metric": spec.metric,
        "k": spec.k,
        "rescore_candidates": rescore_candidates,
        "exact_topk_ids": exact_ids,
        "quantized_topk_ids": q_topk_ids,
        "rescored_topk_ids": rescored_ids,
        "recall_at_k_quantized": recall_q,
        "recall_at_k_rescored": recall_r,
        "raw_vector_bytes": raw_bytes,
        "quantized_vector_bytes": quant_bytes,
        "compression_ratio": (raw_bytes / quant_bytes) if quant_bytes > 0 else 1.0,
        "exact_globally": False,
        "rescoring_cannot_recover_omitted_candidates": True,
        "turboquant_upstream_adopted": False,
        "fallback_attempted": False,
        "external_engine_invoked": False,
    }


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
