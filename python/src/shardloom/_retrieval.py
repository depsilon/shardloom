# SPDX-License-Identifier: Apache-2.0
"""Declare retrieval through shared native expressions, reductions and ranking."""

from __future__ import annotations

from collections.abc import Sequence
import math
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, _finite, _id_type, _limit, _validate_identifier
from ._compat import dataclass
from ._lexical_index import LexicalIndex, _generation_id

_ALLOWED_VECTOR_METRICS = frozenset({"cosine", "l2", "dot"})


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
        if not _finite(item):
            raise AIWorkflowBoundaryError(
                "SL_AI_INVALID_QUERY_VECTOR",
                "query_vector must contain only finite floating-point numbers",
            )
        values.append(float(item))
    return tuple(values)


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

        _limit(self.k)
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

        for space in (self.embedding_space, self.expected_embedding_space):
            if space is not None and (not isinstance(space, str) or not space):
                raise AIWorkflowBoundaryError("SL_AI_EMBEDDING_SPACE_MISMATCH", "space IDs require nonempty text")
        if (
            self.embedding_space is not None
            and self.expected_embedding_space is not None
            and self.embedding_space != self.expected_embedding_space
        ):
            raise AIWorkflowBoundaryError(
                "SL_AI_EMBEDDING_SPACE_MISMATCH",
                f"embedding_space={self.embedding_space!r} does not match expected={self.expected_embedding_space!r}",
            )

        if metric == "cosine" and not any(norm_vec):
            raise AIWorkflowBoundaryError(
                "SL_AI_ZERO_NORM_QUERY",
                "cosine similarity query_vector must have non-zero Euclidean norm",
            )

        if isinstance(self.payload_columns, (str, bytes)) or not isinstance(self.payload_columns, Sequence):
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PAYLOAD", "payload_columns requires a sequence of names")
        payload = tuple(_validate_identifier(c, "payload column") for c in self.payload_columns)
        names = [name.lower() for name in (self.id_column, *payload)]
        if len(set(names)) != len(names) or self.id_column.lower() == self.vector_column.lower():
            raise AIWorkflowBoundaryError("SL_AI_INVALID_PAYLOAD", "use distinct ID, vector and payload names")
        object.__setattr__(self, "payload_columns", payload)


def _population(ctx, frame, spec, output):
    if getattr(frame, "client", None) is not ctx.client:
        raise AIWorkflowBoundaryError("SL_AI_RETRIEVAL_SOURCE", "the input must belong to the supplied context")
    fields = dict(frame.schema())
    for name in (spec.id_column, spec.vector_column, *spec.payload_columns):
        if name not in fields:
            raise AIWorkflowBoundaryError("SL_AI_MISSING_COLUMN", f"missing retrieval column {name!r}")
    if any(name.lower() == output for name in (spec.id_column, *spec.payload_columns)):
        raise AIWorkflowBoundaryError("SL_AI_INVALID_PAYLOAD", f"the output name {output!r} is reserved")
    vector = fields[spec.vector_column]
    if vector.name in {"fixed_size_list", "embedding"} and vector.parameters[1] != len(spec.query_vector):
        raise AIWorkflowBoundaryError("SL_AI_DIMENSION_MISMATCH", "declared vector length differs from query")
    if vector.name == "embedding":
        raise AIWorkflowBoundaryError(
            "SL_AI_EMBEDDING_SPACE_MISMATCH",
            "a plain query has no embedding identity. Compare two typed embeddings or explicitly project VECTOR_VALUES",
        )
    if vector.name not in {"list", "fixed_size_list"} or vector.parameters[0].name not in {
        "float16", "float32", "float64"
    }:
        raise AIWorkflowBoundaryError("SL_AI_VECTOR_TYPE", "retrieval requires a dense floating-point list")
    eligible = frame if spec.eligibility_predicate is None else frame.filter(spec.eligibility_predicate)
    return eligible, fields


def _vector_value(column, spec):
    from . import functions as f

    metric = {"cosine": f.vector_cosine_similarity, "dot": f.vector_dot, "l2": f.vector_l2_distance}
    return metric[spec.metric](column, f.array(list(spec.query_vector)))


def _payload_names(spec):
    return tuple(f"payload_{i}" for i in range(len(spec.payload_columns)))


def _checked_scores(frame, *names):
    if frame.client.float_policy != "extended":
        return frame
    from . import functions as f
    from .query import col

    # Keep the extended arithmetic policy of the source, but never rank NaN
    # or infinity. Check every eligible score, even a loser outside Top-K.
    metrics = {}
    for name in names:
        metrics[name] = f.count(name)
        metrics[name + "_finite"] = f.count(f.case_when(f.is_finite(name), 1, None))
    frame = frame.observe("retrieval_scores", **metrics)
    for name in names:
        frame = frame.with_column(name, f.case_when(f.is_finite(name), col(name), None))
    return frame


def _verify_scores(result, client, *names):
    if client.float_policy == "extended":
        counts = result.observations["retrieval_scores"]
        if any(counts[name] != counts[name + "_finite"] for name in names):
            raise AIWorkflowBoundaryError("SL_AI_NONFINITE_SCORE", "eligible vector scores must be finite")


def _scored(eligible, spec):
    from .query import col

    scores = eligible.select(
        col(spec.id_column).alias("doc_id"),
        _vector_value(col(spec.vector_column), spec).alias("vector_value"),
        *(col(source).alias(name) for name, source in zip(_payload_names(spec), spec.payload_columns)),
    )
    return _checked_scores(scores, "vector_value")


def _order(spec):
    return "ASC" if spec.metric == "l2" else "DESC"


def _top(ctx, scores, value, direction, k):
    # SQL contains only internal names, a validated limit and a fixed direction.
    return ctx.sql(
        f"SELECT * FROM candidates WHERE {value} IS NOT NULL "
        f"ORDER BY {value} {direction} NULLS LAST, doc_id ASC NULLS LAST LIMIT {_limit(k)}",
        relations={"candidates": scores},
    )


def _result(frame, spec, score, output):
    from .query import col

    return frame.select(
        col("doc_id").alias(spec.id_column), col(score).alias(output),
        *(col(name).alias(dest) for name, dest in zip(_payload_names(spec), spec.payload_columns)),
    ).collect(check=True)


def _report(result, spec, k):
    # Report only deferral that execution actually certified. Ordinary Top-K
    # keeps row positions even when the input already owns all the payload.
    delayed = bool(spec.payload_columns and result.envelope.field_bool("native_source_ranked_output"))
    return {
        "metric": spec.metric,
        "k": k,
        "dimensions": len(spec.query_vector),
        "embedding_space": spec.embedding_space,
        "eligibility_applied_before_topk": True,
        "late_payload_fetch": delayed,
        "payload_rejoin": False,
        "fallback_attempted": result.fallback_attempted,
        "external_engine_invoked": result.external_engine_invoked,
    }


def exact_vector_search(
    ctx: Any,
    frame: Any,
    spec: VectorRetrievalSpec,
) -> tuple[Any, dict[str, Any]]:
    """Rank eligible rows once. Break equal scores by ID, then by input order."""
    eligible, _ = _population(ctx, frame, spec, "score")
    top = _top(ctx, _scored(eligible, spec), "vector_value", _order(spec), spec.k)
    result = _result(top, spec, "vector_value", "score")
    _verify_scores(result, eligible.client, "vector_value")
    return result, {"exact": True, **_report(result, spec, spec.k)}


def _observed(frame, name, **metrics):
    from . import functions as f

    return frame.observe(name, population=f.count(), distinct_ids=f.count_distinct("doc_id"), **metrics)


def _check_ids(result, name):
    metrics = result.observations[name]
    # COUNT(DISTINCT) omits NULL. Equality with COUNT(*) proves both properties.
    if metrics["distinct_ids"] != metrics["population"]:
        raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "eligible document IDs must be unique and nonnull")
    return metrics


def _match_scores(ctx, frame, fields, spec, index, query):
    import pyarrow as pa
    from ._result_values import _arrow_type
    from .query import col

    id_dtype = fields[spec.id_column]
    if spec.id_column != index.id_column or _id_type(id_dtype) != index.id_type:
        raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "lexical and vector document keys must agree")
    matches = index._scores(query)
    postings = ctx.from_arrow_table(pa.table({
        "doc_id": pa.array(matches.keys(), type=_arrow_type(id_dtype, pa)),
        "lexical_value": pa.array(matches.values(), type=pa.float64()),
    }))
    return frame.join(postings, on="doc_id", how="left").select(
        col("f.doc_id").alias("doc_id"), col("f.vector_value").alias("vector_value"),
        col("d.lexical_value").alias("lexical_value"),
        *(col("f." + name).alias(name) for name in _payload_names(spec)),
    )


def _fusion_plan(ctx, source, spec, fusion, rrf_k, vector_weight, lexical_weight):
    from . import functions as f
    from .query import col

    def signal(name, direction):
        if fusion == "rrf":
            return f"ROW_NUMBER() OVER (ORDER BY {name} {direction} NULLS LAST, doc_id ASC NULLS LAST)"
        return f"MAX(ABS({name})) OVER ()"

    def contribution(name, measure, weight):
        value = col(name)
        if fusion == "rrf":
            score = f.lit(weight) / (col(measure) + float(rrf_k))
        elif name == "vector_value" and spec.metric == "l2":
            score = f.lit(weight) / (value + 1.0)
        else:
            divisor = f.case_when(col(measure) == 0.0, 1.0, col(measure))
            score = (value / divisor) * weight
        return f.case_when(value.is_null(), 0.0, score)

    projections, predicates, contributions = [], [], []
    for name, direction, weight in (
        ("vector_value", _order(spec), vector_weight), ("lexical_value", "DESC", lexical_weight)
    ):
        if not weight:
            continue
        measure = name + "_rank"
        predicates.append(name + " IS NOT NULL")
        if fusion == "rrf" or name != "vector_value" or spec.metric != "l2":
            projections.append(f"{signal(name, direction)} AS {measure}")
        contributions.append(contribution(name, measure, weight))
    # Omit disabled windows and rows supported solely by a zero-weight signal.
    ranked = ctx.sql(
        "SELECT " + ", ".join(["*", *projections]) + " FROM eligible WHERE " + " OR ".join(predicates),
        relations={"eligible": source},
    )
    score = contributions[0] if len(contributions) == 1 else contributions[0] + contributions[1]
    return ranked.select("doc_id", *_payload_names(spec), score.alias("hybrid_score"))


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
    """Fuse eligible vector and BM25 matches in one shared native request."""
    from . import functions as f

    if fusion not in ("rrf", "weighted_sum"):
        raise AIWorkflowBoundaryError("SL_AI_UNSUPPORTED_FUSION", "use rrf or weighted_sum")
    if fusion == "rrf" and (type(rrf_k) is not int or not 0 <= rrf_k < (1 << 53)):
        raise AIWorkflowBoundaryError("SL_AI_INVALID_FUSION", "rrf_k must be a nonnegative exact integer below 2^53")
    if (not all(_finite(w) and w >= 0 for w in (vector_weight, lexical_weight))
            or not 0 < float(vector_weight) + float(lexical_weight) < math.inf):
        raise AIWorkflowBoundaryError("SL_AI_INVALID_FUSION", "use nonnegative weights with a positive finite sum")
    spec = vector_spec
    top_k = _limit(spec.k if k is None else k)
    eligible, fields = _population(ctx, frame, spec, "hybrid_score")
    signals = _match_scores(ctx, _scored(eligible, spec), fields, spec, lexical_index, lexical_query)
    observed = _observed(signals, "hybrid_population",
                         vector_hits=f.count("vector_value"), lexical_hits=f.count("lexical_value"))
    scored = _fusion_plan(ctx, observed, spec, fusion, rrf_k, float(vector_weight), float(lexical_weight))
    result = _result(_top(ctx, scored, "hybrid_score", "DESC", top_k), spec, "hybrid_score", "hybrid_score")
    _generation_id(lexical_index.source_generation)
    _verify_scores(result, eligible.client, "vector_value")
    metrics = _check_ids(result, "hybrid_population")
    return result, {
        "fusion": fusion,
        "eligible_population": metrics["population"],
        "vector_hits": metrics["vector_hits"],
        "lexical_hits": metrics["lexical_hits"],
        **_report(result, spec, top_k),
    }
