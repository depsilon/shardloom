# SPDX-License-Identifier: Apache-2.0
"""Evaluate an explicit lossy representation against the same native population."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, _id_type, _limit
from ._retrieval import (
    VectorRetrievalSpec, _check_ids, _checked_scores, _observed, _order, _population,
    _vector_value, _verify_scores,
)

COMPACT_VECTOR_EVAL_SCHEMA_VERSION = "shardloom.ai_compact_vector_evaluation.v2"


def _winners(ctx, scores, spec, candidates):
    # Only fixed aliases, validated integer bounds and a fixed direction enter SQL.
    # One native plan ranks the reference and reconstruction from the same
    # producer. Re-ranking uses the reference order restricted to the shortlist.
    k, direction = spec.k, _order(spec)
    ranks = ctx.sql(
        f"SELECT *, ROW_NUMBER() OVER (ORDER BY x {direction} NULLS LAST, doc_id ASC) AS xr, "
        f"ROW_NUMBER() OVER (ORDER BY y {direction} NULLS LAST, doc_id ASC) AS yr "
        "FROM scores WHERE x IS NOT NULL OR y IS NOT NULL",
        relations={"scores": scores},
    )
    select = (
        f"SELECT ARRAY_AGG(doc_id ORDER BY xr) FILTER (WHERE x IS NOT NULL AND xr <= {k}) AS exact_ids, "
        f"ARRAY_AGG(doc_id ORDER BY yr) FILTER (WHERE y IS NOT NULL AND yr <= {k}) AS lossy_ids"
    )
    if candidates is None:
        query = select + f" FROM ranks WHERE xr <= {k} OR yr <= {k}"
    else:
        query = (
            select + f", ARRAY_AGG(doc_id ORDER BY xr) FILTER (WHERE candidate AND rr <= {k}) AS rescored_ids "
            "FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY candidate ORDER BY xr) AS rr "
            f"FROM (SELECT *, x IS NOT NULL AND y IS NOT NULL AND yr <= {candidates} AS candidate "
            f"FROM ranks WHERE xr <= {k} OR yr <= {candidates}) AS shortlist) AS ranked"
        )
    return ctx.sql(query, relations={"ranks": ranks}).collect(check=True)


def evaluate_scalar_quantized_retrieval(
    ctx: Any,
    frame: Any,
    *,
    spec: VectorRetrievalSpec,
    rescore_candidates: int | None = None,
) -> dict[str, Any]:
    """Compare native rankings in one request. Byte totals count values and affine parameters only."""
    from . import functions as f
    from .query import col

    if rescore_candidates is not None and _limit(rescore_candidates) < spec.k:
        raise AIWorkflowBoundaryError("SL_AI_INVALID_K", "rescore_candidates must be at least k")
    eligible, fields = _population(ctx, frame, replace(spec, payload_columns=()), "score")
    _id_type(fields[spec.id_column])
    child = fields[spec.vector_column].parameters[0]
    item_bytes = {"float16": 2, "float32": 4, "float64": 8}[child.name]
    vectors = eligible.select(
        col(spec.id_column).alias("doc_id"), col(spec.vector_column).alias("dense"),
        f.vector_quantize_int8(spec.vector_column).alias("codes"),
    )
    values = vectors.select(
        "doc_id", _vector_value(col("dense"), spec).alias("x"),
        _vector_value(f.vector_dequantize_int8("codes"), spec).alias("y"),
        f.vector_dimension("dense").alias("raw_width"), f.vector_dimension("codes").alias("width"),
    )
    scores = _observed(
        _checked_scores(values, "x", "y"), "compact_population",
        raw=f.sum(col("raw_width").cast("decimal128(27,0)")),
        dims=f.sum(col("width").cast("decimal128(27,0)")), encoded=f.count("width"),
    )
    result = _winners(ctx, scores, spec, rescore_candidates)
    _verify_scores(result, frame.client, "x", "y")
    metrics = _check_ids(result, "compact_population")
    raw_bytes = item_bytes * int(metrics["raw"] or 0)
    quant_bytes = int(metrics["dims"] or 0) + 5 * metrics["encoded"]
    row = result.to_arrow().to_pylist()[0]
    exact_ids = row["exact_ids"] or []
    q_topk_ids = row["lossy_ids"] or []
    rescored_ids = q_topk_ids.copy() if rescore_candidates is None else row["rescored_ids"] or []
    exact_set = set(exact_ids)
    denom = max(len(exact_set), 1)
    recall_q = len(exact_set.intersection(q_topk_ids)) / denom
    recall_r = len(exact_set.intersection(rescored_ids)) / denom

    return {
        "schema_version": COMPACT_VECTOR_EVAL_SCHEMA_VERSION,
        "scheme": "shardloom.compact_vector_int8_affine.v2",
        "eligible_population": metrics["population"],
        "encoded_vectors": metrics["encoded"],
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
        "fallback_attempted": result.fallback_attempted,
        "external_engine_invoked": result.external_engine_invoked,
    }
