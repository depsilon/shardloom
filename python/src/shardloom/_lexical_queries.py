# SPDX-License-Identifier: Apache-2.0
"""Compose native posting construction and scoring from ordinary relational stages."""

from __future__ import annotations

from . import functions as f
from .query import col


def _tokens(name, lowercase):
    return f.alnum_tokens(f.lower(name) if lowercase else col(name))


def build(frame, id_column, text_column, lowercase):
    from ._retrieval import _check_ids, _observed

    documents = frame.select(
        col(id_column).alias("doc_id"), _tokens(text_column, lowercase).alias("words"),
    )
    documents = _observed(documents, "lexical_population").with_column(
        "doc_len", f.coalesce(f.list_length("words"), f.lit(0).cast("uint64")),
    )
    # Explode yields no rows for an empty list and one null for a null list.
    # Preserve every empty document once in a separate null-key posting.
    words = documents.select(
        "doc_id", "doc_len", f.case_when(col("doc_len") > 0, col("words"), None).alias("term"),
    ).explode("term").observe("lexical_terms", tokens=f.count("term"))
    pairs = words.group_by("doc_id", "doc_len", "term").agg(freq=f.count("term"))

    def posting(key):
        return f.array_agg(key, order_by=(("doc_id", False, "last"),))

    result = pairs.group_by("term").agg(
        df=f.count(), ids=posting("doc_id"), frequencies=posting("freq"), lengths=posting("doc_len"),
    ).collect(check=True)
    metrics = _check_ids(result, "lexical_population")
    return result, metrics["population"], result.observations["lexical_terms"]["tokens"]


def _matches(index, query):
    terms = index._ctx.from_rows([{"query_text": query}], schema={"query_text": "utf8"}).select(
        _tokens("query_text", index.lowercase).alias("term"),
    ).explode("term")
    # A semi join admits each posting at most once, even for repeated words.
    # Keep the aligned lists intact until membership is known.
    matched = index._postings.join(terms, on="term", how="semi").select(
        col("f.df").alias("df"), col("f.ids").alias("doc_id"),
        col("f.frequencies").alias("freq"), col("f.lengths").alias("doc_len"),
    )
    return matched.explode("doc_id", "freq", "doc_len")


def scores(index, query, k1, b, eligible=None):
    matches = _matches(index, query)
    if eligible is not None:
        matches = matches.join(eligible, on="doc_id", how="semi").select(
            *(col("f." + name).alias(name) for name in ("doc_id", "freq", "doc_len", "df")),
        )
    # Every hit has a positive length. The default is used only for an empty
    # vocabulary, so even an eagerly bound constant divisor remains valid.
    ratio = col("doc_len") / (index.avg_doc_length or 1.0)
    norm = f.lit(1.0 - b) + ratio * b
    freq, df = col("freq"), col("df")
    idf = f.log1p((f.lit(float(index.document_count)) - df + 0.5) / (df + 0.5))
    if k1 > 1:
        tf = freq * (1.0 + 1.0 / k1) / (freq / k1 + norm)
    else:
        tf = f.lit(k1 + 1.0) / (f.lit(1.0) + norm * k1 / freq)
    weighted = matches.select("doc_id", (idf * tf).alias("contribution"))
    return weighted.group_by("doc_id").agg(lexical_value=f.sum_exact("contribution"))
