# SPDX-License-Identifier: Apache-2.0
"""Manage a context-owned native BM25 inverted index."""

from __future__ import annotations

from collections.abc import Set as AbstractSet
from dataclasses import InitVar, field
import os
from pathlib import Path
from typing import Any

from ._ai_contract import AIWorkflowBoundaryError, _finite, _id_type, _limit, _validate_identifier
from ._compat import dataclass
from ._source_generation import SourceGenerationToken, bound_generation, generation_id

LEXICAL_INDEX_SCHEMA_VERSION = "shardloom.ai_lexical_index.v3"
_TOKENIZER = "alnum_tokens.v1"
# BM25 and the native exact float total represent all smaller integers
# exactly. Exclude the endpoint where a one-token excess can round away.
_COUNT_LIMIT = 1 << 53
_HEADER_BYTES = 65536
_VERIFIED = object()


def _invalid(message: str) -> AIWorkflowBoundaryError:
    return AIWorkflowBoundaryError("SL_AI_CORRUPT_INDEX", message)


def _check_id(doc_id, label):
    if label == "utf8":
        if type(doc_id) is str:
            doc_id.encode("utf-8")
            return
    elif type(doc_id) is int:
        signed = label.startswith("int")
        bits = int(label[3:] if signed else label[4:])
        half = 1 << (bits - signed)
        if (-half if signed else 0) <= doc_id < half:
            return
    raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "missing or incompatible document ID")


def _native(ctx):
    if ctx.transport != "native":
        raise AIWorkflowBoundaryError("SL_AI_RETRIEVAL_SOURCE", "lexical indexes require a native context")
    ctx.client._ensure_open()


def _validate(index_id, id_column, text_column, lowercase):
    _validate_identifier(id_column, "id_column")
    _validate_identifier(text_column, "text_column")
    if (type(lowercase) is not bool or type(index_id) is not str or not index_id
            or id_column.lower() in ("bm25_score", text_column.lower())):
        raise _invalid("invalid lexical index declaration")
    try:
        for label in (id_column, text_column, index_id):
            if len(label) > _HEADER_BYTES or len(label.encode("utf-8")) > _HEADER_BYTES:
                raise _invalid("index metadata exceeds 64 KiB")
    except UnicodeError as exc:
        raise _invalid("invalid UTF-8 in lexical index declaration") from exc


@dataclass(frozen=True, slots=True, eq=False)
class LexicalIndex:
    """Context-owned BM25 postings. Use build or load with an open native context."""

    index_id: str
    id_column: str
    text_column: str
    id_type: str
    lowercase: bool
    document_count: int
    token_count: int
    source_generation: SourceGenerationToken | None
    _ctx: Any = field(repr=False)
    _postings: Any = field(repr=False)
    _verified: InitVar[object]

    def __post_init__(self, _verified):
        if _verified is not _VERIFIED:
            raise _invalid("create an index with LexicalIndex.build or LexicalIndex.load")
        if max(self.document_count, self.token_count) >= _COUNT_LIMIT:
            raise _invalid("corpus counts exceed exact integer scoring range")

    @property
    def avg_doc_length(self) -> float:
        """Mean length over the complete corpus, including empty documents."""
        return self.token_count / self.document_count if self.document_count else 0.0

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
        """Project ID and text once and retain native postings under the context budget."""
        from . import _lexical_queries

        _native(ctx)
        if ctx.client is not getattr(frame, "client", None):
            raise _invalid("the input must belong to the supplied context")
        _validate(index_id, id_column, text_column, lowercase)
        generation = bound_generation(frame, source_generation)
        fields = dict(frame.schema())
        if id_column not in fields or text_column not in fields or fields[text_column].name != "utf8":
            raise _invalid("expected an ID and a text column")
        id_type = _id_type(fields[id_column])
        result, count, tokens = _lexical_queries.build(frame, id_column, text_column, lowercase)
        postings = ctx.from_result(result)
        generation_id(generation, ctx)
        return cls(index_id, id_column, text_column, id_type, lowercase, count, tokens,
                   generation, ctx, postings, _VERIFIED)

    def save(self, path: str | os.PathLike[str]) -> Path:
        """Validate and atomically publish one local .vortex file."""
        from . import _lexical_storage

        _native(self._ctx)
        return _lexical_storage.save(self, path)

    @classmethod
    def load(cls, ctx: Any, path: str | os.PathLike[str], *,
             source_generation: SourceGenerationToken | None = None) -> LexicalIndex:
        """Load checked native postings into ctx, supplying the original generation if bound."""
        from . import _lexical_storage

        _native(ctx)
        return _lexical_storage.load(cls, ctx, path, source_generation)

    def _eligible(self, ids):
        from ._batch_input import MAX_INPUT_BATCH_ROWS

        if not isinstance(ids, AbstractSet):
            raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "eligible_ids requires a set of document IDs")

        def batches():
            batch = []
            for doc in ids:
                _check_id(doc, self.id_type)
                batch.append({"doc_id": doc})
                if len(batch) == MAX_INPUT_BATCH_ROWS:
                    yield batch
                    batch = []
            if batch:
                yield batch

        return self._ctx.from_batches(batches, schema={"doc_id": self.id_type}, streaming=True)

    def _scores(self, ctx, query, eligible_ids=None, k1=1.5, b=0.75):
        from . import _lexical_queries

        if (not isinstance(query, str) or not _finite(k1) or k1 < 0 or not _finite(b) or not 0 <= b <= 1):
            raise AIWorkflowBoundaryError("SL_AI_INVALID_BM25", "require a text query, finite k1 >= 0 and b in [0, 1]")
        generation_id(self.source_generation, self._ctx)
        _native(ctx)
        if ctx.client is not self._ctx.client:
            raise AIWorkflowBoundaryError("SL_AI_RETRIEVAL_SOURCE", "load the index into this context before use")
        eligible = None if eligible_ids is None else self._eligible(eligible_ids)
        return _lexical_queries.scores(self, query, float(k1), float(b), eligible)

    def search(
        self,
        query: str,
        *,
        k: int,
        eligible_ids: AbstractSet[Any] | None = None,
        k1: float = 1.5,
        b: float = 0.75,
    ) -> list[dict[str, Any]]:
        """Return at most k eligible matches in score and document-ID order."""
        from ._retrieval import _top
        from .query import col

        _limit(k)
        scores = self._scores(self._ctx, query, eligible_ids, k1, b)
        winners = _top(self._ctx, scores, "lexical_value", "DESC", k)
        result = winners.select(
            col("doc_id").alias(self.id_column), col("lexical_value").alias("bm25_score"),
        ).collect(check=True)
        rows = list(result.to_rows())
        generation_id(self.source_generation, self._ctx)
        return rows
