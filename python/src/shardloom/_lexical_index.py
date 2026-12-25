# SPDX-License-Identifier: Apache-2.0
"""Build a local BM25 inverted index from one projected native stream."""

from __future__ import annotations

from collections import Counter
from contextlib import closing
from collections.abc import Mapping, Set as AbstractSet
from dataclasses import field
import hashlib
import heapq
import math
import os
from pathlib import Path
import re
from types import MappingProxyType
from typing import Any

from ._ai_contract import (
    AIWorkflowBoundaryError, _atomic_write_json, _finite, _id_type, _limit, _read_state, _validate_identifier,
)
from ._compat import dataclass
from ._model_datasets import SourceGenerationToken

LEXICAL_INDEX_SCHEMA_VERSION = "shardloom.ai_lexical_index.v2"
_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_TOKENIZER = "alnum_tokens.v1"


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


def _generation_id(token):
    if token is None:
        return None
    if not isinstance(token, SourceGenerationToken) or not token.snapshots or not all(s[1] for s in token.snapshots):
        raise AIWorkflowBoundaryError("SL_AI_SOURCE_GENERATION_CHANGED", "index requires existing sources")
    token.verify_unchanged()
    # Persist only a comparison value. Loading untrusted state never grants
    # authority to inspect a path recorded by its author.
    return hashlib.sha256(repr(token.snapshots).encode("utf-8")).hexdigest()


def _entries(items):
    if not isinstance(items, list):
        raise _invalid("expected a list of document entries")
    result = {}
    for item in items:
        if not isinstance(item, list) or len(item) != 2 or item[0] in result:
            raise _invalid("invalid or repeated document entry")
        result[item[0]] = item[1]
    return result


@dataclass(frozen=True, slots=True, eq=False)
class LexicalIndex:
    """Read-only BM25 postings for one corpus with optional source generation checks."""

    index_id: str
    id_column: str
    text_column: str
    id_type: str
    lowercase: bool
    doc_lengths: Mapping[Any, int]
    inverted_postings: Mapping[str, Mapping[Any, int]]
    source_generation: SourceGenerationToken | None = None
    avg_doc_length: float = field(init=False)

    def __post_init__(self):
        from ._vector import INTEGERS

        _validate_identifier(self.id_column, "id_column")
        _validate_identifier(self.text_column, "text_column")
        if (type(self.index_id) is not str or not self.index_id or type(self.lowercase) is not bool
                or self.id_type not in INTEGERS | {"utf8"}
                or self.id_column.lower() in ("bm25_score", self.text_column.lower())):
            raise _invalid("invalid lexical index declaration")
        lengths = dict(self.doc_lengths)
        for doc, size in lengths.items():
            _check_id(doc, self.id_type)
            if type(size) is not int or not 0 <= size < (1 << 63):
                raise _invalid("invalid document length")
        remaining = lengths.copy()
        postings = {}
        for term, values in self.inverted_postings.items():
            if (not _TOKEN_RE.fullmatch(term) or (self.lowercase and term != term.lower()) or not values):
                raise _invalid("invalid term or empty posting list")
            for doc, freq in values.items():
                _check_id(doc, self.id_type)
                if type(freq) is not int or not 0 < freq <= remaining.get(doc, 0):
                    raise _invalid("unknown document or invalid term frequency")
                remaining[doc] -= freq
            postings[term] = MappingProxyType(dict(values))
        if any(remaining.values()):
            raise _invalid("term counts disagree with document lengths")
        object.__setattr__(self, "doc_lengths", MappingProxyType(lengths))
        object.__setattr__(self, "inverted_postings", MappingProxyType(postings))
        object.__setattr__(self, "avg_doc_length", sum(lengths.values()) / len(lengths) if lengths else 0.0)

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
        """Tokenize only the declared columns and consume each source batch once."""
        import pyarrow as pa
        from ._model_batches import _input_batches

        if ctx.client is not getattr(frame, "client", None):
            raise _invalid("the input must belong to the supplied context")
        _validate_identifier(id_column, "id_column")
        _validate_identifier(text_column, "text_column")
        fields = dict(frame.schema())
        if id_column not in fields or text_column not in fields or fields[text_column].name != "utf8":
            raise _invalid("expected an ID and a text column")
        id_type = _id_type(fields[id_column])
        if (type(lowercase) is not bool or not isinstance(index_id, str) or not index_id
                or id_column.lower() in ("bm25_score", text_column.lower())):
            raise _invalid("invalid lexical index declaration")
        _generation_id(source_generation)
        lengths = {}
        postings = {}
        with closing(_input_batches(frame, pa, None, (id_column, text_column))) as stream:
            for batch in stream:
                for key, value in zip(batch.column(0), batch.column(1)):
                    doc = key.as_py()
                    _check_id(doc, id_type)
                    if doc in lengths:
                        raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "duplicate document ID in lexical corpus")
                    text = value.as_py() or ""
                    terms = Counter(_TOKEN_RE.findall(text.lower() if lowercase else text))
                    lengths[doc] = sum(terms.values())
                    for term, frequency in terms.items():
                        postings.setdefault(term, {})[doc] = frequency
        _generation_id(source_generation)
        return cls(index_id, id_column, text_column, id_type, lowercase, lengths, postings, source_generation)

    def save(self, path: str | os.PathLike[str]) -> Path:
        """Atomically publish a checked index without embedding any source paths."""
        target = Path(path)
        _atomic_write_json(target, {
            "schema_version": LEXICAL_INDEX_SCHEMA_VERSION,
            "index_id": self.index_id,
            "id_column": self.id_column,
            "text_column": self.text_column,
            "id_type": self.id_type,
            "tokenizer": _TOKENIZER,
            "lowercase": self.lowercase,
            "doc_lengths": list(self.doc_lengths.items()),
            "inverted_postings": {term: list(items.items()) for term, items in self.inverted_postings.items()},
            "source_generation": _generation_id(self.source_generation),
        })
        return target

    @classmethod
    def load(cls, path: str | os.PathLike[str], *,
             source_generation: SourceGenerationToken | None = None) -> LexicalIndex:
        """Open a v2 index. Supply a fresh token for the original paths if bound."""
        try:
            obj = _read_state(path)
            if (set(obj) != {"schema_version", "index_id", "id_column", "text_column", "id_type",
                            "tokenizer", "lowercase", "doc_lengths", "inverted_postings", "source_generation"}
                    or obj["schema_version"] != LEXICAL_INDEX_SCHEMA_VERSION or obj["tokenizer"] != _TOKENIZER):
                raise _invalid("unknown lexical index layout or tokenizer, rebuild the index")
            if obj["source_generation"] != _generation_id(source_generation):
                raise AIWorkflowBoundaryError(
                    "SL_AI_SOURCE_GENERATION_CHANGED", "supply the matching generation or rebuild the index")
            return cls(obj["index_id"], obj["id_column"], obj["text_column"], obj["id_type"], obj["lowercase"],
                       _entries(obj["doc_lengths"]),
                       {term: _entries(pairs) for term, pairs in obj["inverted_postings"].items()},
                       source_generation)
        except AIWorkflowBoundaryError as exc:
            if exc.code in {"SL_AI_CORRUPT_INDEX", "SL_AI_SOURCE_GENERATION_CHANGED"}:
                raise
            raise _invalid("invalid lexical index field") from exc
        except (TypeError, ValueError, KeyError, AttributeError, ArithmeticError, RecursionError) as exc:
            raise _invalid("invalid lexical index state") from exc

    def _scores(self, query: str, eligible_ids=None, k1=1.5, b=0.75):
        if (not isinstance(query, str) or not _finite(k1) or k1 < 0 or not _finite(b) or not 0 <= b <= 1):
            raise AIWorkflowBoundaryError("SL_AI_INVALID_BM25", "require a text query, finite k1 >= 0 and b in [0, 1]")
        _generation_id(self.source_generation)
        terms = _TOKEN_RE.findall(query.lower() if self.lowercase else query)
        scores = {}
        for term in sorted(set(terms)):
            values = self.inverted_postings.get(term)
            if not values:
                continue
            df = len(values)
            idf = math.log1p((len(self.doc_lengths) - df + 0.5) / (df + 0.5))
            for doc, freq in values.items():
                if eligible_ids is not None and doc not in eligible_ids:
                    continue
                ratio = self.doc_lengths[doc] / self.avg_doc_length
                # Divide by k1 first for large k1 to avoid inf/inf.
                norm = 1.0 - b + b * ratio
                if k1 > 1:
                    tf = freq * (1.0 + 1.0 / k1) / (freq / k1 + norm)
                else:
                    tf = (k1 + 1.0) / (1.0 + k1 * norm / freq)
                scores[doc] = scores.get(doc, 0.0) + idf * tf
        return scores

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
        _limit(k)
        if eligible_ids is not None:
            if not isinstance(eligible_ids, AbstractSet):
                raise AIWorkflowBoundaryError("SL_AI_DOCUMENT_ID", "eligible_ids requires a set of document IDs")
            for doc in eligible_ids:
                _check_id(doc, self.id_type)
        scores = self._scores(query, eligible_ids, k1, b)
        winners = heapq.nsmallest(k, scores, key=lambda doc: (-scores[doc], doc))
        _generation_id(self.source_generation)
        return [{self.id_column: doc, "bm25_score": scores[doc]} for doc in winners]
