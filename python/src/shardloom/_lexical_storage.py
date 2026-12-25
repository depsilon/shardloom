# SPDX-License-Identifier: Apache-2.0
"""Local Vortex publication and native validation of aligned posting lists."""

from __future__ import annotations

import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from . import functions as f
from ._ai_contract import AIWorkflowBoundaryError, _parse_state
from ._lexical_index import (
    LEXICAL_INDEX_SCHEMA_VERSION, _COUNT_LIMIT, _HEADER_BYTES, _TOKENIZER, _VERIFIED, _invalid, _validate,
)
from ._source_generation import generation_id
from ._vector import INTEGERS
from .errors import ShardLoomCommandError
from .query import col

_LISTS = ("ids", "frequencies", "lengths")
_COLUMNS = ("term", "df", *_LISTS)


def _location(path, *, reading):
    # A directory or manifest would give a file author authority over
    # additional paths. Only native single-file references are index files.
    from ._workflow_io import _remote

    raw = os.fspath(path)
    if not isinstance(raw, str) or _remote(raw.lower()) or "\x00" in raw:
        raise _invalid("index paths must be local file names")
    path = Path(raw)
    if (path.suffix.lower() not in {".vortex", ".vtx"} or path.is_symlink()
            or (reading and not path.is_file()) or (path.exists() and not path.is_file())):
        raise _invalid("use a regular local .vortex index file")
    return path


def _metadata(index):
    return {
        "schema_version": LEXICAL_INDEX_SCHEMA_VERSION,
        "tokenizer": _TOKENIZER,
        "index_id": index.index_id,
        "id_column": index.id_column,
        "text_column": index.text_column,
        "id_type": index.id_type,
        "lowercase": index.lowercase,
        "source_generation": index.source_generation._comparison if index.source_generation else None,
        "documents": index.document_count,
        "tokens": index.token_count,
    }


def _file_plan(index):
    # One zero-frequency row carries bounded metadata. Real posting lists,
    # including the empty-document list, always contain at least one ID.
    text = json.dumps(_metadata(index), ensure_ascii=False, sort_keys=True, allow_nan=False)
    if len(text.encode("utf-8")) > _HEADER_BYTES:
        raise _invalid("index metadata exceeds 64 KiB")
    header = index._ctx.from_rows(
        [{"term": text, "df": 0, "ids": None, "frequencies": None, "lengths": None}],
        schema=dict(index._postings.schema()),
    )
    return index._ctx.sql(
        "SELECT * FROM header UNION ALL SELECT * FROM postings",
        relations={"header": header, "postings": index._postings},
    )


def _schema(frame):
    fields = dict(frame.schema())
    if (tuple(fields) != _COLUMNS or fields["term"].name != "utf8"
            or fields["df"].name != "uint64" or fields["df"].nullable
            or any(fields[key].name != "list" or not fields[key].nullable for key in _LISTS)):
        raise _invalid("invalid lexical posting schema")
    ids, frequencies, lengths = (fields[key].parameters[0] for key in _LISTS)
    if (ids.name not in INTEGERS | {"utf8"} or frequencies.name != "uint64" or frequencies.nullable
            or lengths.name != "uint64" or lengths.nullable):
        raise _invalid("invalid posting element types")
    return ids.name


def _header(frame, id_type, generation):
    row = frame.filter(col("df") == 0).select(
        f.case_when(f.byte_length("term") <= _HEADER_BYTES, col("term"), None).alias("metadata"),
        *(f.list_length(key).alias(key) for key in _LISTS),
    ).limit(2).collect(check=True).to_rows()
    if (len(row) != 1 or row[0]["metadata"] is None
            or any(row[0][key] is not None for key in _LISTS)):
        raise _invalid("expected one bounded metadata row without posting lists")
    try:
        info = _parse_state(row[0]["metadata"])
        if (set(info) != {"schema_version", "tokenizer", "index_id", "id_column", "text_column",
                         "id_type", "lowercase", "source_generation", "documents", "tokens"}
                or info["schema_version"] != LEXICAL_INDEX_SCHEMA_VERSION
                or info["tokenizer"] != _TOKENIZER or info["id_type"] != id_type
                or any(type(info[key]) is not int or not 0 <= info[key] < _COUNT_LIMIT
                       for key in ("documents", "tokens"))):
            raise _invalid("unknown lexical layout, ID type, tokenizer or corpus size")
        _validate(info["index_id"], info["id_column"], info["text_column"], info["lowercase"])
        digest = info["source_generation"]
        if digest is not None and (
            type(digest) is not str or len(digest) != 64 or any(c not in "0123456789abcdef" for c in digest)
        ):
            raise _invalid("invalid generation comparison value")
    except (TypeError, ValueError, RecursionError, AIWorkflowBoundaryError) as exc:
        raise _invalid("invalid lexical index metadata") from exc
    if info["source_generation"] != (generation._comparison if generation else None):
        raise AIWorkflowBoundaryError(
            "SL_AI_SOURCE_GENERATION_CHANGED", "supply the matching generation or rebuild the index")
    return info


def _verify(ctx, postings, info):
    # Validate list lengths before expansion. Null lists yield a null length
    # and therefore cannot be counted as valid. A null term identifies the
    # single optional group of empty documents.
    pattern = "^[a-z0-9]+$" if info["lowercase"] else "^[A-Za-z0-9]+$"
    valid = col("term").is_null() | f.regex_match("term", pattern)
    for key in _LISTS:
        valid = valid & (f.list_length(key) == col("df"))
    counted = postings.observe(
        "lexical_lists", groups=f.count(), terms=f.count_distinct("term"),
        empty=f.count(f.case_when(col("term").is_null(), 1, None)),
        valid=f.count(f.case_when(valid, 1, None)),
    )
    docs = counted.explode(*_LISTS).group_by("ids").agg(
        n=f.count(), terms=f.count_distinct("term"), tokens=f.sum_exact("frequencies"),
        lo=f.min("lengths"), hi=f.max("lengths"), freq=f.min("frequencies"),
    )
    checked = ctx.sql(
        """SELECT COUNT(*) AS documents, SUM_EXACT(tokens) AS total,
                  COUNT(CASE WHEN ids IS NOT NULL AND lo = hi AND lo = tokens AND
                      ((terms = n AND freq > 0) OR (terms = 0 AND n = 1 AND tokens = 0))
                      THEN 1 ELSE NULL END) AS valid
           FROM docs""",
        relations={"docs": docs},
    ).collect(check=True)
    size = checked.observations["lexical_lists"]
    if (size["groups"] != size["valid"] or size["empty"] > 1
            or size["groups"] != size["terms"] + size["empty"]):
        raise _invalid("invalid, duplicate or misaligned lexical lists")
    metrics, = checked.to_rows()
    if (metrics["valid"] != metrics["documents"] or metrics["documents"] != info["documents"]
            or (metrics["total"] or 0) != info["tokens"]):
        raise _invalid("invalid document identifiers, lengths, frequencies or corpus counts")
    return size["groups"]


def _open(ctx, path, generation):
    path = _location(path, reading=True)
    generation_id(generation, ctx)
    try:
        frame = ctx.read_vortex(path)
        id_type = _schema(frame)
        # Own a single snapshot. Validation and all later queries refer to
        # these same native arrays, even after an atomic file replacement.
        held = ctx.from_result(frame.collect(check=True))
        if _schema(held) != id_type:
            raise _invalid("posting schema changed during read")
        info = _header(held, id_type, generation)
        postings = held.filter(col("df") > 0)
        groups = _verify(ctx, postings, info)
    except ShardLoomCommandError as exc:
        if any(item.code == "SL_INVALID_INPUT" for item in exc.diagnostics):
            raise _invalid("invalid Vortex lexical index") from exc
        raise
    return postings, info, groups


def load(cls, ctx, path, generation):
    postings, info, _ = _open(ctx, path, generation)
    # A newly built file already undergoes a complete equality check. For
    # an independent load also check the ordering invariant on the held IDs.
    ids = postings.select("term", "ids")
    out_of_order = ctx.sql(
        """SELECT term, ids FROM groups_in_file
           EXCEPT
           SELECT term, ARRAY_AGG(ids ORDER BY ids ASC NULLS LAST) AS ids
           FROM members GROUP BY term""",
        relations={"groups_in_file": ids, "members": ids.explode("ids")},
    ).select("term").limit(1).collect(check=True)
    if out_of_order.to_rows():
        raise _invalid("posting IDs must be strictly increasing")
    generation_id(generation, ctx)
    return cls(info["index_id"], info["id_column"], info["text_column"], info["id_type"],
               info["lowercase"], info["documents"], info["tokens"], generation, ctx, postings, _VERIFIED)


def save(index, target: Path):
    target = _location(target, reading=False)
    if index.source_generation:
        location = target.resolve()
        generation_id(index.source_generation, index._ctx, destination=location)
        for name, *_ in index.source_generation.snapshots:
            source = Path(name).resolve()
            if location == source or source in location.parents or (location.exists() and source.samefile(location)):
                raise _invalid("the index target must be outside its tracked sources")
    plan = _file_plan(index)
    target.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".sl-ai-", dir=target.parent) as folder:
        staged = Path(folder) / "postings.vortex"
        plan.write_vortex(staged, check=True)
        ctx = index._ctx
        rows, info, groups = _open(ctx, staged, index.source_generation)
        if info != _metadata(index):
            raise _invalid("index metadata changed during write")
        # Unique terms plus equal cardinality make one set difference sufficient.
        difference = ctx.sql(
            "SELECT * FROM original EXCEPT SELECT * FROM saved",
            relations={"original": index._postings.observe("original_index", groups=f.count()),
                       "saved": rows},
        ).select("df").limit(1).collect(check=True)
        if difference.to_rows() or difference.observations["original_index"]["groups"] != groups:
            raise _invalid("saved posting lists failed independent readback")
        with staged.open("rb") as stream:
            os.fsync(stream.fileno())
        generation_id(index.source_generation, index._ctx, destination=target.resolve())
        os.replace(staged, target)
    return target
