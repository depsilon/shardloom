# SPDX-License-Identifier: Apache-2.0
"""Native postings, bounded scoring and single-file publication."""

from collections import Counter
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import math
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


def _reference(documents, query, *, lowercase, k1, b, eligible=None):
    def tokenize(text):
        value = text or ""
        return re.findall("[a-zA-Z0-9]+", value.lower() if lowercase else value)

    counts = {doc: Counter(tokenize(text)) for doc, text in documents}
    lengths = {doc: sum(words.values()) for doc, words in counts.items()}
    n = len(documents)
    total = sum(lengths.values())
    hits = {}
    for word in set(tokenize(query)):
        df = sum(word in terms for terms in counts.values())
        for doc, terms in counts.items():
            if word not in terms or (eligible is not None and doc not in eligible):
                continue
            freq = terms[word]
            norm = 1 - b + b * lengths[doc] * n / total
            idf = math.log1p((n - df + 0.5) / (df + 0.5))
            hits.setdefault(doc, []).append(idf * freq * (1 + k1) / (freq + k1 * norm))
    result = [(doc, math.fsum(values)) for doc, values in hits.items()]
    return sorted(result, key=lambda pair: (-pair[1], pair[0])), total


class LexicalIndexTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        import pyarrow.parquet as pq
        import shardloom as sl
        from shardloom import ai, functions, _lexical_storage
        cls.sl, cls.ai, cls.pa, cls.pq = sl, ai, pa, pq
        cls.f, cls.storage = functions, _lexical_storage
        cls.Index = ai.LexicalIndex
        cls.Invalid = ai.AIWorkflowBoundaryError

    def context(self):
        return self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)

    def setUp(self):
        self.ctx = self.context()
        self.addCleanup(self.ctx.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.path = self.root / "index.vortex"
        guard = patch("subprocess.Popen", side_effect=AssertionError("unexpected external execution"))
        guard.start()
        self.addCleanup(guard.stop)

    def source(self, documents, dtype="int64"):
        return self.ctx.from_rows(
            [{"id": doc, "body": text} for doc, text in documents], schema={"id": dtype, "body": "utf8"},
        )

    def build(self, documents, **options):
        return self.Index.build(self.ctx, self.source(documents), id_column="id", text_column="body", **options)

    def test_native_scoring_matches_independent_bm25(self):
        docs = [(17, "X Y x Y z"), (-1, "X"), (8, "x z Z 2"), (9, None),
                (4, "z+X 2"), (0, "K İ"), (3, "é猫"), (6, "y"), (1, "y")]
        query = "  z Z  2 ?? Y-X X x y x x .K k İ"
        for lowercase in (False, True):
            index = self.build(docs, lowercase=lowercase)
            self.assertEqual(index.document_count, len(docs))
            for k1, b, eligible in ((0, 0, None), (1, 1, None), (1.5, 0.75, {17, 1, 3, 6, 0}),
                                    (6.25, 0.25, set()), (0.375, 0.85, set(range(4100)))):
                with self.subTest(lowercase=lowercase, k1=k1, b=b):
                    expected, count = _reference(docs, query, lowercase=lowercase, k1=k1, b=b, eligible=eligible)
                    self.assertEqual(index.token_count, count)
                    self.assertEqual(index.avg_doc_length, count / len(docs))
                    rows = index.search(query, k=8, eligible_ids=eligible, k1=k1, b=b)
                    self.assertEqual([row["id"] for row in rows], [doc for doc, _ in expected])
                    for row, (_, score) in zip(rows, expected):
                        self.assertAlmostEqual(row["bm25_score"], score, places=13)
            self.assertEqual(index.search("x X Y y z Z 2 k K İ", k=3), index.search(query, k=3))
            self.assertEqual(index.search("!!!", k=3), [])
            self.assertEqual(index.search("unknown", k=3), [])

    def test_only_the_bounded_result_crosses_into_python(self):
        from shardloom.query import Result

        docs = [(i, "a b a") for i in range(30, 0, -1)]
        observed = []
        to_rows = Result.to_rows

        def capture(result, *args, **kwargs):
            rows = to_rows(result, *args, **kwargs)
            observed.append(len(rows))
            return rows

        with patch.object(Result, "to_rows", capture), patch.object(
            Result, "to_arrow", side_effect=AssertionError("unexpected Arrow conversion"),
        ):
            index = self.build(docs)
            self.assertFalse(observed)
            rows = index.search("a a b", k=2)
        self.assertEqual(observed, [2])
        self.assertEqual([r["id"] for r in rows], [1, 2])

    def test_ties_large_parameters_and_exact_identifier_domains(self):
        for dtype, ids in (("uint64", (2**64 - 1, 2**63)), ("int8", (127, -128)), ("utf8", ("猫", "a'b"))):
            with self.subTest(dtype=dtype):
                frame = self.ctx.from_rows(
                    [{"term": i, "ids": "x x"} for i in ids], schema={"term": dtype, "ids": "utf8"},
                )
                index = self.Index.build(self.ctx, frame, id_column="term", text_column="ids")
                rows = index.search("x", k=2, eligible_ids=set(ids), k1=1e308)
                self.assertEqual([r["term"] for r in rows], sorted(ids))
                self.assertAlmostEqual(rows[0]["bm25_score"], 2 * math.log1p(0.5 / 2.5))
                path = index.save(self.root / (dtype + ".vtx"))
                with self.context() as other:
                    restored = self.Index.load(other, path)
                    self.assertEqual(rows, restored.search("x", k=2, k1=1e308))

    def test_empty_documents_survive_reopen_and_still_require_valid_ids(self):
        for docs in ([], [(1, ""), (2, None), (3, "!")]):
            index = self.build(docs)
            self.assertEqual(index.search("x", k=1), [])
            index.save(self.path)
            with self.context() as other:
                restored = self.Index.load(other, self.path)
                self.assertEqual((restored.document_count, restored.token_count), (len(docs), 0))
                self.assertEqual(restored.search("x", k=1), [])
        for docs in ([(1, ""), (1, None)], [(None, None)], [(3, "x"), (3, "")]):
            with self.assertRaises(self.Invalid) as exc:
                self.build(docs)
            self.assertEqual(exc.exception.code, "SL_AI_DOCUMENT_ID")

    def test_nested_arithmetic_has_identical_dataframe_and_sql_grouping(self):
        col, f = self.sl.col, self.f
        source = self.ctx.from_rows([dict(a=2., b=4., c=1., d=2.)])
        expr = col("a") / ((col("a") / col("b")) + (col("c") * col("d")))
        output = source.with_column("score", f.log1p(expr)).select("score").collect()
        sql = self.ctx.sql(f"SELECT log1p({expr}) AS score FROM t", relations={"t": source}).collect()
        self.assertEqual(output.to_rows(), sql.to_rows())
        self.assertAlmostEqual(output.to_rows()[0]["score"], math.log1p(2 / (2 / 4 + 1 * 2)))

    def test_typed_array_literals_and_log1p_respect_declared_value_domains(self):
        f = self.f
        source = self.source([(1, "x")])
        instant = datetime(2024, 1, 1, tzinfo=timezone(timedelta(hours=3)))
        for item in (instant, bytearray(b"hi"), b"hi"):
            with self.subTest(value=item):
                expr = f.list_length(f.array([item, item])).alias("size")
                self.assertEqual(source.select(expr).collect().to_rows(), ({"size": 2},))
        expr = f.log1p("v").alias("value")
        data = self.ctx.from_rows([{"v": v} for v in (1e-22, 0., None)], schema={"v": "float64"})
        self.assertEqual(data.select(expr).collect().to_arrow().to_pydict(), {"value": [1e-22, 0., None]})
        for value in (-1., -2.):
            with self.subTest(value=value), self.assertRaisesRegex(self.sl.ShardLoomCommandError, "finite"):
                self.ctx.from_rows([{"v": value}]).select(expr).collect()

    def test_resource_denials_preserve_the_native_error_and_the_saved_index(self):
        index = self.build([(i, "y x x z") for i in range(180)])
        index.save(self.path)
        original = self.path.read_bytes()
        with self.sl.context(transport="native", memory_bytes=1 << 16, max_parallelism=1) as tight:
            with self.assertRaises(self.sl.ShardLoomCommandError) as denied:
                self.Index.load(tight, self.path)
            error, = denied.exception.diagnostics
            self.assertEqual(error.code, "SL_RESOURCE_BUDGET_EXCEEDED")
            self.assertEqual(error.category, "resource_budget")
            self.assertIn("memory reservation denied", error.reason)
            self.assertFalse(error.fallback.attempted)
        self.assertEqual(self.path.read_bytes(), original)
        self.assertEqual(self.Index.load(self.ctx, self.path).document_count, 180)

    def test_native_list_length_preserves_parent_nulls_slices_and_empty_lists(self):
        pa, f = self.pa, self.f
        for dtype, values, expected in (
            (pa.list_(pa.int32()), [[1, None, 3], [], None], [3, 0, None]),
            (pa.list_(pa.int32(), 2), [[1, None], None, [2, 3]], [2, None, 2]),
        ):
            with self.subTest(dtype=dtype):
                data = pa.table({"items": pa.array([values[0], *values, values[0]], type=dtype)}).slice(1, 3)
                frame = self.ctx.from_arrow_table(data)
                result = frame.with_column("n", f.list_length("items")).select("n").collect()
                self.assertEqual(result.to_arrow().to_pydict(), {"n": expected})
                sql = self.ctx.sql("SELECT LIST_LENGTH(items) AS n FROM data", relations={"data": frame})
                self.assertEqual(result.to_rows(), sql.collect().to_rows())
        data = self.source([(1, "x-y 3"), (2, None), (3, ""), (4, "猫")])
        lengths = data.select(f.list_length(f.alnum_tokens("body")).alias("n"))
        self.assertEqual(lengths.collect().to_arrow().to_pydict(), {"n": [3, None, 0, 0]})

    def test_owned_snapshot_is_independent_of_atomic_replacement(self):
        original = self.build([(1, "x"), (2, None)], index_id="first")
        original.save(self.path)
        with self.context() as other:
            restored = self.Index.load(other, self.path)
            self.assertEqual(restored.index_id, "first")
            self.build([(99, "x x")], index_id="second").save(self.path)
            fresh = self.Index.load(other, self.path)
            self.assertEqual(fresh.index_id, "second")
            self.assertEqual(fresh.search("x", k=1)[0]["id"], 99)
            self.assertEqual(restored.search("x", k=1), original.search("x", k=1))
            with self.assertRaises(self.Invalid):
                original._scores(other, "x")
            with self.assertRaises(self.Invalid):
                self.Index.build(other, self.source([(3, "y")]), id_column="id", text_column="body")
        from shardloom.errors import ShardLoomClosedError
        with self.assertRaises(ShardLoomClosedError) as rejected:
            restored.search("x", k=2)
        self.assertIn("closed", str(rejected.exception).lower())

    def test_failed_publication_preserves_previous_identity_and_cleans_stage(self):
        first = self.build([(1, "prior")])
        second = self.build([(2, "later")])
        first.save(self.path)
        saved = self.path.read_bytes()
        for owner, operation in ((self.storage, "_open"), (self.storage.os, "replace")):
            with self.subTest(operation=operation):
                with patch.object(owner, operation, side_effect=OSError("fault")), self.assertRaisesRegex(OSError, "fault"):
                    second.save(self.path)
                self.assertEqual(self.path.read_bytes(), saved)
                self.assertEqual(list(self.root.iterdir()), [self.path])
                found = self.Index.load(self.ctx, self.path)
                self.assertEqual(found.search("prior", k=2), first.search("prior", k=2))

    def test_rejects_duplicate_or_invalid_header_and_broken_postings(self):
        plan = self.storage._file_plan(self.build([(3, "x y x"), (1, "x"), (5, None)]))
        source = list(plan.collect().to_rows())
        schema = dict(plan.schema())

        def corrupt(label, *, term="x", duplicate=False, remove=False, metadata=None, raw_term=None, **fields):
            with self.subTest(change=label):
                rows = deepcopy(source)
                row = next(r for r in rows if r["df"] == 0) if term == "header" else next(
                    r for r in rows if r["term"] == term
                )
                if duplicate:
                    rows.append(deepcopy(row))
                if remove:
                    rows.remove(row)
                if metadata is not None:
                    info = json.loads(row["term"])
                    info.update(metadata)
                    row["term"] = json.dumps(info)
                if raw_term is not None:
                    row["term"] = raw_term
                row.update(fields)
                path = self.root / (label + ".vortex")
                self.ctx.from_rows(rows, schema=schema).write_vortex(path, check=True)
                with self.assertRaises(self.Invalid) as exc:
                    self.Index.load(self.ctx, path)
                self.assertEqual(exc.exception.code, "SL_AI_CORRUPT_INDEX")

        for field, value in (("documents", 2), ("tokens", 6), ("documents", True), ("tokens", -1),
                             ("lowercase", 1), ("id_type", "uint64"), ("tokenizer", "future"),
                             ("id_column", "body"), ("schema_version", "bad"), ("new", 1)):
            corrupt("header_" + field + "_" + str(value), term="header", metadata={field: value})
        header = next(row["term"] for row in source if row["df"] == 0)
        for label, invalid in (("malformed", "{!"), ("empty_json", "{}"), ("oversize", "x" * 65537),
                               ("duplicate_key", '{"tokens":4,' + header[1:])):
            corrupt(label, term="header", raw_term=invalid)
        corrupt("invalid_generation", term="header", metadata={"source_generation": "/invalid/path"})
        corrupt("inexact_total", term="header", metadata={"tokens": (1 << 53) + 1})
        corrupt("uppercase", raw_term="X")
        corrupt("unicode", raw_term="猫")
        corrupt("empty_term", raw_term="")
        corrupt("unordered", ids=[3, 1], frequencies=[2, 1], lengths=[3, 1])
        corrupt("extra_header", term="header", duplicate=True)
        corrupt("missing_header", term="header", remove=True)
        corrupt("header_payload", term="header", ids=[])
        corrupt("duplicate", duplicate=True)
        corrupt("empty_repeated", term=None, duplicate=True)
        corrupt("bad_empty", term=None, frequencies=[1], lengths=[1])
        corrupt("empty_hit", term=None, ids=[3])
        corrupt("repeated_id", ids=[1, 1])
        corrupt("missing_id", ids=[None, 3])
        corrupt("not_aligned", frequencies=[1])
        corrupt("null_list", lengths=None)
        corrupt("empty_lists", ids=[], frequencies=[], lengths=[])
        corrupt("df_count", df=4)
        corrupt("wrong_length", lengths=[1, 2])
        corrupt("wrong_freq", frequencies=[2, 1])
        corrupt("no_freq", frequencies=[0, 2])

    def test_invalid_file_paths_schema_and_truncation(self):
        index = self.build([(1, "x")])
        index.save(self.path)
        with self.assertRaises((ValueError, TypeError)):
            replace(index, token_count=2)
        for location in ("s3://bucket/remote.vtx", "https://host/index.vortex", "bad\x00.vortex"):
            with self.subTest(location=location), self.assertRaises(self.Invalid):
                index.save(location)
        wrong = self.root / "wrong.vortex"
        self.source([(1, "x")]).write_vortex(wrong)
        truncated = self.root / "truncated.vtx"
        truncated.write_bytes(self.path.read_bytes()[:32])
        directory = self.root / "root.vtx"
        directory.mkdir()
        link = self.root / "symlink.vtx"
        link.symlink_to(self.path)
        for path in (wrong, truncated, directory, link, self.root / "unknown.vortex"):
            with self.subTest(path=path.name), self.assertRaises(self.Invalid) as rejected:
                self.Index.load(self.ctx, path)
            self.assertEqual(rejected.exception.code, "SL_AI_CORRUPT_INDEX")
        for path in (link, directory, self.root / "data.manifest", self.root / "bad.json"):
            with self.subTest(path=path.name), self.assertRaises(self.Invalid):
                index.save(path)
        self.assertFalse(list(self.root.glob(".sl-ai-*")))

    def index_frame(self, frame, **options):
        return self.Index.build(self.ctx, frame, id_column="id", text_column="body", **options)

    def test_text_generation_is_bound_to_declared_schema_and_source_membership(self):
        root = self.root / "parts"
        root.mkdir()
        (root / "one.jsonl").write_text('{"k":7}\n', encoding="utf-8")

        def bind(kind):
            frame = self.ctx.read(root, input_format="jsonl", schema={"k": kind})
            return self.ai.SourceGenerationToken.from_frame(frame)

        integer = bind("int64")
        self.assertEqual(integer, bind("int64"))
        self.assertNotEqual(integer, bind("float64"))
        (root / "two.jsonl").write_text('{"k":8}\n', encoding="utf-8")
        with self.assertRaises(self.Invalid):
            integer.verify_unchanged()
        self.assertNotEqual(integer, bind("int64"))

    def test_file_coverage_is_job_local_even_when_reopened_generations_compare_equal(self):
        path = self.root / "input.parquet"
        self.pq.write_table(self.pa.table({"k": [3]}), path)
        gen = self.ai.SourceGenerationToken.from_frame
        current = gen(self.ctx.read_parquet(path))
        with self.context() as other:
            reopened = gen(other.read_parquet(path))
            self.assertEqual(current, reopened)
            self.assertFalse(reopened._sources.covered_by([current._sources]))
            self.assertTrue(reopened._sources.covered_by([current._sources, reopened._sources]))
            self.assertFalse(reopened._sources.covered_by([]))

    def test_manifests_track_members_and_only_used_plan_sources(self):
        for kind in ("vortex", "parquet"):
            with self.subTest(kind=kind):
                root = self.root / kind
                root.mkdir()
                part = root / ("one." + kind)
                content = self.source([(1, "alpha"), (2, "beta alpha")])
                if kind == "vortex":
                    content.write_vortex(part, check=True)
                    manifest = {"paths": [part.name]}
                else:
                    self.pq.write_table(content.collect().to_arrow(), part)
                    manifest = {"format": "parquet", "version": 1, "files": [part.name]}
                location = root / "files.manifest"
                location.write_text(json.dumps(manifest))
                source = getattr(self.ctx, "read_" + kind)(location)
                unused = self.ctx.read_vortex(root / "unused.vortex")
                frame = self.ctx.sql("SELECT id, body FROM docs", relations={"docs": source, "other": unused})
                gen = self.ai.SourceGenerationToken
                with self.assertRaises(self.Invalid) as rejected:
                    self.index_frame(frame, source_generation=gen.from_paths([location]))
                self.assertEqual(rejected.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")
                token = gen.from_frame(frame)
                idx = self.index_frame(frame, source_generation=token)
                self.assertEqual(token, idx.source_generation)
                path = idx.save(self.root / (kind + ".vortex"))
                with self.context() as other:
                    fresh = gen.from_frame(getattr(other, "read_" + kind)(location))
                    reopened = self.Index.load(other, path, source_generation=fresh)
                    self.assertEqual(reopened.search("beta", k=1)[0]["id"], 2)
                    if kind == "vortex":
                        with self.assertRaises(self.Invalid):
                            idx.save(part)
                    before = part.read_bytes()
                    replacement = part.with_suffix(".other")
                    replacement.write_bytes(before)
                    replacement.replace(part)
                    for operation in (token.verify_unchanged, lambda: idx.search("alpha", k=2),
                                      lambda: reopened.search("alpha", k=1),
                                      lambda: self.Index.load(other, path, source_generation=gen.from_frame(source))):
                        with self.assertRaises(self.Invalid) as stale:
                            operation()
                        self.assertEqual(stale.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")

    def test_directory_links_and_glob_membership_follow_each_native_listing(self):
        root = self.root / "corpus"
        root.mkdir()
        external = self.root / "external"
        external.mkdir()
        self.source([(5, "x")]).write_vortex(external / "a.vortex")
        (root / "alias").symlink_to(external, target_is_directory=True)
        idx = self.index_frame(self.ctx.read_vortex(root))
        self.assertEqual(idx.search("x", k=2)[0]["id"], 5)
        (root / "ignored.txt").write_text("not part of the source")
        idx.source_generation.verify_unchanged()
        for target in (root / "new.vortex", external / "through_link.vtx"):
            with self.assertRaises(self.Invalid):
                idx.save(target)
            self.assertFalse(target.exists())
        self.source([(6, "y")]).write_vortex(external / "b.vortex")
        with self.assertRaises(self.Invalid):
            idx.search("x", k=2)
        table = self.pa.table({"id": [7], "body": ["x"]})
        self.pq.write_table(table, external / "one.parquet")
        narrower = self.ai.SourceGenerationToken.from_frame(self.ctx.read_parquet(external / "one*.parquet"))
        for location in (external / "*.parquet", external):
            with self.subTest(location=location):
                frame = self.ctx.read_parquet(location)
                # These roots have the same members now, but only the broader
                # source will see two.parquet. Do not lend it a narrower token.
                with self.assertRaises(self.Invalid):
                    self.index_frame(frame, source_generation=narrower)
                index = self.index_frame(frame)
                extra = external / "two.parquet"
                self.pq.write_table(table, extra)
                narrower.verify_unchanged()
                with self.assertRaises(self.Invalid):
                    index.search("x", k=1)
                extra.unlink()

    def test_explicit_native_sources_and_destination_aliases(self):
        source, hardlink = self.root / "input.vortex", self.root / "alias.vortex"
        self.source([(1, "one")]).write_vortex(source)
        hardlink.hardlink_to(source)
        frame = self.ctx.read_vortex(source.as_uri())
        idx = self.index_frame(frame)
        with self.assertRaises(self.Invalid):
            self.index_frame(frame, source_generation=self.ai.SourceGenerationToken.from_paths([hardlink]))
        for target in (source, hardlink):
            with self.assertRaises(self.Invalid):
                idx.save(target)
        idx.save(self.path)
        with self.context() as fresh:
            fresh_frame = fresh.read_vortex(source)
            generation = self.ai.SourceGenerationToken.from_frame(fresh_frame)
            self.assertEqual(generation, idx.source_generation)
            reopened = self.Index.load(fresh, self.path, source_generation=generation)
            self.assertEqual(idx.search("one", k=2), reopened.search("one", k=2))
            self.assertEqual(fresh_frame.collect().to_rows(), ({"id": 1, "body": "one"},))
            source.unlink()
            with self.assertRaises(self.Invalid):
                reopened.search("one", k=2)

    def test_source_validation_can_run_during_stream_demand(self):
        part = self.root / "one.parquet"
        self.pq.write_table(self.pa.table({"id": [1, 2, 3]}), part)
        source = self.ctx.read_parquet(self.root / "*.parquet")
        gen = self.ai.SourceGenerationToken.from_frame(source)
        spec = self.ai.TypedBatchSpec(("id",))
        dataset = self.ai.StreamingDataset(lambda: source, spec, source_generation=gen, batch_size=1)
        with dataset:
            self.assertEqual([batch.features["id"].to_pylist() for batch in dataset], [[1], [2], [3]])
            batches = iter(dataset)
            self.assertEqual(next(batches).features["id"].to_pylist(), [1])
            self.pq.write_table(self.pa.table({"id": [4]}), self.root / "two.parquet")
            with self.assertRaises(self.Invalid) as stale:
                next(batches)
            self.assertEqual(stale.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")
            self.assertFalse(dataset._active_readers)

    def test_tracking_binds_the_complete_native_join_for_loaders_and_index(self):
        import pyarrow.orc as orc

        docs, keys = self.root / "docs.orc", self.root / "selected.ipc"
        orc.write_table(self.pa.table({"id": [3, 2, 1], "body": ["blue red", "yellow", "green"]}), docs)
        table = self.pa.table({"id": [2, 3]})
        with self.pa.ipc.new_file(str(keys), table.schema) as writer:
            writer.write_table(table)

        def joined(ctx):
            return ctx.sql("SELECT d.id, d.body FROM docs d JOIN eligible e ON d.id = e.id",
                           relations={"docs": ctx.read_orc(docs), "eligible": ctx.read_arrow_ipc(keys)})

        generation = self.ai.SourceGenerationToken
        with self.context() as original:
            token = generation.from_frame(joined(original))
        frame = joined(self.ctx)
        spec = self.ai.TypedBatchSpec(("id",))
        for partial in (generation.from_frame(self.ctx.read_orc(docs)), generation.from_paths([keys])):
            with self.subTest(token=partial), self.assertRaises(self.Invalid):
                with self.ai.StreamingDataset(lambda: frame, spec, source_generation=partial) as stream:
                    next(iter(stream))
            self.assertFalse(self.ctx.client._batch_streams)
            with self.assertRaises(self.Invalid):
                self.ai.IndexedDataset(frame, spec, source_generation=partial)
            with self.assertRaises(self.Invalid):
                self.index_frame(frame, source_generation=partial)
        index = self.index_frame(frame, source_generation=token)
        self.assertEqual(index.document_count, 2)
        self.assertEqual(index.search("blue", k=1)[0]["id"], 3)
        self.assertEqual(index.search("green", k=2), [])
        with self.ai.IndexedDataset(frame, spec, source_generation=token) as retained, \
             self.ai.StreamingDataset(lambda: frame, spec, source_generation=token, batch_size=1) as stream:
            self.assertEqual(len(retained), 2)
            self.assertEqual(sorted(b.features["id"][0].as_py() for b in stream), [2, 3])
            replace_with = self.root / "copy.ipc"
            replace_with.write_bytes(keys.read_bytes())
            replace_with.replace(keys)
            for check in (lambda: len(retained), lambda: next(iter(stream)),
                          lambda: index.search("yellow", k=1)):
                with self.assertRaises(self.Invalid) as stale:
                    check()
                self.assertEqual(stale.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")

    def test_generation_does_not_open_or_hold_a_one_shot_stream(self):
        import gc
        import weakref

        docs = self.root / "one.vortex"
        self.source([(1, "alpha")]).write_vortex(docs)
        calls = []

        class Producer:
            def __iter__(self):
                calls.append("opened")
                yield [{"id": 1}]

        consumer = Producer()
        reference = weakref.ref(consumer)
        keys = self.ctx.from_batches(consumer, schema={"id": "int64"}, streaming=True)
        frame = self.ctx.sql("SELECT d.id, d.body FROM docs d JOIN keys k ON d.id = k.id",
                             relations={"docs": self.ctx.read_vortex(docs), "keys": keys})
        token = self.ai.SourceGenerationToken.from_frame(frame)
        self.assertFalse(calls)
        index = self.index_frame(frame, source_generation=token)
        self.assertEqual(calls, ["opened"])
        del frame, keys, consumer
        gc.collect()
        self.assertIsNone(reference())
        token.verify_unchanged()
        self.assertEqual(index.search("alpha", k=1)[0]["id"], 1)
        self.assertEqual(calls, ["opened"])
