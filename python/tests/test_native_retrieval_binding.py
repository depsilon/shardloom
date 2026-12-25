# SPDX-License-Identifier: Apache-2.0
"""One input population, complete native scores and winner identity."""

from dataclasses import replace
import json
import math
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


class RetrievalTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        import pyarrow.parquet as pq
        import shardloom as sl
        from shardloom import ai, types
        cls.sl, cls.ai, cls.pa, cls.pq, cls.types = sl, ai, pa, pq, types

    def setUp(self):
        self.ctx = self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(self.ctx.close)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        deny = patch("subprocess.Popen", side_effect=AssertionError("unexpected external execution"))
        deny.start()
        self.addCleanup(deny.stop)
        self.spec = self.ai.VectorRetrievalSpec(
            "id", "vec", [1.0, 0.0], 3, eligibility_predicate=self.sl.col("keep") == True,
            payload_columns=("payload",))
        self.events = []

    def table(self, ids=(1, 2, 3, 4, 5, 6), vectors=None):
        pa = self.pa
        return pa.table({
            "id": pa.array(ids),
            "vec": pa.array(vectors or [[1., 0.], [0., 1.], [1., 0.], None, [0., 0.], [8., 0.]],
                            pa.list_(pa.float32(), 2)),
            "keep": [True] * 5 + [False],
            "text": ["x y", "Y", "X Z", "z", "x", "x x x x"],
            "payload": [b"a", b"b", b"c", b"d", b"e", b"f"],
        })

    def once(self, table, *, after=None):
        def producer():
            self.events.append("open")
            try:
                yield from table.to_batches(max_chunksize=2)
                if after:
                    after()
            finally:
                self.events.append("close")
        return self.ctx.from_batches(producer, streaming=True, schema={
            "id": "int64" if self.pa.types.is_integer(table["id"].type) else "utf8",
            "vec": self.types.fixed_size_list("float32", 2), "keep": "bool", "text": "utf8",
            "payload": "binary",
        })

    def index(self, table=None):
        return self.ai.LexicalIndex.build(
            self.ctx, self.ctx.from_arrow_table(self.table() if table is None else table),
            id_column="id", text_column="text")

    def test_exact_top_k_retains_rows_even_with_duplicate_and_null_keys(self):
        table = self.table([1, 1, 1, 4, 5, 1])
        result, report = self.ai.exact_vector_search(self.ctx, self.once(table), self.spec)
        self.assertEqual(self.events, ["open", "close"])
        self.assertEqual(result.to_arrow().to_pydict(),
                         {"id": [1, 1, 1], "score": [1., 1., 0.], "payload": [b"a", b"c", b"b"]})
        self.assertFalse(report["late_payload_fetch"] or report["payload_rejoin"])
        self.assertFalse(report["fallback_attempted"] or report["external_engine_invoked"])
        table = self.table([None, 2, 3, 4, 5, 6])
        result, _ = self.ai.exact_vector_search(self.ctx, self.once(table), replace(self.spec, k=10))
        self.assertEqual(result.to_arrow().to_pydict(),
                         {"id": [3, None, 2], "score": [1., 1., 0.], "payload": [b"c", b"a", b"b"]})

    def test_native_eligible_population_controls_both_rankings_and_scores(self):
        # Ineligible 6 would win either ranking. ID 4 has only a text hit.
        table = self.table()
        index = self.index(table)
        for fusion in ("rrf", "weighted_sum"):
            for metric in ("cosine", "dot", "l2"):
                with self.subTest(fusion=fusion, metric=metric):
                    self.events.clear()
                    result, proof = self.ai.hybrid_search(
                        self.ctx, self.once(table), vector_spec=replace(self.spec, k=7, metric=metric),
                        lexical_index=index, lexical_query="z Z", fusion=fusion,
                        vector_weight=0.25, lexical_weight=0.75, rrf_k=4)
                    self.assertEqual(self.events, ["open", "close"])
                    self.assertEqual(proof["eligible_population"], 5)
                    self.assertEqual(proof["vector_hits"], 3 if metric == "cosine" else 4)
                    self.assertEqual(proof["lexical_hits"], 2)
                    self.assertFalse(proof["payload_rejoin"] or proof["late_payload_fetch"])
                    keys = [1, 3, 2] if metric == "cosine" else [1, 3, 5, 2] if metric == "l2" else [1, 3, 2, 5]
                    expected = {}
                    for rank, doc in enumerate(keys, start=1):
                        if fusion == "rrf":
                            score = 1 / (4 + rank)
                        elif metric == "l2":
                            score = 1 / (1 + {1: 0, 3: 0, 5: 1, 2: math.sqrt(2)}[doc])
                        else:
                            score = float(doc in (1, 3))
                        expected[doc] = 0.25 * score
                    # Corpus lengths 2, 1, 2, 1, 1, 4. Both Z documents contain it once.
                    norms = [1 + 1.5 * (0.25 + 0.75 * n * 6 / 11) for n in (1, 2)]
                    for rank, doc in enumerate((4, 3), start=1):
                        score = 1 / (4 + rank) if fusion == "rrf" else norms[0] / norms[rank - 1]
                        expected[doc] = expected.get(doc, 0.) + 0.75 * score
                    rows = result.to_arrow().to_pylist()
                    self.assertEqual([r["id"] for r in rows], sorted(expected, key=lambda i: (-expected[i], i)))
                    for row in rows:
                        self.assertAlmostEqual(row["hybrid_score"], expected[row["id"]], places=13)
                        self.assertEqual(row["payload"], table["payload"][row["id"] - 1].as_py())

    def test_string_ids_missing_signals_and_empty_lookup(self):
        table = self.table(["b", "yy", "a", "p", "x", "z"])
        idx = self.index(table)
        for fusion in ("weighted_sum", "rrf"):
            result, report = self.ai.hybrid_search(
                self.ctx, self.once(table), vector_spec=replace(self.spec, payload_columns=()),
                lexical_index=idx, lexical_query="unseen", fusion=fusion)
            self.assertEqual(result.to_arrow().column_names, ["id", "hybrid_score"])
            self.assertEqual(result.to_arrow()["id"].to_pylist(), ["a", "b", "yy"])
            self.assertEqual(report["lexical_hits"], 0)
            empty, proof = self.ai.hybrid_search(
                self.ctx, self.once(table), vector_spec=replace(self.spec, eligibility_predicate="id = 'missing'"),
                lexical_index=idx, lexical_query="x", fusion=fusion)
            self.assertEqual(empty.to_rows(), ())
            self.assertEqual(proof["eligible_population"], 0)

    def test_duplicate_or_missing_document_ids_and_mismatched_corpus(self):
        idx = self.index()
        for bad in (None, 1):
            invalid = self.table([1, 2, 3, bad, 5, 6])
            with self.assertRaises(self.ai.AIWorkflowBoundaryError) as rejected:
                self.index(invalid)
            self.assertEqual(rejected.exception.code, "SL_AI_DOCUMENT_ID")
            with self.assertRaises(self.ai.AIWorkflowBoundaryError) as rejected:
                self.ai.hybrid_search(self.ctx, self.once(invalid), vector_spec=self.spec,
                                      lexical_index=idx, lexical_query="x")
            self.assertEqual(rejected.exception.code, "SL_AI_DOCUMENT_ID")
        # Repetitions outside the declared population do not alter its identity.
        result, report = self.ai.hybrid_search(
            self.ctx, self.once(self.table([1, 2, 3, 4, 5, 1])), vector_spec=self.spec,
            lexical_index=idx, lexical_query="x")
        self.assertEqual(report["eligible_population"], 5)
        self.assertEqual(len(result.to_rows()), 3)
        self.events.clear()
        txt = self.table(["x", "y", "e", "q", "l", "d"])
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            self.ai.hybrid_search(self.ctx, self.once(txt), vector_spec=self.spec,
                                  lexical_index=idx, lexical_query="x")
        self.assertEqual(self.events, [])

    def test_contract_failures_leave_one_shot_producer_unopened(self):
        frame, index = self.once(self.table()), self.index()
        for opts in ({"vector_weight": -1}, {"lexical_weight": math.nan}, {"rrf_k": True},
                     {"k": 1.5}, {"k": 0}, {"fusion": "bad"}, {"vector_weight": 0, "lexical_weight": 0}):
            with self.subTest(opts=opts), self.assertRaises(self.ai.AIWorkflowBoundaryError):
                self.ai.hybrid_search(self.ctx, frame, vector_spec=self.spec,
                                      lexical_index=index, lexical_query="x", **opts)
        for opts in ({"payload_columns": "id"}, {"payload_columns": ("id",)}, {"payload_columns": ("score",)},
                     {"query_vector": [1.]}, {"query_vector": [2 ** 3000, 1]}, {"k": True}):
            with self.subTest(opts=opts), self.assertRaises(self.ai.AIWorkflowBoundaryError):
                self.ai.exact_vector_search(self.ctx, frame, replace(self.spec, **opts))
        self.assertEqual(self.events, [])

    def test_index_stream_counts_order_and_frozen_state(self):
        idx = self.ai.LexicalIndex.build(self.ctx, self.once(self.table()), id_column="id", text_column="text")
        self.assertEqual(self.events, ["open", "close"])
        self.assertAlmostEqual(idx.avg_doc_length, 11 / 6)
        self.assertEqual(idx.search("y x y", k=4), idx.search("X Y", k=4))
        self.assertEqual(idx.search("z", eligible_ids={3}, k=2)[0]["id"], 3)
        with self.assertRaises(TypeError):
            idx.inverted_postings["x"][1] = 50
        for bad in ({"k1": math.inf}, {"b": -1.0}, {"b": True}, {"b": 1.1}):
            with self.assertRaises(self.ai.AIWorkflowBoundaryError):
                idx.search("z", k=2, **bad)
        path = idx.save(self.root / "state.json")
        original = path.read_text()
        for patch_state in (
            lambda payload: payload.update(schema_version="old"),
            lambda payload: payload.update(tokenizer="unregistered"),
            lambda payload: payload.update(lowercase="false"),
            lambda payload: payload["doc_lengths"].append([1, 0]),
            lambda payload: payload["inverted_postings"]["x"].append([1, 1]),
            lambda payload: payload["inverted_postings"]["x"].append([999, 1]),
            lambda payload: payload["inverted_postings"]["x"][0].__setitem__(1, 9),
        ):
            payload = json.loads(original)
            patch_state(payload)
            path.write_text(json.dumps(payload))
            with self.assertRaises(self.ai.AIWorkflowBoundaryError) as exc:
                self.ai.LexicalIndex.load(path)
            self.assertEqual(exc.exception.code, "SL_AI_CORRUPT_INDEX")
        for text in ('{"lowercase":true,"lowercase":false}', "{}", "{bad"):
            path.write_text(text)
            with self.assertRaises(self.ai.AIWorkflowBoundaryError):
                self.ai.LexicalIndex.load(path)

    def test_generation_checked_through_completion_and_load_does_not_follow_index_paths(self):
        source = self.root / "generation"
        source.write_text("first")
        gen = self.ai.SourceGenerationToken.from_paths([source])
        def change():
            source.write_text("another generation")
        frame = self.once(self.table(), after=change)
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            self.ai.LexicalIndex.build(self.ctx, frame, id_column="id", text_column="text", source_generation=gen)
        gen = self.ai.SourceGenerationToken.from_paths([source])
        idx = self.ai.LexicalIndex.build(self.ctx, self.once(self.table()), id_column="id",
                                         text_column="text", source_generation=gen)
        path = idx.save(self.root / "saved.json")
        self.assertNotIn(str(source), path.read_text())
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            self.ai.LexicalIndex.load(path)
        restored = self.ai.LexicalIndex.load(path, source_generation=gen)
        source.write_text("fourth")
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            restored.save(path)
        fresh = self.ai.SourceGenerationToken.from_paths([source])
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            self.ai.LexicalIndex.load(path, source_generation=fresh)
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            restored.search("x", k=2)


    def wide_file(self, name):
        rows = 700
        pa = self.pa
        path = self.root / name
        table = pa.table({
            "id": [i % 60 for i in range(rows)],
            "vec": pa.array([[1., float(i % 13)] if i % 10 else None for i in range(rows)],
                            pa.list_(pa.float32(), 2)),
            "keep": [i % 3 != 0 for i in range(rows)],
            "payload": [str(i).encode() + bytes([i % 123]) * 4096 for i in range(rows)],
            "n": [i + 1 for i in range(rows)],
        })
        if path.suffix == ".parquet":
            self.pq.write_table(table, path, row_group_size=20, compression="none",
                                use_dictionary=False, write_statistics=False)
            frame = self.ctx.read_parquet(path)
        else:
            with pa.ipc.new_file(path, table.schema) as writer:
                writer.write_table(table, max_chunksize=20)
            frame = self.ctx.read_arrow_ipc(path)
        return table, frame

    def test_computed_keys_select_native_positions_before_wide_payload(self):
        for file in ("docs.parquet", "docs.arrow"):
            table, source = self.wide_file(file)
            for filtered in (True, False):
                with self.subTest(file=file, filtered=filtered):
                    spec = self.spec if filtered else replace(self.spec, eligibility_predicate=None)
                    result, report = self.ai.exact_vector_search(self.ctx, source, spec)
                    read = result.envelope.field_int
                    self.assertTrue(report["late_payload_fetch"])
                    self.assertEqual(read("native_source_ranked_sources"), 1)
                    self.assertEqual(read("native_source_ranked_rank_columns"), 2 + int(filtered))
                    self.assertEqual(read("native_source_ranked_rank_rows"), 700)
                    self.assertEqual(read("native_source_ranked_rank_group_visits"), 35)
                    self.assertEqual(read("native_source_ranked_payload_group_visits"), 3)
                    self.assertEqual(read("native_source_ranked_payload_rows"), 60)
                    self.assertEqual(read("native_source_ranked_selected_rows"), 3)
                    self.assertEqual(read("native_source_demand_data_read_bytes"),
                                     read("native_source_ranked_rank_read_bytes") +
                                     read("native_source_ranked_payload_read_bytes"))
                    self.assertLess(read("native_source_demand_data_read_bytes"), 400_000)
                    positions = [i for i in range(700) if i % 10 and (not filtered or i % 3)]
                    positions.sort(key=lambda i: (i % 13, i % 60, i))
                    self.assertEqual(result.to_arrow().to_pydict(), {
                        "id": [i % 60 for i in positions[:3]],
                        "score": [1.] * 3,
                        "payload": [table["payload"][i].as_py() for i in positions[:3]],
                    })

    def test_inner_ranking_does_not_certify_an_unrelated_outer_payload_fetch(self):
        _, source = self.wide_file("docs.parquet")
        inner = source.order_by("id").limit(5)
        result, report = self.ai.exact_vector_search(self.ctx, inner, self.spec)
        self.assertEqual(result.envelope.field_int("native_source_ranked_sources"), 1)
        self.assertFalse(result.envelope.field_bool("native_source_ranked_output"))
        self.assertFalse(report["late_payload_fetch"])
        self.assertEqual(result.to_rows(), ())

    def test_sql_ranked_aliases_filters_offsets_and_barriers(self):
        table, source = self.wide_file("docs.parquet")
        def query(sql):
            return self.ctx.sql(sql, relations={"docs": source}).collect()
        alias = "__shardloom_source_position"
        result = query(f"SELECT n + id AS {alias}, payload AS a, payload AS b FROM docs "
                       f"WHERE (n + id) > 600 ORDER BY {alias} DESC LIMIT 2 OFFSET 1")
        self.assertEqual(result.envelope.field_int("native_source_ranked_sources"), 1)
        indexes = sorted(range(700), key=lambda i: -(i + 1 + i % 60))[1:3]
        self.assertEqual(result.to_arrow().to_pylist(), [
            {alias: i + 1 + i % 60, "a": table["payload"][i].as_py(), "b": table["payload"][i].as_py()}
            for i in indexes])
        empty = query("SELECT n + id AS x, payload FROM docs WHERE (n + id) > 800 ORDER BY x LIMIT 1")
        self.assertEqual(empty.to_rows(), ())
        self.assertEqual(empty.envelope.field_int("native_source_ranked_sources"), 1)
        self.assertEqual(empty.envelope.field_int("native_source_ranked_payload_rows"), 0)
        ordinary = query("SELECT n, id + 3 AS z, payload FROM docs ORDER BY n DESC LIMIT 2")
        self.assertEqual(ordinary.envelope.field_int("native_source_ranked_sources"), 0)
        self.assertEqual(ordinary.to_arrow()["z"].to_pylist(), [42, 41])
        renamed = query("SELECT n + id AS n, n AS dup, payload FROM docs ORDER BY n DESC LIMIT 3")
        self.assertTrue(renamed.envelope.field_bool("native_source_ranked_output"))
        self.assertEqual(renamed.to_arrow()["dup"].to_pylist(), [700, 699, 698])
        filtered = query("SELECT n, payload FROM docs WHERE n + id < 114 ORDER BY n DESC LIMIT 2")
        self.assertTrue(filtered.envelope.field_bool("native_source_ranked_output"))
        self.assertEqual(filtered.to_arrow()["n"].to_pylist(), [87, 86])
        masked = query("SELECT VECTOR_DOT(vec,[1.0,0.0]) AS x, n, payload FROM docs "
                       "ORDER BY x ASC NULLS FIRST, n DESC LIMIT 4")
        self.assertTrue(masked.envelope.field_bool("native_source_ranked_output"))
        self.assertEqual(masked.to_arrow()["n"].to_pylist(), [691, 681, 671, 661])
        self.assertEqual(masked.to_arrow()["x"].null_count, 4)
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "division by zero"):
            query("SELECT 1 / (700 - n) AS id, n, payload FROM docs ORDER BY n ASC LIMIT 1")
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "division by zero"):
            query("SELECT n, payload FROM (SELECT n, payload, 1 / (700 - n) AS id FROM docs) t "
                  "WHERE n < 700 ORDER BY n LIMIT 1")
        # The final input row is ineligible for the guarded expression.
        guarded = query("SELECT 1 / (700 - n) AS x, payload FROM docs WHERE n < 700 ORDER BY x LIMIT 2")
        self.assertEqual(len(guarded.to_rows()), 2)
        with self.assertRaises(self.sl.ShardLoomCommandError):
            query("SELECT 1 / (700 - n) AS x, payload FROM docs ORDER BY x LIMIT 2")

    def test_same_population_for_late_source_failure_and_generation_change(self):
        def fail():
            raise LookupError("failure after the last batch")
        for method in ("exact", "hybrid", "index"):
            self.events.clear()
            docs = self.once(self.table(), after=fail)
            with self.subTest(method=method), self.assertRaisesRegex(LookupError, "last batch"):
                if method == "index":
                    self.ai.LexicalIndex.build(self.ctx, docs, id_column="id", text_column="text")
                elif method == "exact":
                    self.ai.exact_vector_search(self.ctx, docs, replace(self.spec, k=1))
                else:
                    self.ai.hybrid_search(self.ctx, docs, vector_spec=self.spec, lexical_index=self.index(),
                                          lexical_query="x")
            self.assertEqual(self.events, ["open", "close"])
        source = self.root / "source"
        source.write_bytes(b"one")
        gen = self.ai.SourceGenerationToken.from_paths([source])
        idx = self.ai.LexicalIndex.build(self.ctx, self.once(self.table()), id_column="id",
                                         text_column="text", source_generation=gen)
        swapped = self.once(self.table(), after=lambda: source.write_bytes(b"next"))
        with self.assertRaises(self.ai.AIWorkflowBoundaryError) as exc:
            self.ai.hybrid_search(self.ctx, swapped, vector_spec=self.spec, lexical_index=idx, lexical_query="x")
        self.assertEqual(exc.exception.code, "SL_AI_SOURCE_GENERATION_CHANGED")

    def test_recall_compares_both_rankings_in_one_traversal(self):
        for metric in ("l2", "cosine", "dot"):
            self.events.clear()
            with self.subTest(metric=metric):
                table = self.table()
                spec = replace(self.spec, metric=metric)
                report = self.ai.evaluate_scalar_quantized_retrieval(
                    self.ctx, self.once(table), spec=spec, rescore_candidates=5)
                self.assertEqual(self.events, ["open", "close"])
                self.assertEqual(report["eligible_population"], 5)
                self.assertEqual(report["encoded_vectors"], 4)
                self.assertEqual(report["raw_vector_bytes"], 32)
                self.assertEqual(report["quantized_vector_bytes"], 28)
                expected = [1, 3, 5 if metric == "l2" else 2]
                for kind in ("exact", "quantized", "rescored"):
                    self.assertEqual(report[kind + "_topk_ids"], expected)
                self.assertEqual(report["recall_at_k_rescored"], 1.0)

    def test_nonfinite_eligible_scores_are_rejected_even_outside_top_k(self):
        with self.sl.context(transport="native", memory_bytes=128 << 20, float_policy="extended") as ctx:
            for bad in (float("-inf"), float("nan")):
                table = self.table(vectors=[[1., 0.], [2., 1.], [bad, 1.], None, [1., 1.], [1., 0.]])
                eligible = ctx.from_arrow_table(table)
                index = self.ai.LexicalIndex.build(ctx, eligible, id_column="id", text_column="text")
                spec = replace(self.spec, k=1, metric="dot")
                for fusion in (None, "rrf", "weighted_sum"):
                    with self.subTest(bad=bad, fusion=fusion), self.assertRaises(self.ai.AIWorkflowBoundaryError) as exc:
                        if fusion is None:
                            self.ai.exact_vector_search(ctx, eligible, spec)
                        else:
                            self.ai.hybrid_search(ctx, eligible, vector_spec=spec, lexical_index=index,
                                                  lexical_query="x", fusion=fusion)
                    self.assertEqual(exc.exception.code, "SL_AI_NONFINITE_SCORE")
                filtered = replace(spec, eligibility_predicate="id < 3")
                valid, _ = self.ai.exact_vector_search(ctx, eligible, filtered)
                self.assertEqual(valid.to_rows()[0]["id"], 2)
                report = self.ai.evaluate_scalar_quantized_retrieval(ctx, eligible, spec=filtered)
                self.assertEqual(report["exact_topk_ids"], [2])

    def test_zero_weight_signal_cannot_nominate_a_document(self):
        index = self.index()
        for invalid in ({True}, {3.0}, "3", [3], {None}):
            with self.assertRaises(self.ai.AIWorkflowBoundaryError):
                index.search("x", k=2, eligible_ids=invalid)
        for fusion in ("rrf", "weighted_sum"):
            for vector_weight, lexical_weight, metric, expected in (
                (0., 1., "l2", [4, 3]), (1., 0., "cosine", [1, 3, 2]), (1., 0., "l2", [1, 3, 5, 2])
            ):
                with self.subTest(fusion=fusion, vector=vector_weight, metric=metric):
                    result, report = self.ai.hybrid_search(
                        self.ctx, self.once(self.table()), vector_spec=replace(self.spec, k=10, metric=metric),
                        lexical_index=index, lexical_query="z", fusion=fusion, vector_weight=vector_weight,
                        lexical_weight=lexical_weight)
                    self.assertEqual(result.to_arrow()["id"].to_pylist(), expected)
                    self.assertEqual(report["eligible_population"], 5)
                    self.assertEqual(report["lexical_hits"], 2)
