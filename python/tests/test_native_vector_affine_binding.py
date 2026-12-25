# SPDX-License-Identifier: Apache-2.0
"""Independent checks of affine conversion, persistence and quality."""

from dataclasses import replace
from pathlib import Path
import struct
from tempfile import TemporaryDirectory
import unittest

if __package__:
    from .test_native_binding import _load_native
else:
    from test_native_binding import _load_native


def reference(vector):
    if vector is None or None in vector:
        return None, None
    high = max([0., *vector])
    low = min([0., *vector])
    scale, = struct.unpack("f", struct.pack("f", (high - low) / 255. or 1.))
    def code(x):
        return min(127, max(-128, round(x)))
    zero = code(-128 - low / scale) if high != low else 0
    values = [code(x / scale + zero) for x in vector]
    return {"scale": scale, "zero_point": zero, "codes": values}, [(x - zero) * scale for x in values]


class AffineVectorTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native = _load_native()
        import pyarrow as pa
        import shardloom as sl
        from shardloom import ai, functions as f, types as t
        cls.sl, cls.ai, cls.pa, cls.f, cls.t = sl, ai, pa, f, t

    def setUp(self):
        self.ctx = self.sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2)
        self.addCleanup(self.ctx.close)

    def test_affine_native_sql_declaration_and_stored_scale_agree(self):
        vectors = [None, [], [1., None], [0.], [7., 7.], [-7., -7.], [5., 9., 10.], [-5., -8.],
                   [0., -9., 27., 6.], [-128., -1.5, -0.5, 0.5, 1.5, 127.]]
        codes, decoded = zip(*(reference(v) for v in vectors))
        f = self.f
        for dtype in (self.pa.float16(), self.pa.float32(), self.pa.float64()):
            with self.subTest(dtype=dtype):
                table = self.pa.table({"v": self.pa.array(vectors, self.pa.list_(dtype))})
                frame = self.ctx.from_arrow_table(table)
                expressions = frame.select(f.vector_quantize_int8("v").alias("q")).select(
                    "q", f.vector_dequantize_int8("q").alias("d"))
                sql = self.ctx.sql(
                    "SELECT q, VECTOR_DEQUANTIZE_INT8(q) AS d FROM "
                    "(SELECT VECTOR_QUANTIZE_INT8(v) AS q FROM src) AS t", relations={"src": frame})
                for request in (expressions, sql):
                    result = request.collect(check=True)
                    self.assertFalse(result.external_engine_invoked or result.fallback_attempted)
                    self.assertEqual(result.to_arrow().to_pydict(), {"q": list(codes), "d": list(decoded)})

    def test_shared_writer_preserves_representation_and_readback(self):
        f, pa = self.f, self.pa
        vectors = [[4., 0., -2.], [1., None, 4.], [0., 0., 0.], None, [0.125] * 3]
        table = pa.table({"v": pa.array(vectors, pa.list_(pa.float32(), 3))})
        derived = self.ctx.from_arrow_table(table).select(f.vector_quantize_int8("v").alias("q"))
        dtype = dict(derived.schema())["q"]
        self.assertEqual(dtype.name, "quantized_vector")
        self.assertEqual(dict(dtype.parameters[1])["representation_version"], "shardloom.compact_vector_int8_affine.v2")
        with TemporaryDirectory() as tmp:
            for fmt in ("vortex", "parquet", "arrow_ipc"):
                with self.subTest(fmt=fmt):
                    path = Path(tmp) / ("codes." + fmt)
                    getattr(derived, "write_" + fmt)(path, check=True)
                    saved = getattr(self.ctx, "read_" + fmt)(path)
                    self.assertEqual(derived.schema(), saved.schema())
                    out = saved.select("q", f.vector_dequantize_int8("q").alias("v")).collect(check=True)
                    self.assertEqual(out.to_arrow().to_pylist(),
                                     [dict(zip(("q", "v"), reference(v))) for v in vectors])

    def test_only_selected_values_are_encoded_with_explicit_conversion(self):
        t, f = self.t, self.f
        for bad in (1e90, 1e-90):
            frame = self.ctx.from_rows([{"v": [1., 1.], "id": 0}, {"v": [bad, 0.], "id": 1}],
                                       schema={"v": t.list_(t.float64()), "id": "int64"})
            expression = f.vector_quantize_int8("v").alias("q")
            result = frame.filter("id = 0").select(expression).collect(check=True)
            self.assertEqual(result.to_arrow()["q"].to_pylist(), [reference([1., 1.])[0]])
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "scale"):
                frame.select(expression).collect(check=True)
        for dtype in (t.quantized_vector("uint8"), t.quantized_vector("int8", block_size=4),
                      t.quantized_vector("int8", scale="float64"), t.list_("int8")):
            frame = self.ctx.from_rows([{"q": None}], schema={"q": dtype})
            with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "(?i)quantiz"):
                frame.select(f.vector_dequantize_int8("q").alias("d")).collect(check=True)
        frame = self.ctx.from_rows([{"id": 1, "v": [1., 1.]}], schema={
            "id": "int64", "v": t.embedding(t.float32(), 2, metadata={"version": 1, "space_id": "red"})})
        with self.assertRaisesRegex(self.sl.ShardLoomCommandError, "VECTOR_VALUES"):
            frame.select(expression).collect(check=True)
        with self.assertRaises(self.ai.AIWorkflowBoundaryError):
            self.ai.exact_vector_search(self.ctx, frame,
                                        self.ai.VectorRetrievalSpec("id", "v", [1., 1.], 1, embedding_space="red"))

    def test_recall_limited_to_retained_candidates_and_actual_width(self):
        pa = self.pa
        spec = self.ai.VectorRetrievalSpec("id", "v", [0., 1.], 1, metric="dot", eligibility_predicate="id != 'x'")
        for dtype in (pa.float16(), pa.float32(), pa.float64()):
            table = pa.table({"id": ["a", "b", "c", "d", "e", "x"],
                              "v": pa.array([[255., 0.49], [1., 0.48], [0., 0.], None, [7., None], [1., 9.]],
                                            pa.list_(dtype, 2))})
            for candidates in (None, 1, 2):
                with self.subTest(dtype=dtype, candidates=candidates):
                    result = self.ai.evaluate_scalar_quantized_retrieval(
                        self.ctx, self.ctx.from_arrow_table(table), spec=spec, rescore_candidates=candidates)
                    self.assertEqual(result["exact_topk_ids"], ["a"])
                    self.assertEqual(result["quantized_topk_ids"], ["b"])
                    self.assertEqual(result["rescored_topk_ids"], ["a" if candidates == 2 else "b"])
                    self.assertEqual(result["recall_at_k_quantized"], 0.)
                    self.assertEqual(result["recall_at_k_rescored"], float(candidates == 2))
                    self.assertEqual(result["eligible_population"], 5)
                    self.assertEqual(result["encoded_vectors"], 3)
                    self.assertEqual(result["raw_vector_bytes"], 8 * dtype.byte_width)
                    self.assertEqual(result["quantized_vector_bytes"], 21)
                    self.assertFalse(result["fallback_attempted"] or result["external_engine_invoked"])

    def test_sparse_signal_empty_population_and_ill_formed_ids(self):
        pa = self.pa
        spec = self.ai.VectorRetrievalSpec("id", "v", [0., 1.], 2)
        def data(ids):
            return self.ctx.from_arrow_table(pa.table({"id": ids,
                "v": pa.array([[1., 1.], [0., 0.], None], pa.list_(pa.float64()))}))
        compare = self.ai.evaluate_scalar_quantized_retrieval
        for ids in ([1, 2, 2], [1, None, 3]):
            with self.assertRaises(self.ai.AIWorkflowBoundaryError) as exc:
                compare(self.ctx, data(ids), spec=spec)
            self.assertEqual(exc.exception.code, "SL_AI_DOCUMENT_ID")
        frame = data([1, 2, 3])
        for bad in (False, 0, 1, 2.0, 1 << 63):
            with self.assertRaises(self.ai.AIWorkflowBoundaryError):
                compare(self.ctx, frame, spec=spec, rescore_candidates=bad)
        for predicate, count in (("id > 9", 0), ("id > 1", 2)):
            result = compare(self.ctx, frame, spec=replace(spec, eligibility_predicate=predicate),
                             rescore_candidates=2)
            self.assertEqual(result["eligible_population"], count)
            self.assertEqual(result["raw_vector_bytes"], 16 if count else 0)
            self.assertEqual(result["quantized_vector_bytes"], 7 if count else 0)
            self.assertEqual(result["exact_topk_ids"], [])
            self.assertEqual(result["quantized_topk_ids"], [])
            self.assertEqual(result["rescored_topk_ids"], [])
            self.assertEqual(result["recall_at_k_quantized"], 0.)
