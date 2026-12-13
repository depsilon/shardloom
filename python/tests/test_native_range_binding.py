# SPDX-License-Identifier: Apache-2.0
"""Compare one and many granted workers through the same public requests."""

from __future__ import annotations

from pathlib import Path
import tempfile

if __package__:
    from .native_source_case import NativeSourceCase
else:
    from native_source_case import NativeSourceCase


class NativeRangeBindingTests(NativeSourceCase):
    def test_bound_date_and_json_expressions_share_the_same_range_grants(self) -> None:
        import shardloom as sl

        # An uneven final range and repeated values crossing row groups.
        size = 16_387
        years = [2026 if i % 2 else 2025 for i in range(size)]
        selected = (2026, 2025, 2026)
        ids = [range(group, size, 3) for group in range(3)]
        totals = [sum(years[i] for i in rows) for rows in ids]
        filtered = [sum(i for i in rows if years[i] == 2026) for rows in ids]
        matched = [sum(i for i in rows if years[i] == year) for rows, year in zip(ids, selected)]
        with tempfile.TemporaryDirectory() as directory:
            parquet = Path(directory) / "events.parquet"
            vortex = parquet.with_suffix(".vortex")
            dimension = Path(directory) / "years.parquet"
            self.pq.write_table(self.pa.table({
                "id": range(size),
                "g": [i % 3 for i in range(size)],
                "ds": [f"{year}-05-19" for year in years],
                "j": ['{"a":1}' if year == 2026 else '{"a":2}' for year in years],
            }), parquet, row_group_size=4096)
            self.pq.write_table(self.pa.table({"g": range(3), "yy": selected}), dimension)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1) as writer:
                writer.read_parquet(parquet).write_vortex(vortex, check=True)
            for lanes in (1, 4):
                with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=lanes) as ctx:
                    for source in (parquet, vortex):
                        date = "DATE_YEAR(CAST(ds AS date32))"
                        requests = [
                            ("project", ctx.sql(
                                f"SELECT g, SUM({date}) AS n FROM '{source}' GROUP BY g ORDER BY g"
                            ), totals),
                            ("frame", ctx.read(source).select("g", date + " AS yy")
                             .group_by("g").agg(n="SUM(yy)").sort("g"), totals),
                            ("filter", ctx.sql(
                                f"SELECT g, SUM(id) AS n FROM '{source}' WHERE {date}=2026 GROUP BY g ORDER BY g"
                            ), filtered),
                            ("distinct", ctx.sql(
                                f"SELECT g, COUNT(DISTINCT JSON_EXTRACT(j,'$.a')) AS n FROM '{source}' "
                                "GROUP BY g ORDER BY g"
                            ), [2, 2, 2]),
                            ("join", ctx.sql(
                                f"SELECT e.g AS g, SUM(e.id) AS n FROM '{source}' AS e "
                                f"INNER JOIN '{dimension}' AS y ON e.g=y.g AND DATE_YEAR(CAST(e.ds AS date32))=y.yy "
                                "GROUP BY e.g ORDER BY e.g"
                            ), matched),
                        ]
                        for kind, request, expected in requests:
                            with self.subTest(lanes=lanes, source=source.name, kind=kind):
                                result = request.collect(check=True)
                                self.assertEqual(result.to_rows(), tuple(
                                    {"g": g, "n": value} for g, value in enumerate(expected)
                                ))
                                self.assertFalse(result.fallback_attempted)
                                for workers in (result.source_workers, result.operator_workers):
                                    self.assertLessEqual(workers, lanes)
                                    self.assertGreaterEqual(workers, 2 if lanes > 1 else 1)

    def test_variant_vector_and_timestamp_programs_survive_a_late_range_error(self) -> None:
        import shardloom as sl
        from shardloom.errors import ShardLoomCommandError
        if __package__:
            from .test_native_variant_expression_binding import _fixture
        else:
            from test_native_variant_expression_binding import _fixture

        size = 16_387
        tile, reference = _fixture(149)
        table = self.pa.concat_tables([tile] * (size // len(reference) + 1)).slice(0, size).combine_chunks()
        vectors = [None if i % 7 == 0 else [3.0, 4.0] if i % 2 else [0.0, 0.0] for i in range(size)]
        table = table.append_column("v", self.pa.array(vectors, self.pa.list_(self.pa.float32(), 2)))
        table = table.append_column("ds", self.pa.array(["2026-05-19"] * (size - 1) + ["bad"]))
        expected = {
            "total": sum(reference[i % len(reference)]["n"] or 0 for i in range(size)),
            "present": sum(vector is not None for vector in vectors),
            "norms": 2,
            "parsed": size - 1,
        }
        with tempfile.TemporaryDirectory() as directory:
            parquet = Path(directory) / "mixed.parquet"
            vortex = parquet.with_suffix(".vortex")
            self.pq.write_table(table, parquet, row_group_size=4096)
            with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=1) as writer:
                writer.from_arrow_table(table).write_vortex(vortex, check=True)
            for lanes in (1, 4):
                with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=lanes) as ctx:
                    for path in (parquet, vortex):
                        with self.subTest(lanes=lanes, source=path.name):
                            with self.assertRaisesRegex(ShardLoomCommandError, "declared format") as caught:
                                ctx.sql(
                                    f"SELECT COUNT(STRPTIME(ds, '%Y-%m-%d')) AS n FROM '{path}'"
                                ).collect(check=True)
                            self.assertFalse(caught.exception.envelope.fallback.attempted)
                            result = ctx.sql(
                                "SELECT SUM(TRY_VARIANT_GET(payload,'$.number','int64')) AS total, "
                                "COUNT(VECTOR_NORM(v)) AS present, COUNT(DISTINCT VECTOR_NORM(v)) AS norms, "
                                f"COUNT(TRY_STRPTIME(ds,'%Y-%m-%d')) AS parsed FROM '{path}'"
                            ).collect(check=True)
                            self.assertEqual(result.to_rows(), (expected,))
                            self.assertFalse(result.fallback_attempted)
                            if lanes > 1:
                                self.assertGreaterEqual(result.source_workers, 2)
                                self.assertGreaterEqual(result.operator_workers, 2)

    def test_right_and_full_join_mark_only_accepted_pairs_across_ranges(self) -> None:
        import shardloom as sl

        size = 16_387
        # Each range sees the same hot keys, two build duplicates straddle
        # a word boundary, and only the final probe can match key 500.
        keys = [None if i % 29 == 0 else i % 75 for i in range(size - 1)] + [500]
        build = list(range(64)) + [63] + list(range(64, 127)) + [500, None, 501]
        allowed = [ordinal % 11 != 0 for ordinal in range(len(build))]
        allowed[64] = False
        by_key = {}
        for ordinal, key in enumerate(build):
            if key is not None:
                by_key.setdefault(key, []).append(ordinal)
        with tempfile.TemporaryDirectory() as directory:
            parquet = Path(directory) / "probes.parquet"
            vortex = parquet.with_suffix(".vortex")
            dimension = Path(directory) / "build.parquet"
            self.pq.write_table(self.pa.table({"id": range(size), "k": keys}), parquet, row_group_size=4096)
            self.pq.write_table(self.pa.table({
                "k": build, "ord": range(len(build)), "ok": allowed,
            }), dimension, row_group_size=64)
            with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=1) as writer:
                writer.read_parquet(parquet).write_vortex(vortex, check=True)
            for join in ("RIGHT", "FULL"):
                for residual in (False, True):
                    expected = []
                    matched = set()
                    for row, key in enumerate(keys):
                        accepted = [i for i in by_key.get(key, ()) if not residual or allowed[i]]
                        if accepted:
                            matched.update(accepted)
                            expected.extend((row, i) for i in accepted)
                        elif join == "FULL":
                            expected.append((row, None))
                    expected.extend((None, i) for i in range(len(build)) if i not in matched)
                    for lanes in (1, 4):
                        with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=lanes) as ctx:
                            for path in (parquet, vortex):
                                with self.subTest(join=join, residual=residual, lanes=lanes, source=path.name):
                                    request = (
                                        f"SELECT p.id AS id, b.ord AS pos FROM '{path}' AS p "
                                        f"{join} JOIN '{dimension}' AS b ON p.k=b.k"
                                    )
                                    if residual:
                                        request += " AND b.ok = TRUE"
                                    result = ctx.sql(request).collect(check=True)
                                    rows = result.to_rows()
                                    self.assertEqual(len(rows), len(expected))
                                    for actual, pair in zip(rows, expected):
                                        self.assertEqual((actual["id"], actual["pos"]), pair)
                                    self.assertFalse(result.fallback_attempted)
                                    self.assertLessEqual(result.operator_workers, lanes)
                                    if lanes > 1:
                                        self.assertGreaterEqual(result.source_workers, 2)
                                        self.assertGreaterEqual(result.operator_workers, 2)
