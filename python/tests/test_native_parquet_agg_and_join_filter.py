# SPDX-License-Identifier: Apache-2.0
"""Public Python reachability tests for Track A/B direct Parquet aggregation and early join filters."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

if __package__:
    from .native_source_case import NativeSourceCase
else:
    from native_source_case import NativeSourceCase


def _sorted_rows(rows: list[dict[str, object]], key: str) -> list[dict[str, object]]:
    return sorted(rows, key=lambda row: row[key])


class NativeParquetAggAndJoinFilterTests(NativeSourceCase):
    def _build_fixtures(self, directory: Path) -> dict[str, object]:
        pa, pq, pc, ipc = self.pa, self.pq, self.pc, self.ipc
        fact_rows = 16_384  # 4 row groups x 4,096 rows -> meets Track A1 threshold
        fact_tbl = pa.table({
            "k": pa.array([i % 512 for i in range(fact_rows)], type=pa.int64()),
            "grp": pa.array([i % 16 for i in range(fact_rows)], type=pa.int64()),
            "val_i64": pa.array([((i * 7) % 100) - 20 for i in range(fact_rows)], type=pa.int64()),
            "val_f64": pa.array([float((i * 3) % 50) for i in range(fact_rows)], type=pa.float64()),
            "payload": pa.array([f"p-{i:05}-" + ("x" * 24) for i in range(fact_rows)], type=pa.string()),
        })
        fact_pq = directory / "fact.parquet"
        pq.write_table(fact_tbl, fact_pq, row_group_size=4096, use_dictionary=False)

        # 256-row dimension; 70 spaced keys have tier == 1 (k = i * 7 mod 512 -> >64 unique keys)
        dim_keys = [i * 7 if i < 70 else 1000 + i for i in range(256)]
        dim_tiers = [1 if i < 70 else 0 for i in range(256)]
        dim_regions = [i % 4 for i in range(256)]
        dim_tbl = pa.table({
            "k": pa.array(dim_keys, type=pa.int64()),
            "tier": pa.array(dim_tiers, type=pa.int64()),
            "region": pa.array(dim_regions, type=pa.int64()),
        })
        dim_pq = directory / "dim.parquet"
        pq.write_table(dim_tbl, dim_pq, row_group_size=256)

        # Prepared .vortex fact control written cleanly through native Session.
        vortex_fact = directory / "fact.vortex"
        sess = self.native.Session(self.native.ExecutionResources(128 << 20, 4))
        try:
            src = sess.from_arrow(fact_tbl)
            sess.plan(self.native.Relation.scan("memory://fact"), sources=[("memory://fact", src)]).write(
                vortex_fact, "write_vortex"
            )
        finally:
            sess.close()

        # Arrow IPC control table.
        ipc_path = directory / "control.arrow"
        with ipc.new_file(ipc_path, fact_tbl.schema) as writer:
            writer.write_table(fact_tbl)

        # Independent PyArrow reference answers.
        ref_agg = [
            {
                "grp": r["grp"],
                "cnt": r["val_i64_count"],
                "sum_v": r["val_i64_sum"],
                "min_v": r["val_i64_min"],
                "max_v": r["val_i64_max"],
            }
            for r in fact_tbl.group_by("grp")
            .aggregate([
                ("val_i64", "count"),
                ("val_i64", "sum"),
                ("val_i64", "min"),
                ("val_i64", "max"),
            ])
            .sort_by([("grp", "ascending")])
            .to_pylist()
        ]
        ref_float = [
            {"grp": r["grp"], "sum_f": r["val_f64_sum"]}
            for r in fact_tbl.group_by("grp")
            .aggregate([("val_f64", "sum")])
            .sort_by([("grp", "ascending")])
            .to_pylist()
        ]
        dim_sel = dim_tbl.filter(pc.equal(dim_tbl["tier"], 1))
        joined = fact_tbl.join(dim_sel, keys="k", join_type="inner")
        ref_join_agg = [
            {"region": r["region"], "sum_v": r["val_i64_sum"]}
            for r in joined.group_by("region")
            .aggregate([("val_i64", "sum")])
            .sort_by([("region", "ascending")])
            .to_pylist()
        ]
        return {
            "fact_pq": fact_pq,
            "dim_pq": dim_pq,
            "vortex_fact": vortex_fact,
            "ipc_path": ipc_path,
            "ref_agg": ref_agg,
            "ref_float": ref_float,
            "ref_join_agg": ref_join_agg,
        }

    def test_ordered_group_bounds_reach_registered_sql_and_dataframe(self) -> None:
        import shardloom as sl

        # Each range contains many distinct pairs. Later batches contribute to
        # the winners again, even when a session slices the Parquet columns.
        groups = 16_384
        ids = [(i * 7937) % groups for i in range(4 * groups)]
        table = self.pa.table({
            "account": [n // 32 for n in ids],
            "bucket": [n % 32 for n in ids],
            "cost": [n - 23 + i // groups for i, n in enumerate(ids)],
        })
        expected = [
            {"account": n // 32, "bucket": n % 32, "total": 4 * (n - 23) + 6}
            for n in range(7, 70)
        ]
        with tempfile.TemporaryDirectory(prefix="shardloom-ordered-groups-") as tmpdir:
            path = Path(tmpdir) / "fact.parquet"
            self.pq.write_table(table, path, row_group_size=4096)
            native_path = path.with_suffix(".vortex")
            session = self.native.Session(self.native.ExecutionResources(256 << 20, 4))
            try:
                session.plan(
                    self.native.Relation.scan(str(path)), files=[(str(path), "parquet", None)],
                ).write(native_path, "write_vortex")
            finally:
                session.close()
            for source, surface in (
                (file, mode) for file in (path, native_path) for mode in ("registered", "dataframe")
            ):
                with self.subTest(source=source.suffix, surface=surface), sl.context(
                    transport="native", memory_bytes=256 << 20, max_parallelism=4,
                ) as ctx:
                    fact = ctx.read_parquet(path) if source == path else ctx.read_vortex(native_path)
                    if surface == "registered":
                        query = ctx.sql(
                            "SELECT account, bucket, SUM(cost) AS total FROM fact "
                            "GROUP BY account, bucket ORDER BY account, bucket LIMIT 63 OFFSET 7",
                            relations={"fact": fact},
                        )
                    else:
                        query = (
                            fact.group_by("account", "bucket").agg("SUM(cost) AS total")
                            .sort("account", "bucket").limit(63, offset=7)
                        )
                    result = query.collect(reuse=False, check=True)
                    self.assertFalse(result.fallback_attempted)
                    self.assertFalse(result.external_engine_invoked)
                    self.assertEqual(result.to_arrow().to_pylist(), expected)
                    work = result.envelope.field
                    if source == native_path:
                        proof = work("local_primitive_native_io_pushdown_proof_basis")
                        self.assertIn("streaming_ordering_prefix_rows_validated=70", proof.split())
                        continue
                    self.assertEqual(int(work("native_input_ordering_prefix_rows_validated")), 70)
                    self.assertGreaterEqual(result.operator_workers, 2)
                    retained = int(work("native_input_parquet_aggregate_final_groups"))
                    self.assertGreaterEqual(retained, 70)
                    self.assertLess(retained, groups)

    def test_orders_1_to_5_workers_vortex_and_multi_measure_join_agg(self) -> None:
        import json
        import tempfile
        from pathlib import Path
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
        import shardloom as sl
        from shardloom import native

        with tempfile.TemporaryDirectory(prefix="shardloom-py-orders15-") as tmpdir:
            fx = self._build_fixtures(Path(tmpdir))
            fact_pq = fx["fact_pq"]
            dim_pq = fx["dim_pq"]
            vortex_fact = fx["vortex_fact"]
            ipc_path = fx["ipc_path"]

            fact_tbl = pq.read_table(fact_pq)
            dim_tbl = pq.read_table(dim_pq)

            # Reference for multi-measure grouped/distinct aggregate: SUM + AVG + COUNT(DISTINCT)
            agg_rows = fact_tbl.group_by("grp").aggregate([
                ("val_i64", "count"),
                ("val_i64", "sum"),
                ("val_i64", "mean"),
                ("val_i64", "min"),
                ("val_i64", "max"),
            ]).sort_by([("grp", "ascending")]).to_pylist()
            distinct_by_grp = {}
            for g, vi in zip(fact_tbl["grp"].to_pylist(), fact_tbl["val_i64"].to_pylist()):
                distinct_by_grp.setdefault(g, set()).add(vi)
            ref_multi_agg = [
                {
                    "grp": r["grp"],
                    "cnt": r["val_i64_count"],
                    "sum_v": r["val_i64_sum"],
                    "avg_v": r["val_i64_mean"],
                    "min_v": r["val_i64_min"],
                    "max_v": r["val_i64_max"],
                    "uniq_v": len(distinct_by_grp[r["grp"]]),
                }
                for r in agg_rows
            ]

            # Reference for multi-measure join_aggregate (fact + dimension columns)
            dim_sel = dim_tbl.filter(pc.equal(dim_tbl["tier"], 1))
            joined = fact_tbl.join(dim_sel, keys="k", join_type="inner")
            ref_multi_ja = [
                {
                    "region": r["region"],
                    "cnt": r["val_i64_count"],
                    "sum_v": r["val_i64_sum"],
                    "avg_v": r["val_i64_mean"],
                    "min_v": r["val_i64_min"],
                    "max_v": r["val_i64_max"],
                    "sum_dim": r["tier_sum"],
                }
                for r in joined.group_by("region")
                .aggregate([
                    ("val_i64", "count"),
                    ("val_i64", "sum"),
                    ("val_i64", "mean"),
                    ("val_i64", "min"),
                    ("val_i64", "max"),
                    ("tier", "sum"),
                ])
                .sort_by([("region", "ascending")])
                .to_pylist()
            ]

            with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=4) as ctx:
                # 1. Worker observability + SUM/AVG/COUNT(DISTINCT) over Parquet and prepared .vortex
                for path, fmt_name in ((fact_pq, "parquet"), (vortex_fact, "vortex")):
                    sql_par = (
                        f"SELECT grp, COUNT(*) AS cnt, SUM(val_i64) AS sum_v, "
                        f"AVG(val_i64) AS avg_v, MIN(val_i64) AS min_v, MAX(val_i64) AS max_v "
                        f"FROM '{path}' GROUP BY grp ORDER BY grp ASC"
                    )
                    res_par = ctx.sql(sql_par).collect(check=True)
                    expected_par = [
                        {k: v for k, v in row.items() if k != "uniq_v"}
                        for row in ref_multi_agg
                    ]
                    self.assertEqual(res_par.to_arrow().to_pylist(), expected_par, fmt_name)
                    self.assertFalse(res_par.fallback_attempted)
                    self.assertFalse(res_par.external_engine_invoked)
                    self.assertGreaterEqual(res_par.source_workers, 2, fmt_name)
                    self.assertGreaterEqual(res_par.operator_workers, 2, fmt_name)

                    sql_multi = (
                        f"SELECT grp, COUNT(*) AS cnt, SUM(val_i64) AS sum_v, "
                        f"AVG(val_i64) AS avg_v, MIN(val_i64) AS min_v, MAX(val_i64) AS max_v, "
                        f"COUNT(DISTINCT val_i64) AS uniq_v "
                        f"FROM '{path}' GROUP BY grp ORDER BY grp ASC"
                    )
                    res = ctx.sql(sql_multi).collect(check=True)
                    self.assertEqual(res.to_arrow().to_pylist(), ref_multi_agg, fmt_name)
                    self.assertFalse(res.fallback_attempted)
                    self.assertFalse(res.external_engine_invoked)
                    self.assertGreaterEqual(res.source_workers, 2, fmt_name)
                    self.assertGreaterEqual(res.operator_workers, 2, fmt_name)

                res_vortex_scan_par = ctx.sql(
                    f"SELECT grp, COUNT(*) AS cnt, SUM(val_i64 + 0) AS sum_v, "
                    f"AVG(val_i64 + 0) AS avg_v "
                    f"FROM '{vortex_fact}' GROUP BY grp ORDER BY grp ASC"
                ).collect(check=True)
                expected_vortex_scan_par = [
                    {k: row[k] for k in ("grp", "cnt", "sum_v", "avg_v")}
                    for row in ref_multi_agg
                ]
                self.assertEqual(
                    res_vortex_scan_par.to_arrow().to_pylist(),
                    expected_vortex_scan_par,
                )
                self.assertFalse(res_vortex_scan_par.fallback_attempted)
                self.assertFalse(res_vortex_scan_par.external_engine_invoked)
                self.assertGreaterEqual(res_vortex_scan_par.source_workers, 2)
                self.assertGreaterEqual(res_vortex_scan_par.operator_workers, 2)

                res_vortex_distinct_expr = ctx.sql(
                    f"SELECT grp, COUNT(*) AS cnt, SUM(val_i64 + 0) AS sum_v, "
                    f"COUNT(DISTINCT val_i64) AS uniq_v "
                    f"FROM '{vortex_fact}' GROUP BY grp ORDER BY grp ASC"
                ).collect(check=True)
                expected_vortex_distinct_expr = [
                    {k: row[k] for k in ("grp", "cnt", "sum_v", "uniq_v")}
                    for row in ref_multi_agg
                ]
                self.assertEqual(
                    res_vortex_distinct_expr.to_arrow().to_pylist(),
                    expected_vortex_distinct_expr,
                )
                self.assertFalse(res_vortex_distinct_expr.fallback_attempted)
                self.assertFalse(res_vortex_distinct_expr.external_engine_invoked)
                self.assertGreaterEqual(res_vortex_distinct_expr.source_workers, 2)
                self.assertGreaterEqual(res_vortex_distinct_expr.operator_workers, 2)

                # Float SUM/AVG holds operator_workers == 1 while using parallel source decode.
                for path, fmt_name in ((fact_pq, "parquet"), (vortex_fact, "vortex")):
                    sql_flt = (
                        f"SELECT grp, SUM(val_f64) AS sum_f "
                        f"FROM '{path}' GROUP BY grp ORDER BY grp ASC"
                    )
                    r_flt = ctx.sql(sql_flt).collect(check=True)
                    self.assertEqual(r_flt.to_arrow().to_pylist(), fx["ref_float"], fmt_name)
                    self.assertGreaterEqual(r_flt.source_workers, 2, fmt_name)
                    self.assertEqual(r_flt.operator_workers, 1, fmt_name)

                # Multi-measure join_aggregate across SQL + LazyFrame on both Parquet and .vortex
                sql_ja = (
                    f"SELECT d.region AS region, COUNT(*) AS cnt, SUM(f.val_i64) AS sum_v, "
                    f"AVG(f.val_i64) AS avg_v, MIN(f.val_i64) AS min_v, MAX(f.val_i64) AS max_v, "
                    f"SUM(d.tier) AS sum_dim "
                    f"FROM '{fact_pq}' AS f INNER JOIN '{dim_pq}' AS d ON f.k = d.k "
                    f"WHERE d.tier = 1 GROUP BY d.region ORDER BY d.region ASC"
                )
                r_ja = ctx.sql(sql_ja).collect(check=True)
                self.assertEqual(r_ja.to_arrow().to_pylist(), ref_multi_ja)
                self.assertFalse(r_ja.fallback_attempted)
                self.assertGreaterEqual(r_ja.source_workers, 1)

                lf_ja = (
                    ctx.read_vortex(vortex_fact)
                    .join(ctx.read_parquet(dim_pq).filter("tier = 1"), condition="f.k = d.k", how="inner")
                    .select("d.region AS region", "f.val_i64 AS val_i64", "d.tier AS tier")
                    .group_by("region")
                    .agg(
                        cnt="count(*)",
                        sum_v="sum(val_i64)",
                        avg_v="avg(val_i64)",
                        min_v="min(val_i64)",
                        max_v="max(val_i64)",
                        sum_dim="sum(tier)",
                    )
                    .sort("region")
                    .collect(check=True)
                )
                self.assertEqual(lf_ja.to_arrow().to_pylist(), ref_multi_ja)
                self.assertFalse(lf_ja.fallback_attempted)

                # Parallel Vortex probes share the completed join build.
                sql_vtx_join = (
                    f"SELECT f.k AS k, f.val_i64 AS val_i64, d.region AS region "
                    f"FROM '{vortex_fact}' AS f INNER JOIN '{dim_pq}' AS d ON f.k = d.k "
                    f"WHERE d.tier = 1 ORDER BY f.k ASC LIMIT 32"
                )
                r_vtx_join = ctx.sql(sql_vtx_join).collect(check=True)
                self.assertEqual(len(r_vtx_join.to_rows()), 32)
                self.assertGreaterEqual(r_vtx_join.source_workers, 2)
                self.assertGreaterEqual(r_vtx_join.operator_workers, 2)

                # Arrow IPC small control stays single-worker and omits Parquet metrics.
                r_ipc = ctx.sql(
                    f"SELECT grp, COUNT(*) AS cnt FROM '{ipc_path}' GROUP BY grp ORDER BY grp ASC"
                ).collect(check=True)
                self.assertEqual(r_ipc.source_workers, 1)
                self.assertEqual(r_ipc.operator_workers, 1)
                self.assertIsNone(r_ipc.parquet_parallel_workers)

            # Session API + native.Relation frontend parity for multi-measure join_aggregate
            with sl.session(transport="native", memory_bytes=256 << 20, max_parallelism=4) as sess:
                r_sess = sess.sql(
                    f"SELECT d.region AS region, COUNT(*) AS cnt, SUM(f.val_i64) AS sum_v, "
                    f"AVG(f.val_i64) AS avg_v, MIN(f.val_i64) AS min_v, MAX(f.val_i64) AS max_v, "
                    f"SUM(d.tier) AS sum_dim "
                    f"FROM '{vortex_fact}' AS f INNER JOIN '{dim_pq}' AS d ON f.k = d.k "
                    f"WHERE d.tier = 1 GROUP BY d.region ORDER BY d.region ASC"
                ).collect(check=True)
                self.assertEqual(r_sess.to_arrow().to_pylist(), ref_multi_ja)
                self.assertFalse(r_sess.fallback_attempted)

            native_sess = native.Session(native.ExecutionResources(256 << 20, 4))
            try:
                fact_rel = native.Relation.scan(str(vortex_fact))
                dim_rel = native.Relation.scan(str(dim_pq)).filter(
                    native.Expression.column("tier") == native.Expression.literal(1)
                )
                joined_rel = fact_rel.join(
                    dim_rel,
                    [("k", "k")],
                    [
                        ("right", "region", "region"),
                        ("left", "val_i64", "val_i64"),
                        ("right", "tier", "tier"),
                    ],
                    kind="inner",
                )
                agg_rel = joined_rel.aggregate(
                    ["region"],
                    [
                        ("count", None, "cnt"),
                        ("sum", "val_i64", "sum_v"),
                        ("avg", "val_i64", "avg_v"),
                        ("min", "val_i64", "min_v"),
                        ("max", "val_i64", "max_v"),
                        ("sum", "tier", "sum_dim"),
                    ],
                ).sort([("region", False, "last")])
                plan = native_sess.plan(
                    agg_rel,
                    files=[(str(vortex_fact), "vortex", None), (str(dim_pq), "parquet", None)],
                )
                nat_res = plan.collect(timeout=60)
                nat_rows, _ = nat_res.row_export(temporal_objects=False)
                self.assertEqual(len(nat_rows), len(ref_multi_ja))
                for got, exp in zip(nat_rows, ref_multi_ja):
                    self.assertEqual(got["region"], exp["region"])
                    self.assertEqual(got["cnt"], exp["cnt"])
                    self.assertEqual(got["min_v"], exp["min_v"])
                    self.assertEqual(got["max_v"], exp["max_v"])
                    self.assertAlmostEqual(float(got["sum_v"]), float(exp["sum_v"]), places=9)
                    self.assertAlmostEqual(float(got["avg_v"]), float(exp["avg_v"]), places=9)
                    self.assertAlmostEqual(float(got["sum_dim"]), float(exp["sum_dim"]), places=9)
                self.assertGreaterEqual(int(nat_res.report["native_relational_source_workers"]), 1)
            finally:
                native_sess.close()

    def test_aliased_join_reads_the_right_key_and_skips_an_empty_probe_on_both_surfaces(self) -> None:
        import shardloom as sl

        with tempfile.TemporaryDirectory(prefix="shardloom-probe-alias-") as tmpdir:
            root = Path(tmpdir)
            count = 16_385
            keys = [3, 8192, count - 1]
            parquet = root / "orders.parquet"
            vortex = root / "orders.vortex"
            self.pq.write_table(self.pa.table({
                "account": list(range(count)),
                "key_id": [-8] * count,
                "cost": [n * 3 for n in range(count)],
                "unused": ["hidden"] * count,
            }), parquet, row_group_size=4096)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=1) as writer:
                writer.read_parquet(parquet).write_vortex(vortex, check=True)
            for empty in (False, True):
                dimension = root / f"lookup-{empty}.parquet"
                values = [None] if empty else keys + [None]
                self.pq.write_table(self.pa.table({
                    "code": self.pa.array(values, type=self.pa.int64()),
                }), dimension)
                expected = [] if empty else [dict(id=k, cost=k * 3) for k in keys]
                for lanes in (1, 4):
                    for source in (vortex, parquet):
                        with self.subTest(empty=empty, lanes=lanes, source=source.name), sl.context(
                            transport="native", memory_bytes=128 << 20, max_parallelism=lanes,
                        ) as ctx:
                            sql = ctx.sql(
                                "SELECT f.key_id AS id, f.cost AS cost "
                                f"FROM (SELECT account AS key_id, cost FROM '{source}') AS f "
                                f"INNER JOIN '{dimension}' AS d ON f.key_id = d.code ORDER BY id"
                            )
                            fact = ctx.read_vortex(source) if source == vortex else ctx.read_parquet(source)
                            frame = (fact.select("account AS key_id", "cost")
                                     .join(ctx.read_parquet(dimension), condition="f.key_id = d.code", how="inner")
                                     .select("f.key_id AS id", "f.cost AS cost").sort("id"))
                            for surface, request in (("sql", sql), ("frame", frame)):
                                with self.subTest(surface=surface):
                                    result = request.collect(check=True)
                                    self.assertFalse(result.fallback_attempted)
                                    self.assertEqual(result.to_arrow().to_pylist(), expected)
                                    if not empty and lanes > 1:
                                        self.assertGreaterEqual(result.source_workers, 2)
                                        self.assertGreaterEqual(result.operator_workers, 2)
                                    if source == vortex:
                                        get = result.envelope.field
                                        scans = json.loads(get("local_primitive_native_io_file_scans_json"))
                                        contract, = scans["contracts"]
                                        if empty:
                                            self.assertEqual(contract["whole_file_exclusions"], 1)
                                            self.assertEqual(contract["provider_scan_invocations"], 0)
                                            self.assertEqual(scans["sources"][0]["segment_requests"], 0)
                                            self.assertEqual(scans["sources"][0]["completed_read_bytes"], 0)
                                        else:
                                            self.assertIn("account", contract["pushed_predicate_columns"])
                                            self.assertNotIn("key_id", contract["projected_columns"])
                                            self.assertNotIn("unused", contract["projected_columns"])
                                        proof = get("local_primitive_native_io_pushdown_proof_basis").split()
                                        self.assertIn("native_pipeline_projection_scans=1", proof)
                                        self.assertIn("native_pipeline_file_kernel_invocations=0", proof)
                                    elif not empty:
                                        self.assertGreater(result.parquet_key_filter_rows_decoded, 0)
                                        self.assertLess(result.parquet_payload_rows_decoded, count)

    def test_range_workers_share_dimension_keys_and_duplicate_products(self) -> None:
        import pyarrow.orc as orc
        import shardloom as sl

        n = 32768
        fact = self.pa.table({"ref_id": [i % 4 for i in range(n)],
                              "amount": [None if i % 17 == 0 else i % 31 - 15 for i in range(n)]})
        dims = self.pa.table({"id": [2, 0, 2, 1], "link": [1, 2, 2, 2], "factor": [2, 3, 7, -1]})
        tags = self.pa.table({"code": [1, 2, 3], "label": ["north", "south", "unused"]})
        query = ("SELECT d.factor, t.label, COUNT(*) AS n, SUM(f.amount*d.factor) AS total "
                 "FROM sales f JOIN dims d ON f.ref_id=d.id JOIN tags t ON d.link=t.code "
                 "GROUP BY d.factor, t.label ORDER BY d.factor")
        expected = []
        for row in sorted(dims.to_pylist(), key=lambda d: d["factor"]):
            values = [None if i % 17 == 0 else i % 31 - 15 for i in range(row["id"], n, 4)]
            expected.append(dict(factor=row["factor"], label=("north" if row["link"] == 1 else "south"),
                                 n=len(values), total=float(sum(v for v in values if v is not None) * row["factor"])))
        with tempfile.TemporaryDirectory(prefix="shardloom-chained-ranges-") as tmpdir:
            root = Path(tmpdir)
            self.pq.write_table(fact, root / "sales.parquet", row_group_size=4096)
            with self.ipc.new_file(root / "sales.arrow", fact.schema) as out:
                out.write_table(fact, max_chunksize=4096)
            orc.write_table(fact, root / "sales.orc", stripe_size=8192, batch_size=2048)
            self.pq.write_table(dims, root / "dims.parquet", row_group_size=2)
            self.pq.write_table(tags, root / "tags.parquet", row_group_size=1)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as writer:
                writer.read_parquet(root / "sales.parquet").write_vortex(root / "sales.vortex", check=True)
            for suffix in ("parquet", "vortex", "arrow", "orc"):
                with self.subTest(suffix=suffix), sl.context(
                        transport="native", memory_bytes=128 << 20, max_parallelism=4) as ctx:
                    rel = {"sales": ctx.read(root / f"sales.{suffix}"), "dims": ctx.read(root / "dims.parquet"),
                           "tags": ctx.read(root / "tags.parquet")}
                    frame = (rel["sales"].join(rel["dims"], condition="f.ref_id=d.id", how="inner")
                             .select("f.amount AS amount", "d.link AS link", "d.factor AS factor")
                             .join(rel["tags"], condition="f.link=d.code", how="inner")
                             .select("f.factor AS factor", "d.label AS label", "f.amount*f.factor AS product")
                             .group_by("factor", "label").agg("COUNT(*) AS n", "SUM(product) AS total")
                             .sort("factor"))
                    for request in (ctx.sql(query, relations=rel), frame):
                        result = request.collect(reuse=False, check=True)
                        self.assertEqual(result.to_arrow().to_pylist(), expected)
                        self.assertFalse(result.external_engine_invoked)
                        self.assertFalse(result.fallback_attempted)
                        field = result.envelope.field("local_primitive_native_io_join_work_json")
                        work = json.loads(field)["direct_aggregate"]
                        self.assertEqual(work["chains_considered"], 1, work)
                        self.assertEqual(work["aggregate_rows"], n, work)
                        self.assertEqual(work["match_rows"], 2 * n, work)
                        self.assertEqual(work["source_batches_declined"], 0, work)
                        self.assertGreaterEqual(result.operator_workers, 2)

    def test_joined_measures_share_match_positions_across_readers_and_surfaces(self) -> None:
        import pyarrow.orc as orc
        import shardloom as sl

        tables = {
            "sales": self.pa.table({"ref_id": [None, 2, 1, 9, 1, 2, 3], "cost": [8, -1, 16, 7, None, 8, 4]}),
            "items": self.pa.table({"item_no": [1, 3, 2, 4], "kind": [10, 10, 20, 5],
                                    "desk": [0, 1, 1, 3], "factor": [3, 2, 4, 22]}),
            "market": self.pa.table({"id": [0, 1, 3], "dept": [5, 7, 6]}),
        }
        sql = ("SELECT b.kind, c.dept, COUNT(*) AS n, SUM(a.cost*b.factor) AS total "
               "FROM sales a JOIN items b ON a.ref_id=b.item_no JOIN market c ON b.desk=c.id "
               "GROUP BY b.kind,c.dept ORDER BY b.kind,c.dept")
        expected = [dict(kind=10, dept=5, n=2, total=48.0), dict(kind=10, dept=7, n=1, total=8.0),
                    dict(kind=20, dept=7, n=2, total=28.0)]
        with tempfile.TemporaryDirectory(prefix="shardloom-join-measures-") as tmpdir:
            root = Path(tmpdir)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as writer:
                for name, table in tables.items():
                    self.pq.write_table(table, root / f"{name}.parquet", row_group_size=2, use_dictionary=False)
                    with self.ipc.new_file(root / f"{name}.arrow", table.schema) as out:
                        out.write_table(table, max_chunksize=2)
                    orc.write_table(table, root / f"{name}.orc")
                    writer.read_parquet(root / f"{name}.parquet").write_vortex(root / f"{name}.vortex", check=True)
            for suffix in ("parquet", "vortex", "orc", "arrow"):
                with self.subTest(suffix=suffix), sl.context(
                        transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                    rel = {name: ctx.read(root / f"{name}.{suffix}") for name in tables}
                    frame = (rel["sales"].join(rel["items"], condition="f.ref_id=d.item_no", how="inner")
                             .select("f.cost AS cost", "d.factor AS factor", "d.kind AS kind", "d.desk AS desk")
                             .join(rel["market"], condition="f.desk=d.id", how="inner")
                             .select("f.kind AS kind", "d.dept AS dept", "f.cost*f.factor AS amount")
                             .group_by("kind", "dept").agg("COUNT(*) AS n", "SUM(amount) AS total")
                             .sort("kind", "dept"))
                    for query in (ctx.sql(sql, relations=rel), frame):
                        result = query.collect(reuse=False, check=True)
                        self.assertEqual(result.to_arrow().to_pylist(), expected)
                        self.assertFalse(result.fallback_attempted)
                        self.assertFalse(result.external_engine_invoked)
                        field = result.envelope.field("local_primitive_native_io_join_work_json")
                        work = json.loads(field)["direct_aggregate"]
                        self.assertEqual(work["aggregate_rows"], 5, work)
                        self.assertEqual(work["match_rows"], 10, work)
                        # The second key belongs to items. Treating its slot as a sales
                        # column would incorrectly drop valid sales at the source.
                        self.assertLessEqual(work["probe_filters_pushed"], 1)
                    for kind, count in (("LEFT", 7), ("FULL", 8)):
                        outer = ("SELECT COUNT(*) AS n, COUNT(b.factor) AS valid, SUM(a.cost*b.factor) AS total "
                                 f"FROM sales a {kind} JOIN items b ON a.ref_id=b.item_no")
                        result = ctx.sql(outer, relations=rel).collect(reuse=False, check=True)
                        self.assertEqual(result.to_arrow().to_pylist(), [dict(n=count, valid=count - 2, total=84.0)])
                        field = result.envelope.field("local_primitive_native_io_join_work_json")
                        work = json.loads(field)["direct_aggregate"]
                        self.assertEqual(work["aggregate_rows"], 7, work)
                        self.assertFalse(result.fallback_attempted)
                        self.assertFalse(result.external_engine_invoked)

    def test_star_join_orders_keep_validation_and_propagate_proven_filters(self) -> None:
        import shardloom as sl

        with tempfile.TemporaryDirectory(prefix="shardloom-two-dimensions-") as tmpdir:
            root = Path(tmpdir)
            entities = root / "entities.vortex"
            active = {7, 31}
            rows = [dict(entity=i % 257 if i % 197 else None, product=i % 4,
                         amount=float(i % 37), unused="x" * 1024) for i in range(8192)]
            kept = [row for row in rows if row["entity"] in active]
            fact, original = root / "sales.vortex", root / "sales.parquet"
            self.pq.write_table(self.pa.Table.from_pylist(rows), original, row_group_size=1024)
            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                ctx.read_parquet(original).write_vortex(fact, check=True)
                ctx.from_rows([dict(id=i, active=int(i in active)) for i in range(257)]).write_vortex(
                    entities, check=True)
            for duplicates in (False, True):
                products = root / f"products-{duplicates}.vortex"
                ids = [0, 1, 2, 3] + ([1] if duplicates else [])
                with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                    ctx.from_rows([dict(id=i, slot=i) for i in ids]).write_vortex(products, check=True)
                expected = [
                    dict(slot=i, total=sum(row["amount"] for row in kept if row["product"] == i) * ids.count(i))
                    for i in range(4)
                ]
                by_entity = f"JOIN '{entities}' e ON f.entity=e.id"
                by_product = f"JOIN '{products}' p ON f.product=p.id"
                for first, second in ((by_product, by_entity), (by_entity, by_product)):
                    with self.subTest(duplicates=duplicates, first=first), sl.context(
                            transport="native", memory_bytes=128 << 20, max_parallelism=2) as ctx:
                        query = (f"SELECT p.slot AS slot, SUM(f.amount) AS total FROM '{fact}' f "
                                 f"{first} {second} WHERE e.active=1 GROUP BY p.slot ORDER BY slot")
                        result = ctx.sql(query).collect(check=True)
                        self.assertEqual(result.to_arrow().to_pylist(), expected)
                        self.assertFalse(result.fallback_attempted)
                        self.assertFalse(result.external_engine_invoked)
                        field = result.envelope.field
                        work = json.loads(field("local_primitive_native_io_join_work_json"))["direct_aggregate"]
                        self.assertEqual(work["probe_filters_pushed"], 2)
                        self.assertEqual(work["chains_declined_duplicates"], 0)
                        self.assertEqual(work["aggregate_rows"], sum(ids.count(row["product"]) for row in kept))
                        self.assertIn("source_footer_join_validation=held_generation",
                                      field("local_primitive_native_io_pushdown_proof_basis"))
                        self.assertEqual(int(field("relational_scan_rows_delivered")),
                                         len(kept) + len(active) + len(ids))

    def test_public_sql_lazyframe_dataframe_session_and_typed_relation_reach_track_a_and_b(self) -> None:
        import shardloom as sl

        with tempfile.TemporaryDirectory(prefix="shardloom-py-track-ab-") as tmpdir:
            fx = self._build_fixtures(Path(tmpdir))
            fact_pq = fx["fact_pq"]
            dim_pq = fx["dim_pq"]
            vortex_fact = fx["vortex_fact"]
            ipc_path = fx["ipc_path"]

            with sl.context(transport="native", memory_bytes=256 << 20, max_parallelism=4) as ctx:
                # 1a. Context SQL: Track A parallel agg + persistent state merge.
                sql_agg = (
                    f"SELECT grp, COUNT(*) AS cnt, SUM(val_i64) AS sum_v, "
                    f"MIN(val_i64) AS min_v, MAX(val_i64) AS max_v "
                    f"FROM '{fact_pq}' GROUP BY grp ORDER BY grp ASC"
                )
                r_agg = ctx.sql(sql_agg).collect(check=True)
                self.assertEqual(r_agg.to_arrow().to_pylist(), fx["ref_agg"])
                self.assertFalse(r_agg.fallback_attempted)
                self.assertFalse(r_agg.external_engine_invoked)
                self.assertIsNotNone(r_agg.parquet_parallel_workers)
                self.assertGreaterEqual(r_agg.parquet_parallel_workers, 2)
                self.assertGreaterEqual(r_agg.parquet_parallel_range_tasks, 2)
                self.assertGreaterEqual(r_agg.parquet_persistent_aggregate_states, 2)
                self.assertGreaterEqual(r_agg.parquet_aggregate_partial_groups_emitted, 2)
                self.assertGreaterEqual(r_agg.parquet_aggregate_partial_groups_merged, 1)
                self.assertEqual(r_agg.parquet_aggregate_final_groups, 16)

                # 1b. Context SQL: Float SUM declines Track A2 persistent state merge while keeping A1 workers.
                sql_float = f"SELECT grp, SUM(val_f64) AS sum_f FROM '{fact_pq}' GROUP BY grp ORDER BY grp ASC"
                r_flt = ctx.sql(sql_float).collect(check=True)
                self.assertEqual(r_flt.to_arrow().to_pylist(), fx["ref_float"])
                self.assertFalse(r_flt.fallback_attempted)
                self.assertGreaterEqual(r_flt.parquet_parallel_workers, 2)
                self.assertEqual(r_flt.parquet_persistent_aggregate_states, 0)

                # 1c. Context SQL: Track B1 + B2 early key filter + join_aggregate pushdown.
                sql_join_agg = (
                    f"SELECT d.region AS region, SUM(f.val_i64) AS sum_v "
                    f"FROM '{fact_pq}' AS f INNER JOIN '{dim_pq}' AS d ON f.k = d.k "
                    f"WHERE d.tier = 1 GROUP BY d.region ORDER BY d.region ASC"
                )
                r_ja = ctx.sql(sql_join_agg).collect(check=True)
                self.assertEqual(r_ja.to_arrow().to_pylist(), fx["ref_join_agg"])
                self.assertFalse(r_ja.fallback_attempted)
                self.assertEqual(r_ja.parquet_key_filter_rows_decoded, 16_384)
                self.assertIsNotNone(r_ja.parquet_payload_rows_decoded)
                self.assertLess(r_ja.parquet_payload_rows_decoded, 16_384)
                join_work = json.loads(r_ja.envelope.field("local_primitive_native_io_join_work_json"))
                self.assertGreaterEqual(join_work["direct_aggregate"]["probe_filters_pushed"], 1)

                # 1d. Prepared .vortex fact control through SQL join_aggregate.
                sql_vortex_ja = (
                    f"SELECT d.region AS region, SUM(f.val_i64) AS sum_v "
                    f"FROM '{vortex_fact}' AS f INNER JOIN '{dim_pq}' AS d ON f.k = d.k "
                    f"WHERE d.tier = 1 GROUP BY d.region ORDER BY d.region ASC"
                )
                r_vtx = ctx.sql(sql_vortex_ja).collect(check=True)
                self.assertEqual(r_vtx.to_arrow().to_pylist(), fx["ref_join_agg"])
                join_work_vtx = json.loads(r_vtx.envelope.field("local_primitive_native_io_join_work_json"))
                self.assertGreaterEqual(join_work_vtx["direct_aggregate"]["probe_filters_pushed"], 1)

                # 1e. Arrow IPC non-Parquet control: omits native_input_parquet_* metrics cleanly.
                sql_ipc = f"SELECT grp, COUNT(*) AS cnt FROM '{ipc_path}' GROUP BY grp ORDER BY grp ASC"
                r_ipc = ctx.sql(sql_ipc).collect(check=True)
                self.assertEqual(
                    r_ipc.to_arrow().to_pylist(),
                    [{"grp": row["grp"], "cnt": row["cnt"]} for row in fx["ref_agg"]],
                )
                self.assertIsNone(r_ipc.parquet_parallel_workers)
                self.assertIsNone(r_ipc.parquet_key_filter_rows_decoded)
                self.assertEqual(r_ipc.envelope.field("native_source_demand_formats"), "arrow-ipc")

                # 2. LazyFrame API over Parquet + Session API over Parquet.
                lf_agg = (
                    ctx.read_parquet(fact_pq)
                    .group_by("grp")
                    .agg(
                        cnt="count(*)",
                        sum_v="sum(val_i64)",
                        min_v="min(val_i64)",
                        max_v="max(val_i64)",
                    )
                    .sort("grp")
                    .collect(check=True)
                )
                self.assertEqual(lf_agg.to_arrow().to_pylist(), fx["ref_agg"])
                self.assertGreaterEqual(lf_agg.parquet_persistent_aggregate_states, 2)

                lf_join = (
                    ctx.read_parquet(fact_pq)
                    .join(ctx.read_parquet(dim_pq).filter("tier = 1"), condition="f.k = d.k", how="inner")
                    .select("d.region AS region", "f.val_i64 AS val_i64")
                    .group_by("region")
                    .agg(sum_v="sum(val_i64)")
                    .sort("region")
                    .collect(check=True)
                )
                self.assertEqual(lf_join.to_arrow().to_pylist(), fx["ref_join_agg"])
                self.assertEqual(lf_join.parquet_key_filter_rows_decoded, 16_384)
                self.assertLess(lf_join.parquet_payload_rows_decoded, 16_384)

            # 3. Bound Python Session API (session.read_parquet -> DataFrame/LazyFrame).
            with sl.session(transport="native", memory_bytes=256 << 20, max_parallelism=4) as py_sess:
                r_sess = (
                    py_sess.read_parquet(fact_pq)
                    .group_by("grp")
                    .agg(
                        cnt="count(*)",
                        sum_v="sum(val_i64)",
                        min_v="min(val_i64)",
                        max_v="max(val_i64)",
                    )
                    .sort("grp")
                    .collect(check=True)
                )
                self.assertEqual(r_sess.to_arrow().to_pylist(), fx["ref_agg"])
                self.assertGreaterEqual(r_sess.parquet_parallel_workers, 2)
                self.assertGreaterEqual(r_sess.parquet_persistent_aggregate_states, 2)

            # 4. Typed native.Relation + embedded native.Session directly.
            session = self.native.Session(self.native.ExecutionResources(256 << 20, 4))
            try:
                fact_rel = self.native.Relation.scan(str(fact_pq))
                agg_rel = fact_rel.aggregate(
                    ["grp"],
                    [
                        ("count", None, "cnt"),
                        ("sum", "val_i64", "sum_v"),
                        ("min", "val_i64", "min_v"),
                        ("max", "val_i64", "max_v"),
                    ],
                )
                nat_agg = session.plan(agg_rel, files=[(str(fact_pq), "parquet", None)]).collect()
                nat_agg_rows = _sorted_rows(
                    self.pa.RecordBatchReader.from_stream(nat_agg).read_all().to_pylist(), "grp"
                )
                self.assertEqual(nat_agg_rows, fx["ref_agg"])
                self.assertGreaterEqual(int(nat_agg.report["native_input_parquet_parallel_workers"]), 2)
                self.assertGreaterEqual(
                    int(nat_agg.report["native_input_parquet_persistent_aggregate_states"]), 2
                )

                dim_rel = self.native.Relation.scan(str(dim_pq)).filter(
                    self.native.Expression.column("tier") == self.native.Expression.literal(1)
                )
                ja_rel = fact_rel.join(
                    dim_rel,
                    [("k", "k")],
                    [("right", "region", "region"), ("left", "val_i64", "val_i64")],
                    kind="inner",
                ).aggregate(["region"], [("sum", "val_i64", "sum_v")])
                nat_ja = session.plan(
                    ja_rel,
                    files=[(str(fact_pq), "parquet", None), (str(dim_pq), "parquet", None)],
                ).collect()
                nat_ja_rows = _sorted_rows(
                    self.pa.RecordBatchReader.from_stream(nat_ja).read_all().to_pylist(), "region"
                )
                self.assertEqual(nat_ja_rows, fx["ref_join_agg"])
                self.assertEqual(nat_ja.report["native_input_parquet_key_filter_rows_decoded"], "16384")
                self.assertLess(int(nat_ja.report["native_input_parquet_payload_rows_decoded"]), 16_384)
                nat_jw = json.loads(nat_ja.report["local_primitive_native_io_join_work_json"])
                self.assertGreaterEqual(nat_jw["direct_aggregate"]["probe_filters_pushed"], 1)
            finally:
                session.close()


if __name__ == "__main__":
    unittest.main()
