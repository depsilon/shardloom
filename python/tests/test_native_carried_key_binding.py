# SPDX-License-Identifier: Apache-2.0
"""Independent carried-key join and decimal aggregate parity across file readers."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, timedelta
from decimal import Decimal
import json
import os
from pathlib import Path
import tempfile

if __package__:
    from .native_source_case import NativeSourceCase
else:
    from native_source_case import NativeSourceCase


_CUTOFF = date(1995, 3, 15)
_PRIORITIES = (1, 2, 3)


def _fixture_rows():
    accounts = [
        {"account_id": account_id, "segment": "RETAIL" if account_id < 16 else "WHOLESALE"}
        for account_id in range(32)
    ]
    orders = []
    for order_index in range(32):
        order_date = (
            date(1995, 3, 1) + timedelta(days=order_index % 14)
            if order_index < 16
            else _CUTOFF + timedelta(days=1 + order_index % 6)
        )
        orders.append({
            "order_id": 1000 + order_index,
            "account_id": order_index,
            "order_date": order_date,
            "priority": _PRIORITIES[order_index % len(_PRIORITIES)],
        })

    # Two valid orders deliberately point at no account.
    orders.extend([
        {"order_id": 2000 + n, "account_id": 9000 + n,
         "order_date": date(1995, 3, 2 + n), "priority": 1}
        for n in range(2)
    ])

    sales = []
    line_id = 0
    for order_index in range(32):
        for line_index in range(3):
            duplicate = order_index == 0 and line_index == 2
            price_index = 0 if duplicate else line_index
            sales.append({
                "line_id": line_id,
                "order_id": 1000 + order_index,
                "ship_date": _CUTOFF + timedelta(days=1 + line_index),
                "price": Decimal(100 + 19 * order_index + 23 * price_index).scaleb(-2),
                "discount": Decimal((37 * order_index + 113 * price_index) % 1600).scaleb(-4),
            })
            line_id += 1
        sales.extend([
            {"line_id": line_id, "order_id": 1000 + order_index, "ship_date": _CUTOFF,
             "price": Decimal("77.13"), "discount": Decimal("0.0500")},
            {"line_id": line_id + 1, "order_id": 1000 + order_index,
             "ship_date": _CUTOFF - timedelta(days=1), "price": Decimal("91.29"),
             "discount": Decimal("0.1250")},
        ])
        line_id += 2

    # These lines have no order key and must not enter the chained join.
    sales.extend([
        {"line_id": line_id + n, "order_id": 8000 + n,
         "ship_date": _CUTOFF + timedelta(days=2), "price": Decimal("44.20"),
         "discount": Decimal("0.0375")}
        for n in range(2)
    ])
    sales.extend([
        {"line_id": line_id + 2 + n, "order_id": 2000 + n,
         "ship_date": _CUTOFF + timedelta(days=5), "price": Decimal("98.40"),
         "discount": Decimal("0.0000")}
        for n in range(2)
    ])
    return sales, orders, accounts


def _expected_rows(sales, orders, accounts, reduce=sum):
    order_by_id = {row["order_id"]: row for row in orders}
    account_by_id = {row["account_id"]: row for row in accounts}
    totals = {}
    survivors = 0
    for line in sales:
        order = order_by_id.get(line["order_id"])
        if order is None:
            continue
        account = account_by_id.get(order["account_id"])
        if (account is None or account["segment"] != "RETAIL"
                or order["order_date"] >= _CUTOFF or line["ship_date"] <= _CUTOFF):
            continue
        key = (order["order_id"], order["order_date"], order["priority"])
        totals.setdefault(key, []).append(line["price"] * (Decimal("1.0000") - line["discount"]))
        survivors += 1
    rows = [
        {"order_id": order_id, "order_date": order_date, "priority": priority,
         "revenue": reduce(revenue)}
        for (order_id, order_date, priority), revenue in totals.items()
    ]
    rows.sort(key=lambda row: (-row["revenue"], row["order_date"], row["order_id"]))
    return rows[:10], survivors, len(totals)


class NativeCarriedKeyBindingTests(NativeSourceCase):
    @contextmanager
    def _inputs(self, tables):
        import pyarrow.orc as orc
        import shardloom as sl

        with tempfile.TemporaryDirectory(prefix="shardloom-carried-key-retail-") as directory:
            root = Path(directory)
            paths = {kind: {} for kind in ("parquet", "arrow", "orc", "vortex")}
            for name, table in tables.items():
                parquet_path = root / f"{name}.parquet"
                arrow_path = root / f"{name}.arrow"
                orc_path = root / f"{name}.orc"
                vortex_path = root / f"{name}.vortex"
                self.pq.write_table(table, parquet_path, row_group_size=4, use_dictionary=True)
                with self.ipc.new_file(str(arrow_path), table.schema) as writer:
                    writer.write_table(table, max_chunksize=4)
                orc.write_table(table, orc_path, stripe_size=8192, batch_size=4)
                paths["parquet"][name] = parquet_path
                paths["arrow"][name] = arrow_path
                paths["orc"][name] = orc_path
                paths["vortex"][name] = vortex_path

            with sl.context(transport="native", memory_bytes=128 << 20, max_parallelism=2) as writer:
                for name, parquet_path in paths["parquet"].items():
                    writer.read_parquet(parquet_path).write_vortex(paths["vortex"][name], check=True)

            readers = {
                "parquet": "read_parquet", "arrow": "read_arrow_ipc",
                "orc": "read_orc", "vortex": "read_vortex",
            }
            yield {reader: paths[name] for name, reader in readers.items()}

    def _completed(self, result):
        report = result.envelope.field("local_primitive_native_io_pushdown_proof_basis")
        evidence = [json.loads(part.split("=", 1)[1]) for part in report.split()
                    if part.startswith("native_completed_v1=")]
        if os.environ.get("SHARDLOOM_REQUIRE_PLAN_OBSERVATION") == "1":
            self.assertTrue(evidence)
        self.assertLessEqual(len(evidence), 1)
        return evidence[0] if evidence else None

    def _assert_direct(self, result, survivor_rows):
        field = result.envelope.field("local_primitive_native_io_join_work_json")
        self.assertIsNotNone(field)
        direct = json.loads(field).get("direct_aggregate")
        self.assertIsNotNone(direct)
        evidence = self._completed(result)
        self.assertEqual(direct["aggregate_rows"], survivor_rows, (direct, evidence))
        self.assertGreater(direct["source_batches_direct"], 0)
        self.assertEqual(direct["source_batches_declined"], 0)
        self.assertGreaterEqual(direct["match_rows"], survivor_rows)
        if evidence:
            self.assertGreater(evidence["projected"]["admitted"], 0)
            self.assertEqual(evidence["counts"]["ordinary_join_rows"], 0)

    def _assert_ordinary(self, result, survivor_rows):
        evidence = self._completed(result)
        if evidence:
            self.assertGreater(evidence["projected"]["measure"], 0)
            self.assertEqual(evidence["projected"]["admitted"], 0)
            self.assertEqual(evidence["counts"]["ordinary_join_rows"], survivor_rows)

    def test_filtered_products_respect_held_bounds_and_comparison_orientation(self):
        import pyarrow as pa
        import shardloom as sl

        counts = {"items": 256, "dim": 32, "links": 96}
        tables = {name: pa.table({"k": range(n), "v": range(n)}) for name, n in counts.items()}
        # Compare both orientations. The unfiltered shape still has two mandatory equalities.
        prefix = ("SELECT COUNT(*) AS total FROM items i, dim d, links l "
                  "WHERE i.k = l.k AND d.k = l.v")
        with self._inputs(tables) as paths:
            sets = [{name: reader for name in tables} for reader in paths]
            sets.extend(dict(items="read_vortex", dim=reader, links="read_vortex")
                        for reader in paths if reader != "read_vortex")
            for readers in sets:
                with self.subTest(readers=readers), sl.context(
                    transport="native", memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
                    relations = {name: getattr(context, reader)(paths[reader][name])
                                 for name, reader in readers.items()}
                    for tail, expected in ((" AND i.v < 4", 4), (" AND 4 > i.v", 4),
                                           (" AND i.v < 212", 32), ("", 32)):
                        result = context.sql(prefix + tail, relations=relations).collect(reuse=False, check=True)
                        self.assertFalse(result.fallback_attempted or result.external_engine_invoked)
                        self.assertEqual(result.native_io_certificate_status, "certified")
                        self.assertEqual(result.to_arrow().to_pylist(), [{"total": expected}])
                        completed = self._completed(result)
                        if completed:
                            search = completed["product_search"]
                            work = completed["counts"]
                            # Only the held Vortex filter column has exact bounds here.
                            # The indexed IPC dimension lacks a comparable row count at bind.
                            changed = (expected == 4 and readers["items"] == "read_vortex"
                                       and readers["dim"] != "read_arrow_ipc")
                            self.assertEqual(search["graphs"], int(changed))
                            self.assertEqual(search["changed"], int(changed))
                            self.assertEqual(work["retained_build_rows"], 36 if changed else 128)
                            if changed:
                                self.assertEqual(search["candidates"], 4)
                                self.assertEqual(search["greedy_build_rows"], 128)
                                self.assertEqual(search["estimated_build_rows"], 36)
                                self.assertEqual(search["estimated_probes"], 100)
                                self.assertEqual(work["equality_probe_rows"], 8)

    def test_discounted_price_reaches_both_measures_without_reassembling_joins(self):
        import shardloom as sl

        money = self.pa.decimal128(12, 2)

        def amount(values):
            return self.pa.array([Decimal(v) if v is not None else None for v in values], money)

        sales = self.pa.table({
            "id": [1, 1, 2, 3, 4, 5, 6],
            "price": amount(["10", "30", "120", "5", None, "15", "1"]),
            "discount": amount(["0.10", "0.20", "0.25", "0", "0.01", "0.10", None]),
        })
        rates = self.pa.table({
            "id": [1, 2, 2, 3, 4, 6], "group_id": [101, 102, 102, 103, 104, 104],
            "tax": amount(["0.01", "0.04", "0.06", "0", "0.12", "0"]),
        })
        labels = self.pa.table({"group_id": [101, 102, 103, 104], "bucket": ["a", "b", None, "n"]})
        names = dict(zip(labels["group_id"].to_pylist(), labels["bucket"].to_pylist(), strict=True))
        expected = {}
        for sale in sales.to_pylist():
            for rate in rates.to_pylist():
                if sale["id"] != rate["id"]:
                    continue
                pair = expected.setdefault(names[rate["group_id"]], [None, None, 0])
                pair[2] += 1
                if sale["price"] is not None and sale["discount"] is not None:
                    net = sale["price"] * (1 - sale["discount"])
                    pair[0] = (pair[0] or 0) + net
                    pair[1] = (pair[1] or 0) + net * (1 + rate["tax"])
        sql = (
            "SELECT bucket, SUM(net) AS total, SUM(charged) AS final_amount, COUNT(*) AS n "
            "FROM (SELECT l.bucket AS bucket, s.price * (1 - s.discount) AS net, "
            "s.price * (1 - s.discount) * (1 + r.tax) AS charged "
            "FROM sales s JOIN rates r ON s.id = r.id JOIN labels l ON l.group_id = r.group_id) items GROUP BY bucket"
        )
        with self._inputs({"sales": sales, "rates": rates, "labels": labels}) as paths:
            for reader, sources in paths.items():
                with self.subTest(reader=reader), sl.context(
                    transport="native", memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
                    relations = {name: getattr(context, reader)(path) for name, path in sources.items()}
                    result = context.sql(sql, relations=relations).collect(reuse=False, check=True)
                    self.assertEqual(result.native_io_certificate_status, "certified")
                    self.assertFalse(result.external_engine_invoked or result.fallback_attempted)
                    actual = result.to_arrow().to_pylist()
                    self.assertEqual(len(actual), len(expected))
                    self.assertEqual({row["bucket"]: [row["total"], row["final_amount"], row["n"]]
                                      for row in actual}, expected)
                    self._assert_direct(result, 7)
                    completed = self._completed(result)
                    if completed:
                        self.assertGreater(completed["computation"]["expression_output_reuses"], 0)

                    # Zero tax must stay on the cast arm. Choosing division
                    # instead must reproduce the ordinary arithmetic error.
                    conditional_sql = (
                        "SELECT bucket, SUM(chosen) AS amount, COUNT(*) AS n FROM ("
                        "SELECT l.bucket AS bucket, CASE_WHEN(r.tax > 0, "
                        "DECIMAL_DIVIDE(s.price, r.tax, 16, 2, 'half_even'), "
                        "CAST(s.price AS DECIMAL(16,2))) AS chosen "
                        "FROM sales s JOIN rates r ON s.id = r.id "
                        "JOIN labels l ON l.group_id = r.group_id) items GROUP BY bucket"
                    )
                    chosen = context.sql(conditional_sql, relations=relations).collect(
                        reuse=False, check=True,
                    )
                    rows = chosen.to_arrow().to_pylist()
                    self.assertEqual(len(rows), 4)
                    self.assertEqual(
                        {row["bucket"]: (row["amount"], row["n"]) for row in rows},
                        {"a": (Decimal(4000), 2), "b": (Decimal(5000), 2),
                         None: (Decimal(5), 1), "n": (Decimal(1), 2)},
                    )
                    self._assert_direct(chosen, 7)
                    with self.assertRaisesRegex(sl.ShardLoomCommandError, "division by zero"):
                        context.sql(conditional_sql.replace("r.tax > 0", "r.tax >= 0"),
                                    relations=relations).collect(reuse=False, check=True)

    def test_projected_calendar_groups_preserve_duplicate_nullable_matches(self) -> None:
        import shardloom as sl

        pa = self.pa
        money = pa.decimal128(12, 2)
        # A duplicate order and duplicate dimension members must multiply
        # contributions, even if the visible year and segment are identical.
        dates = [date(1969, 12, 31), date(1970, 1, 1), date(2000, 2, 29),
                 date(2000, 2, 29), date(2024, 2, 29), None, date(2024, 8, 1)]
        orders = pa.table({
            "order_id": [10, 11, 12, 12, 13, 14, 15],
            "placed": pa.array(dates, pa.date32()),
            "account_id": [1, 1, 2, 2, 2, 2, 3],
        })
        accounts = pa.table({
            "account_id": [1, 2, 2, 3], "segment": ["S", "E", "E", "S"],
            "cost": pa.array(list(map(Decimal, ["1.20", "2.00", "2.25", "4.30"])), money),
        })
        sales = pa.table({
            "order_id": [10, 11, 12, 12, 13, 14, 15, 16],
            "price": pa.array([Decimal(x) if x else None for x in
                               ["5", "12", "3.12", "9.30", "60", "16.30", None, "400"]], money),
            "discount": pa.array([Decimal("0.11")] * 8, money),
            "quantity": pa.array([Decimal(2)] * 8, money),
        })
        tables = {"orders": orders, "sales": sales, "accounts": accounts}
        buckets = {}
        for sale in sales.to_pylist():
            for order in orders.to_pylist():
                if order["order_id"] != sale["order_id"]:
                    continue
                for account in accounts.to_pylist():
                    if order["account_id"] == account["account_id"]:
                        key = (account["segment"], order["placed"] and order["placed"].year)
                        price = sale["price"]
                        buckets.setdefault(key, []).append(
                            price * (1 - sale["discount"]) - account["cost"] * sale["quantity"]
                            if price is not None else None
                        )
        survivors = sum(map(len, buckets.values()))
        self.assertEqual(survivors, 15)
        projection = (
            "FROM (SELECT a.segment AS label, EXTRACT(YEAR FROM o.placed) AS yr, "
            "s.price * (1 - s.discount) - a.cost * s.quantity AS margin "
            "FROM sales s JOIN orders o ON s.order_id = o.order_id "
            "JOIN accounts a ON o.account_id = a.account_id) details"
        )
        with self._inputs(tables) as paths:
            for reader, sources in paths.items():
                with self.subTest(reader=reader), sl.context(
                    transport="native", memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
                    relations = {name: getattr(context, reader)(path) for name, path in sources.items()}
                    for keys, function in (("label, yr", "SUM"), ("yr, label", "AVG"), ("label, yr", "MAX")):
                        with self.subTest(keys=keys, function=function):
                            query = f"SELECT {keys}, {function}(margin) AS total {projection} GROUP BY {keys}"
                            result = context.sql(query, relations=relations).collect(reuse=False, check=True)
                            self.assertEqual(result.native_io_certificate_status, "certified")
                            self.assertFalse(result.fallback_attempted or result.external_engine_invoked)
                            table = result.to_arrow()
                            self.assertEqual(table.column_names, [*keys.split(", "), "total"])
                            self.assertEqual(table.schema.field("yr").type, pa.int64())
                            self.assertTrue(table.schema.field("yr").nullable)
                            self.assertEqual(table.num_rows, len(buckets))
                            expected = {}
                            for key, values in buckets.items():
                                net = [x for x in values if x is not None]
                                expected[key] = (None if not net else max(net) if function == "MAX" else
                                                 sum(net) / len(net) if function == "AVG" else sum(net))
                            self.assertEqual({(r["label"], r["yr"]): r["total"] for r in table.to_pylist()},
                                             expected)
                            if function == "MAX":
                                self._assert_ordinary(result, survivors)
                            else:
                                self._assert_direct(result, survivors)

    def test_retail_carried_temporal_key_matches_all_four_readers(self) -> None:
        import shardloom as sl

        sales, orders, accounts = _fixture_rows()
        expected, survivor_rows, group_count = _expected_rows(sales, orders, accounts)
        maxima, _, _ = _expected_rows(sales, orders, accounts, max)
        self.assertNotEqual(expected, maxima)
        self.assertEqual(survivor_rows, 48)
        self.assertEqual(group_count, 16)
        self.assertEqual(len(expected), 10)

        schemas = {
            "sales": self.pa.schema([
                self.pa.field("line_id", self.pa.int64(), nullable=False),
                self.pa.field("order_id", self.pa.int64(), nullable=False),
                self.pa.field("ship_date", self.pa.date32(), nullable=False),
                self.pa.field("price", self.pa.decimal128(14, 2), nullable=False),
                self.pa.field("discount", self.pa.decimal128(5, 4), nullable=False),
            ]),
            "orders": self.pa.schema([
                self.pa.field("order_id", self.pa.int64(), nullable=False),
                self.pa.field("account_id", self.pa.int64(), nullable=False),
                self.pa.field("order_date", self.pa.date32(), nullable=False),
                self.pa.field("priority", self.pa.int32(), nullable=False),
            ]),
            "accounts": self.pa.schema([
                self.pa.field("account_id", self.pa.int64(), nullable=False),
                self.pa.field("segment", self.pa.string(), nullable=False),
            ]),
        }
        tables = {
            "sales": self.pa.Table.from_pylist(sales, schema=schemas["sales"]),
            "orders": self.pa.Table.from_pylist(orders, schema=schemas["orders"]),
            "accounts": self.pa.Table.from_pylist(accounts, schema=schemas["accounts"]),
        }
        query = (
            "SELECT o.order_id AS order_id, o.order_date AS order_date, o.priority AS priority, "
            "SUM(s.price * (1 - s.discount)) AS revenue "
            "FROM sales AS s INNER JOIN orders AS o ON s.order_id = o.order_id "
            "INNER JOIN accounts AS a ON o.account_id = a.account_id "
            "WHERE a.segment = 'RETAIL' AND o.order_date < DATE '1995-03-15' "
            "AND s.ship_date > DATE '1995-03-15' "
            "GROUP BY o.order_id, o.order_date, o.priority "
            "ORDER BY revenue DESC, o.order_date ASC, o.order_id ASC LIMIT 10"
        )

        # ORC does not preserve required-field declarations. Its reader must
        # declare these group keys as nullable even for all-valid values.
        def expected_schema(nullable):
            return self.pa.schema([
                self.pa.field("order_id", self.pa.int64(), nullable=nullable),
                self.pa.field("order_date", self.pa.date32(), nullable=nullable),
                self.pa.field("priority", self.pa.int32(), nullable=nullable),
                self.pa.field("revenue", self.pa.decimal128(38, 6), nullable=True),
            ])

        with self._inputs(tables) as paths:
            for reader_name, sources in paths.items():
                with self.subTest(reader=reader_name), sl.context(
                    transport="native", memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
                    reader = getattr(context, reader_name)
                    relations = {name: reader(path) for name, path in sources.items()}
                    result = context.sql(query, relations=relations).collect(reuse=False, check=True)
                    self.assertEqual(result.native_io_certificate_status, "certified")
                    self.assertFalse(result.fallback_attempted)
                    self.assertFalse(result.external_engine_invoked)
                    table = result.to_arrow()
                    self.assertEqual(table.schema, expected_schema(reader_name == "read_orc"))
                    self.assertEqual(table.to_pylist(), expected)

                    self._assert_direct(result, survivor_rows)

                    # Only the measure changes. The projected decimal sum/average
                    # consumer cannot certify an extremum over the same matches.
                    other = context.sql(query.replace("SUM(", "MAX("), relations=relations).collect(
                        reuse=False, check=True,
                    )
                    self.assertEqual(other.native_io_certificate_status, "certified")
                    self.assertFalse(other.fallback_attempted or other.external_engine_invoked)
                    self.assertEqual(other.to_arrow().to_pylist(), maxima)
                    self._assert_ordinary(other, survivor_rows)


if __name__ == "__main__":
    import unittest

    unittest.main()
