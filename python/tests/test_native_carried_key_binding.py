# SPDX-License-Identifier: Apache-2.0
"""Independent carried-key join and decimal aggregate parity across file readers."""

from __future__ import annotations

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
    def test_retail_carried_temporal_key_matches_all_four_readers(self) -> None:
        import pyarrow.orc as orc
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
            for format_name, reader_name in readers.items():
                with self.subTest(format=format_name), sl.context(
                    transport="native", memory_bytes=128 << 20, max_parallelism=2,
                ) as context:
                    reader = getattr(context, reader_name)
                    relations = {name: reader(path) for name, path in paths[format_name].items()}
                    result = context.sql(query, relations=relations).collect(reuse=False, check=True)
                    self.assertEqual(result.native_io_certificate_status, "certified")
                    self.assertFalse(result.fallback_attempted)
                    self.assertFalse(result.external_engine_invoked)
                    table = result.to_arrow()
                    self.assertEqual(table.schema, expected_schema(format_name == "orc"))
                    self.assertEqual(table.to_pylist(), expected)

                    field = result.envelope.field("local_primitive_native_io_join_work_json")
                    self.assertIsNotNone(field)
                    direct = json.loads(field).get("direct_aggregate")
                    self.assertIsNotNone(direct)
                    report = result.envelope.field("local_primitive_native_io_pushdown_proof_basis")
                    evidence = [json.loads(part.split("=", 1)[1]) for part in report.split()
                                if part.startswith("native_completed_v1=")]
                    self.assertEqual(direct["aggregate_rows"], survivor_rows, (direct, evidence))
                    self.assertGreater(direct["source_batches_direct"], 0)
                    self.assertEqual(direct["source_batches_declined"], 0)
                    self.assertGreaterEqual(direct["match_rows"], survivor_rows)
                    if os.environ.get("SHARDLOOM_REQUIRE_PLAN_OBSERVATION") == "1":
                        self.assertTrue(evidence)
                    if evidence:
                        self.assertEqual(len(evidence), 1)
                        self.assertGreater(evidence[0]["projected"]["admitted"], 0)
                        self.assertEqual(evidence[0]["counts"]["ordinary_join_rows"], 0)

                    # Only the measure changes. The projected decimal sum/average
                    # consumer cannot certify an extremum over the same matches.
                    other = context.sql(query.replace("SUM(", "MAX("), relations=relations).collect(
                        reuse=False, check=True,
                    )
                    self.assertEqual(other.native_io_certificate_status, "certified")
                    self.assertFalse(other.fallback_attempted or other.external_engine_invoked)
                    self.assertEqual(other.to_arrow().to_pylist(), maxima)
                    if evidence:
                        other_proof = other.envelope.field("local_primitive_native_io_pushdown_proof_basis")
                        completed = [json.loads(part.split("=", 1)[1]) for part in other_proof.split()
                                     if part.startswith("native_completed_v1=")]
                        self.assertEqual(len(completed), 1)
                        projected = completed[0]["projected"]
                        self.assertGreater(projected["measure"], 0)
                        self.assertEqual(projected["admitted"], 0)
                        self.assertEqual(completed[0]["counts"]["ordinary_join_rows"], survivor_rows)


if __name__ == "__main__":
    import unittest

    unittest.main()
