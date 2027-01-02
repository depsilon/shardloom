# SPDX-License-Identifier: Apache-2.0
"""Count pre-group rows independently of the four development readers."""

from collections import Counter
from datetime import date


DIRECT_CASES = frozenset(("q03", "q09", "q10", "q18"))


def check_contributions(kind, name, work, expected):
    """Require complete lending with no parallel assembled-join consumer."""
    label = f"{kind} {name}"
    prefix = "join_direct_aggregate_"
    if type(expected) is not int or expected <= 0 or work[prefix + "aggregate_rows"] != expected:
        raise ValueError(f"{label} incomplete direct aggregate population, expected {expected}")
    if (work[prefix + "match_rows"] < expected or work[prefix + "source_batches_direct"] <= 0
            or work[prefix + "source_batches_declined"] != 0):
        raise ValueError(f"{label} did not lend all eligible match batches")
    if "completed" in work:
        if work["completed"]["counts"]["ordinary_join_rows"] != 0:
            raise ValueError(f"{label} also assembled ordinary joined rows")
        if any(stage["input_rows"] for stage in work["completed"]["ordinary_stages"]):
            raise ValueError(f"{label} also probed an assembled chain")


def _rows(files, name, *columns):
    from pyarrow.parquet import ParquetFile

    path, _, expected = files[name]
    seen = 0
    with ParquetFile(path) as source:
        for batch in source.iter_batches(columns=list(columns), batch_size=32_768,
                                         use_threads=False):
            seen += batch.num_rows
            yield from zip(*(batch.column(i).to_pylist() for i in range(len(columns))), strict=True)
    if seen != expected:
        raise ValueError(f"{name} has an incomplete reference population")


def contribution_rows(files):
    """Count the inputs to grouping before ordering, aggregation or LIMIT.

    These four shapes use the independent eight-table corpus. An order
    contributes once per matching line and matching dimension combination.
    Membership in the quantity subquery contributes at most once per order.
    """
    nations = Counter(key for (key,) in _rows(files, "nation", "n_nationkey") if key is not None)
    # Profit joins on both partsupp fields. Duplicate keys multiply,
    # while a NULL join field can never match a NULL on the other side.
    green = Counter(part for part, name in _rows(files, "part", "p_partkey", "p_name")
                    if part is not None and name is not None and "green" in name)
    suppliers = Counter()
    for supplier, nation in _rows(files, "supplier", "s_suppkey", "s_nationkey"):
        if supplier is not None and nation in nations:
            suppliers[supplier] += nations[nation]
    supplies = Counter()
    for part, supplier in _rows(files, "partsupp", "ps_partkey", "ps_suppkey"):
        if part in green and supplier in suppliers:
            supplies[part, supplier] += green[part] * suppliers[supplier]

    customers, building, with_nation = Counter(), Counter(), Counter()
    for customer, market, nation in _rows(
            files, "customer", "c_custkey", "c_mktsegment", "c_nationkey"):
        if customer is not None:
            customers[customer] += 1
            if market == "BUILDING":
                building[customer] += 1
            with_nation[customer] += nations[nation]

    cutoff = date(1995, 3, 15)
    start, end = date(1993, 10, 1), date(1994, 1, 1)
    before, quarter, joined, orders = Counter(), Counter(), Counter(), Counter()
    for order, customer, placed in _rows(files, "orders", "o_orderkey", "o_custkey", "o_orderdate"):
        if order is None:
            continue
        # Profit uses the order even when no customer row matches.
        orders[order] += 1
        if customer not in customers:
            continue
        joined[order] += customers[customer]
        if placed is not None and placed < cutoff and customer in building:
            before[order] += building[customer]
        if placed is not None and start <= placed < end:
            quarter[order] += with_nation[customer]

    shipped = profit = returned = 0
    quantity, lines = Counter(), Counter()
    for order, sent, flag, amount, part, supplier in _rows(
            files, "lineitem", "l_orderkey", "l_shipdate", "l_returnflag", "l_quantity",
            "l_partkey", "l_suppkey"):
        if order is None:
            continue
        if part in green:
            profit += orders[order] * supplies[part, supplier]
        if sent is not None and sent > cutoff:
            shipped += before[order]
        if flag == "R":
            returned += quarter[order]
        if order in joined:
            lines[order] += 1
            if amount is not None:
                quantity[order] += amount
    large = sum(joined[order] * lines[order] for order, total in quantity.items() if total > 300)
    return {"q03": shipped, "q09": profit, "q10": returned, "q18": large}
