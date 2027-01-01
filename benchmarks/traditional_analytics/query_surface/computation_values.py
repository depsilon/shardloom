# SPDX-License-Identifier: Apache-2.0
"""Independent data and answers for untimed computational inheritance tests."""

from __future__ import annotations

from decimal import Decimal


def _table(columns, types, rows):
    import pyarrow as pa

    return pa.table({
        name: pa.array(values, type=kind)
        for name, kind, values in zip(columns, types, zip(*rows, strict=True), strict=True)
    })


def arithmetic():
    """Accumulate exact scaled integers before constructing any physical array."""
    import pyarrow as pa

    def decimal(value, scale=2):
        return None if value is None else Decimal(value).scaleb(-scale)

    rows = []
    groups = [[0] * 4 for _ in range(3)]
    conditional = products = present = net_total = 0
    for i in range(32_787):
        price = None if i % 11 == 0 else i * 37 % 2001 - 1000
        rate = None if i % 7 == 1 else i * 13 % 101 - 50
        tax = None if i % 9 == 1 else i * 17 % 61 - 30
        group, units = i % 3, i * 5 % 9
        rows.append((group, units, decimal(price), decimal(rate), decimal(tax)))
        if units <= 2:
            continue
        state = groups[group]
        state[3] += 1
        if price is None:
            continue
        state[0] += price
        if rate is None:
            continue
        net = price * (100 - rate)
        state[1] += net
        net_total += net
        if tax is not None:
            state[2] += net * (100 + tax)
        if units < 6:
            conditional += net
        products += price * rate
        present += 1
    table = _table(
        ("g", "units", "price", "rate", "tax"),
        [pa.int64()] * 2 + [pa.decimal128(9, 2)] * 3,
        rows,
    )
    group_rows = [
        (g, decimal(base), decimal(net, 4), decimal(charge, 6), count)
        for g, (base, net, charge, count) in enumerate(groups)
    ]
    # Include a plain scalar product, then the same computation with a
    # separate consumer. Neither may lose a NULL or count it as a product.
    return {"sales": table}, {
        "groups": (
            "SELECT g, SUM(price) AS base, SUM(price * (1 - rate)) AS net, "
            "SUM(price * (1 - rate) * (1 + tax)) AS charge, COUNT(*) AS n "
            "FROM sales WHERE units > 2 GROUP BY g ORDER BY g",
            ("g", "base", "net", "charge", "n"), group_rows,
        ),
        "conditional": (
            "SELECT SUM(CASE WHEN units < 6 THEN price * (1 - rate) ELSE 0 END) AS small, "
            "SUM(price * (1 - rate)) AS all_net FROM sales WHERE units > 2",
            ("small", "all_net"), [(decimal(conditional, 4), decimal(net_total, 4))],
        ),
        "product": (
            "SELECT SUM(price * rate) AS total FROM sales WHERE units > 2",
            ("total",), [(decimal(products, 4),)],
        ),
        "repeated_product": (
            "SELECT SUM(price * rate) AS total, COUNT(price * rate) AS n "
            "FROM sales WHERE units > 2",
            ("total", "n"), [(decimal(products, 4), present)],
        ),
    }



def shuffled_amounts():
    """Change input order, names, precision, NULL population and tile boundaries."""
    from random import Random

    import pyarrow as pa

    rng = Random(0xC0FFEE)
    values = []
    totals = {}
    for row in range(4099):
        bucket = rng.choice((0, 0, 0, 1, 2, 3))
        amount = None if bucket == 3 or rng.randrange(9) == 0 else rng.randrange(-99999, 100000)
        rate = None if rng.randrange(7) == 0 else rng.randrange(-999, 1000)
        values.append((bucket, row, amount, rate))
        if row % 5 == 0:
            continue
        group = totals.setdefault(bucket, [0, 0, 0])
        group[2] += 1
        if amount is not None and rate is not None:
            group[0] += amount * (1000 + rate)
            group[1] += 1
    answers = [
        (key, Decimal(total).scaleb(-4) if valid else None, valid, size)
        for key, (total, valid, size) in sorted(totals.items())
    ]
    tables, cases = {}, {}
    for source, names in (
        ("entry", ("sector", "seqno", "basis", "factor")),
        ("reverse_entry", ("partid", "position_id", "nominal", "coef")),
    ):
        key, index, amount, factor = names
        tables[source] = _table(
            names,
            [pa.int64(), pa.int64(), pa.decimal128(11, 1), pa.decimal128(5, 3)],
            [(g, i, None if a is None else Decimal(a).scaleb(-1),
              None if r is None else Decimal(r).scaleb(-3)) for g, i, a, r in values],
        )
        expression = f"{amount} * ({factor} + 1)"
        cases[source] = (
            f"SELECT {key} AS k, SUM({expression}) AS total, COUNT({expression}) AS valid_n, "
            f"COUNT(*) AS n FROM {source} WHERE {index} % 5 <> 0 GROUP BY {key} ORDER BY k",
            ("k", "total", "valid_n", "n"), answers,
        )
        cases[source + "_empty"] = (
            f"SELECT SUM({expression}) AS total, COUNT(*) AS n FROM {source} WHERE {index} < 0",
            ("total", "n"), [(None, 0)],
        )
        values.reverse()
    return tables, cases
