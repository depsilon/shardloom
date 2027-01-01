# SPDX-License-Identifier: Apache-2.0
"""Small independent values and complete result oracles for physical controls."""

from __future__ import annotations


EVENT_COUNT = 32_769
MEASURE_COUNT = 32
LOOKUP_ID = 16_384


def _measure(row_id: int, column: int) -> int:
    """Return a bounded, signed, repeating value from a column-specific formula."""
    return ((row_id * (2 * column + 3) + column * column * 11) % 2_003) - 1_001


def _event(row_id: int) -> tuple[int, ...]:
    return (row_id, row_id % 4_096, row_id % 13,
            *(_measure(row_id, column) for column in range(MEASURE_COUNT)))


def _event_names() -> tuple[str, ...]:
    return ("i", "k", "g", *(f"m{column}" for column in range(MEASURE_COUNT)))


def _label_rows() -> list[tuple[int, int]]:
    rows = []
    tag = 0
    for group in range(13):
        for _ in range(3 + group % 5):
            rows.append((group, tag))
            tag += 1
    return rows


def make_tables() -> dict:
    """Build independent Arrow fixtures with non-null signed 64-bit columns."""
    import pyarrow as pa

    event_names = _event_names()
    columns = [[] for _ in event_names]
    for row_id in range(EVENT_COUNT):
        for values, value in zip(columns, _event(row_id), strict=True):
            values.append(value)
    labels = _label_rows()

    def table(names, values):
        schema = pa.schema([pa.field(name, pa.int64(), nullable=False) for name in names])
        arrays = [pa.array(column, type=pa.int64()) for column in values]
        return pa.Table.from_arrays(arrays, schema=schema)

    return {
        "events": table(event_names, columns),
        "activity": table(("day",), ([i % 365 for i in range(EVENT_COUNT)],)),
        "labels": table(("g", "tag"), ([row[0] for row in labels], [row[1] for row in labels])),
    }


def cases() -> dict:
    """Return SQL, ordered output names, and exact Python-oracle rows per case."""
    event_names = _event_names()
    lookup_row = _event(LOOKUP_ID)
    lookup_sql = "SELECT " + ", ".join(event_names) + f" FROM events WHERE i = {LOOKUP_ID}"

    sums = [0] * MEASURE_COUNT
    key_groups = [[0, 0] for _ in range(4_096)]
    value_groups = [[0, 0] for _ in range(13)]
    ranked = []
    for row_id in range(EVENT_COUNT):
        row = _event(row_id)
        for column in range(MEASURE_COUNT):
            sums[column] += row[3 + column]
        key_state = key_groups[row[1]]
        key_state[0] += 1
        key_state[1] += row[4]  # m1
        group_state = value_groups[row[2]]
        group_state[0] += 1
        group_state[1] += row[5]  # m2
        ranked.append(row)

    sum_aliases = tuple(f"s{column}" for column in range(MEASURE_COUNT))
    sum_sql = "SELECT " + ", ".join(
        f"SUM(m{column}) AS s{column}" for column in range(MEASURE_COUNT)
    ) + " FROM events"

    top_names = ("i", *(f"m{column}" for column in range(30)))
    selected = sorted(ranked, key=lambda row: (-row[3 + 31], row[0]))[4:20]
    top_rows = [tuple(row[index] for index in (0, *range(3, 33))) for row in selected]
    top_sql = ("SELECT i, " + ", ".join(f"m{column}" for column in range(30))
               + " FROM events ORDER BY m31 DESC, i ASC LIMIT 16 OFFSET 4")

    high_rows = [(key, count, total) for key, (count, total) in enumerate(key_groups)]
    high_sql = ("SELECT k, COUNT(*) AS n, SUM(m1) AS total FROM events "
                "GROUP BY k ORDER BY k")

    label_rows = _label_rows()
    labels_by_group = [[0, 0] for _ in range(13)]
    for group, tag in label_rows:
        labels_by_group[group][0] += 1
        labels_by_group[group][1] += tag
    duplicate_rows = []
    constrained_rows = []
    for group, (event_count, measure_total) in enumerate(value_groups):
        copies, tag_total = labels_by_group[group]
        duplicate_rows.append((group, event_count * copies, event_count * tag_total))
        constrained_rows.append((group, measure_total, event_count))

    duplicate_sql = ("SELECT e.g AS g, COUNT(*) AS n, SUM(l.tag) AS tag_sum "
                     "FROM events AS e JOIN labels AS l ON e.g = l.g "
                     "GROUP BY e.g ORDER BY e.g")
    constrained_sql = ("SELECT g, SUM(m2) AS total, COUNT(*) AS n FROM events "
                       "GROUP BY g ORDER BY g")

    return {
        "lookup": (lookup_sql, event_names, [lookup_row]),
        "wide_sum": (sum_sql, sum_aliases, [tuple(sums)]),
        "wide_top": (top_sql, top_names, top_rows),
        "high_groups": (high_sql, ("k", "n", "total"), high_rows),
        "volume_by_day": (
            "SELECT day, COUNT(*) AS n FROM activity GROUP BY day ORDER BY day",
            ("day", "n"),
            [(day, len(range(day, EVENT_COUNT, 365))) for day in range(365)],
        ),
        "duplicates": (duplicate_sql, ("g", "n", "tag_sum"), duplicate_rows),
        "constrained": (constrained_sql, ("g", "total", "n"), constrained_rows),
    }
