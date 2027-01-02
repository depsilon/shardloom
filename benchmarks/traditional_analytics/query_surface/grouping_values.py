# SPDX-License-Identifier: Apache-2.0
"""Independent ordered answers for grouped single-region and split-region controls."""

from __future__ import annotations


def grouped_values():
    """Place overlapping keys and nullable domains across a short final batch."""
    import pyarrow as pa

    count = 12 * 8192 + 23
    keys, bins, values, labels = [], [], [], []
    low, high = {}, {}
    for i in range(count):
        key = ((i * 7) + (i // 8192) * 3) % 17 - 4
        bucket = i % 16_411
        value = i % 97 - 31 if i % 11 else None
        label = f"v{(i * 3) % 101}" if i % 7 else None
        keys.append(key)
        bins.append(bucket)
        values.append(value)
        labels.append(label)
        totals = low.setdefault(key, [0, set(), set(), 0])
        totals[0] += 1
        many = high.setdefault(bucket, [0, 0, 0])
        many[0] += 1
        if value is not None:
            totals[1].add(value)
            totals[3] += value
            many[1] += 1
            many[2] += value
        if label is not None:
            totals[2].add(label)
    table = pa.table({
        "bucket": pa.array(bins, type=pa.int64()),
        "segment_id": pa.array(keys, type=pa.int64()),
        "amount": pa.array(values, type=pa.int64()),
        "label": pa.array(labels, type=pa.string()),
    })
    return {"events": table}, {
        "small": (
            "SELECT segment_id, COUNT(*) AS n, SUM(amount) AS total FROM events "
            "GROUP BY segment_id ORDER BY segment_id",
            ("segment_id", "n", "total"),
            [(key, x[0], x[3]) for key, x in sorted(low.items())],
        ),
        "overlap": (
            "SELECT segment_id, COUNT(*) AS n, COUNT(DISTINCT amount) AS numbers, "
            "COUNT(DISTINCT label) AS labels FROM events GROUP BY segment_id ORDER BY segment_id",
            ("segment_id", "n", "numbers", "labels"),
            [(key, n, len(nums), len(text)) for key, (n, nums, text, _) in sorted(low.items())],
        ),
        "many": (
            "SELECT bucket, COUNT(*) AS n, COUNT(amount) AS valid, SUM(amount) AS total "
            "FROM events GROUP BY bucket ORDER BY bucket",
            ("bucket", "n", "valid", "total"),
            [(key, n, valid, total if valid else None) for key, (n, valid, total) in sorted(high.items())],
        ),
    }
