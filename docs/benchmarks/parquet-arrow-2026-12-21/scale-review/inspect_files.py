# SPDX-License-Identifier: Apache-2.0
"""Inspect only the two frozen fact files. No runtime, rival or timing code."""

import hashlib
import json
from pathlib import Path
import subprocess
import sys

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq


def require(condition):
    if not condition:
        raise ValueError("unexpected fixture or page layout")


def inspect(path, expected, page_reader):
    require(path.stat().st_size == expected["bytes"])
    with path.open("rb") as stream:
        require(hashlib.file_digest(stream, "sha256").hexdigest() == expected["sha256"])
    source = pq.ParquetFile(path)
    metadata = source.metadata
    n = metadata.num_rows
    groups = metadata.num_row_groups
    require(groups == 20 and n in (1_000_000, 5_000_000))
    width = n // groups
    keys = []
    label_bytes = 0
    matches = []
    winner_bound = []
    for i in range(groups):
        rg = metadata.row_group(i)
        require(rg.num_rows == width)
        for column in range(rg.num_columns):
            c = rg.column(column)
            require(not c.has_column_index and not c.has_offset_index)
        c = rg.column(4)
        require(c.path_in_schema == "label" and c.has_dictionary_page)
        require((c.statistics.min, c.statistics.max) == ("needle_0000", "regular_2047"))
        label_bytes += c.total_compressed_size
        table = source.read_row_group(i, columns=["id", "value", "label"], use_threads=False)
        ids = table["id"].to_numpy()
        require(np.array_equal(ids, np.arange(i * width, (i + 1) * width)))
        values = table["value"].to_numpy()
        require(rg.column(2).statistics.max == int(values.max()))
        winner_bound.append(int(values.max()))
        keys.append(values)
        matches.append(pc.sum(pc.cast(pc.starts_with(table["label"], "needle"), "int64")).as_py())
    values = np.concatenate(keys)
    floor = np.partition(values, n - 100)[n - 100]
    above = np.flatnonzero(values > floor)
    ties = np.flatnonzero(values == floor)
    winners = np.sort(np.concatenate((above, ties[:100 - len(above)])))
    require(len(winners) == 100)
    # Verify page encodings against real headers. Footer encodings can also
    # include PLAIN for the dictionary page itself and do not settle the issue.
    lines = subprocess.check_output([page_reader, path], text=True).splitlines()
    pages = [list(map(int, line.split()[1:])) for line in lines if line.startswith("label ")]
    require(len(pages) == 1)
    count, entries, hit_entries, data_pages, encoded, plain = pages[0]
    require((count, entries, hit_entries, encoded, plain) == (groups, 2048, 64, width, 0))
    return dict(sha256=expected["sha256"], rows_per_group=width, groups=groups,
                compressed_label_bytes=label_bytes, label_data_pages_per_group=data_pages,
                dictionary_entries_per_group=entries, matching_labels_per_dictionary=hit_entries,
                dictionary_encoded_label_rows=encoded * groups, plain_label_rows=plain,
                groups_with_column_or_offset_indexes=0, prefix_matches_by_group=matches,
                group_maxima=winner_bound, hundredth_value=int(floor), maximum_count=int((values == values.max()).sum()),
                winner_groups=np.unique(winners // width).tolist(), last_winner_id=int(winners[-1]))


if __name__ == "__main__":
    root, reader, baseline = map(Path, sys.argv[1:])
    reference = json.loads(baseline.read_bytes())
    result = {}
    for size in ("1000000", "5000000"):
        report = inspect(root / size / "fact.parquet", reference["inputs"][size]["fact.parquet"], reader)
        require(sum(report["prefix_matches_by_group"]) == reference["answers"][size]["prefix_matches"])
        result[size] = report
    print(json.dumps(result, indent=2, sort_keys=True))
