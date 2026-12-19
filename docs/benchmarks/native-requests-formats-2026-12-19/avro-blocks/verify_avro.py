# SPDX-License-Identifier: Apache-2.0
"""Verify the Avro-only change and retain all other saved clocks."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "csv-handoff"))
import verify_csv
from verify_inputs import clocks, formats
import verify_scoped

KIND = "avro"
PAIR = "ca81c5278130471e0279203da044fb0e016b0ab569c22181cbb998ef5f47b455"


def check_batches(before, after):
    reduced = 0
    for old, new in zip(before, after, strict=True):
        if (old.keys() != new.keys()
                or any(old[k] != new[k] for k in old if k != "input_batches")
                or new["row_groups_read"] != new["row_groups_total"]
                or int(new["data_read_requests"]) <= 0):
            raise ValueError("changed source, projection, reads or physical coverage")
        if not int(new["row_groups_read"]) <= int(new["input_batches"]) <= int(old["input_batches"]):
            raise ValueError("unexpected batch count")
        reduced += int(new["input_batches"]) < int(old["input_batches"])
    if (len(after) != 159 or reduced != 156
            or sum(int(r["input_batches"]) for r in before) != 215_608
            or sum(int(r["input_batches"]) for r in after) != 154_301
            or sum(int(r["data_read_bytes"]) for r in after) != 16_655_292_348
            or sum(int(r["rows_decoded"]) for r in after) != 115_007_550):
        raise ValueError("Avro batch coverage differs")


def verified_totals(*, regressions=False):
    totals = verify_csv.verified_totals()
    pair = verify_scoped.Comparison(HERE, KIND, PAIR)
    check_batches(*pair.reader_traces(HERE))
    if regressions:
        pair.increases()
    totals[KIND] = pair.fresh
    return totals


def report(*, regressions=False):
    return clocks.table(verified_totals(regressions=regressions), columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
