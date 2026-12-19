# SPDX-License-Identifier: Apache-2.0
"""Verify the CSV-only change and retain the other formats' saved clocks."""
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "direct-dictionary"))
import verify_direct
from verify_inputs import clocks, formats
import verify_scoped

KIND = "csv"
PAIR = "9fffaf094a2880d272243b0755851a74568ae54ee46a6593b609e153f31b30b3"
VARIABLE = ("data_read_bytes", "input_batches", "data_read_requests")


def check_reuse(before, after, previous, current):
    reduced = []
    for old, new, a, b in zip(before, after, previous, current, strict=True):
        if any(old[k] != new[k] for k in old if k not in VARIABLE):
            raise ValueError("changed input, projection or physical coverage")
        if old != new:
            if (not all(int(new[k]) < int(old[k]) for k in VARIABLE)
                    or clocks.phases(b, b)[1] >= clocks.phases(a, a)[1]):
                raise ValueError("unexpected change in work or engine time")
            reduced.append(new)
    if (len(reduced) != 59 or sum(r["data_read_bytes"] == "0" for r in reduced) != 58
            or sum(int(r["data_read_bytes"]) for r in before) != 44_971_251_946
            or sum(int(r["data_read_bytes"]) for r in after) != 22_445_147_097
            or sum(int(r["schema_discovery_read_bytes"]) for r in after) != 58_671_985_254):
        raise ValueError("CSV handoff coverage differs")


def verified_totals(*, regressions=False):
    totals = verify_direct.verified_totals()
    pair = verify_scoped.Comparison(HERE, KIND, PAIR)
    before, after = pair.reader_traces(HERE)
    check_reuse(before, after, pair.previous, pair.observations)
    if regressions:
        pair.increases()
    totals[KIND] = pair.fresh
    return totals


def report(*, regressions=False):
    return clocks.table(verified_totals(regressions=regressions), columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
