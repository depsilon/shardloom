# SPDX-License-Identifier: Apache-2.0
"""Verify just the new direct Vortex population and display the saved comparisons."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "shared-inputs"))
from verify_inputs import check_work, clocks, formats
from verify_scoped import Comparison, validate_pair as check_pair

KIND = "direct-vortex"
PAIR = "9ad2b4d6e52a973aa25680acef1ba9491fbe1e30e8c5f181d287de08e49bd56f"
REGION = "7d4e7ca55d7d707790ce5fea9bf907f878a8589df00abad04a6f5c7c99ee0926"


def validate_pair(pair, run, parent):
    check_pair(pair, run, parent, KIND)


def verified_totals(*, regressions=False):
    comparison = Comparison(HERE, KIND, PAIR)
    sources, new_files = comparison.sources, comparison.new_files
    trace = formats.rows(HERE / "vortex.csv", comparison.pair["trace"])
    work = [r for r in comparison.saved("vortex.csv") if r["format"] != KIND] + trace
    if any(row["format"] != KIND for row in trace):
        raise ValueError("expected only direct Vortex work")
    check_work(comparison.main, comparison.extra, comparison.saved("source-workers.csv"),
               work, comparison.recipe)
    changed = sum(sources[KIND, r["profile"], r["table"]]["sha256"] != r["sha256"] for r in new_files)
    if changed != 8 or comparison.size != 778_184_112:
        raise ValueError("input generation differs")
    region = json.loads(formats.checked(HERE / "region.json", REGION))
    entities = next(r for r in new_files if r["profile"] == "scale" and r["table"] == "entities")
    for key, file in (("parent", sources[KIND, "scale", "entities"]), ("candidate", entities)):
        if region[key]["sha256"] != file["sha256"] or region[key]["bytes"] != int(file["bytes"]):
            raise ValueError("incorrect dictionary source")
    prepared = comparison.recipe["profiles"]["scale"]["sha256"]["vortex"]["entities"]
    if ([region["prepared"]["sha256"]] != prepared
            or region["candidate"]["region"] != region["prepared"]["region"]):
        raise ValueError("different prepared source or region layout")
    for side, count in (("parent", 61), ("candidate", 62)):
        values = [entry for entry in region[side]["region"] if entry["auxiliary_path"] == ["values"]]
        if (len(values) != 1 or values[0]["column_path"] != ["region"]
                or values[0]["unique_referenced_segments"] != count):
            raise ValueError("unexpected dictionary value coverage")
    if regressions:
        comparison.increases()
    comparison.totals[KIND] = comparison.fresh
    return comparison.totals


def report(*, regressions=False):
    return clocks.table(verified_totals(regressions=regressions), columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
