# SPDX-License-Identifier: Apache-2.0
"""Verify just the new direct Vortex population and display the saved comparisons."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "shared-inputs"))
from verify_inputs import HERE as PRIOR, RUNS, check_work, clocks, formats, load

KIND = "direct-vortex"
PAIR = "9ad2b4d6e52a973aa25680acef1ba9491fbe1e30e8c5f181d287de08e49bd56f"
REGION = "7d4e7ca55d7d707790ce5fea9bf907f878a8589df00abad04a6f5c7c99ee0926"


def validate_pair(pair, run, parent):
    if (run["formats"] != [KIND] or run["attempts"] != 159 or run["status"] != {"passed": 159}
            or run["controls"] != 53 or pair["packets"] != 159 or pair["prior_packets"] != 159
            or run["source_writers"] != parent["writers"]
            or any(run[k] == parent[k] for k in ("revision", "tree"))
            or set(run["commitments"]) != {"controls", "finished", "inputs", "seal"}
            or not all(map(formats.valid_sha, run["commitments"].values()))
            or pair["parent_manifest"] != parent["archive_evidence"]["export"]
            or pair["tolerance_fields"] != 3 or pair["prior_tolerance_fields"] != 3
            or any(not formats.valid_sha(run["runtime"][k])
                   or run["runtime"][k] == parent["runtime"][k] for k in ("library", "binary"))):
        raise ValueError("wrong comparison, input scope or runtime")
    for key in ("answer_sha256", "declaration_sha256"):
        if not formats.valid_sha(pair[key]) or pair[key] != pair["prior_" + key]:
            raise ValueError("changed declarations or answers")


def report(*, regressions=False):
    parent = json.loads(formats.checked(PRIOR / "runs.json", RUNS))["candidate"]
    pair = json.loads(formats.checked(HERE / "verified.json", PAIR))
    run = json.loads(formats.checked(HERE / "run.json", pair["manifest"]))
    validate_pair(pair, run, parent)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    baseline = formats.rows(formats.BASE / "observations.csv", formats.BASE_OBSERVATIONS)
    partners = formats.rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE)
    main, _, totals, old, sources, hashes = load("candidate", parent, recipe, baseline, partners)

    def saved(name):
        return formats.rows(PRIOR / "candidate" / name, parent["files"][name])

    # Reuse the complete admission checks for all displayed columns. Only
    # direct observations, files and work counters come from this run.
    observations = formats.rows(HERE / "observations.csv", run["observations"])
    new_files = formats.rows(HERE / "sources.csv", run["sources"])
    trace = formats.rows(HERE / "vortex.csv", pair["trace"])
    schedule = [row["seq"] for row in main if row["role"] == "prepared"]
    if ([row["seq"] for row in observations] != schedule
            or any(row["format"] != KIND for row in observations + new_files + trace)
            or any(row["packet_sha256"] in hashes for row in observations)):
        raise ValueError("expected only new, ordered direct Vortex requests")
    extra = [r for r in saved("formats.csv") if r["format"] != KIND] + observations
    files = [r for r in sources.values() if r["format"] != KIND] + new_files
    work = [r for r in saved("vortex.csv") if r["format"] != KIND] + trace
    sizes = formats.validate_sources(files, recipe)
    fresh = formats.validate_requests(main, extra, denied=None)
    check_work(main, extra, saved("source-workers.csv"), work, recipe)
    changed = sum(sources[KIND, r["profile"], r["table"]]["sha256"] != r["sha256"] for r in new_files)
    if changed != 8 or sizes[KIND] != 778_184_112:
        raise ValueError("input generation differs")
    region = json.loads(formats.checked(HERE / "region.json", REGION))
    entities = next(r for r in new_files if r["profile"] == "scale" and r["table"] == "entities")
    for key, file in (("parent", sources[KIND, "scale", "entities"]), ("candidate", entities)):
        if region[key]["sha256"] != file["sha256"] or region[key]["bytes"] != int(file["bytes"]):
            raise ValueError("incorrect dictionary source")
    prepared = recipe["profiles"]["scale"]["sha256"]["vortex"]["entities"]
    if ([region["prepared"]["sha256"]] != prepared
            or region["candidate"]["region"] != region["prepared"]["region"]):
        raise ValueError("different prepared source or region layout")
    for side, count in (("parent", 61), ("candidate", 62)):
        values = [entry for entry in region[side]["region"] if entry["auxiliary_path"] == ["values"]]
        if (len(values) != 1 or values[0]["column_path"] != ["region"]
                or values[0]["unique_referenced_segments"] != count):
            raise ValueError("unexpected dictionary value coverage")
    if not all(fresh[KIND][i] < totals[KIND][i] for i in (1, 3, 5)):
        raise ValueError("complete direct totals do not support retention")
    if regressions:
        for row in observations:
            slot = row["seq"]
            changes = [a - b for a, b in zip(clocks.phases(row, row), old[KIND, slot], strict=True)]
            if any(changes[i] > 0 for i in (1, 3, 5)):
                print(slot, row["query"], *(f"{changes[i]:+.9f}" for i in (1, 3, 5)))
    totals[KIND] = fresh[KIND]
    return clocks.table(totals, columns=formats.COLUMNS)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
