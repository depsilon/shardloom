# SPDX-License-Identifier: Apache-2.0
"""Verify physical input changes and both groups of Vortex observations offline."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "first-use"))
import verify_first_use as baseline
from verify_inputs import clocks, formats, index

RECEIPT = "5fe029ba0153cd7eafb8862d0a54e0171cf6426c061f44f822306cd847db0732"
LAYOUTS = "3948759bee3ee0220c39f6ad9113b7db9ca8af93d81e052daee19dbf8e5a52d7"
DIRECT = "direct-vortex"
SIDES = ("control", "candidate")


def check_runs(proof, saved, run):
    direct = proof["direct"]
    control, candidate = (proof[k] for k in SIDES)
    if (run["attempts"] != 159 or run["status"] != {"passed": 159} or run["controls"] != 53
            or run["formats"] != [DIRECT] or run["source_writers"] != saved["writers"]
            or set(run["commitments"]) != {"controls", "finished", "inputs", "seal"}
            or not all(map(formats.valid_sha, run["commitments"].values()))
            or any(candidate[k] != run[k] for k in ("revision", "tree", "runtime"))
            or control["runtime"] != saved["runtime"]
            or any(control["runtime"][k] == candidate["runtime"][k] for k in ("binary", "library"))):
        raise ValueError("missing direct controls or unmatched builds")
    for run in (control, candidate):
        if (run["attempts"] != 159 or run["passed"] != 159 or run["tolerance_fields"] != 3
                or set(run["commitments"]) != {"freeze", "seal", "plan", "finished", "results"}
                or not all(map(formats.valid_sha, (*run["commitments"].values(), *run["runtime"].values())))):
            raise ValueError("incomplete prepared pass")
    if (any(direct[k] != 159 for k in ("packets", "prior_packets"))
            or any(direct[k] != 3 for k in ("tolerance_fields", "prior_tolerance_fields"))
            or candidate["answer_sha256"] != direct["answer_sha256"]):
        raise ValueError("unequal answers or incomplete direct pass")
    for k in ("declaration_sha256", "answer_sha256"):
        if (not formats.valid_sha(direct[k]) or not formats.valid_sha(candidate[k])
                or direct[k] != direct["prior_" + k] or candidate[k] != control[k]):
            raise ValueError("changed request or result")


def check_sizes(before, after, size):
    left, right = (index(rows, "profile", "table") for rows in (before, after))
    if len(left) != 20 or left.keys() != right.keys():
        raise ValueError("incomplete source pairs")
    for key, r in left.items():
        new = right[key]
        a, b = int(r[size]), int(new[size])
        if (r["rows"] != new["rows"] or b <= 0
                or (b >= a if r["table"] == "fact" else b != a)):
            raise ValueError("unexpected size or row change")


def check_ingest(before, after, proof, recipe):
    check_sizes(before, after, "artifact")
    names = {"entities": "entity", "relationships": "relationship", "products": "product"}
    stable = ("profile", "table", "rows", "batches", "segments", "source", "source_sha256",
              "logical_identity", "writer", "layout")
    profiles = {}
    for a, b in zip(before, after, strict=True):
        p, table = a["profile"], a["table"]
        spec = recipe["profiles"][p]
        if (any(a[k] != b[k] for k in stable)
                or [a["source_sha256"]] != spec["sha256"]["parquet"][table]
                or int(a["rows"]) != spec["spec"][names.get(table, table) + "_rows"]
                or profiles.setdefault(p, a["logical_identity"]) != a["logical_identity"]):
            raise ValueError("ingest inputs, writer or layout changed")
    for side, rows in zip(SIDES, (before, after), strict=True):
        fields = proof[side]["ingest"]
        if (fields["rows"] != 8_005_012 or fields["source"] != 684_217_708
                or any(sum(int(r[k]) for r in rows) != v for k, v in fields.items())):
            raise ValueError("incomplete ingest totals")
        for r in rows:
            if (not all(formats.valid_sha(r[k]) for k in ("logical_identity", "file_sha256",
                                                           "receipt_sha256", "readback_sha256"))
                    or any(int(r[k]) < 0 for k in fields)
                    or int(r["ingest_ms"]) != int(r["prepare_ms"]) + int(r["publish_ms"])):
                raise ValueError("invalid readback or ingest accounting")


def check_layouts(layouts, inputs):
    by_slot = index(layouts, "origin", "side", "profile")
    if len(by_slot) != 16:
        raise ValueError("incomplete offset inventory")
    for origin, sources in inputs.items():
        direct = origin == "direct"
        for side, files in zip(SIDES, sources, strict=True):
            expected = "u16" if side == "candidate" else ("u64" if direct else "i32")
            facts = [r for r in files if r["table"] == "fact"]
            chunks = 0
            for source in facts:
                row = by_slot.get((origin, side, source["profile"]))
                if (not row or row["sha256"] != source["sha256" if direct else "file_sha256"]
                        or row["file_bytes"] != source["bytes" if direct else "artifact"]
                        or row["items_chunks"] != row["detail_chunks"]
                        or int(row["items_chunks"]) < 1):
                    raise ValueError("inventory does not match physical source")
                chunks += int(row["items_chunks"])
                for field in ("items", "detail"):
                    if (row[field + "_offset_type"] != expected
                            or row[field + "_rows"] != source["rows"]
                            or int(row[field + "_segment_bytes"]) <= 0):
                        raise ValueError("offset type or coverage differs")
                if side == "candidate":
                    old = by_slot[origin, "control", source["profile"]]
                    if (old["items_chunks"] != row["items_chunks"]
                            or old["ranked_segments"] != row["ranked_segments"]
                            or any(not 0 < int(row[k]) < int(old[k]) for k in
                                   ("ranked_bytes", "items_segment_bytes", "detail_segment_bytes"))):
                        raise ValueError("changed coverage or no offset reduction")
            if len(facts) != 4 or chunks != 748:
                raise ValueError("partial fact inventory")


def check_slots(rows, reference, seen):
    for row, base in zip(rows, reference, strict=True):
        if (any(row[k] != base[k] for k in ("seq", "profile", "family", "query", "surface", "rows"))
                or row["status"] != "passed" or not 0 <= int(row["peak_reserved_bytes"]) <= 2 << 30):
            raise ValueError("changed slot, outcome or memory limit")
        for k in ("packet_sha256", "start_sha256", "request_sha256"):
            value = row[k]
            if not formats.valid_sha(value) or value in seen:
                raise ValueError("invalid or repeated observation")
            seen.add(value)
    if len(rows) != 159:
        raise ValueError("missing observations")
    return [clocks.phases(r, r) for r in rows]


def totals(rows):
    return tuple(map(sum, zip(*rows, strict=True)))


def verified():
    _, _, pairs = baseline.verified()
    main = [r for r, _, _ in pairs]
    reference = [r for r in main if r["role"] == "prepared"]
    saved = json.loads(formats.checked(baseline.HERE / "runs.json", baseline.RUNS))["candidate"]
    proof = json.loads(formats.checked(HERE / "verified.json", RECEIPT))
    run = json.loads(formats.checked(HERE / "direct-run.json", proof["direct"]["manifest"]))
    check_runs(proof, saved, run)
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))

    def frozen(name):
        return formats.rows(baseline.HERE / "candidate" / name, saved["files"][name])

    def prepared(name):
        return [formats.rows(HERE / f"{side}-{name}.csv", proof[side][name + "_sha256"])
                for side in SIDES]

    ingest = prepared("ingest")
    check_ingest(*ingest, proof, recipe)
    files = frozen("sources.csv")
    direct = formats.rows(HERE / "direct-sources.csv", run["sources"])
    direct_pair = ([r for r in files if r["format"] == DIRECT], direct)
    check_sizes(*direct_pair, "bytes")
    check_layouts(formats.rows(HERE / "layouts.csv", LAYOUTS),
                  {"direct": direct_pair, "prepared": ingest})
    formats.validate_sources([r for r in files if r["format"] != DIRECT] + direct, recipe)
    extra = frozen("formats.csv")
    old = [r for r in extra if r["format"] == DIRECT]
    new = formats.rows(HERE / "direct-observations.csv", run["observations"])
    formats.validate_requests(main, [r for r in extra if r["format"] != DIRECT] + new, denied=None)
    seen = {r["current_packet_sha256"] for r in main}
    seen.update(r[k] for r in extra if r["format"] != DIRECT
                for k in ("packet_sha256", "start_sha256", "request_sha256"))
    groups = [check_slots(rows, reference, seen) for rows in (old, new, *prepared("observations"))]
    a, b, c, d = map(totals, groups)
    if b[1] + d[1] >= a[1] + c[1]:
        raise ValueError("combined engine result does not support retention")
    return groups, reference


def report(*, regressions=False):
    groups, reference = verified()
    if regressions:
        for name, left, right in (("direct", *groups[:2]), ("prepared", *groups[2:])):
            for row, a, b in zip(reference, left, right, strict=True):
                if any(b[i] > a[i] for i in (1, 3, 5)):
                    print(name, row["seq"], row["query"], *(f"{b[i] - a[i]:+.9f}" for i in (1, 3, 5)))
    lines = ["| Clock | Direct before | Direct after | Prepared before | Prepared after |",
             "| --- | ---: | ---: | ---: | ---: |"]
    for label, values in zip(clocks.CLOCKS, zip(*map(totals, groups), strict=True), strict=True):
        lines.append(f"| {label} | " + " | ".join(f"{v:.6f}" for v in values) + " |")
    return "\n".join(lines)


if __name__ == "__main__":
    print(report(regressions="--regressions" in sys.argv))
