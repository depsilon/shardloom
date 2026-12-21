# SPDX-License-Identifier: Apache-2.0
"""Offline first-use comparison. Only the paired 489 determine retention."""
import json
from pathlib import Path
from statistics import median
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "shared-inputs"))
from verify_inputs import KEYS, clocks, formats, index
from verify_scoped import check_reader_counters, retained_reader, validate_pair

RUNS = "e4b257192d1c611a98cc4fbbf86f92db96b1af1fb6259431d3deafcccac9ea1f"
SOURCES = {
    "shared-inputs/candidate": "7aa9fe0c61fe5226fa37fdf30ec337c26c64f483af63ca552c1a5c4c49d8208d",
    "direct-dictionary": "d996d659a954e7cc52e1652b9003432213f2de2fbcdc52bb0594c6c348ed6ca8",
    "avro-blocks": "493ddef0a4368d3cd8c118a547f1ad678199c87131a629b7a49d71f4a731fa9d",
    "csv-handoff": "2ec54dfe7c5714e7cbc9f075cc81c2b84b16b43444fa2e7a2d5e4ec090eac5f7",
}
OWNERS = HERE / "optional-owners"
OWNER_RUNS = "0fa5e544856ba5027555e024997216f1d19382b02b88b6ff4592034952c33577"
REPORT_RUNS = "81f758f27d2583befec4560821058d265e9cf235cce4862a6741742f1e87adf3"
DELIVERY_RUNS = "0c61a9cadec7437653044d15ec4ea0614d594537b7881894e690b475ec985faa"
BINDING_RUNS = "f8838b10eade685d7c313189ffc307c09c41cb26df6e465e4f79c3235e81aa05"
DECLARATION_RUNS = "3e68a8ee7a00e2c8926abca341b1070fe1e4be7219acb5dacce976ffde680127"
WINDOW_RUNS = "b50a38b0b85960b7be03ff045f38ce057d3e0482bd686c3e6d4704500621d693"
JOIN_RUNS = "4fec6ef2550d878d6e95771b790f2b73f3b961831297590230ec5edf4a8029a2"
CODE_RUNS = "7cec8ddfa1e5126131980d9d8159368d8d662e0067e61041d64c07101b043984"
GRANT_RUNS = "bc915afc66bebadd30969a2408a2be28e68f4cdab641c6f20b8d6f1885444973"
OPERATION_RUNS = "88066949e60425feab9110bc6b7406d6e7ac479adb59685de86bf79bf5f4bc52"
MATCH_RUNS = "a48937db8a71505aff659711cd305a045fe4b6f57c6c7ae7a54652cfc4c645aa"
FRAGMENT_RUNS = "294bfd797998e48116dbb6a2ff7d4fefcd5817cfbea85d2e35ba3d8361923933"
COUNT_RUNS = "950a3645bb9a50c0f3536ca0be03ad4db47ca4859434145307cb65ab1bee741e"
MEMBER_RUNS = "0495623c68204850628bb6fbb1b5c95de87ac3d5dc80dfcde84e6c332d0b363e"
POSITION_RUNS = "e9767f21189c4e9fbf49504e275bdf976712e9776dfd9c054b77f96b2cf4ec72"
BOUNDARY_RUNS = "ca41b4c8aef78d7212b3ec5734f31361d86e8bf630d6fff16286fc53fdbc38d3"
SAMPLE_RUNS = "232ea8619768d6dbec4b490b95f2ab5fe6e988fba62831e98ea2bba20fd46ac5"
FRAME_RUNS = "910485db4dba3e9d7556320dc01cb8c84c59f68591e8af682f209f35bed35d56"
LABEL_RUNS = "b43c594852be2b408979d6378cc3db1e54425f3c8b77fe6ce94e974657c48708"
INTEGER_BATCH_RUNS = "f1bbc0f3dbe38fce35dd2e28d1e5458759ea9b2fec5f8e06e574a97083517e23"
KEY_VALUE_RUNS = "e1b6da6329741faa82645625d8a1812bf40752bc0ab1584db449a1d92ef0f42a"
ORC_PAIR = "cada7954e156122a76466a3bd336a53db1798495c8d9ce56fbd42830c59a92b5"
ARCHIVED = {
    # Receipt, retention, and the exact retained parent used for its 489 controls.
    "request-binding": (BINDING_RUNS, False, "row-delivery", DELIVERY_RUNS),
    "thin-declarations": (DECLARATION_RUNS, True, "row-delivery", DELIVERY_RUNS),
    "window-declarations": (WINDOW_RUNS, True, "thin-declarations", DECLARATION_RUNS),
    "join-declarations": (JOIN_RUNS, False, "window-declarations", WINDOW_RUNS),
    "selected-codes": (CODE_RUNS, True, "window-declarations", WINDOW_RUNS),
    "worker-grants": (GRANT_RUNS, True, "selected-codes", CODE_RUNS),
    "lazy-operations": (OPERATION_RUNS, True, "worker-grants", GRANT_RUNS),
    "nullable-matches": (MATCH_RUNS, True, "lazy-operations", OPERATION_RUNS),
    "fragment-facts": (FRAGMENT_RUNS, False, "nullable-matches", MATCH_RUNS),
    "aligned-counts": (COUNT_RUNS, False, "nullable-matches", MATCH_RUNS),
    "shared-members": (MEMBER_RUNS, True, "nullable-matches", MATCH_RUNS),
    "unique-positions": (POSITION_RUNS, True, "shared-members", MEMBER_RUNS),
    "report-owners": (BOUNDARY_RUNS, True, "unique-positions", POSITION_RUNS),
    "key-admission": (SAMPLE_RUNS, False, "report-owners", BOUNDARY_RUNS),
    "frame-actions": (FRAME_RUNS, False, "report-owners", BOUNDARY_RUNS),
    "label-domains": (LABEL_RUNS, False, "report-owners", BOUNDARY_RUNS),
    "integer-batches": (INTEGER_BATCH_RUNS, False, "report-owners", BOUNDARY_RUNS),
    "relational-key-values": (KEY_VALUE_RUNS, True, "report-owners", BOUNDARY_RUNS),
}
OFFSETS = "6672b668f6fc521987625f7bd83b0e530e5efb99f8e6e8ddc68c8630bf291ca8"


def check_archived_parent(runs):
    """The prior candidate supplied 489 controls. Its 636 extra formats stay separate."""
    for name, (digest, _, folder, previous) in ARCHIVED.items():
        trial = json.loads(formats.checked(HERE / name / "runs.json", digest))
        if trial["candidate"]["revision"] == runs["candidate"]["revision"]:
            break
    else:
        raise ValueError("unrecognized archived comparison")
    if trial != runs:
        raise ValueError("changed candidate, parent or checks for the archived comparison")
    saved = json.loads(formats.checked(HERE / folder / "runs.json", previous))
    check_builds(saved, owners=True, archived=folder in ARCHIVED)
    parent, original = runs["parent"], saved["candidate"]
    pairs = ("observations.csv", "public-clocks.csv")
    evidence = ("checks", "native", "native_receipt", "packages", "programs", "runner", "surface_audit")
    if (runs["retained_record"] != previous or runs["reused_native"] != 489
            or runs["installed_packages"] != saved["installed_packages"]
            or runs["candidate"]["answer_digest"] != saved["candidate"]["answer_digest"]
            or runs["checks"]["declarations"] != saved["checks"]["declarations"]
            or any(parent[k] != original[k] for k in ("revision", "tree", "runtime", "original_seal", "paired_digest"))
            or parent["files"] != {k: original["files"][k] for k in pairs}
            or parent["archive_evidence"] != {k: original["archive_evidence"][k] for k in evidence}):
        raise ValueError("archived parent differs from the retained 489")
    return name


def check_builds(runs, *, owners=False, archived=False):
    parent, candidate = runs["parent"], runs["candidate"]
    comparison_name = check_archived_parent(runs) if archived else None
    # Native changes name their control count. Other trials changed only Python.
    native_trials = {
        "window-declarations": 210, "join-declarations": 560, "selected-codes": 560, "worker-grants": 560,
        "nullable-matches": 560, "aligned-counts": 560, "unique-positions": 560, "key-admission": 560,
        "label-domains": 560, "integer-batches": 560, "relational-key-values": 560,
    }
    binaries = {"binary", "library"}
    if set(parent["runtime"]) != binaries or set(candidate["runtime"]) != binaries:
        raise ValueError("missing native executable or library")
    if any((parent["runtime"][key] != candidate["runtime"][key]) != (comparison_name in native_trials) for key in binaries):
        raise ValueError("unexpected change to native runtime")
    schedule = [489, 636] if archived else [489, 489, 636]
    python_controls = {"lazy-operations", "fragment-facts", "shared-members", "report-owners", "frame-actions"}
    controls = 560 if comparison_name in python_controls else native_trials.get(comparison_name, 105)
    if (runs["freeze"] != schedule or runs["controls"] != controls
            or runs["installed_packages"]["files"] != 992 or runs["installed_packages"]["artifacts"] != 41
            or not formats.valid_sha(runs["installed_packages"]["inventory"])
            or parent["revision"] == candidate["revision"] or parent["tree"] == candidate["tree"]
            or parent["paired_digest"] != parent["answer_digest"]
            or candidate["paired_digest"] != parent["answer_digest"]):
        raise ValueError("unpaired source, native binaries, dependencies or answers")
    # The archived pair copied the same files from different venv paths.
    # check_archived_parent checks their normalized inventory and declarations.
    if not archived and any(candidate["archive_evidence"][key] != parent["archive_evidence"][key]
                            for key in ("checks", "packages")):
        raise ValueError("checks or installed package manifest differ")
    for side, size in ((parent, 489), (candidate, 1125)):
        digests = [side["original_seal"], side["answer_digest"], *side["archive_evidence"].values(),
                   *side["runtime"].values()]
        if (any(not formats.valid_sha(h) for h in digests)
                or any(side[k] != size for k in ("attempts", "passed", "native_no_fallback"))
                or side["new_polars"] != 0 or side["reused_polars"] != 318
                or side["workers"] != 2 or side["two_gib_limit"] is not True or side["timeout_seconds"] != 120):
            raise ValueError("incomplete cohort or changed limits")
    # The admission receipt compares against the original four-format files.
    # Four Vortex files later switched offset widths. Check all 20 current
    # digests against the accepted writer separately in check_sources.
    unchanged = dict.fromkeys(formats.EXTRA, 20)
    if owners:
        unchanged["direct-vortex"] = 16
    if (candidate["controls"] != 212 or candidate["sources"] != candidate["files"]["sources.csv"]
            or runs["unchanged_format_files"] != unchanged):
        raise ValueError("format coverage differs")


def check_sources(sources, *, owners=False):
    recipe = json.loads(formats.checked(clocks.ROOT / "native-requests-2026-12-13/requests.json",
                                        clocks.DECLARATIONS))
    formats.validate_sources(sources, recipe)
    previous = {}
    for folder, digest in SOURCES.items():
        previous.update(index(formats.rows(HERE.parent / folder / "sources.csv", digest),
                              "format", "profile", "table"))
    if owners:
        direct = index(formats.rows(HERE.parent / "offset-width/direct-sources.csv", OFFSETS),
                       "format", "profile", "table")
        if (direct.keys() != {k for k in previous if k[0] == "direct-vortex"}
                or sum(r["sha256"] == previous[k]["sha256"] for k, r in direct.items()) != 16):
            raise ValueError("unexpected Vortex writer inputs")
        previous.update(direct)
    current = index(sources, "format", "profile", "table")
    if (previous.keys() != current.keys() or any(
            row[k] != previous[key][k] for key, row in current.items()
            for k in ("original_ipc_sha256", "sha256", "rows", "bytes"))):
        raise ValueError("changed input files")


def check_extension(main, extra, workers):
    order = [(kind, r["seq"]) for kind in formats.EXTRA for r in main if r["role"] == "prepared"]
    if [(r["format"], r["seq"]) for r in extra] != order:
        raise ValueError("format schedule differs")
    if ([(r["format"], r["seq"]) for r in workers] != [k for k in order if k[0] != "direct-vortex"]
            or any(int(r["source_workers"]) not in range(3) for r in workers)):
        raise ValueError("worker coverage or limit differs")
    return formats.validate_requests(main, extra, denied=None)


def _same_files(previous, current):
    """Compare the actual pair. Readback receipts also identify the consuming build."""
    old = index(previous, "format", "profile", "table")
    new = index(current, "format", "profile", "table")
    if len(old) != 80 or new.keys() != old.keys() or any(
        old[key][field] != row[field] for key, row in new.items()
        for field in ("sha256", "original_ipc_sha256", "bytes", "rows")
    ):
        raise ValueError("supplementary inputs differ from retained parent")


def replace_reader(kind, original, replacement):
    by_key = index(replacement, "format", "seq")
    expected = {(r["format"], r["seq"]) for r in original if r["format"] == kind}
    if by_key.keys() != expected:
        raise ValueError(f"unpaired {kind} reader control")
    return [by_key.get((r["format"], r["seq"]), r) for r in original]


def _supplemental_parent(name):
    """Use the retained 636 observations, including any intervening reader-only change."""
    prior = ARCHIVED[name][2]
    digest = ARCHIVED[name][3]
    saved = json.loads(formats.checked(HERE / prior / "runs.json", digest))["candidate"]

    def read(file):
        return formats.rows(HERE / prior / "candidate" / file, saved["files"][file])

    rows, lanes = read("formats.csv"), read("source-workers.csv")
    if name == "worker-grants":
        # The intervening ORC change did not execute the original 489.
        path = HERE.parent / "orc-stripes"
        proof = json.loads(formats.checked(path / "verified.json", ORC_PAIR))
        run = json.loads(formats.checked(path / "run.json", proof["manifest"]))
        validate_pair(proof, run, saved, "orc")
        fresh = formats.rows(path / "observations.csv", run["observations"])
        trace = formats.rows(path / "reader.csv", proof["trace"])
        check_reader_counters("orc", trace, fresh)

        rows = replace_reader("orc", rows, fresh)
        lanes = replace_reader("orc", lanes, trace)
    if name == "relational-key-values":
        # The independent CSV and Avro reader changes left the 489 control unchanged.
        main = read("observations.csv")
        seen = {r["current_packet_sha256"] for r in main}
        for kind in ("csv", "avro"):
            _, pairs = retained_reader(kind, main, saved, read, seen)
            rows = replace_reader(kind, rows, [r for r, _, _ in pairs])
    return rows, lanes, read("sources.csv")


def supplemental_changes(name, main):
    """Keep all slower supplementary clocks separate from the 489 decision."""
    previous, workers, sources = _supplemental_parent(name)
    check_extension(main, previous, workers)
    record = json.loads(formats.checked(HERE / name / "runs.json", ARCHIVED[name][0]))["candidate"]

    def read(file):
        return formats.rows(HERE / name / "candidate" / file, record["files"][file])

    rows, lanes = read("formats.csv"), read("source-workers.csv")
    _same_files(sources, read("sources.csv"))
    check_extension(main, rows, lanes)
    return compare_readers(previous, workers, rows, lanes)


def compare_readers(previous, workers, rows, lanes):
    if len(workers) != 477 or any(a[k] != b[k] for a, b in zip(workers, lanes, strict=True)
                                  for k in ("format", "seq", "source_workers")):
        raise ValueError("source worker coverage changed")
    prior_packets = {row["packet_sha256"] for row in previous}
    pairs = {key: [] for key in formats.EXTRA}
    for old, new in zip(previous, rows, strict=True):
        if (new["packet_sha256"] in prior_packets
                or any(old[k] != new[k] for k in (*KEYS, *formats.COUNTERS))):
            raise ValueError("reused observation or changed reader work")
        pairs[new["format"]].append((new, clocks.phases(old, old), clocks.phases(new, new)))
    if any(len(group) != 159 for group in pairs.values()):
        raise ValueError("incomplete supplementary comparison")
    return pairs


def check_delivery_controls(prior, updated):
    """The two parent blocks use the same Python source and different native exporters."""
    first, second = prior["parent"], updated["parent"]
    if (first["runtime"]["binary"] != second["runtime"]["binary"]
            or first["runtime"]["library"] == second["runtime"]["library"]
            or first["answer_digest"] != second["answer_digest"]
            or prior["installed_packages"] != updated["installed_packages"]
            or prior["checks"]["declarations"] != updated["checks"]["declarations"]):
        raise ValueError("unmatched exporter controls")


def delivery_controls():
    """Show both parent blocks without changing their original prior fields."""
    runs = []
    observations = []
    for name, digest in (("report-imports", REPORT_RUNS), ("row-delivery", DELIVERY_RUNS)):
        folder = HERE / name
        record = json.loads(formats.checked(folder / "runs.json", digest))
        check_builds(record, owners=True)
        runs.append(record)
        files = record["parent"]["files"]
        rows, public = (formats.rows(folder / "parent" / f, files[f])
                        for f in ("observations.csv", "public-clocks.csv"))
        clocks.compare(rows, public, formats.rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE))
        observations.append([(r, clocks.phases(r, p)) for r, p in zip(rows, public, strict=True)])
    check_delivery_controls(*runs)
    pairs = []
    seen = set()
    for (left, before), (right, after) in zip(*observations, strict=True):
        if any(left[k] != right[k] for k in (*KEYS, "role", "polars_saved_seq", "polars_collect_s")):
            raise ValueError("exporter controls cover different requests")
        seen.update((left["current_packet_sha256"], right["current_packet_sha256"]))
        pairs.append((right, before, after))
    if len(seen) != 978 or not all(map(formats.valid_sha, seen)):
        raise ValueError("missing exporter control")
    return pairs


def comparison(*, owners=False, report_imports=False, row_delivery=False, **trials):
    selected = [key.replace("_", "-") for key, enabled in trials.items() if enabled]
    if any(key.replace("_", "-") not in ARCHIVED for key in trials):
        raise ValueError("unrecognized first-use comparison")
    if sum([owners, report_imports, row_delivery]) + len(selected) > 1:
        raise ValueError("choose one first-use comparison")
    if selected:
        name, = selected
        digest, retained, _, _ = ARCHIVED[name]
        return HERE / name, digest, retained
    if row_delivery:
        return HERE / "row-delivery", DELIVERY_RUNS, True
    if report_imports:
        return HERE / "report-imports", REPORT_RUNS, False
    if owners:
        return OWNERS, OWNER_RUNS, True
    return HERE, RUNS, True


def verified(**options):
    folder, digest, retained = comparison(**options)
    current_writer = folder != HERE
    runs = json.loads(formats.checked(folder / "runs.json", digest))
    archived = folder.name in ARCHIVED
    check_builds(runs, owners=current_writer, archived=archived)
    baseline = formats.rows(formats.BASE / "observations.csv", formats.BASE_OBSERVATIONS)
    partners = formats.rows(clocks.SAVED / "lifecycle.csv", clocks.POLARS_LIFECYCLE)
    packets = set()

    def rows(side, name):
        path = folder / side
        if archived and side == "parent":
            path = HERE / ARCHIVED[folder.name][2] / "candidate"
        return formats.rows(path / name, runs[side]["files"][name])

    def load(side):
        data, public = rows(side, "observations.csv"), rows(side, "public-clocks.csv")
        for row, original in zip(data, baseline, strict=True):
            if any(row[k] != original[k] for k in (*KEYS, "role", "polars_saved_seq", "polars_collect_s")):
                raise ValueError("changed original request or comparator")
            packets.add(row["current_packet_sha256"])
        return data, public, clocks.compare(data, public, partners)

    left, before, previous = load("parent")
    right, after, current = load("candidate")
    changes = clocks.paired_changes(left, before, right, after)
    if ((changes["all"].delta[-1] < 0) != retained or any(
            previous[k] != current[k] for k in ("polars-parquet", "polars-arrow-ipc"))):
        raise ValueError("recorded retention or saved partner differs")
    check_sources(rows("candidate", "sources.csv"), owners=current_writer)
    extra = rows("candidate", "formats.csv")
    current.update(check_extension(right, extra, rows("candidate", "source-workers.csv")))
    packets.update(r["packet_sha256"] for r in extra)
    if len(packets) != 489 + 1125 or not all(map(formats.valid_sha, packets)):
        raise ValueError("repeated or missing observation")
    pairs = [(row, clocks.phases(prior, old), clocks.phases(row, new))
             for prior, old, row, new in zip(left, before, right, after, strict=True)]
    return current, changes, pairs


def cli_history(*, through="lazy-operations"):
    """Each original first-use run once. Later pairs reuse an earlier parent."""
    inputs = [
        (HERE, RUNS), (OWNERS, OWNER_RUNS), (HERE / "report-imports", REPORT_RUNS),
        (HERE / "row-delivery", DELIVERY_RUNS),
        *((HERE / name, digest) for name, (digest, *_) in ARCHIVED.items()),
    ]
    history = []
    seen = set()
    for folder, digest in inputs:
        record = json.loads(formats.checked(folder / "runs.json", digest))
        for side in (("candidate",) if folder.name in ARCHIVED else ("parent", "candidate")):
            run = record[side]
            rows = formats.rows(folder / side / "observations.csv", run["files"]["observations.csv"])
            public = formats.rows(folder / side / "public-clocks.csv", run["files"]["public-clocks.csv"])
            controls = []
            for row, extra in zip(rows, public, strict=True):
                if row["surface"] != "cli_sql":
                    continue
                packet = row["current_packet_sha256"]
                if (row["role"] != "interface" or row["current_status"] != "passed"
                        or packet in seen or packet != extra["current_packet_sha256"]
                        or row["seq"] != extra["seq"] or not formats.valid_sha(packet)):
                    raise ValueError("changed CLI observation")
                seen.add(packet)
                controls.append((row["seq"], row["query"], clocks.phases(row, extra)[2]))
            if [(seq, query) for seq, query, _ in controls] != [
                    ("795", "join"), ("799", "top_k"), ("803", "window")]:
                raise ValueError("missing CLI launch control or changed order")
            history.append((run["runtime"]["binary"], run["revision"], [v for _, _, v in controls]))
        if folder.name == through:
            return history
    raise ValueError("unknown first-use comparison")


def _clock_lines(pairs):
    for i, clock in enumerate(clocks.CLOCKS):
        a, b = (sum(pair[j][i] for pair in pairs) for j in (1, 2))
        faster = sum(after[i] < before[i] for _, before, after in pairs)
        yield f"{clock}  {a:.6f} → {b:.6f}  {faster} faster"


def _join_lines(folder, pairs):
    """Check direct and prepared joins independently against the same retained parent."""
    def direct(name):
        runs = json.loads(formats.checked(HERE / name / "runs.json", ARCHIVED[name][0]))
        rows = formats.rows(HERE / name / "candidate/formats.csv", runs["candidate"]["files"]["formats.csv"])
        return [r for r in rows if r["format"] == "direct-vortex"]

    parent = ARCHIVED[folder.name][2]
    prepared = [pair for pair in pairs if pair[0]["role"] == "prepared"]
    current = []
    for (base, _, _), old, new in zip(prepared, direct(parent), direct(folder.name), strict=True):
        if any(base[k] != old[k] or old[k] != new[k] for k in ("seq", "profile", "family", "query", "surface")):
            raise ValueError("direct Vortex comparison order changed")
        current.append((new, clocks.phases(old, old), clocks.phases(new, new)))
    for label, rows in (("Prepared", prepared), ("Direct", current)):
        joins = [p for p in rows if p[0]["family"] in {"joins", "multiway_joins"}]
        yield from ("", f"{label} Vortex joins ({len(joins)})")
        yield from _clock_lines(joins)
        (_, first, second), = (p for p in joins if p[0]["seq"] == "791")
        yield f"791 engine  {first[1]:.6f} → {second[1]:.6f}"
        if folder.name == "nullable-matches":
            for seq, name in (("705", "entity_left_group"), ("709", "full_outer_group")):
                (_, first, second), = (
                    p for p in joins if p[0]["seq"] == seq and p[0]["query"] == name
                )
                yield f"{seq} {name} engine  {first[1]:.6f} → {second[1]:.6f}"


def report(*, regressions=False, **options):
    folder, _, _ = comparison(**options)
    row_delivery = folder.name == "row-delivery"
    totals, changes, pairs = verified(**options)
    lines = [clocks.table(totals, columns=formats.COLUMNS), "", "Original 489, including controls"]
    lines.extend(_clock_lines(pairs))
    for name, group in changes.items():
        lines.append(f"{name} ({group.count})  engine {group.delta[1]:+.6f}  workflow {group.delta[5]:+.6f}")
    frames = [p for p in pairs if p[0]["role"] != "interface" and p[0]["surface"] == "dataframe"]
    medians = [median(p[j][0] for p in frames) * 1000 for j in (1, 2)]
    lines.append(f"DataFrame setup median  {medians[0]:.3f} → {medians[1]:.3f} ms")
    if folder.name == "join-declarations":
        joined = [p for p in frames if p[0]["family"] in {"joins", "multiway_joins"}]
        lines.extend(["", f"DataFrame named joins ({len(joined)})"])
        lines.extend(_clock_lines(joined))
    if folder.name in {"unique-positions", "key-admission", "label-domains", "relational-key-values"}:
        joined = [p for p in pairs if p[0]["role"] != "interface"
                  and p[0]["family"] in {"joins", "multiway_joins"}]
        scale = [p for p in joined if p[0]["profile"] == "scale"]
        if len(joined) != 102 or [p[0]["seq"] for p in scale] != ["759", "762", "791"]:
            raise ValueError("changed join cohort or scale controls")
        lines.extend(["", "Joins on original inputs (102)", *_clock_lines(joined),
                      "", "Five-million-row joins (3)", *_clock_lines(scale)])
    if folder.name in {"selected-codes", "nullable-matches", "unique-positions", "key-admission", "label-domains", "relational-key-values"}:
        lines.extend(_join_lines(folder, pairs))
    if folder.name in {"shared-members", "report-owners", "frame-actions"}:
        dataframes = [p for p in pairs if p[0]["surface"] == "dataframe"]
        if len(dataframes) != 459:
            raise ValueError("changed DataFrame setup controls")
        lines.extend(["", "All DataFrame requests (459)", *_clock_lines(dataframes)])
    if folder.name == "relational-key-values":
        for family, count in (("grouped_aggregation", 90), ("sets", 36)):
            section = [p for p in pairs if p[0]["role"] != "interface" and p[0]["family"] == family]
            if len(section) != count:
                raise ValueError("changed relational key workloads")
            lines.extend(["", f"{family} ({count})", *_clock_lines(section)])
    if folder.name in {"aligned-counts", "integer-batches", "relational-key-values"}:
        counts = [p for p in pairs if p[0]["query"] == "high_cardinality_group"]
        largest = [p for p in counts if p[0]["profile"] == "scale"]
        other = [p for p in pairs if p[0]["query"] != "high_cardinality_group"]
        if (len(counts) != 12 or len(other) != 477
                or [p[0]["seq"] for p in largest] != ["742", "750", "789"]):
            raise ValueError("changed count workloads or scales")
        for title, selected in (("High-cardinality counts", counts),
                                ("Five-million-row counts", largest),
                                ("Other original requests", other)):
            lines.extend(["", f"{title} ({len(selected)})", *_clock_lines(selected)])
    supplementary = {}
    # From the worker trial onward all extra inputs have a paired control.
    has_extra = folder.name in ARCHIVED and folder.name not in {
        "request-binding", "thin-declarations", "window-declarations", "join-declarations", "selected-codes",
    }
    if has_extra:
        supplementary = supplemental_changes(folder.name, [r for r, _, _ in pairs])
        lines.extend(["", "Supplementary inputs identical to the paired parent (80/80)"])
        reduced = [p for p in pairs if p[0]["seq"] != "795"]
        lines.extend(["", "Sensitivity only, first CLI launch removed (488)", *_clock_lines(reduced)])
        for name, records in supplementary.items():
            lines.extend(["", f"{name} supplementary ({len(records)})", *_clock_lines(records)])
        extra = [p for records in supplementary.values() for p in records]
        lines.extend(["", "Supplementary only (636)", *_clock_lines(extra),
                      "", "All requests against the latest input controls (1125)", *_clock_lines(pairs + extra)])
    if has_extra or folder.name in {"window-declarations", "join-declarations", "selected-codes"}:
        lines.extend(["", "CLI time outside the engine in public collection (ms)",
                      "Executable   Source       795 join   799 top-K   803 window"])
        for binary, source, values in cli_history(through=folder.name):
            lines.append(f"{binary[:10]}   {source[:10]} " + " ".join(f"{v * 1000:10.3f}" for v in values))
    if row_delivery:
        controls = delivery_controls()
        lines.extend(["", "Rust exporter, prior and current controls on unchanged Python"])
        lines.extend(_clock_lines(controls))
        combined = [(row, prior, after)
                    for (_, prior, _), (row, _, after) in zip(controls, pairs, strict=True)]
        lines.extend(["", "Combined change against the previous retained source"])
        lines.extend(_clock_lines(combined))
    if regressions:
        comparisons = [("Original 489" if supplementary else "Setup", pairs), *supplementary.items()]
        if row_delivery:
            comparisons.extend([("Exporter", controls), ("Combined", combined)])
        for name, records in comparisons:
            lines.extend(["", name])
            for row, left, right in records:
                for label, a, b in zip(clocks.CLOCKS, left, right, strict=True):
                    if b > a:
                        lines.append(f"{row['seq']} {row['format']} {row['query']} {label} +{b-a}")
    return "\n".join(lines)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--regressions", action="store_true", help="Show every slower clock and request.")
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--report-imports", action="store_true", help="Verify the dropped report import change.")
    group.add_argument("--row-delivery", action="store_true", help="Verify setup with the new Rust row exporter.")
    group.add_argument("--request-binding", action="store_true", help="Compare request binding with the retained build.")
    group.add_argument("--thin-declarations", action="store_true", help="Verify the shared declaration trial.")
    group.add_argument("--window-declarations", action="store_true", help="Verify typed windows and first collection.")
    group.add_argument("--join-declarations", action="store_true", help="Verify named join declarations.")
    group.add_argument("--selected-codes", action="store_true", help="Verify reference checks on discarded text.")
    group.add_argument("--worker-grants", action="store_true", help="Verify shared worker and reader controls.")
    group.add_argument("--lazy-operations", action="store_true", help="Verify deferred Python operations.")
    group.add_argument("--nullable-matches", action="store_true", help="Check outer join coverage and saved inputs.")
    group.add_argument("--fragment-facts", action="store_true", help="Verify the shared declaration checks.")
    group.add_argument("--aligned-counts", action="store_true", help="Verify the count merge and retained input controls.")
    group.add_argument("--shared-members", action="store_true", help="Verify the deferred adapter declarations.")
    group.add_argument("--unique-positions", action="store_true", help="Verify the unique build position trial.")
    group.add_argument("--report-owners", action="store_true", help="Verify the report and command dependency trial.")
    group.add_argument("--key-admission", action="store_true", help="Verify the inline key sample trial.")
    group.add_argument("--frame-actions", action="store_true", help="Verify deferred frame edits, inspection and command transport.")
    group.add_argument("--label-domains", action="store_true", help="Verify the resident Vortex dictionary trial.")
    group.add_argument("--integer-batches", action="store_true", help="Verify traversal of integer group and set keys.")
    group.add_argument("--relational-key-values", action="store_true", help="Verify shared value comparison and hashing.")
    group.add_argument("--owners", action="store_true", help="Verify deferred Python owners on the new writer.")
    print(report(**vars(parser.parse_args())))
