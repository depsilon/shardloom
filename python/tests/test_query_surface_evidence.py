# SPDX-License-Identifier: Apache-2.0
"""Corruption controls for the corpus, reusable inputs and diagnostic summaries."""
from __future__ import annotations

from copy import deepcopy
import csv
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "benchmarks" / "traditional_analytics"))
sys.path.insert(0, str(ROOT / "scripts"))

from query_surface.corpus import corpus
from query_surface.datasets import DatasetSpec, SCHEMAS, GENERATOR_VERSION, file_hash
from query_surface.diagnostics import extract
from query_surface.evidence import identity, no_fallback, preparation_fields, validate_dataset, validate_prepared
from query_surface.evidence import COMPUTATION_FIELDS, COMPUTATION_V1_FIELDS, validate_computation
from query_surface.reservation_evidence import ALLOCATION_SCOPE, OBSERVED, SESSION_SCOPE, collect_memory
from query_surface.reference import scalar
from query_surface.report import summarize
from query_surface.semantics import ResultType, schema_record
from query_surface.specification import Expression


def write(path, value):
    path.write_text(json.dumps(value))
    return path


class QueryEvidenceTests(unittest.TestCase):
    def test_completed_computation_counts_use_their_own_domains(self):
        values = dict.fromkeys(COMPUTATION_FIELDS, 0) | dict(
            publication_rows=4, publication_batches=1, decimal_block_values=6, decimal_block_rows=9,
            expression_bounded_product_rows=12, expression_decimal_rows=24,
            aggregate_column_reuses=1, aggregate_column_resolutions=2,
            matched_group_ordinal_rows=0, match_frame_rows=0,
            existing_group_matches=12, merge_mapping_entries=12,
            row_location_binary_searches=0, row_location_searches=1,
            matched_key_binary_searches=1, matched_key_segment_lookups=1,
        )
        validate_computation(values, 4, 1)
        for key, bad in (("publication_rows", 3), ("publication_batches", 2),
                         ("decimal_block_values", 10), ("expression_decimal_rows", 11),
                         ("aggregate_column_reuses", 3), ("matched_group_ordinal_rows", 1),
                         ("existing_group_matches", 13), ("row_location_binary_searches", 2),
                         ("matched_key_segment_lookups", 0), ("aggregate_batches", True),
                         ("aggregate_batches", -1), ("aggregate_batches", 2**64)):
            with self.subTest(key=key, bad=bad), self.assertRaises(ValueError):
                validate_computation(values | {key: bad}, 4, 1)
        del values["match_frame_rows"]
        with self.assertRaises(ValueError):
            validate_computation(values, 4, 1)

    def test_computation_schema_requires_every_counter_in_the_bound_version(self):
        source = (ROOT / "shardloom-vortex/src/native_physical_observation.rs").read_text()
        block = source.split("counters!(Computation {", 1)[1].split("}", 1)[0]
        declared = {s.strip() for s in block.split(",") if s.strip()}
        self.assertEqual(declared, COMPUTATION_FIELDS)
        values = dict.fromkeys(declared, 0) | {"publication_batches": 1}
        validate_computation(values, 0, 1)
        for field in declared:
            with self.subTest(missing=field), self.assertRaises(ValueError):
                validate_computation({k: v for k, v in values.items() if k != field}, 0, 1)
        for key, value in (("unknown", 0), ("short_group_hits", 1),
                           ("short_group_prepared_rows", 1), ("short_group_dictionary_rows", 1),
                           ("grouped_additive_blocks", 1), ("short_group_prepared_spans", 1),
                           ("short_group_direct_spans", 1), ("aggregate_batches", None),
                           ("aggregate_batches", "unavailable")):
            with self.subTest(field=key, value=value), self.assertRaises(ValueError):
                validate_computation(values | {key: value}, 0, 1)
        for version in ("computation-v1", "computation-v2", "unknown"):
            with self.assertRaises(ValueError):
                validate_computation(values, 0, 1, schema=version)
        for rows, batches in ((False, 1), (0, True), (0, 1.0)):
            with self.assertRaises(ValueError):
                validate_computation(values, rows, batches)

    def test_decimal_tiles_have_two_operations_and_one_literal_per_row(self):
        values = dict.fromkeys(COMPUTATION_FIELDS, 0) | dict(
            publication_batches=1, expression_decimal_rows=514, expression_decimal_passes=1,
            expression_decimal_literal_rows=257, expression_decimal_tile_rows=257,
        )
        validate_computation(values, 0, 1)
        for key, value in (("expression_decimal_rows", 513),
                           ("expression_decimal_literal_rows", 256),
                           ("expression_decimal_tile_rows", 258)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_computation(values | {key: value}, 0, 1)
        direct = values | dict(expression_decimal_rows=515, expression_decimal_direct_rows=1)
        validate_computation(direct, 0, 1)
        with self.assertRaises(ValueError):
            validate_computation(values | {"expression_decimal_direct_rows": 1}, 0, 1)
        del values["expression_decimal_direct_rows"]
        del values["expression_decimal_tile_rows"]
        with self.assertRaises(ValueError):
            validate_computation(values, 0, 1)
        validate_computation(values, 0, 1, schema="computation-v2")
        with self.assertRaises(ValueError):
            validate_computation(values | {"short_group_hits": 1}, 0, 1, schema="computation-v2")

    def test_native_memory_evidence_requires_one_exclusive_collection(self):
        before = dict(native_owner_initialized=True, memory_limit_bytes=4096,
                      peak_reserved_bytes=3072, reserved_bytes=1024, completed_executions=1,
                      allocation_sequence=7, allocation_start_reserved_bytes=0)
        after = before | dict(allocation_peak_reserved_bytes=768, reserved_bytes=384,
                              completed_executions=2, allocation_sequence=8,
                              allocation_start_reserved_bytes=256)
        fields = dict(execution_resource_memory_observation_scope=SESSION_SCOPE,
                      execution_resource_allocation_memory_observation_scope=ALLOCATION_SCOPE,
                      execution_resource_admitted_memory_bytes="4096")
        for key in ("reserved_bytes", "peak_reserved_bytes", "allocation_peak_reserved_bytes",
                    "allocation_sequence", "allocation_start_reserved_bytes"):
            fields[OBSERVED + key] = str(after[key])
        record = collect_memory(fields, before, after)
        self.assertEqual(record["execution_peak_bytes"], 768)
        self.assertEqual(record["session_peak_bytes"], 3072)
        self.assertEqual(record["retained_before_call_bytes"], 1024)
        self.assertEqual(record["retained_start_bytes"], 256)
        self.assertEqual(record["incremental_peak_above_start_bytes"], 512)
        self.assertEqual(record["retained_at_completion_bytes"], 384)
        self.assertIsNone(record["output_retained_bytes"])
        self.assertIsNone(record["untracked_bytes"])
        for bad in ({"completed_executions": 3}, {"allocation_peak_reserved_bytes": 512},
                    {"peak_reserved_bytes": 768}, {"reserved_bytes": 0},
                    {"native_owner_initialized": False}, {"memory_limit_bytes": 2048}):
            with self.subTest(after=bad), self.assertRaises(ValueError):
                collect_memory(fields, before, after | bad)
        for bad in ({"reserved_bytes": 3200}, {"reserved_bytes": None}, {"peak_reserved_bytes": 3500},
                    {"allocation_sequence": 8}, {"allocation_sequence": 6},
                    {"native_owner_initialized": False}, {"memory_limit_bytes": 2048}):
            with self.subTest(before=bad), self.assertRaises(ValueError):
                collect_memory(fields, before | bad, after)
        for bad in ({"execution_resource_memory_observation_scope": "unknown"},
                    {OBSERVED + "peak_reserved_bytes": "unavailable"},
                    {OBSERVED + "allocation_start_reserved_bytes": None},
                    {OBSERVED + "allocation_sequence": "1"},
                    {OBSERVED + "allocation_peak_reserved_bytes": True}):
            with self.subTest(fields=bad), self.assertRaises(ValueError):
                collect_memory(fields | bad, before, after)

    def test_arithmetic_archive_reconciles_every_prepared_and_elided_value(self):
        evidence = ROOT / "docs/benchmarks/evidence/shared-computation-2027-01-01"

        def archive(version, *files):
            work = {}
            for filename in files:
                with (evidence / filename).open(newline="") as source:
                    reader = csv.DictReader(source)
                    self.assertEqual(len(reader.fieldnames), len(set(reader.fieldnames)))
                    for raw in reader:
                        key = raw.pop("provider"), raw.pop("control")
                        self.assertNotIn(key, work)
                        rows = int(raw.pop("output_rows"))
                        batches = int(raw.pop("relational_output_batches"))
                        counters = {k: int(v) for k, v in raw.items()}
                        validate_computation(counters, rows, batches, schema=version)
                        work[key] = counters
            return work

        before = archive("computation-v2", "computation-v2.csv", "arithmetic-before.csv")
        after = archive("computation-v3", "computation-v3.csv")
        self.assertEqual(len(after), 148)
        self.assertEqual(set(after), set(before))
        for key, current in after.items():
            with self.subTest(key=key):
                old = before[key]
                for name in ("expression_decimal_rows", "expression_output_reuses",
                             "decimal_block_rows", "aggregate_states_created", "group_ordinal_rows",
                             "aggregate_output_rows", "match_frame_rows", "publication_rows"):
                    self.assertEqual(old[name], current[name], name)
                tiled = current["expression_decimal_tile_rows"]
                direct = current["expression_decimal_direct_rows"]
                batches = current["aggregate_batches"]
                passes = old["expression_decimal_passes"] - current["expression_decimal_passes"]
                self.assertEqual(passes > 0, bool(tiled))
                self.assertGreaterEqual(passes, 0)
                self.assertEqual(old["expression_result_rows"] - current["expression_result_rows"],
                                 tiled + direct)
                self.assertEqual(old["aggregate_value_preparations"] - current["aggregate_value_preparations"],
                                 batches if direct else 0)
                self.assertEqual(old["numeric_arrays_built"] - current["numeric_arrays_built"],
                                 passes + (batches if direct else 0))
                if tiled or direct:
                    self.assertEqual(old["numeric_value_bytes_built"] - current["numeric_value_bytes_built"],
                                     16 * (tiled + direct))
        for provider in ("parquet", "vortex", "orc", "ipc"):
            work = {name: row for (kind, name), row in after.items() if kind == provider}
            q01 = work["q01"]
            self.assertEqual(q01["aggregate_output_rows"], 4)
            self.assertEqual(q01["expression_decimal_tile_rows"], 2 * 4_812_139)
            self.assertEqual(q01["expression_decimal_passes"], 2 * q01["aggregate_batches"])
            self.assertEqual(q01["aggregate_column_reuses"], 2 * q01["aggregate_batches"])
            self.assertEqual(q01["expression_output_reuses"], 3 * q01["aggregate_batches"])
            self.assertEqual(q01["numeric_value_bytes_built"], 153_988_520)
            self.assertEqual(work["q06"]["expression_decimal_direct_rows"], 92_903)
            self.assertEqual(work["q12"]["expression_decimal_rows"], 0)
            self.assertEqual(work["q14"]["expression_decimal_tile_rows"], 72_324)
            self.assertEqual(work["product"]["expression_decimal_direct_rows"], 21_858)
            self.assertEqual(work["product"]["numeric_arrays_built"], 0)
            self.assertEqual(work["repeated_product"]["expression_decimal_direct_rows"], 0)
            self.assertEqual(work["repeated_product"]["expression_output_reuses"],
                             work["repeated_product"]["aggregate_batches"])
            self.assertEqual(work["conditional"]["expression_decimal_tile_rows"], 32_787)
            self.assertEqual(work["groups"]["expression_decimal_tile_rows"], 43_716)
            for prefix in ("", "reverse_"):
                self.assertEqual(work[prefix + "entry"]["expression_decimal_tile_rows"], 3279)
                self.assertEqual(work[prefix + "entry_empty"]["expression_decimal_tile_rows"], 0)

    def test_held_arithmetic_stages_preserve_arithmetic_and_publication(self):
        path = ROOT / "docs/benchmarks/evidence/shared-computation-2027-01-01/arithmetic-stages.csv"
        with path.open(newline="") as source:
            entries = list(csv.DictReader(source))
        self.assertEqual([(r["revision"], int(r["stage"])) for r in entries],
                         [(v, i) for v in ("before", "after") for i in range(1, 8)])
        for first, second in zip(entries[:7], entries[7:], strict=True):
            self.assertEqual(first["expression_decimal_tile_rows"], "")
            stage = int(first["stage"])
            a = {k: int(v) for k, v in first.items() if k not in {"revision", "expression_decimal_tile_rows"}}
            b = {k: int(second[k]) for k in a}
            tiles = int(second["expression_decimal_tile_rows"])
            self.assertEqual(tiles, max(0, stage - 5) * 23_846)
            self.assertEqual((a["aggregate_value_rows"], a["aggregate_output_rows"]), (23_846, 12))
            self.assertEqual(a["expression_decimal_rows"], 2 * tiles)
            self.assertEqual(a["expression_decimal_passes"], 2 * b["expression_decimal_passes"])
            expected = dict(a)
            expected["expression_decimal_passes"] //= 2
            expected["numeric_arrays_built"] -= expected["expression_decimal_passes"]
            expected["expression_result_rows"] -= tiles
            expected["numeric_value_bytes_built"] -= 16 * tiles
            self.assertEqual(b, expected)
        self.assertEqual((b["expression_output_reuses"], b["numeric_arrays_built"],
                          b["numeric_value_bytes_built"]), (85, 52, 953_864))

    def test_installed_reservation_boundaries_and_complete_computation_archive(self):
        evidence = ROOT / "docs/benchmarks/evidence/shared-computation-2027-01-01"
        for version, count, records in (("computation-v2", 72, "reservations.csv"),
                                        ("computation-v3", 74, "arithmetic-reservations.csv")):
            with self.subTest(schema=version):
                self.check_installed_archive(evidence, version, count, records)

    def check_installed_archive(self, evidence, version, count, records):
        with (evidence / f"{version}.csv").open(newline="") as source:
            archive = csv.DictReader(source)
            fields = set(archive.fieldnames) - {
                "control", "provider", "output_rows", "relational_output_batches",
            }
            self.assertEqual(len(archive.fieldnames), 4 + count)
            self.assertEqual(len(fields), count)
            expected = {}
            for row in archive:
                key = row["provider"], row["control"]
                self.assertNotIn(key, expected)
                expected[key] = int(row["output_rows"])
                validate_computation({k: int(row[k]) for k in fields}, expected[key],
                                     int(row["relational_output_batches"]), schema=version)
        operators = {"constrained", "duplicates", "high_groups", "lookup", "volume_by_day",
                     "wide_sum", "wide_top"}
        analytical = {f"q{i:02}" for i in range(1, 23)}
        generated = {}
        if version == "computation-v3":
            generated = {name: "arithmetic" for name in ("groups", "conditional", "product", "repeated_product")}
            generated.update({name: "shuffled_amounts" for name in (
                "entry", "entry_empty", "reverse_entry", "reverse_entry_empty")})
        self.assertEqual(set(expected), {(p, c) for p in ("parquet", "vortex", "orc", "ipc")
                                          for c in operators | analytical | set(generated)})
        prior = {}
        isolated = {}
        with (evidence / records).open(newline="") as source:
            for row in csv.DictReader(source):
                name, session = row["request"], row["session"]
                start = int(row["retained_start_bytes"])
                execution = int(row["execution_peak_bytes"])
                lifetime = int(row["session_peak_bytes"])
                end = int(row["retained_at_completion_bytes"])
                sequence = int(row["allocation_sequence"])
                self.assertEqual(execution, int(row["allocation_peak_bytes"]))
                self.assertLessEqual(max(start, end), execution)
                self.assertLessEqual(execution, lifetime)
                self.assertEqual(int(row["incremental_peak_above_start_bytes"]), execution - start)
                self.assertEqual(row["untracked_bytes"], "")
                if row["process_rss_after_collect_bytes"]:
                    self.assertGreater(int(row["process_rss_after_collect_bytes"]), 0)
                prior_sequence, prior_peak = prior.get(session, (0, 0))
                self.assertGreater(sequence, prior_sequence)
                self.assertGreaterEqual(lifetime, prior_peak)
                prior[session] = sequence, lifetime
                if row["cohort"] == "isolation":
                    self.assertEqual(start, int(row["retained_before_call_bytes"]))
                    self.assertGreater(end, start)
                    self.assertEqual(end - start, int(row["output_retained_bytes"]))
                    self.assertNotIn((session, name), isolated)
                    isolated[session, name] = int(row["output_rows"]), execution, lifetime
                else:
                    if name in generated:
                        self.assertEqual(row["cohort"], "inputs")
                        provider = session.removesuffix("_" + generated[name])
                    else:
                        self.assertEqual(row["cohort"], "all" if name in analytical else "ops")
                        provider = session.removesuffix("_" + name)
                    self.assertEqual(int(row["output_rows"]), expected.pop((provider, name)))
                    self.assertEqual(row["output_retained_bytes"], "")
        self.assertFalse(expected)
        large, small = isolated["large", "1"], isolated["small", "1"]
        self.assertEqual((large[0], small[0], len(isolated)), (196609, 257, 6))
        self.assertLess(small[1], large[1])
        self.assertGreaterEqual(isolated["large_small", "2"][2], large[1])
        for order, records in (("large_small", (large, small)), ("small_large", (small, large))):
            for i, reference in enumerate(records, start=1):
                self.assertEqual(isolated[order, str(i)][:2], reference[:2])

    def test_shared_computation_preserves_certified_execution_and_held_domains(self):
        evidence = ROOT / "docs" / "benchmarks" / "evidence"

        def read(path, keys):
            with (evidence / path).open(newline="") as source:
                rows = list(csv.DictReader(source))
            indexed = {tuple(row[k] for k in keys): row for row in rows}
            self.assertEqual(len(indexed), len(rows))
            return indexed

        keys = ("control", "provider")
        reference = read("physical-parity-2027-01-01/integrated.csv", keys)
        completed = read("shared-computation-2027-01-01/completed.csv", keys)
        held = read("shared-computation-2027-01-01/held.csv", ("input", "control"))
        self.assertEqual(len(completed), 112)
        self.assertEqual(completed.keys(), reference.keys())
        shapes = ("primitive", "dictionary", "grouped", "joined", "scalar")
        self.assertEqual(set(held), {(s, i) for s in shapes for i in "ABCDEF"})
        fields = set(held["primitive", "A"]) - {"input", "control", "incremental_reserved_bytes"}
        self.assertEqual(fields, COMPUTATION_V1_FIELDS)
        self.assertEqual(len(fields), 54)

        def counts(row):
            return {k: int(row[k]) for k in fields}

        for key, row in completed.items():
            validate_computation(counts(row), int(row["output_rows"]),
                                 int(row["relational_output_batches"]), schema="computation-v1")
            prior = reference[key]
            for name in ("delivered_scan_rows", "join_direct_aggregate_aggregate_rows",
                         "join_direct_aggregate_validated_cells", "native_input_replay_rows",
                         "relational_output_batches", "output_rows"):
                self.assertEqual(row[name], prior[name], (key, name))
            for name in ("aggregate_value_rows", "finalized_groups", "partial_merges",
                         "ordinary_join_rows", "retained_build_rows", "workers_completed"):
                self.assertEqual(row[name], prior["counts." + name], (key, name))
        for shape in shapes:
            a, b, c, d, e, f = [counts(held[shape, i]) for i in "ABCDEF"]
            self.assertEqual(b, c)
            self.assertEqual(e, f)
            self.assertEqual(a["aggregate_batches"], b["aggregate_batches"])
            self.assertEqual(d["aggregate_batches"], e["aggregate_batches"])
            self.assertEqual(a["publication_rows"], a["aggregate_output_rows"])
            for row in (a, b, c, d, e, f):
                self.assertEqual(row["group_ordinal_rows"], a["group_ordinal_rows"])
                self.assertEqual(row["aggregate_output_rows"], a["aggregate_output_rows"])
                self.assertEqual(row["decimal_block_values"] + row["decimal_sequential_adds"],
                                 a["decimal_block_values"] + a["decimal_sequential_adds"])
            for row in (b, c, d, e, f):
                self.assertEqual(row["expression_results"], 0)
                self.assertEqual(row["publication_batches"], 0)
            self.assertEqual((d["aggregate_states_created"], e["aggregate_states_created"]), (1, 4))
        for control in "ABCDEF":
            self.assertEqual(counts(held["primitive", control]), counts(held["dictionary", control]))

    def test_unsafe_or_ambiguous_preparation_cannot_be_certified(self):
        good = {"status": "success", "fallback": {"attempted": False, "allowed": False, "engine": None},
            "fields": [{"key": k, "value": v} for k, v in {
                "vortex_ingest_performed": "true", "fallback_attempted": "false", "external_engine_invoked": "false"}.items()]}
        preparation_fields(good)
        for changed in ("duplicate", "allowed", "attempted", "hidden", "missing"):
            value = deepcopy(good)
            if changed == "duplicate":
                value["fields"].append(value["fields"][0])
            elif changed in {"allowed", "attempted"}:
                value["fallback"][changed] = True
            elif changed == "hidden":
                value["fields"].append({"key": "nested_external_engine_invoked", "value": "true"})
            else:
                value["fields"].pop()
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                preparation_fields(value)
        for value in (0, "False", None, True):
            with self.assertRaises(ValueError):
                no_fallback({"fallback_attempted": value, "external_engine_invoked": False})

    def fixture(self, root):
        spec = DatasetSpec(fact_rows=0, entity_rows=1, product_rows=1, relationship_rows=0, calendar_rows=1)
        manifest = {"generator": GENERATOR_VERSION, "spec": spec.__dict__, "logical_identity": spec.identity,
                    "layout": "sorted", "tables": {}}
        prepared = {"logical_identity": spec.identity, "complete_independent_readback": True,
                    "sources": {}, "inputs": [], "receipts": []}
        def receipt(prefix, command, output):
            stdout, stderr = prefix.with_suffix(".stdout.json"), prefix.with_suffix(".stderr.txt")
            write(stdout, output)
            stderr.write_text("")
            record = {"returncode": 0, "guard_failures": [], "command": command,
                "stdout": str(stdout), "stderr": str(stderr), "stdout_sha256": file_hash(stdout), "stderr_sha256": file_hash(stderr)}
            if command[-2] == "--job":
                record["job_sha256"] = file_hash(Path(command[-1]))
            return write(prefix.with_suffix(".receipt.json"), record), stdout
        for table, schema in SCHEMAS.items():
            count = spec.counts()[table]
            source, native = root / (table + ".arrow"), root / (table + ".vortex")
            source.write_bytes(b"fixture transport placeholder; never executed")
            native.write_bytes(b"native placeholder; never executed")
            manifest["tables"][table] = {"rows": count, "schema": schema_record(schema),
                "files": [{"path": source.name, "rows": count, "bytes": source.stat().st_size, "sha256": file_hash(source)}]}
            prepared["sources"][table] = [str(native)]
            prepared["inputs"].append(identity(native))
            fields = {"vortex_ingest_performed": "true", "fallback_attempted": "false", "external_engine_invoked": "false",
                      "source_path": str(source), "reopen_row_count": str(count)}
            prep, _ = receipt(root / ("prepare-" + table), ["shardloom", "vortex-prepare", str(source), str(native)],
                {"status": "success", "fallback": {"attempted": False, "allowed": False, "engine": None},
                 "fields": [{"key": k, "value": v} for k, v in fields.items()]})
            job = write(root / ("readback-" + table + ".job.json"),
                {"kind": "readback", "source_paths": [str(source)], "native_path": str(native)})
            _, result = receipt(root / ("readback-" + table), ["python", "worker", "--job", str(job)],
                {"status": "passed", "checked_rows": count, "source_rows": count, "schema": schema_record(schema),
                 "comparison_engine_invoked": False})
            prepared["receipts"].append({"prepare": str(prep), "readback": str(result)})
        write(root / "dataset.json", manifest)
        write(root / "prepared.json", prepared)
        return manifest, prepared

    def test_reused_prepared_inputs_require_exact_readback_and_hash_coverage(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, prepared = self.fixture(root)
            validate_dataset(root)
            validate_prepared(root / "prepared.json", root, manifest)
            for changed in ("source", "duplicate", "missing", "schema", "wrong_table"):
                value = deepcopy(prepared)
                current = deepcopy(manifest)
                if changed == "source":
                    value["sources"]["fact"] = [str(root / "other.vortex")]
                elif changed == "duplicate":
                    value["receipts"][0] = value["receipts"][1]
                elif changed == "missing":
                    value["inputs"].pop()
                elif changed == "schema":
                    current["tables"]["fact"]["schema"] = []
                else:
                    value["sources"]["fact"], value["sources"]["entities"] = value["sources"]["entities"], value["sources"]["fact"]
                write(root / "prepared.json", value)
                with self.subTest(changed=changed), self.assertRaises(ValueError):
                    validate_prepared(root / "prepared.json", root, current)
            write(root / "prepared.json", prepared)
            job = root / "readback-fact.job.json"
            job.write_text(job.read_text() + " ")
            with self.assertRaisesRegex(ValueError, "job changed"):
                validate_prepared(root / "prepared.json", root, manifest)

    def test_dataset_duplicate_members_schema_and_bytes_cannot_be_hidden(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            manifest, _ = self.fixture(root)
            for changed in ("member", "schema", "bytes", "tables"):
                value = deepcopy(manifest)
                if changed == "member":
                    value["tables"]["fact"]["files"] *= 2
                elif changed == "schema":
                    value["tables"]["fact"]["schema"] = []
                elif changed == "bytes":
                    value["tables"]["fact"]["files"][0]["bytes"] += 1
                else:
                    del value["tables"]["entities"]
                write(root / "dataset.json", value)
                with self.subTest(changed=changed), self.assertRaises(ValueError):
                    validate_dataset(root)

    def test_summary_keeps_proposed_unexecuted_failures_and_missing_clocks(self):
        cases = corpus()
        one = next(case for case in cases if case.relation is not None)
        proposed = next(case for case in cases if case.relation is None)
        observations = [{"case_id": one.id, "surface": "python_sql", "status": "passed"}]
        summary = summarize(cases, observations, ("python_sql",))
        self.assertEqual(summary["families"][one.family]["correct_engine_clock_samples"], 0)
        self.assertIsNone(summary["families"][one.family]["engine_seconds_sum_of_recorded_correct_calls"])
        for changed in (observations * 2, [{**observations[0], "status": "made_up"}],
                        [{**observations[0], "case_id": proposed.id}],
                        [{**observations[0], "engine_execution_seconds": True}]):
            with self.assertRaises(ValueError):
                summarize(cases, changed, ("python_sql",))
        for surfaces in ((), ("python_sql", "python_sql"), ("polars",)):
            with self.assertRaises(ValueError):
                summarize(cases, [], surfaces)
        failed = summarize(cases, [{**observations[0], "status": "timed_out"}], ("python_sql",))
        self.assertEqual(failed["families"][one.family]["case_surface_outcomes"]["timed_out"], 1)

    def test_work_counters_keep_missing_and_uninstrumented_distinct_from_zero(self):
        observed = extract({"execution_resource_observed_spill_bytes": "0",
                            "resident_decoded_byte_accounting": "not_instrumented"})
        self.assertEqual(observed["counters"]["execution_resource_observed_spill_bytes"]["value"], 0)
        self.assertIsNone(observed["counters"]["local_primitive_rows_scanned"]["value"])
        self.assertTrue(all(value is None for value in observed["whole_query_bytes"].values()))

    def test_reference_coalesce_does_not_evaluate_unselected_errors(self):
        bad = Expression.literal(1).binary("mod", 0)
        good = Expression.call("coalesce", (Expression.literal(7), bad), ResultType("int64", False))
        self.assertEqual(scalar(good, {}), 7)
        needed = Expression.call("coalesce", (Expression.literal(None), bad), ResultType("int64", True))
        with self.assertRaises(ZeroDivisionError):
            scalar(needed, {})


if __name__ == "__main__":
    unittest.main()
