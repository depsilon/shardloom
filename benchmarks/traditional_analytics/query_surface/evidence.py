# SPDX-License-Identifier: Apache-2.0
"""Validate reusable fixture/readback evidence before admitting a query cohort."""
from __future__ import annotations

from pathlib import Path

from native_workflow_protocol import strict_json
from .datasets import DatasetSpec, GENERATOR_VERSION, LAYOUTS, SCHEMAS, file_hash
from .report import STATUSES
from .semantics import schema_record


def validate_computation(values, output_rows, output_batches):
    """Reconcile completed computation at known boundaries, without deducing a route."""
    if not isinstance(values, dict) or any(
        type(n) is not int or not 0 <= n < 2**64 for n in values.values()
    ):
        raise ValueError("invalid completed computation counts")
    if (values.get("publication_rows") != output_rows
            or values.get("publication_batches") != output_batches or not output_batches):
        raise ValueError("publication differs from completed output")
    for portion, total in (
        ("decimal_block_values", "decimal_block_rows"),
        ("expression_bounded_product_rows", "expression_decimal_rows"),
        ("aggregate_column_reuses", "aggregate_column_resolutions"),
        ("matched_group_ordinal_rows", "match_frame_rows"),
        ("existing_group_matches", "merge_mapping_entries"),
        ("row_location_binary_searches", "row_location_searches"),
        ("matched_key_binary_searches", "matched_key_segment_lookups"),
    ):
        if portion not in values or total not in values or values[portion] > values[total]:
            raise ValueError(f"inconsistent completed computation {portion} / {total}")


def worker_outcome(receipt, stdout):
    """Classify supervision before interpreting possibly incomplete worker output."""
    failures = receipt["guard_failures"]
    if (not isinstance(failures, list) or any(not isinstance(value, str) for value in failures)
            or type(receipt["returncode"]) is not int):
        raise ValueError("invalid worker supervision receipt")
    if failures:
        status = "timed_out" if any("timeout" in value for value in failures) else "guard_failed"
        if failures == ["profiled native command failed"]:
            status = "crashed"
        return {"status": status, "detail": failures}
    if receipt["returncode"] != 0:
        return {"status": "crashed", "detail": f"worker exited {receipt['returncode']}"}
    try:
        outcome = strict_json(stdout)
        if not isinstance(outcome, dict) or outcome.get("status") not in STATUSES:
            raise ValueError("worker output lacks a classified status")
        return outcome
    except (ValueError, KeyError, TypeError) as error:
        return {"status": "harness_error", "detail": str(error)}


def generation(path):
    value = path.stat()
    return {"device": value.st_dev, "inode": value.st_ino, "bytes": value.st_size,
            "mtime_ns": value.st_mtime_ns, "ctime_ns": value.st_ctime_ns}


def identity(path):
    before = generation(path)
    digest = file_hash(path)
    if generation(path) != before:
        raise ValueError(f"file changed while hashing: {path}")
    return {"path": str(path), "generation": before, "sha256": digest}


def no_fallback(fields):
    for suffix in ("fallback_attempted", "external_engine_invoked"):
        values = [value for key, value in fields.items() if key.endswith(suffix)]
        if not values or any(value is not False and value != "false" for value in values):
            raise ValueError(f"missing or unsafe native evidence: {suffix}")


def preparation_fields(envelope):
    fallback = envelope.get("fallback")
    if (envelope.get("status") != "success" or not isinstance(fallback, dict)
            or fallback.get("attempted") is not False or fallback.get("allowed") is not False
            or fallback.get("engine") is not None):
        raise ValueError("native preparation lacks successful no-fallback evidence")
    entries = envelope.get("fields")
    if not isinstance(entries, list):
        raise ValueError("native preparation fields must be an array")
    fields = {}
    for entry in entries:
        if not isinstance(entry, dict) or not isinstance(entry.get("key"), str) or "value" not in entry:
            raise ValueError("invalid native preparation field")
        if entry["key"] in fields:
            raise ValueError("duplicate native preparation field")
        fields[entry["key"]] = entry["value"]
    no_fallback(fields)
    if fields.get("vortex_ingest_performed") != "true":
        raise ValueError("native Vortex preparation did not complete")
    return fields


def validate_dataset(path):
    manifest_path = path / "dataset.json"
    manifest = strict_json(manifest_path.read_text())
    spec = DatasetSpec(**manifest["spec"])
    if (manifest["generator"] != GENERATOR_VERSION or manifest["logical_identity"] != spec.identity
            or manifest["layout"] not in LAYOUTS or set(manifest["tables"]) != set(spec.counts())):
        raise ValueError("dataset generator, logical identity, layout or tables differ")
    inputs, seen = [identity(manifest_path)], set()
    for table, count in spec.counts().items():
        item = manifest["tables"][table]
        if (type(item["rows"]) is not int or item["rows"] != count
                or item["schema"] != schema_record(SCHEMAS[table]) or not item["files"]
                or any(type(member["rows"]) is not int or member["rows"] < 0 for member in item["files"])
                or sum(member["rows"] for member in item["files"]) != count):
            raise ValueError("dataset row counts or logical schema disagree")
        for member in item["files"]:
            name = member["path"]
            if not isinstance(name, str) or Path(name).name != name or name in seen:
                raise ValueError("fixture members must be unique plain local filenames")
            seen.add(name)
            actual = identity(path / name)
            if actual["sha256"] != member["sha256"] or actual["generation"]["bytes"] != member["bytes"]:
                raise ValueError("immutable input digest or size differs")
            inputs.append(actual)
    return spec, manifest, inputs


def _checked_receipt(path, frozen):
    record = strict_json(path.read_text())
    if record.get("returncode") != 0 or record.get("guard_failures") != []:
        raise ValueError("reused preparation/readback receipt did not pass")
    frozen.append(identity(path))
    for output in ("stdout", "stderr"):
        item = identity(Path(record[output]))
        if item["sha256"] != record[output + "_sha256"]:
            raise ValueError("reused preparation/readback output changed")
        frozen.append(item)
    return record, strict_json(Path(record["stdout"]).read_text())


def validate_prepared(path, dataset, manifest, *, parquet_sources=None):
    """Require one exact hashed source and complete readback for every input part.

    Receipts are local reproducibility evidence, not authenticated signatures.
    Original v1 packets remain readable; their worker jobs lacked a recorded
    job hash. Current packets additionally bind that job to its receipt.
    """
    prepared = strict_json(path.read_text())
    if (prepared["logical_identity"] != manifest["logical_identity"]
            or prepared["complete_independent_readback"] is not True
            or set(prepared["sources"]) != set(manifest["tables"])):
        raise ValueError("prepared inputs do not have the selected logical identity/readback")
    frozen = [identity(path)]
    physical = prepared.get("physical_sources")
    if physical is not None:
        if parquet_sources is None or not isinstance(physical, dict) or not isinstance(parquet_sources, dict):
            raise ValueError("Parquet prepared inputs require their source mapping")
        if set(physical) != set(manifest["tables"]) or set(parquet_sources) != set(manifest["tables"]):
            raise ValueError("Parquet source tables differ from the manifest")
        seen_physical, seen_physical_files = set(), set()
        for table, record in manifest["tables"].items():
            recorded = physical[table]
            candidates = parquet_sources[table]
            if (not isinstance(recorded, list) or not isinstance(candidates, list)
                    or len(recorded) != len(record["files"]) or len(candidates) != len(record["files"])):
                raise ValueError("Parquet source parts differ from the manifest layout")
            for item, candidate in zip(recorded, candidates):
                if not isinstance(candidate, str):
                    raise ValueError("Parquet sources must be absolute path strings")
                candidate_path = Path(candidate)
                if (not candidate_path.is_absolute() or candidate_path.suffix != ".parquet"
                        or candidate_path.is_symlink() or not candidate_path.is_file()
                        or str(candidate_path) in seen_physical):
                    raise ValueError("Parquet sources must be unique absolute regular .parquet files")
                seen_physical.add(str(candidate_path))
                if not isinstance(item, dict) or item.get("path") != str(candidate_path):
                    raise ValueError("prepared Parquet source path differs from the selected source")
                actual = identity(candidate_path)
                if actual != item:
                    raise ValueError("frozen Parquet source identity changed")
                file_key = (actual["generation"]["device"], actual["generation"]["inode"])
                if file_key in seen_physical_files:
                    raise ValueError("Parquet sources must identify distinct regular files")
                seen_physical_files.add(file_key)
                frozen.append(actual)
    elif parquet_sources is not None:
        raise ValueError("selected Parquet sources are absent from prepared inputs")
    paths = [name for members in prepared["sources"].values() for name in members]
    input_paths = [item["path"] for item in prepared["inputs"]]
    if len(set(paths)) != len(paths) or len(set(input_paths)) != len(input_paths) or set(paths) != set(input_paths):
        raise ValueError("prepared source paths do not exactly match the hashed input inventory")
    if len(prepared["receipts"]) != len(paths):
        raise ValueError("prepared source/readback coverage differs")
    expected = {}
    for table, record in manifest["tables"].items():
        if len(prepared["sources"][table]) != len(record["files"]):
            raise ValueError("prepared table parts differ from the source layout")
        for index, (native, source) in enumerate(zip(prepared["sources"][table], record["files"])):
            if not Path(native).is_absolute():
                raise ValueError("prepared source must be an absolute path")
            readback_source = str(dataset / source["path"])
            if physical is None:
                expected[native] = (readback_source, readback_source, "arrow-ipc", source["rows"], record["schema"])
            else:
                physical_item = physical[table][index]
                expected[native] = (physical_item["path"], readback_source, "parquet", source["rows"], record["schema"])
    for item in prepared["inputs"]:
        if identity(Path(item["path"])) != item:
            raise ValueError("frozen prepared input changed")
    checked = set()
    for refs in prepared["receipts"]:
        prep, envelope = _checked_receipt(Path(refs["prepare"]), frozen)
        fields = preparation_fields(envelope)
        stdout = Path(refs["readback"])
        if not stdout.name.endswith(".stdout.json"):
            raise ValueError("readback output is not a supervised worker result")
        prefix = stdout.with_name(stdout.name.removesuffix(".stdout.json"))
        receipt, result = _checked_receipt(prefix.with_suffix(".receipt.json"), frozen)
        command = receipt["command"]
        if len(command) < 2 or command[-2] != "--job" or receipt["stdout"] != str(stdout):
            raise ValueError("readback receipt does not bind its worker job/output")
        job_path = Path(command[-1])
        job_identity = identity(job_path)
        if "job_sha256" in receipt and receipt["job_sha256"] != job_identity["sha256"]:
            raise ValueError("readback job changed after execution")
        frozen.append(job_identity)
        job = strict_json(job_path.read_text())
        native = job["native_path"]
        if native not in expected or native in checked or job["kind"] != "readback":
            raise ValueError("readback has a duplicate or unrelated native source")
        source, readback_source, input_format, rows, schema = expected[native]
        command = prep["command"]
        format_index = command.index("--input-format") if "--input-format" in command else -1
        format_ok = format_index >= 0 and format_index + 1 < len(command) and command[format_index + 1] == input_format
        if (job["source_paths"] != [readback_source] or command[1:4] != ["vortex-prepare", source, native]
                or (physical is not None and not format_ok)
                or fields.get("source_path") != source or fields.get("reopen_row_count") != str(rows)
                or result.get("status") != "passed" or type(result.get("checked_rows")) is not int
                or result.get("checked_rows") != rows or result.get("source_rows") != rows
                or result.get("schema") != schema or result.get("comparison_engine_invoked") is not False):
            raise ValueError("prepared source/readback identity, rows or schema disagree")
        checked.add(native)
    return prepared, frozen
