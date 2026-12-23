# SPDX-License-Identifier: Apache-2.0
"""Persist a verified ShardLoom input generation from the frozen Parquet tables, outside timing."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

if __name__ == "__main__":
    # Resolve the installed writer before the source harness extends sys.path.
    import shardloom._native as native

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parents[3] / "scripts"), str(HERE.parents[1])]

from native_workflow_protocol import strict_json
from query_surface.evidence import identity, no_fallback
from query_surface.format_inputs import check_source, suffix
from query_surface.overall_workload.packet import ARCHIVE, digest, read
from query_surface.overall_workload.prepare import verify

KINDS = {"vortex": "direct-vortex", "orc": "orc", "ipc": "arrow-ipc"}
LABELS = {"vortex": "Direct Vortex", "orc": "ORC", "ipc": "Arrow IPC"}
PROFILE = "overall"


def folder(root, name):
    return root / name / "inputs" / PROFILE / KINDS[name]


def control(seal):
    selected = [name for name in KINDS if name in seal]
    if len(selected) > 1:
        raise ValueError("multiple input generations in one run")
    return selected[0] if selected else None


def check_manifest(packet, manifest, control_name):
    """Bind each output to its source, full readback and two supervised jobs."""
    kind = KINDS[control_name]
    tables = manifest["tables"]
    if kind == "direct-vortex":
        library = manifest["writer_sha256"]
    else:
        library = manifest["reader_sha256"]
        writer = manifest["writer_package"]
        if writer["version"] != "26.0.1" or not re.fullmatch("[0-9a-f]{64}", writer["sha256"]):
            raise ValueError("wrong input writer package")
    if (manifest["archive"] != ARCHIVE or manifest["format"] != kind
            or set(tables) != set(packet["inputs"]) or not re.fullmatch("[0-9a-f]{64}", library)):
        raise ValueError("wrong input generation or table set")
    for name, source in packet["inputs"].items():
        item = tables[name]
        if (item["source"] != source or item["file"] != Path(name).with_suffix(suffix(kind)).name
                or item["checked_rows"] != source["rows"] or item["checked_columns"] != source["columns"]
                or type(item["bytes"]) is not int or item["bytes"] <= 0
                or not all(re.fullmatch("[0-9a-f]{64}", item[k])
                           for k in ("sha256", "write_receipt", "read_receipt", "proof_sha256"))):
            raise ValueError(f"incomplete input proof for {name}")


def check_files(manifest, inputs):
    expected = {t["file"]: (t["sha256"], t["bytes"]) for t in manifest["tables"].values()}
    if {k: (v["sha256"], v["generation"]["bytes"]) for k, v in inputs.items()} != expected:
        raise ValueError("changed input bytes")


def check_seal(packet, seal):
    """Require the precise input population even during offline receipt replay."""
    name = control(seal)
    if name is not None:
        manifest = seal[name]
        raw = (json.dumps(manifest, indent=2, allow_nan=False) + "\n").encode()
        if hashlib.sha256(raw).hexdigest() != seal["manifest_sha256"]:
            raise ValueError("input manifest seal mismatch")
        check_manifest(packet, manifest, name)
        if name != "vortex" and seal["comparison"]["packages"]["pyarrow"] != manifest["writer_package"]:
            raise ValueError("input writer does not match pinned package")
        check_files(manifest, seal["inputs"])
    elif "manifest_sha256" in seal or {k: v["sha256"] for k, v in seal["inputs"].items()} != {
            k: v["sha256"] for k, v in packet["inputs"].items()}:
        raise ValueError("input seal mismatch")


def admit(root, packet, name, expected):
    path = root / name / "manifest.json"
    if path.resolve() != path or digest(path) != expected:
        raise ValueError("unexpected input manifest")
    manifest = strict_json(path.read_bytes())
    check_manifest(packet, manifest, name)
    inputs = {}
    for entry in manifest["tables"].values():
        artifact = folder(root, name) / entry["file"]
        if artifact.resolve() != artifact or not artifact.is_file():
            raise ValueError("invalid input file")
        inputs[artifact.name] = identity(artifact)
    check_files(manifest, inputs)
    return manifest, inputs


def prepare(root, packet, library, guard, control_name):
    from query_surface.format_prepare import prepare_one, verify_readback
    from query_surface.run import write_json

    kind = KINDS[control_name]
    target = root / control_name
    if target.resolve() != target or (target / "manifest.json").exists():
        raise ValueError("expected an unsealed local input generation")
    (target / "logs").mkdir(parents=True, exist_ok=True)
    if (target / "logs").resolve() != target / "logs" or folder(root, control_name).resolve() != folder(root, control_name):
        raise ValueError("linked input generation")
    engine = dict(library=identity(library))
    if kind != "direct-vortex":
        from query_surface.arrow_comparison.run import dist_hash
        writer = dist_hash("pyarrow")
        if writer["version"] != "26.0.1":
            raise ValueError("wrong input writer version")
    tables = {}
    for name, source in packet["inputs"].items():
        guard.check()
        original = root / "inputs" / name
        verify(original, source)
        table = original.stem
        saved = prepare_one(target, identity(original), root / "tmp", engine, PROFILE, table,
                            kind, source["rows"], guard)
        path = Path(saved["path"])
        record = strict_json(path.read_bytes())
        write, readback = verify_readback(path, record, root / "tmp")
        proof, output = record["proof"], record["input"]
        if kind == "direct-vortex":
            no_fallback(record["write_report"])
        elif record["write_report"]:
            raise ValueError("unexpected compatibility writer report")
        check_source(proof["native_report"], kind)
        if (proof["status"] != "passed" or proof["comparison_engine_invoked"] is not False
                or proof["source_rows"] != source["rows"] or output != identity(Path(output["path"]))
                or record["job"]["original_sha256"] != source["sha256"] or digest(original) != source["sha256"]):
            raise ValueError(f"unverified input from {name}")
        tables[name] = dict(source=source, file=Path(output["path"]).name, sha256=output["sha256"],
                            bytes=output["generation"]["bytes"], checked_rows=proof["checked_rows"],
                            checked_columns=len(proof["schema"]), proof_sha256=saved["sha256"],
                            write_receipt=write["sha256"], read_receipt=readback["sha256"])
    if identity(library) != engine["library"]:
        raise ValueError("native library changed")
    manifest = dict(archive=ARCHIVE, format=kind, writer_sha256=engine["library"]["sha256"], tables=tables)
    if kind != "direct-vortex":
        # PyArrow writes these two formats. The native library identifies
        # the independently verified reader, never the compatibility writer.
        if dist_hash("pyarrow") != writer:
            raise ValueError("input writer changed")
        manifest["reader_sha256"] = manifest.pop("writer_sha256")
        manifest["writer_package"] = writer
    check_manifest(packet, manifest, control_name)
    guard.check()
    destination = target / "manifest.json"
    write_json(destination, manifest)
    fingerprint = digest(destination)
    admit(root, packet, control_name, fingerprint)
    return fingerprint


def main(native):
    from resources import BenchmarkGuard

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive", type=Path)
    parser.add_argument("root", type=Path)
    parser.add_argument("--library-sha256", required=True)
    parser.add_argument("--format", choices=KINDS, required=True)
    args = parser.parse_args()
    library = Path(native.__file__).resolve()
    root = args.root.absolute()
    if not library.is_relative_to(Path(sys.prefix).resolve()) or digest(library) != args.library_sha256:
        raise ValueError("wrong installed ShardLoom library")
    with BenchmarkGuard(root, binary=library, memory_gb=2) as guard:
        print(prepare(root, read(args.archive), library, guard, args.format))


if __name__ == "__main__":
    main(native)
