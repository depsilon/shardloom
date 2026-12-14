# SPDX-License-Identifier: Apache-2.0
"""Byte identities shared by local package staging and evidence consumers."""
from __future__ import annotations

import hashlib
from pathlib import Path
from typing import Any

GITHUB_PRERELEASE_BUNDLE_SCHEMA_VERSION = "shardloom.github_prerelease_asset_bundle.v1"
GITHUB_PRERELEASE_REQUIRED_ASSET_KINDS = [
    "source_archive",
    "release_notes",
    "release_binary",
    "python_wheel",
    "python_sdist",
    "checksum_manifest",
    "rust_workspace_sbom",
    "python_artifact_sbom",
    "cli_binary_sbom",
    "supply_chain_provenance",
]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_bytes(path: Path, row: dict[str, Any]) -> None:
    if (row.get("exists") is not True or type(row.get("size_bytes")) is not int
            or path.is_symlink() or not path.is_file()
            or path.stat().st_size != row["size_bytes"] or sha256_file(path) != row.get("sha256")):
        raise ValueError(f"asset size or SHA-256 mismatch for {path.name}")


def verified_pairs(
    root: Path, manifest_path: Path, manifest: dict[str, Any], provenance: dict[str, Any],
    *, compact: bool = False,
) -> list[tuple[Path, Path]]:
    """Match every staged copy to one source. Only CI transport omits the copies."""
    sources = {}
    for group in ("artifact_refs", "sbom_refs", "checksum_refs"):
        rows = provenance.get(group)
        if not isinstance(rows, list):
            raise ValueError(f"invalid asset list {group}")
        for row in rows:
            if not isinstance(row, dict) or not isinstance(row.get("path"), str) or not row["path"]:
                raise ValueError(f"missing asset path in {group}")
            if row["path"] in sources or row.get("kind") == "supply_chain_provenance":
                raise ValueError("duplicate asset source")
            sources[row["path"]] = row

    # Provenance cannot contain a reference to its own hash. Its staged
    # receipt binds those bytes alongside the other, directly declared assets.
    report_path = manifest_path.parent.parent / "supply-chain-release-evidence.json"
    copies = manifest.get("staged_asset_refs")
    if not isinstance(copies, list) or len(copies) != len(sources) + 1:
        raise ValueError("asset source and copy inventories differ")
    destinations = set()
    kinds = set()
    pairs = []
    for copy in copies:
        if (not isinstance(copy, dict) or not isinstance(copy.get("kind"), str)
                or not isinstance(copy.get("source_path"), str) or not isinstance(copy.get("path"), str)):
            raise ValueError("invalid staged asset reference")
        source = root / copy["source_path"]
        destination = root / copy["path"]
        kind = copy["kind"]
        if (destination.parent != manifest_path.parent or destination == manifest_path
                or destination.name not in (source.name, f"{kind}-{source.name}")
                or destination in destinations or destination == source):
            raise ValueError("invalid or repeated staged asset destination")
        if kind == "supply_chain_provenance":
            if source != report_path or kind in kinds:
                raise ValueError("incorrect provenance asset source")
        else:
            original = sources.pop(copy["source_path"], None)
            if (not original or type(original.get("size_bytes")) is not int
                    or original.get("exists") is not True or any(
                        original.get(key) != copy.get(key) for key in ("kind", "size_bytes", "sha256"))):
                raise ValueError(f"asset identities disagree for {kind}")
        verify_bytes(source, copy)
        if not compact:
            verify_bytes(destination, copy)
        pairs.append((source, destination))
        kinds.add(kind)
        destinations.add(destination)
    if (sources or not set(GITHUB_PRERELEASE_REQUIRED_ASSET_KINDS) <= kinds
            or sorted(kinds) != manifest.get("present_asset_kinds")):
        raise ValueError("asset kinds do not match their sources")
    return pairs
