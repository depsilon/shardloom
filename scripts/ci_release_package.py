#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Transfer the tested package once and reconstruct only verified staging copies."""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import shutil
import subprocess
import zipfile
from pathlib import Path

from check_native_python_wheel import member_identity
from release_assets import (
    GITHUB_PRERELEASE_BUNDLE_SCHEMA_VERSION,
    GITHUB_PRERELEASE_REQUIRED_ASSET_KINDS,
    sha256_file,
    verified_pairs,
    verify_bytes,
)

ROOT = Path(__file__).resolve().parents[1]
DRY_RUN = Path("target/release-dry-run-proof")
PROOF = Path("target/release-provenance-dry-run")
ASSETS = PROOF / "github-prerelease-assets"
RECEIPT = ASSETS / "asset-manifest.json"
TRANSCRIPT = DRY_RUN / "transcript.json"
REPORT = PROOF / "supply-chain-release-evidence.json"


def verify_wheel_cli(wheel: Path, member: str, cli: dict) -> None:
    # A platform wheel may store its package under the purelib relocation prefix.
    version = wheel.name.split("-")[1]
    with zipfile.ZipFile(wheel) as archive:
        names = [name for name in archive.namelist()
                 if "/shardloom/bin/" in "/" + name and not name.endswith("/")]
        if len(names) != 1 or names[0] not in (member, f"shardloom-{version}.data/purelib/{member}"):
            raise ValueError("expected one bundled CLI for this platform")
        info = archive.getinfo(names[0])
        if (info.file_size != cli["size_bytes"] or (info.external_attr >> 16) & 0o170000 == 0o120000
                or member_identity(archive, info.filename) != (cli["sha256"], cli["size_bytes"])):
            raise ValueError("bundled CLI differs from the tested executable")


def package_sources(root: Path, stage: Path, refs: list[dict]) -> dict[str, dict]:
    # Discover files only in the fixed upload locations. Never use arbitrary
    # manifest paths to add sources or to choose the staging directory.
    required = set(GITHUB_PRERELEASE_REQUIRED_ASSET_KINDS)
    if (not isinstance(refs, list) or len(refs) != len(required)
            or any(not isinstance(r, dict) or not isinstance(r.get("kind"), str)
                   or not isinstance(r.get("source_path"), str) for r in refs)
            or {r["kind"] for r in refs} != required):
        raise ValueError("unexpected package asset kinds")
    by_kind = {r["kind"]: r for r in refs}
    allowed = {p for p in (root / PROOF).glob("*.*")
               if p.name not in ("manifest.json", "workflow-policy-snapshot.json")}
    for kind, parent, pattern in (
        ("python_wheel", root / "python/dist", "shardloom-*.whl"),
        ("python_sdist", root / "python/dist", "shardloom-*.tar.gz"),
        ("release_binary", stage / "src/shardloom/bin", "*/shardloom"),
    ):
        matches = list(parent.glob(pattern))
        if len(matches) != 1 or matches[0].relative_to(root).as_posix() != by_kind[kind]["source_path"]:
            raise ValueError(f"expected one packaged {pattern}")
        allowed.add(matches[0])
    if ({r["source_path"] for r in refs} != {p.relative_to(root).as_posix() for p in allowed}
            or any(p.resolve() != p or not p.is_file() for p in allowed)):
        raise ValueError("unexpected package source inventory")
    return by_kind


def package_digest(root: Path, revision: str, *, expected: str | None = None) -> str:
    """Seal the producer's receipts, or require that seal before restoring any copy."""
    root = root.resolve()
    metadata = (TRANSCRIPT, REPORT, PROOF / "manifest.json", PROOF / "workflow-policy-snapshot.json", RECEIPT)
    identities = {}
    for relative in metadata:
        path = root / relative
        if path.resolve() != path or not path.is_file():
            raise ValueError(f"missing or redirected package evidence {relative}")
        identities[relative.as_posix()] = sha256_file(path)
    digest = hashlib.sha256(json.dumps(identities, sort_keys=True).encode()).hexdigest()
    restoring = expected is not None
    if restoring and digest != expected:
        raise ValueError("package evidence does not match the smoke job")

    proof = json.loads((root / REPORT).read_bytes())
    transcript = json.loads((root / TRANSCRIPT).read_bytes())
    manifest = json.loads((root / RECEIPT).read_bytes())
    if (not re.fullmatch("[0-9a-f]{40}", revision) or proof.get("source_ref") != revision
            or proof.get("github_prerelease_asset_manifest_ref") != RECEIPT.as_posix()
            or transcript.get("proof_status") != "passed"
            or transcript.get("clean_venv_install_status") != "passed"
            or json.loads((root / PROOF / "manifest.json").read_bytes()).get("proof_status") != "passed"
            or manifest.get("schema_version") != GITHUB_PRERELEASE_BUNDLE_SCHEMA_VERSION
            or manifest.get("status") != "prepared_local_no_publication"):
        raise ValueError("wrong package revision or incomplete smoke evidence")

    stage = root / DRY_RUN / "python-package-stage"
    refs = manifest.get("staged_asset_refs")
    files = package_sources(root, stage, refs)
    cli = files["release_binary"]["source_path"]
    wheel = files["python_wheel"]
    installed = stage / "dist" / Path(wheel["source_path"]).name
    if (cli != transcript.get("local_cli_binary")
            or installed.relative_to(root).as_posix() != transcript.get("local_wheel")):
        raise ValueError("smoke transcript and package inputs differ")
    pairs = verified_pairs(root, root / RECEIPT, manifest, proof, compact=restoring)
    if not restoring:
        verify_bytes(installed, wheel)
        member = (root / cli).relative_to(stage / "src").as_posix()
        verify_wheel_cli(installed, member, files["release_binary"])
    present = set((root / ASSETS).iterdir())
    wanted = {root / RECEIPT} if restoring else {root / RECEIPT, *(dst for _, dst in pairs)}
    if present != wanted:
        raise ValueError("unexpected staged package contents")
    if restoring:
        for (source, destination), row in zip(pairs, refs, strict=True):
            with source.open("rb") as src, destination.open("xb") as dst:
                shutil.copyfileobj(src, dst)
            verify_bytes(destination, row)
    return digest


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--seal", action="store_true")
    mode.add_argument("--restore", metavar="PRODUCER_SHA256")
    args = parser.parse_args()
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    print(package_digest(ROOT, revision, expected=args.restore))


if __name__ == "__main__":
    main()
