<!-- SPDX-License-Identifier: Apache-2.0 -->

# Release Provenance Dry Run

Status: P8.0E local evidence generator. This workflow does not publish packages, create tags, push
images, submit feedstocks, add secrets, or add runtime fallback dependencies.

## Command

```powershell
python scripts\release_provenance_dry_run.py --skip-build
```

For a full local proof that builds artifacts first:

```powershell
python scripts\release_provenance_dry_run.py
```

The script writes:

```text
target/release-provenance-dry-run/manifest.json
target/release-provenance-dry-run/supply-chain-release-evidence.json
target/release-provenance-dry-run/checksums.sha256
target/release-provenance-dry-run/workflow-policy-snapshot.json
target/release-provenance-dry-run/shardloom-rust-workspace.cdx.json
target/release-provenance-dry-run/shardloom-python-artifacts.cdx.json
target/release-provenance-dry-run/shardloom-cli-binary.cdx.json
target/release-provenance-dry-run/github-prerelease-release-notes.md
target/release-provenance-dry-run/shardloom-<source>-source.tar.gz
target/release-provenance-dry-run/github-prerelease-assets/asset-manifest.json
```

## Evidence

The generated `SupplyChainReleaseEvidence` dry-run report records:

- source commit and dirty-state status
- local builder identity
- local CLI and Python artifact refs
- local source archive and release-notes refs
- Rust workspace SBOM ref
- Python artifact SBOM ref
- CLI binary SBOM ref
- checksum manifest ref
- staged GitHub pre-release asset manifest ref
- PyPI Trusted Publisher workflow policy snapshot
- `publication_attempted=false`
- `tag_created=false`
- `secrets_required=false`
- `fallback_engine_dependency_added=false`

The SBOM JSON files are local CycloneDX-style dry-run evidence produced from checked-in manifests,
`Cargo.lock`, Python package metadata, and local artifact digests. They are not a substitute for
maintainer-approved release SBOM tooling, but they make the release gate executable before public
publication is authorized.

The GitHub pre-release asset manifest is a local staging contract only. It requires a source
archive from `git archive HEAD`, release notes, CLI binary, wheel, sdist, checksum manifest, Rust
SBOM, Python SBOM, CLI SBOM, and provenance JSON. It does not create a tag, GitHub release object,
uploaded asset, or public package claim.

## The package tested in CI

The `python-package` job builds the ordinary distribution and runs
[the installation proof](../../scripts/release_dry_run_proof.py). The proof
installs a wheel containing the staged CLI into a clean environment,
tests it, then calls this generator with `--skip-build --packaged-cli`.
The resulting provenance identifies the CLI supplied to that wheel and
the distributions copied to `python/dist`. The audit job has no second
build of these products.

[The transfer check](../../scripts/ci_release_package.py) verifies the
installed wheel against its copy, the CLI inside that wheel against the
staged executable, the revision against the checkout and each of the ten
staged files against its original. It binds the
transcript, both manifests, provenance and workflow snapshot to one
SHA-256 value passed through the producing job's outputs. The staged
manifest supplies the expected size and SHA-256 of each payload. This
checks consistency within one workflow. The dry run remains unsigned.

* Only the transcript goes to the user-surface checks. Those checks
  already receive their own debug and release CLI products.
* Package governance and final readiness also receive one copy of the
  original package files. Before restoring any staged copy, each checks
  the producer digest, source paths, complete inventory and file bytes.
  A missing or changed file fails validation. No consumer rebuilds a
  release product. The final evidence retains the complete staged bundle.
* The dependency audit and security posture checks run independently of
  packaging. The release security gate runs where both reports and the
  verified package meet, before package-channel readiness.

The source archive uses the committed `.gitattributes` rules. Git retains
the compressed proof payloads under `docs/release/evidence` and
`docs/benchmarks/evidence`. Installation archives omit those payloads and
keep the manifests, text reports, verification scripts, fixtures and
license files. To replay a historical proof, use a checkout at its recorded
revision.

## Workflow Hardening Snapshot

The workflow snapshot checks the draft PyPI workflow for:

- manual `workflow_dispatch`
- `publish_approved` acknowledgement input
- protected GitHub environment `pypi`
- OIDC `id-token: write`
- least-privilege `contents: read`
- absence of long-lived package tokens
- third-party publish action pin status

The current PyPI draft workflow is allowed to keep tagged third-party actions only as
`waived_until_real_publication`. Before real publication, third-party publish actions must be pinned
to commit SHAs or an explicit maintainer waiver must be recorded in the release evidence.

Release gate summary: third-party publish actions must be pinned to commit SHAs before public
publication unless a maintainer records an explicit waiver.

## Relationship To Release Dry Run

`scripts/release_dry_run_proof.py` invokes this provenance dry run after local wheel, CLI, smoke,
and benchmark checks complete. Its transcript records:

- `provenance_dry_run_performed`
- `sbom_checksum_manifest_generated`
- the `release_provenance_dry_run` step result

`scripts/check_package_channel_readiness.py --require-local-evidence` consumes
`target/release-provenance-dry-run/supply-chain-release-evidence.json` and requires artifact refs,
SBOM refs, checksum refs, `provenance_status=dry_run_unsigned_local_evidence`,
`fallback_dependency_absent=true`, the staged GitHub pre-release asset manifest, and no-publication
safety fields before the package-gate report can pass.

## Non-Goals

This dry run does not sign artifacts, create SLSA attestations, upload SBOMs, publish to PyPI,
publish to crates.io, submit Conda recipes, create release tags, or push OCI images.
