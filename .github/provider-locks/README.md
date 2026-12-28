# Standalone patched-provider validation locks

These 36 lockfiles freeze the current excluded provider test configurations.
`scripts/ci_provider_tests.py` copies the matching lock to each provider before
running its recorded feature/patch/target configuration with `--locked`.
The four CI groups share compatible Cargo fingerprints within each job; they
do not combine every provider into a maximal-feature graph. The buffer command
still includes integration tests and doctests.

## December 27 Flight transport

The Flight lock uses the same Arrow 60.2.0 graph as the workspace with
its [reviewed tonic dependency](../../vendor/arrow-flight/README.shardloom.md).
The formats job runs the library and integration tests with Flight SQL and
the ring TLS provider. Other readers do not enable this transport.

## December 24 provider graph

Arrow and Parquet use 60.2.0. Vortex uses 0.97.0. The arrays group includes
the expression, aggregate, temporal and compressor crates. The I/O group checks the
scan provider. ORC now exercises the same Arrow version in its library
and standalone tests. Parquet Variant directly uses Arrow Schema alone.

The dated reviews below and the JSON reviews for Arrow Avro, Arrow IPC and
ORC describe their original snapshots. The current package versions and
checksums are in the 36 lockfiles. The provider command tests compare
local provider ownership with the standalone graphs. The root Cargo lock
owns the runtime dependency graph.

## November 17 Arrow ownership checkpoint

Arrow Schema, JSON and Row join the format group at the existing 59.3.2 version.
The Schema configuration covers all features; JSON and Row cover their complete
library tests and strict lint. Each existing provider whose standalone graph
contains the affected 59.3.2 packages selects the same local ownership patches.
ORC's independent Arrow 58 test graph remains unchanged. Existing package/version
identities, features, codec tests and fixtures are preserved.

The new JSON and Row graphs retain their published archive lock identities.
Schema's standalone test dependencies are separately resolved and frozen; they
do not change the root runtime graph. The root lock changes only the source of
Schema, JSON and Row from registry archives to verified local source. This
checkpoint preserves the public nesting guards and does not admit a complete
deep-data workflow.

Hosted checkpoint follow-up: the Layout and File recipes now select the
existing same-version `vortex-datetime-parts` patch alongside the patched DType
owner. Their locks change only that package's registry source/checksum to the
local source; package versions and edges stay unchanged. Arrow IPC's malformed
fixed-list regression constructs its schema within the panic boundary so
retained lifetime owners need not implement `UnwindSafe`. No runtime code,
feature, test gate or advisory policy is changed by these CI corrections.

## November 17 full Variant validation

`parquet-variant` remains at 59.3.2 and gains a standalone configuration for its
ordered full-validation source patch. Its 144-package test graph contains only
package/version/source/checksum identities already present in the reviewed root
or provider locks. The existing Parquet and Vortex ParquetVariant locks change
only this package's registry source to the local path; all other resolution
entries are unchanged. Both recipes explicitly select that patch.

The new format recipe runs library and upstream integration tests with the
complete, Git-identity-verified `variant/` fixture directory from the existing
59.3.2 Parquet-testing submodule pin. Its fixture path and Clippy configuration
are scoped to the provider. The 61 files, upstream license and exact source
identities are recorded in the provider provenance. No runtime feature, format
version or public depth boundary changes with this configuration.

## November 17 registered codec continuations

Nine existing Vortex 0.93.0 codecs gain standalone configurations: ALP, ByteBool,
DecimalByteParts, FastLanes, OnPair, ParquetVariant, Pco, Sparse and ZigZag. Their
graphs are seeded from the current root lock and resolved with the exact CI
recipe. Every selected package/version already occurs in the previously
reviewed root or provider locks. The recipes select the array, FlatBuffers and
Prost continuation patches; ALP also selects FastLanes. ParquetVariant's existing
file tests select the retained file, layout, I/O and DateTimeParts patches.
DecimalByteParts and FastLanes explicitly enable their required test helpers.
The original
seventeen configurations are unchanged, and all four CI groups remain intact.
These test configurations enable no new runtime feature or dependency version.

## November 17 checked-verifier source patch

FlatBuffers remains at 25.12.19. Eleven existing provider locks change only its
registry source to the reviewed local continuation patch; every other package,
version, checksum and dependency edge is unchanged. Their recipes explicitly
select the same path patch. The four configurations without FlatBuffers retain
their existing graphs and commands.

The new `flatbuffers` configuration joins the buffer group. It runs all-feature
tests and strict lint plus a separate no-default-feature build. Its twelve
package identities and registry checksums already occur in the root lock.
All-feature standalone testing activates the existing optional serde edge;
root runtime features are unchanged. This is source/graph registration, not
complete deep-runtime or all-provider acceptance.

## November 17 Prost decode-context source patch

Prost remains at 0.14.4. The local source patch provides checked decode
continuations and iterative unknown-group skipping. It retains the default
recursion limit of 100 and keeps explicit
bounds active when `no-recursion-limit` is selected. The standalone Prost
configuration checks default and `no-recursion-limit` tests and strict lint,
plus both no-default-feature builds. The four groups remain unchanged; Prost
joins the buffer group. Nine Vortex provider configurations select the path
patch, while `orc-rust` retains its independent Prost 0.13.5 lock entry.
The nine lock changes remove only the Prost 0.14.4 registry source and checksum;
all other package identities, checksums and dependency edges remain unchanged.
The new standalone lock's 112 identities and registry checksums already occur
in the reviewed root and provider graphs. No dependency version changes.
These recipes and source identities do not establish acceptance until the
reviewed patch, lock provenance, and provider checks are complete.

## November 8 provider migration

The current graphs resolve Vortex 0.93.0 and Arrow/Parquet 59.3.2. RunEnd's source
and tests move into `vortex-array`, so its obsolete separate lock is removed.
Parquet adds a default-codec library and enabled-integration-test configuration,
with the patched Arrow array/data/IPC providers and both committed fixture roots.
Its `test_common` benchmark helpers are unnecessary for these targets and remain
disabled; the library's unit tests receive their normal test configuration.
Missing fixture roots fail before Cargo starts. No external engine is admitted.

The added `vortex-arrow` configuration checks its complete library tests and
strict library/test lint with the reviewed array, buffer, Arrow array/data and
FSST patches. Its scoped decimal import preserves physical storage only after
ShardLoom's ancestor-aware value validation. Its new lock adds no package identity
outside the previously reviewed root and standalone graphs.

Resolution retains unchanged packages from prior locks where possible. The
Parquet graph starts from the root lock. Relative to the exact prior standalone
graphs, 34 current development-only identities are absent; their checksum-verified archives
declare Apache-2.0, MIT or combinations of those licenses. Declared Rust minimums
do not exceed 1.95. This review does not add these development packages to the
runtime or turn optional features on. ORC retains its already-reviewed upstream
Arrow 58.4.1 development dependencies; the runtime has one Arrow 59.3.2 family.
The additional identity since the initial 33-package review is the registry
`vortex-arrow` 0.93.0 used by some standalone tests; the runtime now uses its
local path provider. This is an existing reviewed archive, not a new version.
The historical graph reviews below retain their original versions and outcomes.

The [provider migration contract](../../docs/architecture/native-provider-upgrade-2026-11-08.md)
tracks whole-engine and installed-package acceptance separately from these locks.
The [November 8 acceptance packet](../../docs/release/evidence/native-provider-upgrade-2026-11-08/README.md)
verifies passing tests and strict lint for all fifteen configurations against
their current compiled sources, direct patches, lockfiles and runner settings.
Earlier passing commands are reused only when those inputs match; provenance-only
metadata changes are verified separately. Whole-workspace and isolated installed
wheel acceptance also pass for the current graph, with hosted integration pending.

The initial October 25 resolution starts from workspace `Cargo.lock` SHA-256
`2784ccccf7f886593291618ea7cfd8494dc7405757ef0d416b030d160f473bea`, resolves
each standalone manifest with its actual CI arguments, then verifies the result
with `cargo metadata --locked`. Tests and strict Clippy pass for all eight
configurations. Root dependencies, provider source and runtime features are
unchanged. These locks are CI inputs, not replacement runtime lockfiles.

## Provenance review

The standalone graphs previously resolved additional development dependencies
on every CI run. Relative to the prior local locks, the initial frozen graphs
contain these reviewed version changes (some already match the root lock):

| Packages | Versions | Declared licenses |
| --- | --- | --- |
| aws-lc-rs / aws-lc-sys | 1.18.2 / 0.46.0 | ISC, Apache-2.0, MIT, BSD-3-Clause and MIT-0 in the manifests' combined expressions |
| const_format / const_format_proc_macros | 0.2.37 / 0.2.37 | Zlib; optional lock entries outside the selected metadata graph |
| schemars / combine | 1.2.3 / 4.6.9 | MIT |
| prost / prost-derive | 0.14.4 / 0.14.4 | Apache-2.0 |
| rstest_reuse / memmap2 | 0.7.1 / 0.9.12 | MIT OR Apache-2.0 |
| rustls-native-certs / schannel | 0.8.5 / 0.1.30 | Apache-2.0 OR ISC OR MIT / MIT |
| tokio | 1.54.1 | MIT |
| webpki-root-certs | 1.0.11 | CDLA-Permissive-2.0 certificate data |
| js-sys / wasm-bindgen-futures | 0.3.106 / 0.4.79 | MIT OR Apache-2.0 |
| wasm-bindgen and its macro, macro-support and shared crates | 0.2.129 | MIT OR Apache-2.0 |

License evidence comes from Cargo package manifests and the registry metadata
for [const_format](https://crates.io/api/v1/crates/const_format/0.2.37) and
[const_format_proc_macros](https://crates.io/api/v1/crates/const_format_proc_macros/0.2.37).
Registry checksums remain in the lockfiles. No external implementation code is
copied or modified by this change.

`colored 3.1.1` declares MPL-2.0 and is already present through the providers'
development benchmark/test graph. The completed [#1604 native job](https://github.com/depsilon/shardloom/actions/runs/40167963537/job/121092781115)
both resolves and compiles that exact version. It is absent from the workspace
runtime lock and shipped CLI/extension graph. Provider jobs retain reports and
logs, not these development executables. Its source and notices stay intact.
This scoped review preserves existing test coverage and does not widen the
runtime license allowlist. Mozilla documents file-level obligations and
[use/distribution boundaries](https://www.mozilla.org/en-US/MPL/2.0/FAQ/);
shipping these development binaries would require its own distribution review.

Update a lock only with the matching configuration arguments, inspect the
resolved dependency/license changes, and rerun that provider's tests and lint.
Do not remove development tests or add an external execution engine to simplify
resolution.

## October 31 ORC provider configuration

`orc-rust.lock` freezes the existing provider manifest with
`--no-default-features`, matching ShardLoom's synchronous codec boundary.
The `formats` CI group runs its complete library tests and strict library/test
Clippy checks. This supplements the earlier provider configurations; their
historical acceptance above is unchanged. ORC validation for the combined I/O
batch remains pending until the corresponding command receipts pass.

The resolution was seeded from the workspace lock and then resolved against the
provider's unchanged dependency declarations. Its development dependencies include
Arrow 58.4.1, Criterion, Proptest and OpenDAL; these are excluded from the shipped
runtime graph. The runtime Arrow boundary remains 59.3.1. The
[resolution review](orc-rust-review.json) records the root and standalone lock
identities and every added package/version relative to the root lock. All added
packages provide Apache-2.0, MIT or BSD-3-Clause terms in their Cargo manifests;
existing upstream license texts are preserved. No query-engine dependency or
runtime fallback is introduced.

The November 1 controlled Deflate integration adds a direct `miniz_oxide` edge
to the ORC lock at its existing pinned version. No package version changes.

## November 1 Avro provider configuration

`arrow-avro.lock` freezes the complete standalone Arrow Avro 59.3.1 library
test graph with `--no-default-features --features deflate,snappy`, matching the
admitted runtime codecs. The `formats` group runs all upstream and local library
tests, then strict library/test Clippy. Its `ARROW_TEST_DATA` points at the
committed, identity-verified fixtures under `vendor/arrow-avro/test/arrow-testing/data`;
it does not inherit a machine-specific fixture path or Vortex lint aliases.

The [Avro resolution review](arrow-avro-review.json) records all 57 package/version
entries absent from the root graph, their registry checksums and exact manifest
licenses. All provide permissive terms; the optional `libbz2-rs-sys` entry uses
the attribution-and-change-notice bzip2 license. The optional XZ entry's bundled
`COPYING` identifies liblzma as 0BSD and distinguishes the GPL/LGPL scripts and
build helpers. Those optional Bzip2/XZ codecs are disabled in this CI recipe
and the engine runtime. Their implementation is not copied into this repository.
The standalone lock is a test input; it does not widen runtime features, update
the engine's dependency graph or add a fallback engine.

## December 19 Avro checksum change

Arrow Avro 59.3.2 now uses the existing `crc32fast` 1.5.0 for Snappy block
checksums. The November 1 review above describes the earlier resolution.
Against `1f2dc1553`, both graphs remove `crc` 3.4.0 and `crc-catalog` 2.5.0.
Neither graph adds a package or changes a retained registry checksum.
The sole dependency edge change among retained packages is in Arrow Avro.
The [provider record](../../vendor/arrow-avro/upstream-provenance.json)
identifies the modified sources. The standalone tests still use only
Deflate and Snappy.

| Lock | Registry packages before and after | SHA-256 after |
| --- | ---: | --- |
| [Workspace](../../Cargo.lock) | 436 → 434 | `7f36fd9f5ca336e4ae1881ca5e5b380c214b455d7943c25ba637487d7989052c` |
| [Provider](arrow-avro.lock) | 248 → 246 | `15ce97aaf14d86a80a0220a6f4ba5231378393c8e9ffd06e285b48332f8555d3` |

## November 1 IPC provider configuration

`arrow-ipc.lock` fixes the complete Arrow IPC library tests at Arrow 59.3.1 with
`--features lz4,zstd`. The `formats` group runs these tests and strict library/test
Clippy with its own lint scope. These tests generate their fixtures locally.

The [IPC resolution review](arrow-ipc-review.json) records the 23 registry
package/version entries absent from the runtime lock, including exact archive,
manifest and bundled-license hashes. Their declared terms are Apache-2.0, MIT,
Unlicense or combinations of those permissive licenses. The resolution was
seeded from the root lock to preserve its exact Arrow versions. This standalone
development graph does not update the runtime's package versions. The runtime
adds only a direct IPC edge to its already pinned `bytes` package for retained
buffer ownership.
