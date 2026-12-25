<!-- SPDX-License-Identifier: Apache-2.0 -->

# Public Status Matrix

Status: canonical public status and claim-boundary owner.

Schema marker: `shardloom.public_status_matrix.v1`.

This matrix is the source-owned public posture summary for the README, getting-started docs,
Python README, release readiness docs, and website wording. It describes what a public reader may
infer from the current repository state. v1.4.0 is published through the four selected package
channels, with each proof recorded in the publication verification. Publication does not authorize
production support, benchmark superiority, Spark displacement,
external execution, or fallback execution.

Finished-product v1 scope is defined in
[`docs/release/finished-product-scope.md`](finished-product-scope.md). Public wording should start
from supported ShardLoom surfaces, not from broad external-engine replacement framing.
The active v1 queue and feasibility firewall is tracked in
[`docs/release/v1-inclusion-scope-matrix.md`](v1-inclusion-scope-matrix.md).
The selected local/source/package v1 release track is tracked in
[`docs/release/v1-local-source-package-release.md`](v1-local-source-package-release.md).
The four selected package channels provide 1.4.0 technical-preview installation.
The [release notes](v1.4.0-release-notes.md) cover local resource selection,
native declaration inspection, reusable Arrow IPC snapshots and shared execution.
The [publication record](v1.4.0-publication-verification.md) identifies the verified artifacts.
The real production environment gates remain blocked.
The scoped local SQL/Python/DataFrame front-door runtime boundary is defined in
[`docs/architecture/v1-front-door-runtime-scope.md`](../architecture/v1-front-door-runtime-scope.md).
The scoped local/prepared v1 Vortex runtime boundary is defined in
[`docs/architecture/v1-vortex-runtime-scope.md`](../architecture/v1-vortex-runtime-scope.md).
The scoped local SourceState and prepared-state reuse boundary is defined in
[`docs/architecture/v1-source-prepared-state-scope.md`](../architecture/v1-source-prepared-state-scope.md).
The scoped local output/sink scope is defined in
[`docs/architecture/v1-local-output-sink-scope.md`](../architecture/v1-local-output-sink-scope.md);
append remains unsupported outside a later closed gate.
The scoped local observability/supportability boundary is defined in
[`docs/architecture/v1-observability-support.md`](../architecture/v1-observability-support.md);
support bundles remain local/redacted and remote telemetry/upload surfaces remain unsupported.

## Local Engine Maturity

### Published 1.4.0

Use the [release notes](v1.4.0-release-notes.md) for local resource defaults,
native input inspection, Arrow IPC snapshots and shared query changes.
The [publication record](v1.4.0-publication-verification.md) ties those
features to the tag, binaries and package checks. Python examples using
named DataFrame relations and typed SQL parameters require the native
extension on Linux or macOS. The file-based [first workflow](../../examples/paid-orders/quickstart.py)
also runs with the bundled CLI.

### Using a checkout after 1.4.0

The following changes are in source after the release tag. A checkout can
still display `1.4.0`. Record its Git commit and use a matching Python
client, extension and CLI. If you use one of these optional features,
check the saved state before switching builds.

| Affected state | What to do on the newer source |
| --- | --- |
| [Training splits](../architecture/native-ai-data-workflows-2026-10-24.md#single-read-splits-and-historical-feature-eligibility) | Keep the original labels to reproduce an experiment. Regenerate the whole population before mixing assignments. `shardloom.bucket.v1` uses the native key encoding. |
| [Fitted features](../architecture/native-ai-data-workflows-2026-10-24.md#fit-once-and-apply-the-same-feature-state) | Refit v1 state on the same training population for v2. Keep its category mapping with the model that consumes it. |
| [Lexical index](../architecture/native-ai-data-workflows-2026-10-24.md#native-lexical-integration-contract) | Rebuild v1 and v2 indexes for the v3 Vortex layout. Keep the corpus and source generation together. |
| [Compact vector comparison](../architecture/native-ai-data-workflows-2026-10-24.md#explicit-affine-comparison-contract) | Check the report version. The v2 evaluator compares exact and reconstructed scores on one input. A shortlist can miss an exact result. |
| [Foundry incremental checkpoint](../architecture/native-foundry-integration-2026-10-25.md#local-integration-and-recovery) | Start from a complete snapshot at a new checkpoint path for v2. Keep the prior checkpoint separate. Transform entry points require the native transport. |
| [Local portable worker](../rfcs/0047-portable-serverless-worker-and-durable-artifacts.md#local-worker-integration-contract) | The job stays at v1. Use v2 prepared and result manifests and v2 evidence. The host must retire old v1 manifests separately. The worker cannot reclaim them. |

These changes concern specific saved artifacts and reports. They do not
require rewriting ordinary Vortex files. The [phase plan](../architecture/phased-execution-plan.md#current-execution)
tracks live host, Foundry enrollment and AI scale checks separately from
local tests. No remote service is enabled by installing the package.

<a id="current-source-additions-after-100"></a>

### Published 1.3.0 additions since 1.1.0

Published `1.3.0` packages consolidate accepted local engine, API,
and verification work since `1.1.0`:

- Pure-AST SQL binder (`sqlparser = 0.64.0`) in `shardloom-plan::sql_binder` and converged AST-bound SQL/LazyFrame native execution (flat N-way joins, partitioned analytic windows, uncapped set operations, reusable materialized CTEs, decorrelated subqueries, `QUALIFY`/`FETCH`, compiled batch expressions, and scan probe min/max/`InList`/3-bit Bloom runtime filters).
- Exact Vortex footer metadata aggregates, exact `i128` `SUM`/`AVG` accumulation, cross-query `ResidentLayoutSlotPool` / `LayoutReader` reuse, gated `SegmentPrefetchPolicy` coalesced byte-range I/O, unified session-persistent `ComputePool` scheduling, content-driven `FirstBatchProfile` readers, direct `VarBin`/`VarBinView` Zstd encoding, binary Arrow IPC worker framing, and `16K`–`64K` native Vortex query spill with single-pass streaming digests.
- Rich column workflows (`Float16`/`Float32`/`Float64` vectors, declared embeddings, fixed/variable tensors, sparse coordinates, affine quantization codes, inline binary, and nested variants), deep nested traversal (`depth-24`), optional `shardloom.ai` / Foundry / RFC 0047 portable-worker surfaces, and the `14/14` multi-table TPC-H (`8` tables) + SSB (`5` tables) offline dual-oracle parity suite.

The [1.3.0 release notes](v1.3.0-release-notes.md) and
[1.3.0 publication verification](v1.3.0-publication-verification.md) record the local `1.3.0`
CLI, native module, published GitHub, TestPyPI, PyPI, and Homebrew artifacts and checks;
external `100M` ClickBench screens remain separate gates (`claim_gate_status=not_claim_grade`,
`fallback_attempted=false`, `external_engine_invoked=false`).

### Published 1.1.0 additions since 1.0.0

The published 1.1.0 package includes the [connected programming model](../reference/connected-programming.md),
accepted analytical families, shared direct local readers/writers and
[applied adaptive resource decisions](../architecture/native-adaptive-acceptance-2026-11-02.md).
The [local table readers](../architecture/native-local-table-readers-2026-11-02.md)
add finite Iceberg v1/v2, Delta and Hudi Copy-on-Write profiles across all five
public interfaces. Catalog discovery, remote table access and table commits
remain outside those profiles. Named schemas, logical types and per-format
visibility restrictions remain authoritative.

The [preparation-contract observation](../benchmarks/native-preparation-contracts-2026-11-02.md)
records one complete fresh preparation and Full43, including the accepted
combined-time gain and higher query total. It is source-build engineering
evidence, not a measurement of the published package or a comparative public score.
The [source examples](../../examples/source-interfaces/run.py) and
[1.1.0 source milestone record](v1.1.0-release-notes.md) retain dated source
acceptance. The separate [1.1.0 publication verification](v1.1.0-publication-verification.md)
records the artifact identities and install checks for this release.

### Published package and support promise

**Published local engine; operational hardening in progress.** This is the current public
support label. The technical-preview designation describes the support promise, not whether
the engine or packages exist. Install 1.4.0 through GitHub, TestPyPI, PyPI or Homebrew.
[Publication verification](v1.4.0-publication-verification.md).

The published Linux x86_64 and macOS arm64 wheels include the
[native Python surface](../architecture/native-python-surface-2026-10-10.md).
Its [local acceptance](../benchmarks/native-python-surface-2026-10-11.md) covers
native input/results, in-process operations, typed plans, an isolated installed
wheel and six paired complete Python workflows. Hosted integration completed in
[PR #1541](https://github.com/depsilon/shardloom/pull/1541). The 1.4.0 local package acceptance records a macOS ARM64 CPython 3.10 stable-ABI
wheel and 665 native integration tests with no failures, errors or skips. Registry
proofs retain their own native Linux/macOS installation results (`665` tests with `0` skips on both platforms). Windows retains
a CLI-backed Python package and process transport. Publication does not extend the production-support promise or
establish a new ingest or Full43 result.

The [1.4.0 release](v1.4.0-release-notes.md) adds automatic local resource
selection, inspection of bound inputs and shared execution improvements while
retaining the Context/Result interface, native ownership and spill contracts. The
[migration guide](../reference/python-api-migration.md)
explains native transport selection on Linux/macOS, typed errors by default,
result reuse and context lifecycle behavior.
Linux and macOS registry wheels expose the native Python surface through the
CPython 3.10 stable ABI. The GitHub prerelease wheel is tagged
`cp310-abi3-macosx_27_0_arm64`. The release record lists the registry tags,
installation results and artifact identities. [1.4.0 publication verification](v1.4.0-publication-verification.md). Local execution can choose omitted memory and parallelism limits.
Managed allocations and explicit environment loading require both.

The local engine executes admitted SQL, Python/DataFrame and CLI workflows through one native
pipeline, including typed and nested results, exact decimal reductions, analytic frames and
local writers. Native ordering spill, cancellation, corrupt-run and quota rejection, slow or
failed consumers, source-generation checks and owned cleanup have executable evidence. Their
scope is recorded in the [resource contract](../architecture/native-relational-resources-2026-10-02.md)
and [fresh pre-release acceptance](../benchmarks/native-fresh-unpaced-uat-2026-10-14.md).

The historical acceptance records below preserve the limits and measurements
of each original unit. Version 0.7.0 includes the subsequent accepted work
through the [format strategy correction](../architecture/native-format-strategy-parity-2026-10-21.md);
later spill and ownership acceptances do not rewrite those earlier results.

The v0.5.1 release includes reviewed FSST/Zstd buffer ownership,
public resident batch intake and incremental results, plus two retained native
CPU optimizations. The [original acceptance report](../benchmarks/native-engine-acceptance-2026-10-06.md)
records the complete source/public/Full43 checks and the three dropped hardware
prototypes. PR #1526 merged after all 39 hosted checks passed. Published v0.4.0
predates these additions. Target-cohort gains are not a broad engine performance claim.

The subsequent [Zstd workspace acceptance](../benchmarks/native-codec-workspaces-2026-10-07.md)
adds actual decoder and by-reference prepared-dictionary admission to the same
native memory owner. Local ownership and complete regression checks pass;
PR #1528 merged after all 39 hosted checks passed with the accepted runtime
source unchanged. Compression/training state and other
unreviewed allocations remain outside that finite resource proof. The change is included in v0.5.1; the public support label is unchanged.

The [builder acceptance](../benchmarks/native-builder-resources-2026-10-07.md)
further covers native primitive/Boolean/decimal Chunked output and builder
finalization buffers, preserving independent value/validity ownership. Complete
local source/public/Full43 checks and packet inspection pass. PR #1529 merged
after all 39 hosted checks passed with the accepted runtime unchanged; production
verification passes. That unit excluded child decoder scratch, structural
metadata and general operator spill; subsequent units have separate acceptance.
Its measured cost screen is a resource-correction check,
not a speedup or process-RSS guarantee.

The subsequent [compression resource correction](../benchmarks/native-compression-resources-2026-10-15.md)
passes complete local acceptance for named Zstd input/output buffers and
audited compressor/default-trainer heap reservations. Six broad gates, 72 vendor
tests, 80 direct tests, 757 public cases and one Full43 pass succeed; its
18-cell lifecycle screen stays within the declared cost limits. PR #1555 merged
after all 44 checks passed, with three installed-wheel lanes and production
verification recorded in the [hosted packet](../benchmarks/evidence/native-compression-hosted-2026-10-15.json).
This source change follows the immutable 0.6.0
packages. Its original claim excludes structural metadata; the subsequent
extension below retains a separate acceptance record. Unreviewed providers and
process RSS retain their separate boundaries; the public support label is unchanged.

The [Zstd frame metadata extension](../benchmarks/native-zstd-metadata-resources-2026-10-16.md)
admits the two frame vectors before construction, shares ownership through
clones/slices/nullability casts and creates fresh receiving metadata for native
transfer. Six Rust gates, 67 provider tests, 100 direct methods, 4,827 public cases,
all 18 lifecycle cells and one Full43 pass succeed. All 13,728 portable members
pass independent inspection. PR #1562 completes hosted integration after all 44
checks, three installed-wheel lanes and preview/production verification pass.
The [hosted packet](../benchmarks/evidence/native-zstd-metadata-hosted-2026-10-16.json)
preserves those separate observations. Raw caller-owned
APIs, fixed allocator/Arc overhead, other codecs and process RSS remain outside
this requested-capacity claim. Published 0.6.0 packages are unchanged.

The [variable-binary buffer-table extension](../benchmarks/native-varbin-metadata-review-2026-10-16.md)
shares table ownership through native text/binary selections and admits new
tables in the reviewed constructors, codecs, Chunked builder and receiving
session. Safe construction/replacement checks host-readable contents; checked
reuse preserves validated native values. Six fresh Rust gates, 3,587 standalone
provider tests, 100 direct methods, 4,827 public cases and one Full43 pass succeed.
All 32 lifecycle cells pass the unchanged rule across both comparison orders;
independent inspection verifies all 19,538 portable members. PR #1563 completes
hosted integration after all 44 checks, three installed-wheel lanes and
preview/production verification pass. The
[hosted packet](../benchmarks/evidence/native-varbin-metadata-hosted-2026-10-16.json)
preserves those separate observations. Raw table exports, general builder/deduplication/compaction
scratch, fixed allocator/Arc overhead and process RSS remain outside this finite
claim. Published 0.6.0 packages and the public support label are unchanged.

The [selected text views](../benchmarks/native-selected-text-views-2026-10-15.md)
construct views only for selected rows inside the admitted sparse Zstd filter.
The frozen comparison retains this change: Q23 improves in all ten target pairs,
while all four other parallel controls have slower medians within their declared
limits. Seven Rust/provider gates, 80 direct tests, 757 public cases and one
Full43 pass succeed. The 2,305-member packet preserves all samples and failures.
PR #1556 merged after all 44 checks passed, with three installed-wheel lanes
and preview/production source verification. The acceptance report's deployment
addendum records the completed production check. Published 0.6.0 packages and
decoded frame bytes are unchanged; no general speedup or process-RSS cap is claimed.

The October 15 subquery acceptance admits finite streaming producers through existing IN/NOT IN,
row membership, EXISTS/NOT EXISTS, quantified ANY/ALL and scalar subqueries
with statically declared inner sources and schemas. The
[subquery acceptance report](../benchmarks/native-stream-subqueries-2026-10-15.md)
records 3,724 public cases, 96 direct methods, six Rust gates and all 43 queries.
PR #1560 merged after all 44 checks passed. Three installed-wheel lanes each
pass 96 methods without skips, and the
[hosted packet](../benchmarks/evidence/native-stream-subqueries-hosted-2026-10-16.json)
verifies preview/production source and navigation. At that acceptance,
membership/index state remained resident under credit; replay spill did not
spill that state. The later [membership spill acceptance](../benchmarks/native-subquery-membership-spill-2026-10-19.md)
has its own bounded state and cleanup proof. The published 0.6.0 packages
retain their release-time scope.

The [dynamic predicate extension](../benchmarks/native-stream-dynamic-subqueries-2026-10-16.md)
adds declared finite streaming sources to existing parameter-dependent IN/NOT IN,
row membership, EXISTS/NOT EXISTS and quantified ANY/ALL subqueries. All six Rust
gates, 100 direct methods, 4,827 public cases and all 43 query results pass locally.
Independent inspection reopens all 25,530 evidence members. PR #1561 merged
after all 44 checks passed; three installed-wheel lanes each pass 100 methods
without skips. The [hosted packet](../benchmarks/evidence/native-stream-dynamic-subqueries-hosted-2026-10-16.json)
verifies preview/production source and navigation. Dynamic scalar output-schema inference and opaque undeclared
callbacks remain unsupported. The original membership/index proof used
resident state; later membership spill has separate acceptance. This source
addition did not change the immutable 0.6.0 package scope.

The [completion-aware input unit](../architecture/native-input-completion-2026-10-07.md)
adds opt-in `from_batches(..., streaming=True)` for one finite source used once,
with incremental results, bounded small collection or one native Vortex destination. Its
[corrected local acceptance and packet inspection](../benchmarks/native-fsst-admission-2026-10-07.md)
pass, including complete input above the native grant and late-failure safety;
[PR #1530](https://github.com/depsilon/shardloom/pull/1530) completed hosted integration.
The corrected runtime also rejects malformed FSST row lengths before native
decoder allocation. At most one native input batch is retained.
The subsequent [ordering and general aggregate unit](../benchmarks/native-stateful-aggregation-ordering-2026-10-08.md)
has complete local acceptance and packet inspection for Scan/Filter/Project/Sort/Limit/Aggregate.
Limits drain all input; native ordering and general aggregation can share an
explicit spill policy. Hosted integration completed in
[PR #1531](https://github.com/depsilon/shardloom/pull/1531), with all 39 checks
passing and the accepted runtime unchanged. The current
[join pressure unit](../architecture/native-join-pressure-2026-10-08.md) adds an
explicit native strategy for all seven join kinds and one single-use batch source
on either side, alongside ordinary file/resident sources. Its
[complete local acceptance](../benchmarks/native-join-pressure-2026-10-08.md)
passes constrained native spill, all 213 streaming cases, unchanged public/direct
regressions, 129 Full43 results and independent packet inspection. Hosted
integration completed in [PR #1532](https://github.com/depsilon/shardloom/pull/1532)
after all 39 checks passed; production deployment and browser verification pass
with all accepted runtime assets unchanged.
The [window pressure unit](../architecture/native-window-pressure-2026-10-08.md)
extends that explicit policy and single-use input contract to the existing
analytic functions, frames and exclusions. Its
[complete local acceptance](../benchmarks/native-window-pressure-2026-10-08.md)
passes file-backed and streamed 16-MiB native pressure controls, 442 streaming
cases, 28,871 public checks including 1,498 added spill-frame cases, and all 129
Full43 results. Independent packet inspection passes; hosted integration
completed in [PR #1533](https://github.com/depsilon/shardloom/pull/1533) after all
39 checks passed, with unchanged runtime assets and actual preview/production
verification in the [hosted receipt](../benchmarks/evidence/native-window-hosted-2026-10-08.json).
The subsequent [pivot pressure unit](../benchmarks/native-pivot-pressure-2026-10-08.md)
has complete local engine acceptance and independent packet inspection for
file/resident-memory relational pivots. Two native 16-MiB controls return all
6,145 wide-key results; resident denial and a 512-MiB ample control pass.
The public portfolio now contains 32,497 checks and 18,595,284 complete row
comparisons, including 3,626 added pressure checks and 133 incremental proofs;
all 129 Full43 comparisons pass. The original summary-controller failure and
exact two-file harness repair remain explicit in the evidence. Pivot support
alignment passes nine checks, seven native examples and rendered desktop/mobile
search verification. PR #1534 merged at `d7898cb9` after all 39 checks passed on
`1675693e`; the [hosted receipt](../benchmarks/evidence/native-pivot-hosted-2026-10-08.json)
records production deployment, matching preview/production text and search,
primary review and the separately documented test-message cleanup. Direct prepared unary pivots
remain resident, and dynamic one-shot pivot input rejects before demand.
Resident input remains the default. These capabilities are included in v0.5.1;
no process-RSS bound or public maturity change follows from publication.

Version 0.6.0 includes complete local
[input growth acceptance](../benchmarks/native-input-growth-2026-10-09.md):
cumulative batch input, top-level schema metadata and compact generated ranges
grow under the shared query grant. All 15 source gates, 20 growth workflows,
five input-pressure controls, complete public/streaming regressions and all 129
Full43 results pass, followed by independent packet inspection and complete
documentation/example/browser checks. PR #1539 merged at `7d8230b2` after all
39 checks passed; the
[hosted receipt](../benchmarks/evidence/native-input-growth-hosted-2026-10-09.json)
binds identical accepted/merged trees and actual production verification.
Per-frame and small-result bounds remain. Later accepted units add
[typed input](../architecture/native-typed-input-2026-10-10.md) and
[multiple/repeated producers](../architecture/native-stream-input-composition-2026-10-13.md).
Streamed compatibility destinations, fanout and deeper unadmitted traversal
remain implementation work. Historical 0.5.1 artifacts retain their release-time
behavior; the public support label is unchanged.

The remaining maturity requirements are an explicit supported local workload/platform envelope,
accounting and safe failure through readers/codecs/operators/writers, and accepted workload-wide
pressure, cancellation, fault and recovery evidence. A query memory grant is not a process-RSS
ceiling; broader allocation, unadmitted state pressure and recovery remain
incomplete. The
[local-engine exit criteria](production-certification-gate.md#local-engine-preview-exit-criteria)
define the required evidence and approval. Missing cloud integrations or complete SQL parity do
not, by themselves, block a stable release for a narrower declared local scope.

The earlier October 9 capability milestone was published as corrected v0.5.1
through GitHub, TestPyPI, PyPI and Homebrew. Its
[publication verification](v0.5.1-publication-verification.md)
records the source, registry builds and channel installation proofs.
The original v0.5.0 tag/assets remain immutable; its
[interruption record](v0.5.0-channel-interruption.md) preserves the failed
Windows build that stopped that version before registry upload.
[Full fresh UAT](../benchmarks/release-candidate-fresh-uat-2026-10-09.md) passed
**before** the version bump: 99,997,497 freshly ingested rows, all 129 complete
query comparisons and all 18 modular input/output cohorts. Those measurements
retain their original pre-bump source and executable identities.

## Claim Boundary

Public claim booleans remain fail-closed unless a later release-approved gate changes them:
the publication-attempt fields below describe this status/gate surface's side effects, not
the history of the already published package channels.

```text
package_publication_status=published_v1.4.0_selected_channels
public_package_release_claim_allowed=true
public_release_claim_allowed=false
public_package_claim_allowed=false
performance_claim_allowed=false
performance_superiority_claim_allowed=false
production_claim_allowed=false
spark_replacement_claim_allowed=false
broad_engine_replacement_claim_allowed=false
drop_in_replacement_claim_allowed=false
production_platform_claim_allowed=false
publication_attempted=false
tag_created=false
package_upload_attempted=false
fallback_attempted=false
external_engine_invoked=false
```

## Current Public Posture

| Surface | Current posture | What this permits | What remains blocked |
| --- | --- | --- | --- |
| Source checkout | Supported for local development and admitted native workflows. | Clone, build, run local CLI/Python workflows, inspect evidence. | Production support and performance claims beyond accepted evidence; a source build alone does not verify package channels. |
| Local first-10-minutes path | Supported through getting-started examples, `scripts/release_dry_run_proof.py`, and local smoke reports. | Local execution proof over installed or source-built artifacts. | Production or performance claims; the proof command itself does not publish, tag, sign or use secrets. |
| CLI and Python front doors | Scoped local CSV, JSON/JSONL/NDJSON, generated rows, local Vortex, feature-gated structured files, and admitted read-only local Iceberg/Delta/Hudi snapshots through explicit ShardLoom routes. | Use the installed capability report and table selectors to check adapter and schema limits. | Broad SQL/DataFrame parity, server/API production support, remote object-store/table access, catalogs, hidden external execution. |
| SQL/DataFrame-style surface | Selected local-source projections, filters, joins, aggregates, bounded collects, and local writes are admitted through ShardLoom routes. | Scoped local workflow evidence and deterministic unsupported blockers. | PySpark/pandas/Polars parity, arbitrary SQL/DataFrame runtime, performance equivalence. |
| Vortex preparation and local primitives | Feature-gated local `vortex_ingest` creates `VortexPreparedState` evidence for scoped flat local inputs. Scoped local Vortex primitives are covered by the feature-gated local Vortex runtime scope. | Explicit preparation, prepared/native route inspection, and local primitive count/filter/project route reports. | Broad writer support, object-store/table/catalog preparation, generalized Vortex Source/Sink runtime, production staging. |
| SourceState and prepared-state reuse | The declarative source/prepared-state scope, golden fixtures, and invalidation matrix define local reuse through `ResidentVortexSession`, with source-generation and declaration validation on each execution and no query-answer cache. This scope report is declarative specification, not runtime evidence; current runtime evidence remains in live tests and harnesses. | Local SourceState normalization and explicit session or VortexPreparedState reuse, with deterministic invalidation behavior where exercised by live tests. | Global hidden cache, external cache service, object-store/table prepared-state reuse, broad non-local preparation, production cache claims. |
| Local output/sink scope | The declarative output/sink scope records the single `native_vortex_query` route through `shared_native_workflow`, its admitted format/method/policy declarations, and no-fallback posture. The scope report is not runtime verification; complete-value readback and writer behavior must be established by live tests or harnesses. | Local output through the shared native workflow for admitted formats and shapes, with runtime sink evidence reported by live executions. | Append mode, object-store output paths, table/catalog writes, Iceberg/Delta transactions, remote URI sinks, broad nested/complex sink claims. |
| Observability/supportability | Scoped local doctor, support-bundle, agent-contract, capability, runtime-report, schema-coverage, plan-only explain/estimate, diagnostic-code, issue-template, and benchmark-field checks are closed by the v1 observability/support boundary. | Local redacted support bundles, deterministic troubleshooting, side-effect-free support surfaces, and no-fallback/no-external-engine support evidence. | OpenTelemetry/OpenLineage export, remote support upload, live profiling collection, production observability/SRE claims, and performance claims. |
| Benchmarks | The parameterized local harness runs one ShardLoom candidate through the public native workflow, with declared input state and output format. It retains source, executable, command, timing, and complete-result evidence. Comparison engines provide independent references only. | Local correctness comparisons with explicit timing boundaries; published historical evidence keeps its original scope. | Public performance superiority, Spark displacement, stale-artifact claims, timing-surface substitution. |
| Object store, lakehouse, Foundry, live/hybrid | Mostly report-only, fixture-scoped, or blocked for broader platform routes. | Capability posture, local fixture proof where explicitly named, blocked diagnostics. | Production platform/runtime claims and managed-service integrations. |
| Website | Static public interpretation layer over checked-in source/evidence. | Claim-safe docs, use-case, benchmark, status, and architecture views. | Runtime expansion, package publication, public benchmark freshness beyond promoted artifacts. |
| Package/release channels | GitHub prerelease assets, TestPyPI, PyPI and Homebrew provide verified 1.4.0 installs. | Install with `python -m pip install shardloom==1.4.0` or `brew install depsilon/tap/shardloom`. The package guide lists compatible Python platforms. | Scoop, winget, conda-forge, GHCR, crates.io, real production environment gates, signing/attestation expansion, and production/package-maturity claims remain blocked. |

## Public Docs Ownership

| Public surface | Role | Required source |
| --- | --- | --- |
| `README.md` | Compact public entry point and support-posture summary. | This matrix plus `docs/architecture/compute-engine-flow-reference.md`. |
| `docs/release/finished-product-scope.md` | Canonical v1 support boundary and allowed public claim language. | Phase plan plus per-claim evidence matrix. |
| `docs/release/v1-inclusion-scope-matrix.md` | V1 required/candidate/deferred row classification and unsupported-surface firewall. | Phase plan plus known unsupported paths. |
| `docs/architecture/v1-front-door-runtime-scope.md` | Scoped local v1 SQL/Python/DataFrame front-door boundary. | Python parity matrix, user route capability report, and local scenario runner. |
| `docs/architecture/v1-vortex-runtime-scope.md` | Scoped feature-gated local/prepared v1 Vortex runtime boundary. | Declarative local Vortex primitive and user route reports; live tests and the public workflow harness provide runtime evidence. |
| `docs/architecture/v1-source-prepared-state-scope.md` | Scoped local SourceState and prepared-state reuse boundary. | Declarative source prepared-state scope report, golden fixtures, invalidation matrix, user route capability report; live tests/harnesses provide runtime evidence. |
| `docs/architecture/v1-local-output-sink-scope.md` | Scoped local output/sink scope. | Declarative local output sink scope report, golden fixtures, user route capability report; live tests/harnesses provide complete-value readback and runtime writer evidence. |
| `docs/architecture/v1-observability-support.md` | Scoped local observability/supportability boundary. | Observability support report, diagnostic-code stability doc, troubleshooting guide, issue templates, route capability report, API/schema stability report, and benchmark timing-surface fields. |
| `docs/getting-started/install.md` | Source checkout and local install path. | This matrix plus package-channel readiness docs. |
| `docs/getting-started/source-checkout-install.md` | Source checkout build and local proof path. | This matrix plus release dry-run proof docs. |
| `docs/getting-started/package-user-install.md` | Published package-channel availability, uninstall, upgrade and future-channel boundaries. | Package-channel readiness matrix plus this matrix. |
| `docs/getting-started/first-10-minutes.md` | Local proof walkthrough. | This matrix plus release dry-run proof docs. |
| `docs/getting-started/examples.md` | Copyable scoped examples and blockers. | This matrix plus relevant capability docs. |
| `docs/getting-started/v1-supported-unsupported.md` | Generated current supported/unsupported surface. | Runs-today support matrix plus package-channel matrix. |
| `docs/getting-started/troubleshooting-support.md` | Local troubleshooting and support-bundle guide. | V1 observability/support scope plus diagnostic-code stability docs. |
| `python/README.md` | Python wrapper/API posture. | This matrix plus Python user-surface and parity gates. |
| `docs/release/public-technical-preview-readiness.md` | Historical public-preview readiness pass and checklist. | This matrix for current posture. |
| `website-src/` | Public web interpretation layer. | This matrix, synced data artifacts, and website readiness checks. |

## Maintenance Rules

- Keep this file as the canonical public status matrix; do not create parallel README-only or
  website-only status tables with different claim boundaries.
- Public docs may summarize the matrix, but they must link back here when they mention package,
  production, performance, broad engine replacement, Spark-displacement, SQL/DataFrame,
  object-store/lakehouse, Foundry, or release posture.
- Positive broad replacement, drop-in parity, production platform, performance superiority, or
  broad SQL/DataFrame parity language is blocked unless a matching claim row is closed. Otherwise
  the wording must be framed as blocked, unsupported, baseline-only, historical, or no-fallback
  policy.
- Benchmark wording must state `timing_surface` and `claim_gate_status` before comparing numbers.
- Package wording must distinguish source checkout, local wheel dry run, selected published
  v1.4.0 channels, blocked future channels, and production/package-maturity claims.
- Website and docs changes must preserve `fallback_attempted=false` and
  `external_engine_invoked=false` for ShardLoom execution evidence.
