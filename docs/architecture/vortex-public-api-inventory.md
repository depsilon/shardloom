# Vortex Public API Inventory

## Purpose
This document records upstream `vortex` public APIs inspected for ShardLoom adapter work and defines
narrow adapter boundaries. It is an API evidence inventory, not an implementation authorization
document.

Active phase status, active queue placement, and CG closeout decisions live in
`docs/architecture/phased-execution-plan.md`. This document is an API evidence inventory. It may
record what was inspected, but it does not authorize new Vortex IO or mark CG-1/CG-2/CG-3 complete.

Status words in historical sections below describe evidence recorded at the time of the original
phase note. They are not active queue state and do not override `phased-execution-plan.md`.

## January 2 shared computation review

The [8E review](vortex-compute-review-2027-01-02.md) maps tagged upstream
capabilities to shared consumers, barriers and test cases. The open 0.99
proposal is a separate dependency review. The inventory below continues
to describe the admitted 0.97 graph.

## December 27 native provider inventory

The [provider review](../dependencies/vortex-upstream-review.md#native-boundaries)
records the 0.97.0 array, selection and file interfaces. Decimal readers
distinguish the representation on disk from the form returned to a
consumer. Dictionary lookups retain the source owner while checking
selected codes. The bound reader owns statistics tied to its schema.
Use the [source inventory](../../vendor/vortex-array/upstream-provenance.json)
and [locked graph](../../Cargo.lock) to identify the exact provider.
Earlier certificates and timings remain tied to their original builds.

## Historical status snapshot

The entries below record earlier provider admissions. The [October 24 refresh](native-vortex-provider-refresh-2026-10-24.md)
now resolves Vortex 0.90.0 and has completed local runtime/UAT acceptance. The
[acceptance report](../benchmarks/native-vortex-provider-refresh-2026-10-24.md)
records current proof: 6,072 native tests, 3,246 default tests, the 140-test
installed wheel, public and modular results, fresh-ingest digest path, and one
isolated Full43. The portable replay passes with eight corruption controls; PR, CI, review
and merge are pending. Use the active phase plan for queue placement and current
runtime support; the historical entries below are not admission for new callers.

- Approved historical metadata/footer path: feature-gated local metadata/footer fixture open.
- Approved local primitive scan paths: feature-gated local `.vortex` primitive paths for `CountAll`,
  `CountWhere`, `FilterPredicate`, `ProjectColumns`, and `FilterAndProject`, plus the scoped
  `FilterAndProject` source-order residual limit where recorded in
  `docs/architecture/phased-execution-plan.md`.
- Prepared encoded execution surfaces: prepared encoded filter, projection, and filter-project
  evidence paths with source-bound prepared batch envelopes, reader split-ref validation, explicit
  reader-generated kernel-input admission, and narrow direct reader-chunk lowering for constants
  through `ArrayRef::as_constant()`, dictionaries including nullable codes/values through
  `DictArray` slots, sparse patch/fill chunks through `Sparse` patch indices/values plus fill
  scalar, and run-end arrays including nullable values through `RunEnd` slots.
- Still blocked reader-chunk lowering: nullable sparse validity, nested/extension
  values, scalar row access, canonicalization, Arrow conversion, decoded row materialization, and
  generalized Source/Sink extraction remain deferred until phase-plan work proves
  dtype/encoding-specific no-decode mappings.
- Vortex-native provider framing: upstream Vortex array, compute, scan, source, and sink APIs may be
  native providers only when isolated in approved ShardLoom boundaries, version-recorded,
  feature-gated, policy-admitted, certificate-required, and no-fallback. Current reader-backed
  evidence carries `VortexNativeProviderBoundary` with provider kind, crate/version, API surface,
  feature gate, admission policy, certificate requirement, external-engine status, and fallback
  status.
- Local native Vortex admission framing: `compute-capability-matrix` and
  `vortex-count-benchmark` now expose the admitted `local_vortex_count_scalar` lane for local
  Vortex scan `CountAll` to typed scalar result evidence. Local primitive scan/filter/project/count
  lanes are feature-gated runtime evidence; broad object-store/table reader, generalized schema
  reader, operator/workload, and performance claims remain gated.
- Compute-provider report framing: execution certificates carry `ExecutionProviderKind` fields,
  while `VortexComputeProviderReport`, `VortexComputeProviderAlignmentReport`, and
  `VortexIntegrationBoundaryReport` keep upstream Vortex-native provider boundaries distinct from
  Vortex query-engine integrations and external baselines.
- Source/Split admission framing: `vortex-api-inventory` exposes
  `shardloom.vortex_source_split_runtime_admission.v1` for the scoped
  `local_vortex_file_scan_into_array_iter` runtime path. The proof records the current upstream
  Vortex provider version from `shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION`,
  `vortex-local-primitives`, `VortexFile::scan` / `ScanBuilder` API surfaces, source/split refs,
  local field-mask/predicate-ordering policy, execution/Native I/O refs, and
  `fallback_attempted=false`. This admits the local Vortex source/split runtime path while keeping
  object-store, table/catalog, remote split serialization, and remote Native I/O proof
  external-environment gated.
- Arrow RecordBatch provider admission: the feature-gated local `vortex_ingest` columnar
  SourceState path uses upstream Vortex `ArrayRef::from_arrow(RecordBatch)` for non-empty flat
  Parquet/Arrow IPC/Avro/ORC batches. The traditional benchmark compatibility-import writer uses
  the same provider surface for local fact/dimension/CDC table artifact creation. The CLI
  and benchmark reports expose provider kind/surface/strategy, input layout, record-batch count,
  scalar-copy-avoidance evidence, and `vortex_preparation_spine_*` provider/source/sink/split
  evidence. The preparation spine classifies each route with the Vortex-first decision, feature
  gate, provider crate/version/API surface, source split refs, whole-local-file byte ranges, row
  ranges, Vortex write/reopen surfaces, prepared-artifact segment evidence, Native I/O certificate
  posture, and no-fallback fields. This is product local prepare-once artifact creation; it is not
  Arrow-default execution, object-store/table support, remote production support, or a performance
  claim.
- Differential preparation overlay admission: the same `vortex_ingest` route can now prepare a
  declared append-only delta source into a separate local Vortex artifact and emit
  `vortex_differential_preparation_*` evidence linking base SourceState/VortexPreparedState
  fingerprints, delta SourceState fingerprints, changed ranges, overlay manifest digest,
  correctness digest, replay verification, Native I/O certificate refs, and no-fallback fields.
  Update/delete/upsert and schema-mismatch overlays remain blocked before prepared-state reuse; no
  Vortex query-engine integration or external engine is used to repair or merge deltas.
- Capillary cold-preparation admission: the same `vortex_ingest` route now emits
  `vortex_capillary_preparation_*` evidence for source split discovery, read chunk,
  columnarize/encode, Vortex segment write, reopen verification, and sink evidence tasks. The
  report links task manifests, source split/byte/row ranges, Vortex segment refs, writer sink refs,
  execution and Native I/O certificates, correctness refs, no-fallback fields, and prefixed
  PulseWeave FlowInventory/ScarcityLedger/EndoPulse/ProofBound decisions. This wraps the existing
  local Vortex writer/reopen provider surfaces; it does not admit a standalone capillary lane,
  object-store source/sink runtime, distributed scheduling, or performance claim.
- Segment extraction admission framing: `vortex-api-inventory` now exposes
  `shardloom.vortex_segment_extraction_admission.v1` for the `sparse_patch_fill` layout family.
  The report records the Vortex sparse layout concepts checked and admits local non-null sparse
  patch/fill reader chunks into ShardLoom run-length encoded kernel inputs with
  `claim_gate_status=scoped_feature_gated_runtime`, `external_engine_invoked=false`, and
  `fallback_attempted=false`. Nullable sparse validity, nested/extension sparse values,
  object-store sparse segment certificates, and performance claims remain gated.
- Residual boundary framing: reader-generated prepared-batch reports carry
  `VortexResidualBoundaryReport`; admitted constant/dictionary/sparse/run-end kernel inputs use
  `residual_executor=none`, while opaque/nullable/unsupported chunks use
  `residual_executor=unsupported_blocked` with `external_engine_invoked=false`, prohibited external
  fallback, and `fallback_attempted=false`.
- Source-backed expansion evidence: source-backed encoded filter/projection reports expose
  `VortexSourceBackedExpansionEvidenceReport`, linking correctness, execution-certificate, Native
  I/O certificate, benchmark-row requirement, no-fallback evidence, and benchmark/production claim
  blockers for the expansion.
- Still deferred: generalized Source/Sink API integration, object-store scan, table/catalog scan,
  broad reader wiring, writes, Arrow-default execution, GPU/device execution,
  vector/geospatial/media execution, and external query-engine integration execution.
- Historical upstream 0.75 intake: Vortex `0.75.0` remains historical dependency intake material
  superseded by the historical `0.85` snapshot below. Current provider status and sequencing are
  recorded in the [controlled 0.90 refresh](native-vortex-provider-refresh-2026-10-24.md).
  Historical API notes do not admit current runtime
  behavior without provider admission, certificates, no-fallback evidence, and tests.
- TurboQuant posture: upstream Vortex exposes TurboQuant as a vector quantization extension family,
  but ShardLoom now exposes only a blocked capability row for
  `vortex_turboquant_vector_encoding`. No vector quantization, ANN, similarity search, GPU, or
  quantized execution support is claimed.
- Prohibited: DataFusion, DuckDB, Spark, Polars, Velox, `vortex-datafusion`, or similar engines
  executing unsupported ShardLoom residual work as fallback.

## October 16 file metadata buffer provider check

The [file metadata contract](native-file-metadata-buffers-2026-10-16.md) uses the
existing `VortexOpenOptions`, `FooterDeserializer`, `MemorySessionExt` and
`HostAllocator` surfaces. The reviewed `vortex-file` 0.85.0 patch admits copied
footer/schema/layout bytes, cached-segment realignment and optional metadata
payloads before allocation. Native views and clones retain the buffer owner;
already aligned cached slices remain shared. Its fallible `try_prefix_data`
is used by file opens; the original raw `prefix_data` remains a compatibility
surface. The original archive, Apache-2.0 license and local changes are recorded
under `vendor/vortex-file`. Structural metadata collections and writer scratch
remain separate obligations; acceptance is governed by the linked contract.

## October 11 bounded persisted statistics provider check

The [persisted-output unit](native-persisted-reuse-2026-10-11.md) uses Vortex
0.85 `VortexWriteOptions::with_file_statistics`, `PRUNING_STATS`, native scalar
truncation, `StatsSet::merge_ordered`, `Footer::statistics` and
`VortexFile::file_stats`. The pinned accumulator retains batch-statistic builders;
the reviewed `vortex-layout` patch instead retains bounded running state, with
unknown/overflow propagation and compact variable-length bounds. Its source
archive, Apache-2.0 license and exact local changes are recorded under
`vendor/vortex-layout`. Count/size merging in the existing `vortex-array` patch
uses checked u64 arithmetic.

ShardLoom owns field-dependent statistics/footer reservations, durable sink
lifetime and atomic publication. The existing native reader can use exact
integer footer aggregates and conservative range pruning on ordinary reopening.
Computed results establish their own field identities and statistics; they do
not inherit the source's layout/user metadata. Ephemeral run stores retain
disabled file statistics. This keeps the native file format, provider version,
feature boundaries and no-fallback policy; complete lifecycle and cost acceptance
remain governed by the linked unit rather than this inventory.

The [persisted-output acceptance](../benchmarks/native-persisted-reuse-2026-10-11.md)
now records passing provider, resource, complete-value and lifecycle cost gates,
full public regression and fresh UAT, with independently verified source and
result packets. Its hosted integration status remains explicit in that report.

## October 1 computed-result provider check

The [bounded result-stream continuation](native-workflow-streaming-2026-10-01.md)
uses the pinned Vortex 0.85 `ArrayRef`, `StructArray`, `PrimitiveArray`, `BoolArray`,
`VarBinArray`, `Validity`, `Buffer` and host-allocation interfaces. These are native
result construction and ownership providers under `vortex-local-primitives`;
streaming consumers/writers additionally require `vortex-write` on Unix.
Native file scans with ordered row-index selection fetch selected sort payloads
without reevaluating predicates or ordering. Existing Vortex writers persist the
completed native arrays. Arrow conversion remains a compatibility-output boundary.

Historical 0.85 source inspection at the October 1 review of
`vortex-array-0.85.0/src/builders/mod.rs:451-457`
shows that `builder_with_capacity_in` discards its supplied allocator before
calling `builder_with_capacity`. ShardLoom therefore constructs these final
columns using its reserved host allocator and native array constructors. Value,
offset and validity buffer credits survive native clones and slices. This scoped
decision does not assert that every upstream builder or provider allocation is
accounted, and does not introduce another array representation or dependency.
The current 0.90 builder API passes the allocator into supported typed builders;
see the [controlled provider refresh](native-vortex-provider-refresh-2026-10-24.md).
That API shape does not establish complete allocation accounting for metadata,
codec heaps or external owners; verify each ownership boundary separately.

## Inventory Rules

- Record the upstream `vortex` dependency version and license posture.
- Record public API discovery method.
- Classify DType, array, encoding, layout, statistics, file/open, scan/source, write/sink, and Arrow
  interoperability surfaces.
- Keep all broad scan, read-start, row-read, decode, Arrow conversion, object-store, write, and
  fallback paths explicitly blocked unless a phase-plan item authorizes them.
- Keep upstream Vortex-native providers distinct from Vortex query-engine integrations.
- Re-validate upstream public API shapes before any generalized encoded-data execution path.
- Promote any new executable API usage into `phased-execution-plan.md` before implementation.

## Historical Dependency Snapshot (Vortex 0.85 intake)

This records the earlier dependency review. For current versions and provider
scope, use the [October 24 provider refresh](native-vortex-provider-refresh-2026-10-24.md)
and [dependency review](../dependencies/vortex-upstream-review.md).

- Crate: `vortex`
- Version: `0.85`
- License: Apache-2.0 (per dependency review)
- ShardLoom crate using it: `shardloom-vortex`
- Actual Vortex IO implemented: historical metadata/footer fixture open plus approved feature-gated
  local primitive scan paths where recorded in the phase plan
- Fallback execution introduced: no

## October 3, 2026 Vortex 0.87 intake

Vortex 0.87.0 is released, non-yanked and Apache-2.0 with Rust minimum 1.95.
The exact published allocation API remains incompatible with the admitted
recoverable budget-denial contract; the workspace stays on 0.85.0. The
[release review and verification](../dependencies/rust-vortex-refresh-2026-10-03.md)
supersede older draft status for 0.86/0.87, while preserving historical intake
sections below. No 0.87 runtime or performance benefit has been demonstrated.

The upstream [0.87 release](https://github.com/vortex-data/vortex/releases/tag/0.87.0)
and exact tagged/published source were reviewed against current adapter callers.
PERF owners below are existing obligations to which later adoption belongs;
they do not create parallel implementations or close those obligations.

This October 3, 2026 table records the 0.87 intake's then-current callers and
0.85 baseline. It is historical evidence, not the current 0.90 API/caller
inventory. Recheck a row against the [provider refresh](native-vortex-provider-refresh-2026-10-24.md)
before adopting its disposition.

| Surface | Current ShardLoom evidence | Disposition and adoption requirement |
| --- | --- | --- |
| Context allocation, allocator-aware builders and RowFn output ownership | `owned_buffers.rs` supplies typed refusal and final-owner credit; `local_primitive_result_batch.rs` constructs owned columns. No direct RowFn caller was found. | `blocked_until_vortex_or_shardloom_evidence`; PERF-03/07/11. Preserve fallible denial and ownership before replacing current construction. Correct allocator propagation alone is insufficient. |
| One-off/repeated scalar probes and reusable encoded probe state | `local_primitive_result_batch::scalar` and `native_relational_expression` use scalar execution; no repeated-probe API is used. | `native_provider_candidate`; PERF-02/10. Reuse state in the existing result/expression component; prove validity, selected-row semantics and lifetime, then measure complete workflows. |
| Sparse patch filtering | Current sparse reader lowering in `local_primitives.rs` inspects patch/fill slots; no direct `Patches::filter` caller was found. | `native_provider_candidate`; PERF-10. First identify whether the improved upstream path is actually invoked by an admitted native filter. Do not claim an automatic improvement in ShardLoom's separate lowering. |
| Whole-array run-end sums | `local_primitives/encoded_numeric_reduction.rs` already performs weighted reduction over run slots, with slice and null checks. | `native_provider_candidate`; PERF-04/10. Compare the provider against this shared reducer; require matching overflow/null semantics and measured benefit before replacement. |
| Boolean compaction, packed comparisons, mask reduction and RowFn retry/UTF-8 improvements | Owned Boolean result construction already uses packed bits. No `trim_bits` or RowFn caller was found. | `native_provider_candidate`; PERF-07/10/11. Check reachable provider execution and full-allocation credit through slices before adopting compaction or claiming fewer bytes/allocations. |
| Decimal byte-parts i128/i256 and updated serialized format | Current typed payload completion builds `DecimalArray<i128>`; there is no direct byte-parts API caller or admitted i256 payload path. | `native_provider_candidate`; PERF-07/09/11. Validate exact decimal read/write and edition compatibility; the release does not broaden ShardLoom precision by itself. |
| Blocked FoR, per-block references, serialized-ID compressor admission | `vortex_ingest_numeric_encoding.rs` currently filters array IDs through `retain_allowed_encodings`; FoR-specific experiments remain test/benchmark gated. | `wrap_vortex_concept`; PERF-09. Migrate session/compressor admission as one change and prove old/new format round trips before enabling `fastlanes.for_v2`. |
| Narrow-integer and run-aware compression statistics | The shared numeric ingest compressor is an existing provider caller. | `native_provider_candidate`; PERF-09. Compare complete ingest time, output size and downstream queries using the same input and policy. Retain only a measured improvement. |
| CompressionSession, session-built compressor, aggregate vtable and derived-dtype accumulator changes | Existing compressor and aggregate adapter surfaces require API migration. | `wrap_vortex_concept`; PERF-04/09. Check compile/feature coverage and exact aggregate semantics; do not equate API availability with runtime adoption. |
| Bound-expression optimization, Boolean folding, validity reduction, NaN pruning and list-contains null semantics | Existing scan planning binds expressions and uses generic statistics. No NaN-specific predicate caller was found. | `native_provider_candidate`; PERF-10. Admit each expression through existing capability and correctness checks, including null/NaN cases. List semantics do not silently expand the public function set. |
| Zone-map shape checks, decoded-length validation, bit-offset bounds and alignment repairs | Native reads, codecs and selected-buffer views are existing boundaries. | `native_provider_candidate`; PERF-07/09/11. Review applicability to retained code and run malformed-input/ownership regressions with a future provider upgrade. Retaining 0.85 does not certify these upstream fixes as present. |
| Earlier 0.86 writer/sink and execution API changes | Current writers and session/execution wrappers remain on 0.85. | `wrap_vortex_concept`; PERF-07/11. Include these intervening API changes in any 0.85-to-0.87 migration; allocation admission is only its first gate. |
| Arrow/Parquet 59.2, reduced inherited file features, checked-in FlatBuffers bindings and moved modules/extensions | Current compatibility bridge uses 58.3.0; Vortex remains optional and isolated in `shardloom-vortex`. | `dependency_only`. Reconcile bridge types, features, build tools and extension identity together. This review changes no dependency or generated binding. |
| Upstream DataFusion/DuckDB/Spark benchmark or integration work | External engines remain comparison oracles only. | `baseline_only` / `not_applicable`. No runtime integration or fallback admission. |
| CUDA, C/C++/JNI/FFI, upstream Python packaging, CI and documentation-only changes | These are not the admitted Rust CPU provider surface. | `not_applicable` to this upgrade's runtime adoption; device work remains separately gated. Upstream Python behavior does not establish behavior of ShardLoom's own SDK. |

## Historical Upstream Vortex 0.85 Provider-Capability Update

This is the 0.85 capability and dependency review. Its manifest statements and
adoption map describe that earlier intake; use the [controlled 0.90 refresh](native-vortex-provider-refresh-2026-10-24.md)
for current provider/API scope and sequencing.

This section records the workspace-managed `vortex = "0.85"` / `vortex-zstd = "0.85"` dependency
compatibility update. It does not authorize Vortex query-engine integrations, broad runtime support,
object-store/table execution, JSON/geospatial execution, GPU/device execution, SQL/DataFrame
production claims, package publication, or performance claims by dependency availability alone.

Source evidence:

- Upstream changelog index: <https://docs.vortex.dev/project/changelog/>.
- Upstream 0.85 changelog: <https://docs.vortex.dev/project/changelog/v0.85.0>.
- Crates.io version: <https://crates.io/crates/vortex/0.85.0>.
- Versioned docs: <https://docs.rs/vortex/0.85.0>.
- `cargo info vortex@0.85.0`: license `Apache-2.0`, Rust version `1.95`, repository
  <https://github.com/spiraldb/vortex>.
- `cargo info vortex-zstd@0.85.0`: license `Apache-2.0`, Rust version `1.95`, repository
  <https://github.com/spiraldb/vortex>.

Dependency update:

- Root `Cargo.toml` now records workspace dependencies `vortex = "0.85"` and
  `vortex-zstd = "0.85"`; `shardloom-vortex` inherits them as optional, feature-gated
  dependencies.
- `Cargo.lock` now resolves the upstream Vortex crate family to `0.85.0`.
- Default ShardLoom builds still do not enable upstream Vortex.
- Provider-version evidence continues to read from
  `shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION`, avoiding duplicate current-version strings
  across certificates, capability rows, scan/source admission rows, preparation spine reports, and
  benchmark route evidence.
- Active upstream provider-disposition reports use `vortex_upstream_*` schema/field labels so
  current report keys do not encode a stale release number.
- The crate root and `adapter` module keep deprecated `Vortex075*` Rust type aliases for downstream
  compile compatibility; active report IDs and JSON fields use the version-neutral
  `vortex_upstream_*` naming.
- No `vortex-datafusion`, DuckDB, Spark, Polars, Velox, or other external query-engine fallback
  dependency is introduced.

Runtime-relevant 0.76-0.85 API/opportunity map:

| Upstream release family | Classification | ShardLoom incorporation path | Claim boundary |
| --- | --- | --- | --- |
| 0.76 yanked line | `blocked_dependency_hazard` | Record `vortex 0.76.0` / `vortex-zstd 0.76.0` as yanked and skip it as a pinned provider line. | No runtime claim. |
| 0.77-0.79 scan/expression/encoding changes | `wrap_vortex_concept` | Treat as intermediate migration pressure; retain only the current 0.85-compatible ShardLoom adapter surface. | No separate runtime claim. |
| 0.80 `VortexSource`, piecewise sequence, footer validation, layout allocation and editions work | `native_provider_candidate` | Feed source-admission, row-ref/top-K, footer safety, and layout-advisor work through shared Vortex-normalized runtime evidence. | No object-store/table or performance claim by release availability alone. |
| 0.81 file metadata, registry filtering, partition-expression lock behavior, `UnionArray` | `native_provider_candidate` / `blocked_until_shardloom_evidence` | Use file metadata/registry behavior in provider evidence; keep union dtype/scalar values deterministically unsupported at encoded-stat boundaries until a runtime item admits them. | No union execution claim. |
| 0.82-0.84 grouped aggregate, scan statistics, layout/file cache, JSON/Arrow, interleave, row encoder, byte-length, zstd/binary, mask/zip, dictionary/FSST LIKE work | `native_provider_candidate` with existing shared runtime evidence where proven | Keep ShardLoom-native packed-key/capillary grouped state for flat ClickBench-style group-bys unless grouped-list construction becomes cheaper; keep dictionary-derived length transforms unless Vortex `byte_length()` wins a non-dictionary lane; continue using scoped Vortex `LikeKernel`, mask metadata, layout cache, writer/encoding, and strict row-reference provider surfaces where tests prove parity. | No broad grouped aggregate, JSON/geospatial, or performance claim without route evidence. |
| 0.85 BoundExpression, ArrowSession-only import/export, `DynLayout`, strict row indices, session/edition encoding selection, `Map` dtype, updated VarBin/FSST helpers, writer strategy changes | `use_vortex_native_provider` for current adapter migration | Migrate scan pushdown to bound expressions, Arrow import/export to `ArrowSessionExt`, layout inventories to `DynLayout`, top-K materialization to `StrictSortedBuffer`, writer strategy to session-derived encoding membership, and dtype/scalar matches to explicit `Map`/`Union` unsupported handling. | Feature-gated build/provider compatibility only; no new runtime/performance claim. |
| 0.86 draft `VortexWrite`/`OutputSink`, `RowFn`, fixed-width filtering, grouped-state, sequence-cast changes | `surveillance_only` | Track as future migration pressure. Do not pin or publish against unreleased crate lines. | No runtime claim. |

Executable evidence surface:

- `vortex-api-inventory --format json` now exposes
  `shardloom.vortex_upstream_heavy_operator_provider_disposition.v1` under report id
  `perf-runtime-7b.vortex_upstream.heavy_operator_provider_disposition`.
- `vortex-api-inventory --format json` also exposes
  `shardloom.vortex_upstream_local_io_provider_disposition.v1` under report id
  `prod-ready-1a.vortex_upstream.local_io_provider_disposition`.
- Both reports are side-effect-free and report-only: `runtime_execution=false`, `data_read=false`,
  `data_decoded=false`, `data_materialized=false`, `external_engine_invoked=false`,
  `fallback_attempted=false`, and `claim_gate_status=not_claim_grade`.
- Older benchmark promotion code accepts the historical
  `prepare_batch_prepared_state_read_through_vortex075_layout_reader_context_cache_status` field as
  an input alias, but new output uses the provider-neutral
  `prepare_batch_prepared_state_read_through_vortex_provider_layout_reader_context_cache_status`
  key.

Claim boundary:

- Vortex `0.85.0` compatibility is a dependency/build/provider-disposition claim only.
- No new runtime behavior, JSON/geospatial execution, vector/search support, GPU support,
  object-store support, broad SQL/DataFrame support, package readiness, or performance claim is
  added.

## Upstream Vortex 0.75 Dependency Update

Historical note; superseded by the Vortex 0.85 provider-capability update above for current
dependency status.

This section records the workspace-managed `vortex = "0.75"` dependency compatibility update. It does not authorize
new Vortex runtime APIs, JSON/geospatial execution, GPU/device execution, object-store/table
execution, SQL/DataFrame production support, or performance claims.

Source evidence:

- Dependabot PR: <https://github.com/depsilon/shardloom/pull/1223>.
- Upstream release: <https://github.com/vortex-data/vortex/releases/tag/0.75.0>.
- Crates.io version: <https://crates.io/crates/vortex/0.75.0>.
- Versioned docs: <https://docs.rs/vortex/0.75.0>.
- `cargo info vortex@0.75.0`: license `Apache-2.0`, Rust version `1.91.0`, repository
  <https://github.com/spiraldb/vortex>.

Dependency update:

- Root `Cargo.toml` now records workspace dependency `vortex = "0.75"`; `shardloom-vortex`
  inherits it as an optional, feature-gated dependency.
- `Cargo.lock` now resolves the upstream Vortex crate family to `0.75.0`.
- Default ShardLoom builds still do not enable upstream Vortex.
- Provider-version evidence now reads from
  `shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION`, avoiding duplicate current-version strings
  across certificates, capability rows, scan/source admission rows, preparation spine reports, and
  benchmark route evidence.
- Existing approved/scoped provider evidence has been refreshed from `0.74` to `0.75`.
- No `vortex-datafusion`, DuckDB, Spark, Polars, Velox, or other external query-engine fallback
  dependency is introduced.

Runtime-relevant 0.75 API/opportunity map:

| Upstream 0.75 surface | Classification | ShardLoom incorporation path | Claim boundary |
| --- | --- | --- | --- |
| Grouped `sum` / `count` aggregate kernels | `current_runtime_drop_decision` for flat-column routes | Feed `PERF-RUNTIME-7B` only when the route already has pre-grouped Vortex list/fixed-size-list values or evidence proves grouped-list construction is cheaper than ShardLoom's packed-key/dictionary-code/capillary state. The 0.75 source exposes grouped kernels for already-grouped arrays, not a full SQL/hash group-by provider for flat ClickBench-style columns. | No grouped aggregate runtime claim from dependency availability alone. Current SQL/Python/DataFrame aggregate routes should continue using ShardLoom-native grouped state unless a focused route proves Vortex grouped arrays avoid more work than they add. |
| Validity/mask execution context, `definitely_no_nulls`, `execute_no_nulls`, mask `AllTrue`/`AllFalse`, branchless zip, dictionary/FSST/layout-cache optimizations | `native_provider_candidate` with shared runtime evidence for mask metadata, layout-reader cache, and scoped FSST `LikeKernel` helpers | Feed `PERF-RUNTIME-7B` and `PROD-READY-1A` as no-null/null-heavy operator and adapter fast paths. Existing ShardLoom validity diagnostics remain authoritative until provider-gated tests prove equivalent null semantics. Current ShardLoom local primitive tests prove FSST string-contains count/row-index paths call Vortex's native `LikeKernel` without row materialization or fallback; masked dictionary/FSST/direct UTF-8 helpers consume Vortex mask `AllTrue`/`AllFalse`/`true_count` metadata before row work; dictionary code histograms remain ShardLoom-owned runtime state. Shared local open paths use Vortex 0.75 layout-reader cache and report `layout_reader_cache_status` in embedded layout evidence. | No broad nullable, grouped aggregate, dictionary/FSST reuse, or performance claim from dependency availability alone. Mask metadata support is bounded to shared masked UTF-8 helper evidence; layout-cache support is bounded to shared local-open evidence until lane-specific performance proof exists. |
| Layout reader context/cache and child-layout cache work | `wrap_vortex_concept` | Feed `PROD-READY-1A` broad local Vortex read/write certification and `PERF-RUNTIME-7C` prepared/read-through attribution only when reader construction, cache scope, source fingerprints, and Native I/O certificates are explicit. | Layout-reader caching may be reported as diagnostic/planning evidence only until no-decode/no-materialization behavior is certified. |
| Local primitive evidence collector | `shardloom_native_runtime_evidence` | Shared local Vortex primitive loops report `local_primitive_control_plane_micros`, `local_primitive_evidence_collection_micros`, compact layout/encoding signature counts, representative first/last split refs, full split count, and replay-preservation status. The collector is ShardLoom-owned evidence over Vortex reader/provider output; it does not replace reader split evidence or hide execution work. | Evidence-size/control-plane clarity only. No runtime speed claim until UAT or benchmarks show material improvement. |
| JSON extension Arrow import/export | `native_provider_candidate` | Feed `PROD-READY-1A` JSON/NDJSON and Arrow-boundary adapter certification. It must preserve extension dtype metadata, fail closed on unsupported nested/variant shapes, and stay a translation/provider boundary rather than an execution fallback. | No broad JSON, semi-structured, or Arrow-default execution claim. |
| WKB/geospatial extension import/export, Point, `GeoDistance` | `blocked_until_vortex_or_shardloom_evidence` | Record as future extension/geospatial adapter evidence. v1 local I/O can preserve or block extension metadata, but geospatial runtime needs its own semantics, correctness, and certificate item before support. | No geospatial execution claim. |
| Interleave array encoding | `wrap_vortex_concept` | Feed `PROD-READY-1A` Vortex-native fidelity profiles and encoded-layout admission. ShardLoom must report whether interleave is preserved, blocked, or materialized with metadata loss. | No interleave-aware execution claim until encoded reader/operator evidence exists. |
| `byte_length()` expression | `current_runtime_drop_decision` for dictionary-derived length routes | Keep the existing ShardLoom dictionary-derived length/transform paths selected for current aggregate routes because they compute once per dictionary value and avoid row string materialization. Use Vortex `byte_length()` only for a non-dictionary UTF-8/binary route where provider parity and UAT prove it removes materialization without slowing dictionary-heavy lanes. | No provider-backed byte-length claim until null/binary/string parity tests, execution certificates, and route evidence select the provider for a concrete non-regressing lane. |
| Binary zstd schemes and row-oriented byte encoder surfaces | `native_provider_candidate` | Feed `PROD-READY-1A` Vortex-native/compatibility output fidelity, compression metadata preservation, row encoder write-path evaluation, and publication-proof sink attribution. | No compression or row-encoder performance claim until write/replay evidence and TranslationReports prove the selected path. |
| Arrow device export, GPU/device paths, JNI, cuDF C FFI | `blocked_until_vortex_or_shardloom_evidence` | Future accelerator/device-residency track only. Keep blocked unless a phase adds device memory ownership, CPU fallback refusal, certificates, and package/build policy. | No GPU/device support claim. |
| DataFusion 54 integration items | `baseline_or_oracle_only` | External comparison or differential oracle context only. Must never execute unsupported ShardLoom runtime work or residual evaluation. | No fallback execution, no ShardLoom runtime claim. |

Historical evidence surface:

- `vortex-api-inventory --format json` historically exposed
  `shardloom.vortex075_heavy_operator_provider_disposition.v1` under report id
  `perf-runtime-7b.vortex075.heavy_operator_provider_disposition`.
- `vortex-api-inventory --format json` also historically exposed
  `shardloom.vortex075_local_io_provider_disposition.v1` under report id
  `prod-ready-1a.vortex075.local_io_provider_disposition`.
- Both reports are side-effect-free and report-only: `runtime_execution=false`, `data_read=false`,
  `data_decoded=false`, `data_materialized=false`, `external_engine_invoked=false`,
  `fallback_attempted=false`, and `claim_gate_status=not_claim_grade`.
- The rows classify branchless zip and dictionary/FSST surfaces as provider candidates; validity
  mask and layout-cache as shared runtime evidence recorded; grouped aggregate and `byte_length()`
  as explicit current-runtime drop
  decisions; and DataFusion 54 integration as baseline/oracle-only. The grouped aggregate source
  check keeps current flat-column SQL/Python/DataFrame aggregate routes on ShardLoom-native
  capillary/hash state because Vortex grouped kernels consume already-grouped arrays. The
  `byte_length()` source check keeps current dictionary-derived length/transform routes selected
  because they compute once per dictionary value and avoid row string materialization. Separate
  local primitive runtime tests now cover the scoped FSST string-contains path that uses Vortex's
  `LikeKernel`; that evidence does not broaden the report-only provider-disposition rows into a
  general grouped/string runtime claim.
- The local-I/O disposition rows classify layout-reader context/cache as shared local-open runtime
  evidence; JSON extension Arrow import/export, WKB/geospatial extension preservation, Interleave encoding, binary
  zstd/compression metadata, row-byte encoder, and broad validity/mask semantics as report-only
  provider candidates pending adapter/fidelity evidence; the narrower flat nullable columnar and
  Arrow dictionary utf8/binary columnar Vortex prepared-state writer lanes are admitted separately under
  `shardloom.vortex_native_writer_schema_certification.v1` below. Arrow device/GPU/JNI/cuDF paths
  remain blocked for a future device-residency track.

Claim boundary:

- Vortex `0.75.0` compatibility is a dependency/build compatibility and opportunity-mapping claim
  only.
- No new runtime behavior, JSON/geospatial execution, vector/search support, GPU support,
  object-store support, SQL/DataFrame support, package readiness, or performance claim is added.

## Upstream Vortex 0.74 Dependency Update

Historical note; superseded by the Vortex 0.85 provider-capability update above for current
dependency status.

This section records the `vortex = "0.74"` dependency compatibility update. It does not authorize
new Vortex runtime APIs, vector execution, GPU execution, object-store/table execution, SQL/DataFrame
production support, or performance claims.

Source evidence:

- Dependabot PR: <https://github.com/depsilon/shardloom/pull/1150>.
- Crates.io version: <https://crates.io/crates/vortex/0.74.0>.
- Versioned docs: <https://docs.rs/vortex/0.74.0>.
- `cargo info vortex@0.74.0`: license `Apache-2.0`, Rust version `1.91.0`, repository
  <https://github.com/spiraldb/vortex>.

Dependency update:

- `shardloom-vortex` now requires optional `vortex = "0.74"`.
- `Cargo.lock` now resolves the upstream Vortex crate family to `0.74.0`.
- Default ShardLoom builds still do not enable upstream Vortex.
- Existing provider-version evidence has been refreshed from `0.73` to `0.74` for current Vortex
  compatibility, compute-provider, source/split, source-backed, local primitive, and preparation
  spine reports.
- The upstream FFI `vx_file` scan removal in 0.74.0 is outside ShardLoom's admitted runtime
  boundary.
- No `vortex-datafusion`, DuckDB, Spark, Polars, Velox, or other external query-engine fallback
  dependency is introduced.

Claim boundary:

- Vortex `0.74.0` compatibility is a dependency/build compatibility claim only.
- No new runtime behavior, vector quantization support, vector search support, GPU support,
  object-store support, SQL/DataFrame support, package readiness, or performance claim is added.

## Upstream Vortex 0.72 Dependency Update And TurboQuant Gate

Historical note; superseded by the Vortex 0.85 provider-capability update above for current
dependency status.

This section records the `vortex = "0.72"` dependency compatibility update and the TurboQuant
capability review. It does not authorize new Vortex runtime APIs, vector execution, GPU execution,
or performance claims.

Source evidence:

- Dependabot PR: <https://github.com/depsilon/shardloom/pull/923>.
- Upstream release feed: <https://github.com/vortex-data/vortex/releases>.
- Vortex crate documentation/version listing: <https://docs.rs/crate/vortex-datafusion/latest>.
- TurboQuant extension documentation: <https://docs.rs/vortex-turboquant/latest/vortex_turboquant/>.
- TurboQuant paper: <https://arxiv.org/abs/2504.19874>.

Dependency update:

- `shardloom-vortex` now requires optional `vortex = "0.72"`.
- `Cargo.lock` now resolves the upstream Vortex crate family to `0.72.0`.
- Default ShardLoom builds still do not enable upstream Vortex.
- No `vortex-datafusion`, DuckDB, Spark, Polars, Velox, or other external query-engine fallback
  dependency is introduced.

TurboQuant review:

- Upstream TurboQuant is a Vortex vector extension for lossy high-dimensional vector compression.
- The documented Vortex extension operates on Vector extension arrays backed by FixedSizeList
  storage and exposes encode/decode scalar functions with deterministic metadata and centroids.
- The current upstream documentation says the encoding is Stage 1 / MSE-oriented and does not yet
  include the paper's QJL residual correction for unbiased inner-product estimation.
- ShardLoom has no admitted embedding generation, vector search, vector similarity, quantized-vector
  execution, or GPU runtime path today.
- ShardLoom therefore records TurboQuant as a blocked capability discovery row only:
  `vortex_turboquant_vector_encoding`.

Runtime follow-through required before any TurboQuant admission:

- Feature-gated compile proof against a compatible upstream `vortex-turboquant` crate or umbrella
  Vortex feature.
- Vector dtype/storage contract, dimensionality contract, null-row behavior, lossy quantization
  policy, deterministic seed/metadata policy, decode/reconstruction correctness tests, and
  no-fallback evidence.
- Explicit separation between vector encoding/decoding and vector search/ANN/similarity execution.
- Claim-gate evidence showing no GPU, model call, external vector index, or fallback engine was
  invoked.

Claim boundary:

- Vortex `0.72.0` compatibility is a dependency/build compatibility claim only.
- TurboQuant is discoverable as blocked capability metadata only.
- No new runtime behavior, vector quantization support, vector search support, GPU support,
  object-store support, SQL/DataFrame support, package readiness, or performance claim is added.

## Upstream Vortex 0.71 Delta Inventory

This section closes `GAR-VORTEX-071A`. It records release-note/API deltas from upstream Vortex
`0.71.0` and classifies them for ShardLoom follow-through. `GAR-VORTEX-071B` later bumped the
optional dependency to `vortex = "0.71"` and kept runtime support unchanged. This section does not
authorize public support claims.

Source evidence:

- Upstream release: <https://github.com/vortex-data/vortex/releases/tag/0.71.0>
- Release date recorded in intake doc: 2026-05-18.
- Version proof: `cargo info vortex@0.71.0`.
- Initial ShardLoom requirement at intake time: `vortex = "0.70"` in
  `shardloom-vortex/Cargo.toml`.
- Initial compatibility check: `cargo update -p vortex --precise 0.71.0 --dry-run` failed under the
  original `^0.70` requirement, so `GAR-VORTEX-071B` edited the manifest before the real bump.
- Historical ShardLoom requirement after `GAR-VORTEX-071B`: optional `vortex = "0.71"`.
  Current dependency status is recorded in the Vortex 0.72 section above.

Classification vocabulary:

- `native_provider_candidate`: may become a ShardLoom-native Vortex provider surface only after
  feature-gated compile proof, policy admission, certificates, no-fallback evidence, and runtime
  tests.
- `runtime_opportunity`: useful for existing ShardLoom runtime/benchmark/evidence slices but not
  admitted by this inventory.
- `dependency_only`: relevant to dependency compatibility or environment behavior, not direct
  ShardLoom runtime capability.
- `baseline_only`: relevant only to external comparison/baseline systems.
- `blocked`: explicitly fail-closed until a later runtime item proves the boundary.
- `not_applicable`: upstream maintenance or docs change with no current ShardLoom action.

| Upstream 0.71 item | Classification | ShardLoom follow-through | Claim boundary |
| --- | --- | --- | --- |
| Python runtime switched to `CurrentThreadRuntime` | `dependency_only` | `GAR-VORTEX-071B` must verify any Python/PyVortex-facing assumptions during the optional dependency bump. | Does not change ShardLoom Python wrapper semantics or runtime support. |
| Pluggable registry for Arrow input/export kernels | `native_provider_candidate` | Map to `GAR-RUNTIME-IMPL-4F` local input adapter boundaries and `GAR-RUNTIME-IMPL-4G` output/fanout boundaries after compile proof. | Not a default Arrow conversion path, not fallback, and not broad import/export support. |
| FastLanes delta supports signed bases | `runtime_opportunity` | Map to `GAR-RUNTIME-IMPL-4J` encoded kernel registry and selective-filter/encoded-predicate evidence. | No encoded-native claim until decoded-reference correctness and materialization evidence pass. |
| Variant array update and `VariantGet` expression | `runtime_opportunity` | Map to `GAR-RUNTIME-IMPL-4D` expression/nested-data work and nested JSON/semi-structured diagnostics. | Not broad nested/variant SQL or DataFrame support. |
| Arrow to Vortex conversion through C FFI | `blocked` | Keep for future ABI/interoperability review only; do not use in current Rust local runtime. | No C ABI, Arrow-default, or external conversion support claim. |
| Statistic expression and stats rewrite session API | `runtime_opportunity` | Map to `GAR-RUNTIME-IMPL-4I` pushdown/statistics evidence and metadata-first aggregate planning. | Stats may inform blockers/evidence only; no performance or correctness claim by itself. |
| `DType::Union` carries `Nullability` only | `runtime_opportunity` | Map to `GAR-RUNTIME-IMPL-4D` dtype/coercion diagnostics and `GAR-RUNTIME-IMPL-4F` adapter schema reporting. | Union values remain unsupported unless runtime semantics and output evidence land. |
| DuckDB tracing logger and projection simplification | `baseline_only` | External benchmark/baseline context only. | DuckDB must never execute unsupported ShardLoom work as fallback. |
| TurboQuant | `runtime_opportunity` | Track under `GAR-RUNTIME-IMPL-4J` as a future encoded/kernel capability candidate after feature proof. | No GPU/vector/quantized execution claim. |
| `UncompressedSize` aggregate | `runtime_opportunity` | Candidate evidence for source-state/layout metadata and benchmark attribution. | Metadata aggregate evidence only until tied to runtime correctness. |
| Iterative execution for `SparseArray` | `runtime_opportunity` | Candidate for sparse/segment extraction follow-through under encoded kernel and source-backed scan slices. | Local non-null sparse patch/fill reader chunks are now admitted into encoded run-length kernel inputs; nullable/generalized sparse traversal remains gated. |
| `VortexReadAt::read_at` result checking in I/O driver | `native_provider_candidate` | Map to `GAR-RUNTIME-IMPL-4H`, Native I/O certificate hardening, and scale/object-store ladder evidence. | I/O validation support does not imply object-store/table/runtime write support. |
| CUDA FSST decompression and GPU fixes | `blocked` | Optional future accelerator context only. | No GPU execution, CUDA dependency, or performance claim. |
| Pluggable struct cast | `runtime_opportunity` | Map to `GAR-RUNTIME-IMPL-4D` cast/coercion runtime and local writer/fanout schema conversion planning. | Not broad SQL-standard cast parity or SQL/DataFrame production support. |
| Benchmark JSONL/server and website/Storybook/Java/dependency-maintenance changes | `not_applicable` | No ShardLoom runtime action. | No support or performance claim. |
| `register_splits` offset and relative row-range fix | `runtime_opportunity` | Map to `GAR-SCALE-1B` SplitManifest fields and `GAR-RUNTIME-IMPL-4P` split-native execution planning. | Split evidence does not imply distributed or object-store split runtime. |
| `IsSorted` return dtype fix | `runtime_opportunity` | Candidate for sorted/min-max pruning, top-k, and encoded-kernel blockers. | No sorted-kernel claim until correctness/evidence gates land. |
| Partition scan FFI double-free and partition-filter panic fixes | `blocked` | Relevant to future FFI/partition-scan safety review only. | No FFI partition scan support. |
| ExtDType metadata deserialization fix | `runtime_opportunity` | Candidate for extension/nested dtype diagnostics and schema fingerprinting. | No extension dtype runtime support. |
| Sparse, bitpacked, mask/rank intersection, and smallvec performance fixes | `runtime_opportunity` | Candidate inputs for `GAR-RUNTIME-IMPL-4J`, source-backed scan, and native microbenchmark follow-through. | No performance/superiority claim and no encoded-native promotion without ShardLoom evidence. |
| `Executor::spawn_io` and local async file write behavior | `native_provider_candidate` | Candidate for `GAR-RUNTIME-IMPL-4H`, `GAR-RUNTIME-IMPL-4G`, and later object-store/write lifecycle gates. | No hidden runtime, daemon, object-store write, or async side-effect support. |

`GAR-VORTEX-071C` mapped these candidates into active runtime slices without admitting support:
`GAR-RUNTIME-IMPL-4D`, `4F`, `4G`, `4H`, `4I`, `4J`, `4N`, and `4P`. Runtime support still requires
the owning slice to implement executable behavior or deterministic blockers, tests, certificates,
materialization/decode evidence, no-fallback evidence, and claim-gate evidence.

Required blockers before any 0.71 item becomes executable:

- Default builds must remain lightweight and must not compile upstream Vortex unless the relevant
  feature gate is enabled.
- No new DataFusion, DuckDB, Spark, Polars, Velox, `vortex-datafusion`, or external query-engine
  fallback dependency may be introduced.
- Any admitted upstream Vortex API must emit provider/version, feature gate, policy admission,
  certificate, materialization/decode, no-fallback, and claim-gate evidence.
- Runtime follow-through must land in the phase-plan runtime item that owns the behavior:
  `GAR-RUNTIME-IMPL-4D`, `4F`, `4G`, `4H`, `4I`, `4J`, or the relevant `GAR-SCALE-1`/`4P` slice.

## Public API discovery method
- Inspected dependency linkage and version via `shardloom-vortex/Cargo.toml` and `cargo tree -p
  shardloom-vortex`.
- Used compiler-safe reference checks in `shardloom-vortex` without invoking runtime IO APIs.
- Reviewed local readiness and dependency review docs.
- Documented only names/status; no copied upstream implementation code.

## Candidate API areas
### DType / logical type APIs
- Public API names discovered: `vortex::array::dtype::DType::is_struct`, `DType::is_nullable`,
  `DType::to_string`, and primitive/logical type variants used for no-decode dictionary/run-end
  dtype mapping.
- Use now: yes, for local primitive scan evidence and narrow constant/dictionary/run-end
  reader-chunk kernel-input lowering.
- Stability for first adapter work: partially acceptable for feature-gated local evidence; broad
  dtype mapping remains staged.
- Adapter support: planned.
- Risks: upstream typed API names may shift; do not infer unsupported nested/extension semantics
  from string or generic dtype access.

### Array APIs
- Public API names discovered: `vortex::array::ArrayRef::len`, `ArrayRef::dtype`,
  `ArrayRef::encoding_id`, `ArrayRef::nchildren`, `ArrayRef::nbuffers`, `ArrayRef::named_children`,
  `ArrayRef::as_constant`, `ArrayRef::as_opt::<Dict>`, `ArrayRef::as_opt::<Sparse>`,
  `ArrayRef::as_opt::<RunEnd>`, and direct host primitive buffers for dictionary codes/values,
  sparse patch indices/values, and run ends/values.
- Use now: yes, only in feature-gated local primitive scan evidence and direct
  constant/dictionary/sparse/run-end reader-chunk kernel-input lowering where upstream APIs expose
  whole-chunk values, dictionary slots including nullable codes/values, sparse patch/fill slots, or
  run-end slots including nullable values without decode/materialization.
- Stability: acceptable only for narrow local evidence; broad encoded-value extraction remains
  staged.
- Adapter support: local reader chunk evidence plus constant, dictionary, sparse patch/fill, and
  run-end lowering; real payload write path remains future, feature-gated, and explicitly approved.
- Risks: `scalar_at`, `execute_scalar`, canonicalization, Arrow execution, validity row reads,
  nullable sparse handling, and broad child traversal can silently become
  row/decode/materialization behavior if admitted without separate evidence.

### Encoding APIs
- Public API names discovered: `DictArray` slots (`codes`, `values`), `Sparse` patches
  (`indices`, `values`, `offset`) and fill scalar, and `RunEndArray` slots (`ends`, `values`,
  `offset`) for narrow no-decode local reader-chunk lowering.
- Use now: yes, for host primitive/UTF-8 dictionary arrays including nullable codes/values, non-null
  sparse patch/fill arrays, and run-end arrays including nullable values; nullable sparse and other
  encodings remain blocked.
- Stability: partially acceptable for feature-gated local evidence; broad encoding mapping remains
  staged.
- Adapter support: planned beyond the narrow local lowering path.
- Risks: encoding taxonomy drift, nullable validity handling, generalized sparse semantics, and
  device/non-host buffers require separate evidence before support claims.

### Layout APIs
- Public API names discovered: not confirmed yet.
- Use now: yes, via temporary name-based mapping only.
- Stability: partially acceptable for placeholders.
- Adapter support: scoped. Local non-null sparse patch/fill reader chunks are admitted by
  `shardloom.vortex_segment_extraction_admission.v1` into encoded run-length kernel inputs;
  nullable/generalized sparse layout extraction still requires certificate-backed validity handling
  and materialization/decode evidence.
- Risks: layout labels may change; generalized sparse traversal can silently become decoded,
  materialized, or canonicalized execution if admitted without separate evidence.

### Statistics APIs
- Public API names discovered: not confirmed yet.
- Use now: no.
- Stability: not confirmed yet.
- Adapter support: deferred/planned.
- Risks: stats exactness/typing details unclear.

### File/open APIs
- Public API names discovered: `vortex::file::VortexOpenOptions`,
  `vortex::file::OpenOptionsSessionExt`, `vortex::file::VortexFile::footer`, and
  `vortex::file::VortexFile::row_count`.
- Use now: yes, only in `invoke_vortex_metadata_footer_probe_with_session_async` behind
  `vortex-file-io` with a caller-provided `VortexSession`.
- Stability: acceptable for the narrow local metadata/footer fixture path.
- Adapter support: local metadata/footer only; scans, encoded data traversal, object-store IO, and
  writes remain deferred.
- Risks: broadening this path could accidentally introduce scan/read/decode/write behavior without
  CG approval.

### Scan/source APIs
- Public API names discovered: `VortexFile::scan`, `ScanBuilder::with_filter`,
  `ScanBuilder::with_projection`, `ScanBuilder::with_concurrency`, and
  `ScanBuilder::into_array_iter`.
- Use now: yes, for approved feature-gated local primitive scan paths and reader split evidence.
- Stability: acceptable only for local primitive evidence and the GAR-0042A admission proof;
  generalized Source/Sink, object-store, table/catalog, split serialization, and residual execution
  remain staged.
- Adapter support: local scan evidence plus report-only source/split admission proof.
- Risks: accidental execution coupling.

### Write/sink APIs
- Public API names discovered: not confirmed yet.
- Use now: no.
- Stability: not confirmed yet.
- Adapter support: deferred.
- Risks: write semantics and metadata fidelity unknown.

### Arrow interoperability APIs
- Public API names discovered: `vortex::array::ArrayRef::from_arrow(RecordBatch)` through
  `vortex::array::arrow::FromArrowArray`, plus `vortex::array::arrays::ChunkedArray::try_new` for
  multi-batch composition.
- Use now: yes, only behind `vortex-write` plus `universal-format-io` for local
  `vortex_ingest` array-build provider admission from already-preserved flat Arrow
  `RecordBatch` SourceState, and behind `vortex-traditional-analytics-benchmark` for scoped local
  benchmark compatibility-import artifact creation.
- Stability: acceptable only for this narrow provider path under Vortex `0.75`; revalidate before
  broadening to nested, nullable, object-store, table/catalog, or execution surfaces.
- Adapter support: scoped local prepare-once artifact creation for flat Parquet/Arrow IPC/Avro/ORC
  SourceState batches. The local preparation spine reports source/sink/split refs and admits
  non-empty flat RecordBatch input through Vortex `ArrayRef::from_arrow(RecordBatch)`. Default
  builds and unsupported structured shapes remain blocked or scalar paths with explicit diagnostics.
- Risks: Arrow conversion must stay an admitted provider for artifact preparation only. It must not
  become a hidden default execution model, decoded row fallback, or substitute for encoded-native
  execution evidence.

## Adapter mapping plan
- Vortex DType -> `shardloom_core::LogicalDType`
- Vortex encoding/layout -> `shardloom_core::EncodingKind` / `shardloom_core::LayoutKind`
- Vortex statistics -> `shardloom_core::SegmentStats`
- Vortex file metadata -> `shardloom_vortex::VortexFileMetadata`
- Vortex segment metadata -> `shardloom_vortex::VortexSegmentDescriptor`
- Vortex output capability -> ShardLoom native Vortex output planning (`VortexWritePlan`)

## Do not do
- Do not implement real IO yet.
- Do not default to decode-to-Arrow.
- Do not add DataFusion/Spark/DuckDB/Polars/Velox helpers.
- Do not copy upstream implementation code.
- Do not over-couple to private/internal APIs.

## Next milestone
Implement typed DType adapter mapping only if upstream public DType APIs are clearly confirmed and
compile-safe; otherwise keep ShardLoom-local placeholder mapping until API stability is better
understood.


## Typed DType adapter probe

- Typed DType mapping implemented: no (deferred).
- Public upstream APIs used for typed mapping in this PR: none confirmed compile-safe in this
  environment.
- Added compile-safe non-IO typed mapping status/report only: yes.
- Name-based mapping remains available as a temporary planning utility: yes.
- Fallback execution introduced: no.
- Actual IO implemented: no.
- Risks: upstream public typed DType API names and constructors must be re-validated once
  registry/docs access is available.

## Encoding APIs and Layout APIs update (adapter probe)

- Confirmed compile-time dependency linkage to upstream `vortex` crate remains intact in
  `shardloom-vortex`.
- Public typed encoding/layout adapter APIs were **not** implemented in this probe because this
  environment could not verify stable, non-IO constructible upstream public encoding/layout types
  safely.
- Typed encoding mapping status: deferred (`deferred_api_unclear`).
- Typed layout mapping status: deferred (`deferred_api_unclear`).
- Name-based mapping helpers remain available for planning-time adapter labeling
  (`map_known_vortex_encoding_name`, `map_known_vortex_layout_name`).
- Risk: upstream public encoding/layout surfaces may change; typed mapping should only land when
  compile-safe constructors and stable public APIs are confirmed.
- No Vortex IO implemented in this PR.

## Typed encoding and layout adapter probe

- Typed encoding mapping implemented: no (deferred API discovery).
- Typed layout mapping implemented: no (deferred API discovery).
- Upstream typed APIs used: none in code paths.
- Only compile-safe non-IO usage added: yes.
- Name-based mapping remains as placeholder utility: yes.
- Fallback execution introduced: no.
- Actual IO implemented: no.

## Statistics APIs update (adapter probe)

- Public statistics type/API names discovered: no obvious public typed statistics structs/enums were
  found in the locally resolved `vortex` crate surface for this environment.
- Use in this PR: typed statistics mapping is deferred; compile-safe report/status + `ShardLoom`
  `SegmentStats` placeholders were added.
- Stability for first typed adapter work: unclear.
- Adapter support state: deferred (`deferred_api_unclear`).
- Risks: probing private/internal APIs would be brittle and violate the public-API-only boundary.
- No Vortex IO implemented in this PR.

## Typed statistics adapter probe

- Typed statistics mapping implemented: no (deferred).
- Upstream public APIs used for typed statistics mapping: none.
- Added compile-safe non-IO usage only: yes.
- `ShardLoom` local placeholder mapping utilities remain available: yes.
- Fallback execution introduced: no.
- Actual IO implemented: no.

## File/open APIs

- Public API names discovered: `vortex::file::VortexOpenOptions`,
  `vortex::file::OpenOptionsSessionExt`, and `vortex::file::VortexFile::footer` via upstream crate
  public re-exports.
- Used in this PR: no runtime invocation; discovery-only.
- Metadata-only open appears supported: potentially, but runtime semantics are not yet proven
  compile-safe for strict no-materialization guarantees in this phase.
- Actual scan/materialization avoided: yes.
- Stability for first metadata probe: deferred pending clearer adapter-safe API contract.
- Risks: async/session requirements and footer open path may read more than minimal metadata
  depending on upstream behavior.

## Metadata inspection APIs

- Public API names discovered: `Footer` accessors exposed through `vortex::file` module surface,
  plus dtype/layout/statistics references in crate docs.
- Schema/`DType` metadata access: appears possible through footer/layout APIs, but not adopted in
  this PR.
- Row count / length access: appears available via footer row count APIs, not adopted in this PR.
- Statistics access: appears available in footer/file statistics APIs, not adopted in this PR.
- Encoding/layout metadata access: appears available through footer/layout graph, not adopted in
  this PR.
- Adapter support state: deferred (`deferred_api_unclear`) for runtime metadata IO; report-only
  status implemented.

## Metadata-only Vortex IO probe

- Metadata-only `Vortex` IO implemented: deferred runtime IO; report-only probe implemented.
- Upstream public APIs used by runtime probe: none (deferred path).
- Only local file metadata inspection added: no runtime file inspection yet.
- Data buffers read/materialized: no.
- Object-store IO implemented: no.
- Fallback execution introduced: no.
- Actual scan execution implemented: no.
- Actual write implemented: no.

## Metadata normalization update

- Vortex metadata probe reports are now normalized into ShardLoom-facing metadata summaries.
- The summary layer does not scan, decode, materialize, or write data.
- The summary layer preserves metadata availability flags.
- Future scan/explain/estimate integration should consume this summary layer.
- No fallback execution introduced.

## Metadata planning integration update

- Vortex metadata summaries now feed `ShardLoom` scan/explain/estimate planning skeletons.
- This integration is planning-only: it does not scan, decode, materialize, or write data.
- This bridge is the near-term seam for future pruning and metadata-only explain/estimate evolution.
- No fallback execution behavior or external execution engine was introduced.

## Metadata-driven pruning update

- `Vortex` metadata summaries now feed conservative metadata-driven pruning plans.
- Pruning uses `SegmentStats` and metadata only.
- Missing statistics do not prove absence.
- No scan, decode, materialization, object-store IO, or writes are performed.
- This is the future seam for metadata-only execution and segment pruning.
- No fallback execution is introduced.

## Feature-gated upstream posture update

- Upstream Vortex dependency is now optional behind `upstream-vortex`.
- Default builds remain planning/report-only and do not require compiling upstream Vortex.
- Broad Vortex file IO remains unimplemented.
- A narrow local metadata/footer fixture open is implemented behind `vortex-file-io` and requires a
  caller-provided async/session context.
- Object-store support remains disabled by default.
- No fallback engines were introduced.

## Metadata-only file open contract update

- Feature gate used: `vortex-file-io`.
- Public metadata-only file API integration exists only for local `.vortex` fixtures through the
  caller-session async helper.
- `VortexMetadataSummaryReport` integration exists as an optional field on the open report.
- No scan execution is performed.
- No read-start or encoded data traversal is performed.
- No data materialization is performed.
- No object-store IO is performed.
- No writes are performed.
- No fallback execution is allowed.

## Metadata-only open update

- Public APIs re-validated for this phase: `vortex::file::VortexOpenOptions`,
  `vortex::file::OpenOptionsSessionExt`, and `vortex::file::VortexFile::footer` as inventory targets
  from upstream public surfaces.
- Runtime usage posture in this phase:
  - non-Vortex targets: deterministic invalid-target report;
  - object-store URIs: deterministic unsupported/deferred report;
  - missing local `.vortex` path: deterministic file-missing report;
  - existing local fixture with caller-provided `VortexSession`: feature-gated metadata/footer open
    with `MetadataOpened` and `FooterInspected` effects.
- `footer`/`row_count`/`dtype` usage is limited to the feature-gated local fixture path.
- Sync/default metadata probe paths remain report-only/no-IO.
- Tests exercised in this phase: missing local path, invalid target, object-store rejection,
  feature-disabled path, feature-enabled deterministic reporting, and feature-gated checked-in local
  fixture open.
- No scan execution introduced.
- No read-start, encoded data traversal, row reads, decode/materialization, or `Arrow` conversion
  introduced.
- No fallback execution introduced.

## Read planning update

- ShardLoom now has a metadata-driven read planning skeleton.
- It does not call upstream Vortex scan execution.
- It prepares the future scan/split boundary.
- It preserves no-decode/no-materialization/no-object-store/no-write behavior.
- No fallback execution introduced.

## Runtime task graph integration update

`ShardLoom` now bridges `Vortex` read planning into runtime task graph skeletons.
This bridge does not call upstream `Vortex` scan execution, does not read data, does not materialize
values, and does not execute tasks.
No fallback execution is introduced.

## Adaptive sizing integration update

`ShardLoom` now exposes a bridge that maps `Vortex` read planning and runtime graph reports into
adaptive sizing reports and plans.

This integration is planning-only and does not call upstream `Vortex` scan execution. It does not
read data, materialize values, or execute tasks. No fallback execution behavior or external
execution engine is introduced.

## Scheduler planning update

`ShardLoom` now bridges `Vortex` memory plans into scheduler queue plans.
This bridge does not call upstream `Vortex` scan execution.
This bridge does not read data.
This bridge does not execute tasks.
This bridge does not materialize values.
This bridge does not write spill files.
No fallback execution is introduced.

## Execution readiness update

`ShardLoom` now exposes a Vortex execution-readiness gate over the Vortex planning chain.
This update does not call upstream Vortex scan execution.
This update does not read data.
This update does not execute tasks.
This update does not materialize values.
This update does not write spill files.
No fallback execution was introduced.

## Metadata-only execution spike update

The recorded spike validates ShardLoom's end-to-end Vortex contract without invoking upstream scan
execution.

The feature-gated file IO seam remains metadata/report oriented, and no fallback execution is
introduced.

## Metadata-only executor update

- This executor does not call upstream Vortex scan execution.
- It consumes ShardLoom planning/readiness reports.
- It does not invoke upstream data APIs.
- No fallback execution introduced.

## Encoded-read readiness update

This contract does not call upstream Vortex scan execution. It consumes `ShardLoom`
scheduler/readiness reports, does not invoke upstream data APIs, and introduces no fallback
execution.

## Encoded-read executor skeleton update

- This skeleton does not invoke upstream data APIs.
- It classifies what would execute later.
- No fallback execution introduced.

## Encoded-read public API boundary update

This update adds a `ShardLoom` contract-only boundary for future `Vortex` encoded-read work.

Confirmed public upstream API surfaces from the recorded review include `VortexOpenOptions`,
`OpenOptionsSessionExt`, `VortexFile::footer`, and the direct footer-backed `VortexFile::row_count`
metadata surface plus related `dtype` metadata surfaces. The CG-2.1e.2/CG-2.1e.5 classifications
also compile-check exact public data-access-adjacent symbols: `VortexFile::layout_reader`,
`LayoutReader::row_count`, `VortexFile::scan`, `ScanBuilder::into_array_stream`,
`ScanBuilder::into_array_iter`, `LayoutReader::projection_evaluation`,
`LayoutReader::filter_evaluation`, and `VortexFile::data_source`.

Contract-usable now:
- `VortexOpenOptions` + `OpenOptionsSessionExt::open_path` + `VortexFile::footer` in the
  feature-gated local metadata/footer fixture path.
- `VortexFile::row_count` as a public metadata-only footer row-count method for count planning
  evidence.
- `row_count`/`dtype` metadata summaries in the same local fixture path.

Deferred contract surfaces:
- `VortexFile::layout_reader`, `LayoutReader::row_count`, `VortexFile::scan`,
  `ScanBuilder::into_array_stream`, `ScanBuilder::into_array_iter`,
  `LayoutReader::projection_evaluation`, `LayoutReader::filter_evaluation`,
  `VortexFile::data_source`, object-store, and write surfaces remain deferred or forbidden while
  encoded-read execution remains blocked by default.

APIs that would start data reads:
- Scan/start-read APIs are explicitly classified under data-read and marked forbidden for now.

APIs that would decode/materialize:
- Decode/materialization related areas are classified as forbidden-for-now boundary areas.

APIs with Arrow-default behavior risk:
- Arrow interop/conversion APIs are classified with `ArrowDefaultPath` blocking risk.

Forbidden-for-now areas:
- Data read, decode, materialization, object-store IO, and write IO remain blocked.

No fallback execution is introduced by this boundary update.

- Encoded-read probe plan (`vortex-encoded-read-probe`) combines
  `VortexEncodedReadApiBoundaryReport` and `VortexEncodedReadReadinessReport`; it is plan-only and
  performs no scan execution, no data read/decode/materialization, no object-store/write/spill IO,
  and no fallback.

## Encoded-read spike update

- Inspected public upstream `vortex` API surface via compile-time integration and existing
  `vortex-file-io` path.
- Phase 8 spike is feature-gated behind `vortex-encoded-read-spike`.
- Recorded spike returns deterministic blocked/deferred execution when a safe
  no-decode/no-materialize encoded-read API path is not yet proven.
- No fixture was added in this phase.
- No decode/materialization/write/object-store/fallback behavior was introduced.


## Query primitive update

`CountAll` can now use `Vortex` metadata summaries when row counts are available.
Projection/filter primitives remain future encoded-read or predicate-kernel work.
No fallback execution was introduced.

## Predicate-count primitive update
- Query primitive layer supports metadata-filtered count planning/evaluation.
- It uses `ShardLoom` metadata summaries and conservative predicate proofs.
- Projection/filter remain future encoded-read or predicate-kernel work.
- No fallback execution introduced.


## Encoded predicate/projection primitive update
- Query primitive layer now models projection/filter work.
- These remain future encoded-read/predicate-kernel work unless metadata proves an answer.
- No fallback execution introduced.


## Query trace and work avoided update

- These reports are `ShardLoom`-native and do not call upstream `Vortex` scan execution.
- No fallback execution is introduced.


## Local execution loop update

- Introduces `ShardLoom`-native engine-loop plumbing for local `Vortex` query primitive handling.
- The loop does not call upstream `Vortex` scan execution APIs.
- No fallback execution is introduced by this update.


## Bounded local execution update

This is `ShardLoom`-native scheduling/runtime plumbing for `Vortex` local execution. It does not
call upstream `Vortex` scan execution and introduces no fallback execution.


## Local engine surface update
- This is `ShardLoom`-native CLI/API plumbing.
- It does not call upstream `Vortex` scan execution.
- No fallback execution is introduced.

## Local engine metadata-open propagation update

The local engine surface preserves metadata-open report context in `VortexLocalEngineReport`,
including metadata-open status and diagnostics.

This update does not introduce scans, decode, materialization, writes, object-store IO, spill IO, or
fallback execution.


## Vortex write API boundary update

- Upstream `Vortex` write APIs remain deferred.
- Phase 12A.1 models write intent only.
- No actual `Vortex` write API calls.
- No object-store writes.
- No fallback execution.


## Staged output boundary update

- No upstream `Vortex` write APIs are called.
- Staged output is a `ShardLoom`-native planning contract.
- Feature-gated staged markers remain `ShardLoom`-native local workspace behavior.
- Marker writes are tiny/deterministic and are not manifests or output payload writes.
- Upstream `Vortex` write API integration remains deferred.
- Actual write execution remains deferred.


## `ShardLoom` staged workspace setup CLI

- `ShardLoom` exposes staged workspace setup via the `vortex-staged-workspace-setup` command.
- This command is `ShardLoom`-native and wraps existing staged workspace setup reporting/helpers.
- It does not use upstream `Vortex` write APIs.
- It does not write output payload files or manifests.


## `ShardLoom` staged marker write CLI

- `ShardLoom` exposes staged marker writing via `vortex-staged-marker-write`.
- The staged marker CLI is `ShardLoom`-native.
- It does not use upstream `Vortex` write APIs.
- Actual `Vortex` write execution remains deferred.
## Phase 12A.3a update
- Phase 12A.2c.2 complete.
- Phase 12A.3a recorded-active: staged manifest draft core contract (report-only, no filesystem).
- Phase 12A.3b planned: feature-gated local staged manifest draft file.
- Phase 12A.3c planned: CLI/docs integration.
- Actual output payload and file writes remain deferred.

- Staged manifest draft is `ShardLoom`-native.
- Upstream `Vortex` write APIs remain deferred.
- Actual `Vortex` writes remain deferred.

- Manifest draft file planning is `ShardLoom`-native.
- Upstream `Vortex` write APIs remain deferred.


## Staged manifest draft write posture

- Staged manifest draft file writing is `ShardLoom`-native and does not depend on upstream `Vortex`
  write APIs.
- Upstream `Vortex` write API integration remains deferred.


- Staged manifest CLI is `ShardLoom`-native, and upstream `Vortex` write APIs remain deferred.

## Phase 12A write API boundary closeout

- Upstream Vortex write APIs remain unused.
- ShardLoom-native staged artifacts exist.
- Vortex file output and committed manifest behavior remain deferred.


## Phase 12B commit intent note

- Commit intent remains `ShardLoom`-native in Phase 12B.1 report-only surfaces.
- Commit readiness integration remains `ShardLoom`-native and report-derived.
- Upstream `Vortex` write APIs remain deferred.
- Upstream `Vortex` write APIs remain unused.
- Commit protocol execution is not implemented in this phase.


## Commit protocol planning boundary update

- Commit protocol state machine is `ShardLoom`-native and report-only.
- Upstream `Vortex` write APIs remain deferred for commit execution phases.

## Phase 12B commit planning CLI wrappers

- `vortex-commit-marker-plan`, `vortex-commit-intent-plan`, and `vortex-commit-protocol-plan` are
  `ShardLoom`-native report-only `CLI` wrappers over commit planning reports.
- `vortex-commit-marker-write` is a `ShardLoom`-native `CLI` wrapper over the feature-gated local
  commit marker write helper.
- They provide stable text/JSON output fields for readiness validation.
- They do not execute commits, finalize manifests, write commit markers, write output payloads, or
  perform object-store IO.
- Upstream `Vortex` write API calls remain deferred.


## Local staged write-readiness smoke test posture

- The staged write-readiness smoke test remains ShardLoom-native and does not use upstream `Vortex`
  write APIs.


## Commit marker planning note

- Commit marker planning is `ShardLoom`-native.
- Commit marker writing is `ShardLoom`-native and limited to the exact feature-gated local marker
  artifact.
- Upstream `Vortex` write APIs remain deferred.


## APIs needed for expanded competitive gates

- CG-1 encoded read boundary
- CG-2 query primitive execution
- CG-3 real Vortex output payload
- CG-12 plan export/import boundary
- CG-13 encoding-aware execution APIs
- CG-14 runtime/adaptive metrics
- CG-15 CPU dispatch/kernel capabilities
- CG-16 execution certificate metadata
- CG-17 cache/reuse invalidation metadata
- CG-18 universal runner/comparison output
- CG-19 universal native I/O envelope evidence
- CG-20 SQL/operator/function/adapter/user capability evidence

- Upstream Vortex write/read APIs must remain feature-gated.
- No upstream API should be called if it implies row materialization, Arrow conversion, object-store
  IO, or write execution without explicit feature gate.
- The encoded-read boundary `CLI` can model open/options/footer/metadata boundary surfaces through
  `VortexEncodedReadBoundaryRequest`.
- Scan/data traversal APIs remain deferred until CG-1.2+ and must stay feature-gated.

## Competitive Engine Track API alignment

- CG items are competitive success gates / roadmap tracks, not implementation phase IDs.
- External engines are baseline references only, never fallback execution.
- API evolution must preserve Vortex-native, no-fallback, explicit-boundary behavior.

- The staged write-readiness smoke test remains `ShardLoom`-native and does not use upstream
  `Vortex` write APIs.

## Phase 12B.4 readiness audit note

- Upstream Vortex write APIs remain unused after commit-marker staging.
- Manifest finalization remains ShardLoom-native and report-only for the next phase.


- Manifest finalization remains `ShardLoom`-native/report-only in Phase 12B.5a; upstream `Vortex`
  write APIs remain deferred.

## Finalized-manifest candidate artifact posture

- Finalized-manifest candidate writing is `ShardLoom`-native.
- Upstream `Vortex` write APIs remain deferred.
- Candidate artifact writes do not imply committed manifest state.


- Local commit execution gate is `ShardLoom`-native and report-only in Phase 12B.6.
- Phase 12D.1 / CG-4.1 local committed-manifest execution is `ShardLoom`-native and feature-gated
  behind `vortex-staged-output-fs`.
- It copies the local finalized-manifest candidate to `_shardloom_committed_manifest.json`; no
  upstream `Vortex` commit/write API is called.
- Phase 12D.2 / CG-4.2 local committed-manifest recovery and rollback diagnostics are
  `ShardLoom`-native and report-only.
- They emit `RecoveryPlan` cleanup targets and ambiguous commit records; no committed-manifest
  deletion, cleanup execution, object-store IO, or upstream `Vortex` API is called.
- Phase 12D.3 / CG-4.3 local committed-manifest rollback cleanup execution is `ShardLoom`-native and
  feature-gated behind `vortex-staged-output-fs`.
- It deletes only `_shardloom_committed_manifest.json` after rollback-planned recovery evidence;
  finalized-manifest, commit-marker, output-payload, object-store IO, and upstream `Vortex` APIs
  remain untouched.
- Upstream `Vortex` commit/write APIs remain deferred from this gate.
- Output payload plan CLI is `ShardLoom`-native in Phase 12C.3a (complete) and remains report-only.
  Output payload artifact write CLI is `ShardLoom`-native in Phase 12C.3b (complete). Phase 12C.4
  keeps the staged smoke test `ShardLoom`-native while real upstream `Vortex` write APIs remain
  deferred. CG-3.1 introduces the first feature-gated upstream `Vortex` write call for a local
  one-row `CountAll` payload only.


- Output payload contract is `ShardLoom`-native and report-only.
- Upstream `Vortex` write APIs remain deferred until explicit approval.
- Object-store write APIs remain deferred.

- Output payload artifact writing is `ShardLoom`-native and does not use upstream `Vortex` write
  APIs.
- Native count output payload writing uses upstream `VortexSessionDefault`, `SingleThreadRuntime`,
  `WriteOptionsSessionExt`, `PrimitiveArray`, `Validity`, and `buffer!` inside `shardloom-vortex`
  under `vortex-write`.
- Upstream `Vortex` write APIs for broader payload writes remain deferred.

- Public prepared-state ingest writes use upstream `VortexSessionDefault`,
  `CurrentThreadRuntime`, `CurrentThreadWorkerPool`, `WriteOptionsSessionExt`, table/flat/chunked
  layout strategies, and feature-gated Zstd compression inside `shardloom-vortex` under
  `vortex-write` and `universal-format-io`.
- The prepared-state writer is admitted only through ShardLoom Universal Ingest policy and reports
  writer runtime parallelism, selected compression fields, stage timing splits, single-artifact
  persistence, and no-fallback evidence. It does not use Vortex query-engine integrations.
- Large product columnar preparation adds a ShardLoom-owned lean source-native metadata policy
  before writing through the Vortex provider: dictionary-backed URL, Referer, SearchPhrase, and
  EventTime helpers are retained for shared SQL/Python/DataFrame routes, while broader hidden
  candidate metadata is omitted unless the source adapter can provide a cheaper compact boundary.


## CG-3 clarification

- Local placeholder artifact write paths are not real Vortex payload write paths.
- CG-3.1 approves a feature-gated local native Vortex count-result payload path only.
- Broader payload shapes, manifest commits, and object-store writes remain deferred.

## GAR-0005-A local Vortex I/O coverage

- `vortex-api-inventory` now emits `shardloom.vortex_local_io_coverage.v1`.
- The selected reader lane is `local_vortex_primitive_scan_filter_project` under
  `vortex-local-primitives`.
- The selected writer lane is `flat_scalar_vortex_ingest_prepared_state_write` under
  `vortex-write`.
- `flat_columnar_vortex_ingest_prepared_state_write` is also listed as a feature-gated runtime lane
  under `vortex-write,universal-format-io` for flat columnar SourceState handoff through
  `ArrayRef::from_arrow(RecordBatch)`.
- `shardloom-cli` exposes a direct `vortex-write` feature so users can enable the existing native
  count-payload writer and current scoped local Vortex ingest paths without enabling the full
  traditional analytics benchmark feature bundle.
- `vortex-api-inventory` now also emits
  `shardloom.vortex_native_writer_schema_certification.v1` under report id
  `prod-ready-1a.vortex-native-writer-schema-certification`. The report separates seven scoped
  feature-gated local runtime rows, one provider-candidate schema family, and the still-blocked
  generalized writer:
  - `flat_scalar_rows_nullable_primitives` uses ShardLoom's scalar-row-to-Vortex struct writer for
    nullable primitive/scalar shapes with known DType hints.
  - `typed_complex_scalar_rows_arrow_provider` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` as a native provider for source-free typed list/struct
    rows when logical/Arrow DType hints are present.
  - `flat_columnar_source_state_arrow_provider` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` for flat non-null columnar SourceState handoff.
  - `nullable_columnar_validity_provider_gate` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` for flat nullable columnar SourceState handoff, with
    all-valid, all-null, and mixed validity replay evidence and no scalar-row materialization.
  - `decimal128_columnar_provider_gate` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` for flat Arrow Decimal128 columnar SourceState handoff,
    with precision/scale/null replay evidence and no scalar-row materialization.
  - `dictionary_encoded_utf8_binary_provider_gate` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` for flat Arrow dictionary utf8/binary columnar SourceState
    handoff, with null-key/repeated-value replay evidence and no scalar-row materialization.
  - `dictionary_encoded_primitives_provider_gate` uses upstream Vortex
    `ArrayRef::from_arrow(RecordBatch)` for flat Arrow dictionary integer/finite-float columnar
    SourceState handoff, with null-key/repeated-value replay evidence and no scalar-row
    materialization.
  - Boolean dictionary, decimal dictionary, interleave-preserving dictionary layouts, and
    generalized dictionary layout fidelity remain outside the scoped runtime claim.
  - `extension_dtype_json_wkb_provider_gate` records JSON/WKB extension preservation as a wrapped
    Vortex concept pending extension fidelity reports and deterministic expression blockers.
  - `generalized_schema_encoding_writer` remains `blocked_pending_evidence` with diagnostic
    `SL_UNSUPPORTED_GENERALIZED_VORTEX_PAYLOAD_WRITE`.
- The writer certification report records provider decision, provider surface, schema family,
  DType scope, validity scope, encoding scope, metadata/statistics preservation posture,
  materialization boundary, replay evidence, claim boundary, and no-fallback/no-external-engine
  flags for each row.
- The broad local schema/encoding writer remains blocked behind Decimal256/negative-scale decimal
  review, boolean/decimal dictionary and interleave provider evidence, extension dtype fidelity,
  schema payload matrix, encoding payload matrix, correctness fixture, materialization/decode
  certificate, Native I/O certificate, and no-fallback evidence.
- Object-store Vortex I/O, table/catalog integration, manifest commit integration, broad payload
  shapes, SQL/DataFrame runtime, lakehouse output, performance claims, and fallback execution remain
  unsupported.

## GAR-0005-B object-store Vortex I/O and upstream write gate

- `vortex-api-inventory` now emits `shardloom.vortex_object_store_io_gate.v1`.
- `object-store-request-plan` carries `vortex_object_store_io_gate_ref` so object-store planning
  output points at the Vortex provider/write admission boundary.
- Gate rows cover:
  - `object_store_vortex_read_provider`
  - `object_store_vortex_write_provider`
  - `credential_policy`
  - `range_request_budget`
  - `write_idempotency`
  - `upstream_sink_api`
  - `native_io_certificate`
  - `unsupported_diagnostic`
- The gate is report-only and keeps `support_status=unsupported`,
  `claim_gate_status=not_claim_grade`, `deterministic_unsupported_diagnostics_ready=true`,
  `side_effect_free=true`, `fallback_attempted=false`, and `external_engine_invoked=false`.
- No provider probe, network probe, credential resolution, object-store read, object-store write,
  upstream object-store sink call, generalized schema/encoding write, table/catalog interaction,
  dependency expansion, fallback execution, performance claim, or production writer claim is added.


- CG-1.2b adds metadata/footer probe contracts only; default report construction does not inspect
  local file existence and scan/data traversal remains deferred.

- CG-1.2c exposes the metadata probe contract through CLI only; default path does not inspect local
  files and does not perform metadata/footer IO.


## CG-1.2d blocker clarification

- Re-validated public symbols: `VortexOpenOptions`, `OpenOptionsSessionExt`, `VortexFile::footer`.
- Recorded blocker: these metadata/footer paths require async/session invocation semantics.
- This phase intentionally avoids introducing a runtime boundary (`tokio`/executor wiring) for
  probe-only metadata/footer calls.
- Result: `MetadataProbeCompleted` remains unreachable in this phase; deterministic
  `BlockedByUnsupportedApiSurface` is preserved for existing local files under `vortex-file-io`.


## CG-1.2d.2 deterministic async/session boundary contract

- Adds report-only async/session boundary planning for local metadata/footer probes.
- Keeps actual `VortexOpenOptions`/`OpenOptionsSessionExt`/`VortexFile::footer` invocation deferred
  to CG-1.2d.3.
- No runtime/executor wiring is added.
- No scan/read-start, encoded reads, row reads, decode/materialization, `Arrow` conversion,
  object-store IO, writes, or fallback execution are added.


### CG-1.2d.3 update
- Added feature-gated async metadata/footer invocation surface for caller-provided async context
  only.
- No runtime/executor dependency was added by `ShardLoom`.
- Sync `VortexEncodedReadMetadataProbeReport::from_request` path remains report-only/no-IO.
- Async surface preserves no scan/read-start, no encoded-data reads, no decode/materialization, no
  `Arrow` conversion, no object-store IO, no writes, and no fallback execution.
- At this phase, actual public upstream `Vortex` metadata/footer invocation remained blocked by
  compile-unclear API shape; CG-1.2d.9 supersedes that blocker for the approved local fixture path.


## CG-1.2d.4 update (API compile probe)
- Added feature-gated compile probe that confirms public `Vortex` symbols compile in
  `shardloom-vortex`: `vortex::file::VortexOpenOptions`, `vortex::file::OpenOptionsSessionExt`,
  `vortex::file::VortexFile`, and `vortex::session::VortexSession`.
- Production async invocation remained deterministically blocked in this phase; CG-1.2d.9 supersedes
  this for the approved local fixture path.

## CG-1.2d.5 update (method-shape compile probe)
- Added feature-gated method-item probes that compile-check the following public method shapes
  without invocation: `<VortexSession as OpenOptionsSessionExt>::open_options(&self) ->
  VortexOpenOptions`, `VortexOpenOptions::with_initial_read_size(self, usize) -> VortexOpenOptions`,
  `VortexOpenOptions::with_some_file_size(self, Option<u64>) -> VortexOpenOptions`, and
  `VortexFile::footer(&self) -> &Footer`.
- At this phase, invocation remained blocked by unsupported API surface; CG-1.2d.9 supersedes this
  for the approved local fixture path.
- No runtime/executor dependency was added and no file open, metadata/footer IO, scan/read-start,
  decode/materialization, `Arrow` conversion, object-store IO, writes, or fallback execution was
  introduced.

## CG-1.2d.6 update (caller-provided session contract + open method probe)
- CG-1.2d.5 confirmed symbols/methods remain valid: `VortexOpenOptions`, `OpenOptionsSessionExt`,
  `VortexFile`, `VortexSession`, `open_options`, `with_initial_read_size`, `with_some_file_size`,
  and `footer`.
- Added caller-provided `VortexSession` invocation contract (`VortexMetadataAsyncInvocationInput<'a>
  { boundary, session }`) behind `vortex-file-io`; construction is contract-only and performs no IO.
- Added compile probe reference for `VortexOpenOptions::open_path` method item to identify
  local-path open surface without invocation.
- Production metadata/footer invocation remained blocked pending approved async runtime/IO harness
  and explicit invocation policy; CG-1.2d.9 adds the approved local fixture invocation path.
- No runtime/executor dependency, file open, metadata/footer IO, scan/read-start,
  decode/materialization, `Arrow` conversion, object-store IO, writes, or fallback execution was
  added.

## Test-only async metadata/footer harness policy

- Test-only async execution is allowed only in feature-gated tests.
- It must not affect production/default runtime behavior.
- It must not add fallback execution.
- It must not call scan/read-start/decode/materialization/`Arrow`/object-store/write APIs.
- A dev-dependency executor is allowed only when already present in `Cargo.lock` through the
  `Vortex` feature graph and when adding it introduces no new lockfile packages.
- A checked-in local `.vortex` fixture is allowed only with explicit provenance and only for
  metadata/footer open tests.
- Fixture generation using `Vortex` write APIs is not allowed in this phase.

## CG-1.2d.9 update (local metadata/footer fixture invocation)

- Added checked-in local `.vortex` metadata/footer fixture provenance under
  `shardloom-vortex/tests/fixtures/`.
- Added feature-gated caller-session metadata/footer invocation using `VortexOpenOptions` +
  `OpenOptionsSessionExt::open_path` + `VortexFile::footer`.
- Successful local fixture invocation emits `MetadataFooterOpened` with `metadata_opened` and
  `footer_inspected` effects.
- Open failures emit deterministic `metadata_footer_open_failed` diagnostics.
- Sync/default paths remain report-only/no-IO, and non-session async helpers remain deferred.
- No scan/read-start, encoded data traversal, row reads, decode/materialization, `Arrow` conversion,
  object-store IO, writes, or fallback execution are introduced.


## CG-2.0 query primitive boundary update
- CG-1.2d.9 clears the local fixture metadata/footer invocation blocker for the caller-session
  feature-gated path.
- Historical evidence: CG-2.0 added a report-only, feature-gated `Vortex` query primitive readiness
  boundary for count, filtered count, projection, and predicate/filter primitives.
- This boundary does not execute query primitives and remains side-effect-free.
- CG-2.1c clears the metadata-footer `CountAll` blocker; CG-2.1d clears the encoded-data count
  candidate blocker while actual encoded execution remains deferred.
- No scan/read-start, encoded data reads, row reads, decode/materialization, `Arrow` conversion,
  object-store `IO`, writes, or fallback execution are introduced.
- CG-1 through CG-20 remain visible and active competitive gates.

## CG-2.0b query primitive helper correctness update
- Metadata async invocation to query primitive request propagation now preserves boundary
  feature-gate/object-store/risk signals and no longer drops blockers from `boundary_report`.
- Query primitive error detection now includes report diagnostic severity (`Error`/`Fatal`) in
  addition to status/request checks.
- No upstream Vortex scan/read-start or write APIs are called by this update.
- No encoded data reads, row reads, decode/materialization, Arrow conversion, object-store IO,
  writes, or fallback execution are introduced.
- Optional CLI command for direct query primitive planning is deferred to CG-2.0c.

## CG-2.0c query primitive plan CLI integration
- Adds `shardloom vortex-query-primitive-plan <primitive> <dataset_uri> [flags] [--format
  text|json]` as a report-only/readiness-only planning command.
- Command constructs `VortexQueryPrimitiveRequest` and calls `plan_vortex_query_primitive` only; it
  does not execute query primitives.
- Command does not call scan/read-start APIs, does not read encoded data or rows, does not
  decode/materialize/Arrow-convert, does not perform object-store IO, does not write output
  payloads, and does not allow fallback execution.
- CG-2.1+ actual non-metadata count/query execution remains blocked until encoded-data readiness
  exists for non-metadata candidates.


## CG-1.3 invariant evidence note

- Recorded encoded-read and query-readiness report contracts now include cross-surface invariant
  coverage for no row reads, no decode/materialization, no `Arrow` default conversion, and no
  fallback execution.
- Feature-gated local fixture metadata/footer invocation exists through CG-1.2d.9 and does not call
  scan/read-start APIs.
- CG-2.1c wires metadata-footer count execution; encoded-data execution remains blocked pending
  encoded data path availability for non-metadata candidates.


## CG-2.1 count readiness planning update

- CG-1.3 invariant contract tests are complete.
- CG-2.0 / CG-2.0b / CG-2.0c / CG-2.0c.1 are complete.
- Historical evidence: CG-2.1 added a report-only
  `VortexCountReadinessRequest`/`VortexCountReadinessReport` planning contract.
- Count planning distinguishes metadata-footer candidates from encoded-data-path candidates.
- Metadata-footer `CountAll` execution is wired through CG-2.1c; encoded-data count candidates are
  approved/deferred through CG-2.1d while actual encoded execution remains deferred.
- No scan/read-start, encoded-data reads, row reads, decode, materialization, `Arrow` conversion,
  object-store IO, writes, or fallback execution are introduced.
- CG-2.1b `CLI` surfacing is complete via `shardloom vortex-count-readiness-plan <candidate_source>
  <dataset_uri> [flags] [--format text|json]`.
- CG-2.1a semantic hardening is complete: `VortexCountCandidateSource::Unknown` cannot be
  readiness-complete and deterministically returns `blocked_by_unsupported_primitive` when
  feature-gated count/query-primitive-ready signals are present.
- `VortexCountReadinessReport` error detection is severity-aware across status, request diagnostics,
  and report diagnostics.
- Count readiness remains report-only and does not execute count.
- `CLI` output remains report-only/readiness-only and never executes count.
- No scan/read-start, encoded-data read, row read, decode, materialization, `Arrow` conversion,
  object-store `IO`, writes, or fallback execution are introduced.

## CG-2.1c metadata-footer CountAll execution bridge

- `VortexMetadataAsyncInvocationReport` carries a typed `VortexMetadataSummaryReport` for successful
  feature-gated local footer invocation.
- `VortexQueryPrimitiveKind::Count` no longer requires encoded-data-path readiness when
  metadata-footer readiness is available.
- `execute_vortex_count_all_from_metadata_footer_invocation` returns metadata-only local `CountAll`
  results from the typed footer summary.
- The checked-in fixture path proves `Count(20000)` from actual `VortexFile::footer` metadata.
- No scan/read-start, encoded data traversal, row reads, decode/materialization, `Arrow` conversion,
  object-store IO, writes, or fallback execution are introduced.

## CG-2.1d encoded-data CountAll candidate bridge

- `count_readiness_request_from_encoded_read_readiness_report` turns a side-effect-free future
  encoded-read readiness candidate into an encoded-data count candidate.
- `execute_vortex_count_all_from_encoded_data_candidate` returns a deferred `NeedsEncodedRead` local
  execution report for approved encoded-data count candidates.
- The helper rejects metadata-footer count readiness when the encoded-data helper is requested,
  preserving explicit candidate-source boundaries.
- This remains candidate/defer scope only: no scan/read-start, encoded data traversal, row reads,
  decode/materialization, `Arrow` conversion, object-store IO, writes, or fallback execution are
  introduced.

## CG-2.1e.1 encoded-data CountAll API gate

- `count_readiness_request_from_encoded_read_probe_report` now gates encoded-data count readiness
  through `VortexEncodedReadProbeReport`.
- The recorded public API boundary still reports scan/data-read and Arrow-default risks for actual
  data access, so encoded-data `CountAll` cannot yet become executable from scheduler/readiness
  candidates alone.
- Public API blockers from the probe are translated into count-readiness blockers before any
  execution helper is allowed to see `EncodedDataPathReady`.
- This pass intentionally performs no scan/read-start invocation, no encoded data traversal, no row
  reads, no decode/materialization, no `Arrow` conversion, no object-store IO, no writes, and no
  fallback execution.
- CG-2.1e actual encoded-data count execution remains blocked until the public Vortex data path is
  approved as no-decode/no-materialization safe.

## CG-2.1e.2 exact Vortex data-access API classification

- The encoded-read public API boundary now lists exact reviewed Vortex surfaces instead of only
  generic scan/read-start placeholders.
- Compile-checked symbols include `VortexFile::layout_reader`, `LayoutReader::row_count`,
  `VortexFile::scan`, `ScanBuilder::into_array_stream`, `LayoutReader::projection_evaluation`,
  `LayoutReader::filter_evaluation`, and `VortexFile::data_source`.
- `LayoutReader::row_count` is metadata-like layout access and does not prove encoded-data
  traversal.
- `VortexFile::scan`, `ScanBuilder::into_array_stream`, `ScanBuilder::into_array_iter`,
  `LayoutReader::projection_evaluation`, `LayoutReader::filter_evaluation`, and
  `VortexFile::data_source` remain blocked or deferred for execution because their
  no-decode/no-materialization semantics are not yet approved for ShardLoom-native count.
- Execution usability remains zero; no scan/read-start, array stream/evaluation call, encoded-data
  traversal, row read, decode/materialization, `Arrow` conversion, object-store IO, write, or
  fallback execution is introduced.

## CG-2.1e.3 named count API-boundary blockers

- Count readiness now preserves named blocked API-boundary summaries from the encoded-read probe.
- Blocked public surfaces such as `VortexFile::scan`, `ScanBuilder::into_array_stream`,
  `ScanBuilder::into_array_iter`, `LayoutReader::projection_evaluation`,
  `LayoutReader::filter_evaluation`, and `VortexFile::data_source` are visible at the
  count-readiness boundary.
- Metadata-like `LayoutReader::row_count` is not reported as an execution blocker.
- This remains report metadata only and introduces no scan/read-start invocation, array
  stream/evaluation call, encoded-data traversal, row read, decode/materialization, `Arrow`
  conversion, object-store IO, write, or fallback execution.

## CG-2.1e.4 encoded-count admission blocker guard

- Named API-boundary blockers are now enforced by count-readiness derivation and local encoded-count
  admission.
- A readiness request that still names blocked surfaces cannot become `CountReady`, even with
  `EncodedDataPathReady`.
- Local encoded-count admission rejects reports with named blockers instead of deferring them as
  execution candidates.
- This remains a guardrail only and introduces no scan/read-start invocation, array
  stream/evaluation call, encoded-data traversal, row read, decode/materialization, `Arrow`
  conversion, object-store IO, write, or fallback execution.

## CG-2.1e.5 `VortexFile::row_count` metadata-surface approval

- `VortexFile::row_count` is compile-checked as an exact public upstream method and classified as
  confirmed public `file_metadata`.
- This approval is metadata-only: the method is contract-usable for count-planning evidence because
  it is a direct footer row-count wrapper, but it is not execution-usable under the encoded-read API
  boundary.
- `LayoutReader::row_count` remains deferred because constructing a layout reader is not yet an
  approved count path, even though the method itself is metadata-like.
- `VortexFile::layout_reader`, `VortexFile::scan`, `ScanBuilder::into_array_stream`,
  `ScanBuilder::into_array_iter`, `LayoutReader::projection_evaluation`,
  `LayoutReader::filter_evaluation`, and `VortexFile::data_source` remain blocked or deferred for
  execution.
- This remains classification-only and introduces no scan/read-start invocation, array
  stream/evaluation call, encoded-data traversal, row read, decode/materialization, `Arrow`
  conversion, object-store IO, write, or fallback execution.

## CG-2.1e.6 encoded-count data-path approval boundary

- `VortexEncodedCountDataPathApprovalReport` now combines count readiness with this API inventory
  boundary before encoded-data `CountAll` can be approved for any future execution planning.
- The recorded inventory does not approve encoded-data traversal: `VortexFile::row_count` is
  metadata-only evidence, and the boundary still has zero execution-usable data paths.
- Blocked or deferred surfaces remain visible by name, including scan, stream, layout-evaluation,
  data-source, and Arrow-default boundaries.
- This remains report-only and introduces no scan/read-start invocation, array stream/evaluation
  call, encoded-data traversal, row read, decode/materialization, `Arrow` conversion, object-store
  IO, write, or fallback execution.

## CG-2.1e.7 encoded-count approval CLI surfacing

- `shardloom vortex-encoded-count-approval-plan` now exposes the encoded-count approval boundary
  from this inventory to text/JSON CLI output.
- The command keeps recorded scan, stream, layout-evaluation, data-source, and Arrow-default
  blockers visible to users and agents.
- Ready encoded-count inputs still return unsupported/non-zero while execution-usable data path
  count remains zero.
- This remains report-only and introduces no scan/read-start invocation, array stream/evaluation
  call, encoded-data traversal, row read, decode/materialization, `Arrow` conversion, object-store
  IO, write, or fallback execution.

## CG-2.1e.8 encoded-count approval local guard

- Local encoded-count planning now has a guard that consumes the approval report derived from this
  inventory.
- The recorded inventory remains blocked by that guard because scan, stream, layout-evaluation,
  data-source, and Arrow-default blockers are still present.
- A future approved inventory boundary may advance only to deferred encoded-read planning until real
  execution is separately approved.
- This remains report-only and introduces no scan/read-start invocation, array stream/evaluation
  call, encoded-data traversal, row read, decode/materialization, `Arrow` conversion, object-store
  IO, write, or fallback execution.

## CG-2.1e.9 layout-reader construction blocker hardening

- Upstream source review shows `VortexFile::layout_reader` constructs through
  `VortexFile::segment_source`, and that public method may spawn a background I/O driver.
- The API boundary now classifies `VortexFile::layout_reader` with a runtime-driver risk instead of
  treating it as risk-free metadata access.
- `LayoutReader::row_count` remains metadata-like and non-blocking by itself, but it is not
  execution-usable and cannot approve encoded-count execution while layout-reader construction is
  blocked.
- Count-readiness and encoded-count approval retain `VortexFile::layout_reader` as a named blocker
  while excluding `VortexFile::row_count` and `LayoutReader::row_count` from encoded-data execution
  evidence.
- This remains classification-only and introduces no `LayoutReader` construction, scan/read-start
  invocation, array stream/evaluation call, encoded-data traversal, row read,
  decode/materialization, `Arrow` conversion, object-store IO, write, or fallback execution.

## CG-2.1e.10 layout-driver approval boundary

- `VortexLayoutReaderDriverApprovalReport` now records the explicit approval requirements for any
  future row-count-only `LayoutReader` construction path.
- Recorded inventory remains blocked without explicit runtime-driver permission, even when
  `VortexFile::layout_reader` and `LayoutReader::row_count` are present.
- Approval is local-fixture and row-count-only: it requires caller session permission and explicit
  no-scan, no-evaluation, no-data-read, no-decode, no-materialization, no-`Arrow`, no-object-store,
  no-write, and no-fallback signals.
- Even an approved report is still report-only and records `layout_reader_constructed=false`,
  `runtime_driver_started=false`, `scan_called=false`, `data_read=false`, and
  `fallback_execution_allowed=false`.
- This introduces no `LayoutReader` construction, driver start, scan/read-start invocation, array
  stream/evaluation call, encoded-data traversal, row read, decode/materialization, `Arrow`
  conversion, object-store IO, write, or fallback execution.

## CG-2.1e.11 layout-driver approval CLI surfacing

- `shardloom vortex-layout-driver-approval-plan <signals> [--format text|json]` now exposes the
  layout-driver approval report and side-effect fields.
- The command uses the static public API inventory and caller-provided signals only; it does not
  inspect files, open Vortex data, construct `LayoutReader`, or start a driver.
- Recorded inventory remains blocked without `runtime-driver-start-allowed`; a complete approved
  signal set still reports `layout_reader_constructed=false`, `runtime_driver_started=false`,
  `scan_called=false`, `data_read=false`, and `fallback_execution_allowed=false`.
- This introduces no scan/read-start invocation, array stream/evaluation call, encoded-data
  traversal, row read, decode/materialization, `Arrow` conversion, object-store IO, write, or
  fallback execution.

## CG-2.1e.15 local fixture Vortex array scan/count proof

- `VortexFile::scan` and `ScanBuilder::into_array_iter` are now invoked only by the feature-gated
  local fixture helper `execute_vortex_count_all_from_local_scan_with_session`.
- This helper requires a caller-owned `VortexSession`, caller-owned blocking runtime, local
  `.vortex` target, and encoded-read readiness approved for future execution.
- The helper counts returned Vortex arrays with `ArrayRef::len()` and reports array count, row
  count, count result, `data_read=true`, and `upstream_scan_called=true`.
- It reports no row read, no requested decode/materialization, no `Arrow` conversion, no
  object-store IO, no writes, no spill IO, and no fallback execution.
- The static public API boundary still treats broad scan, stream, layout-evaluation, data-source,
  and object-store paths as blocked or deferred for general execution.
- This inventory update does not approve non-fixture adapters, encoded predicates, projections,
  writes, external baselines, or superiority claims.

## CG-2.1e.16 approval-gated local fixture scan/count

- The feature-gated local fixture helper now requires
  `VortexEncodedCountDataPathApprovalReport::approved()` before it can invoke `VortexFile::scan` or
  `ScanBuilder::into_array_iter`.
- Recorded public API-boundary blockers still prevent approval and therefore prevent scan
  invocation.
- Approved local fixture scan/count remains a narrow exception to the static broad API boundary, not
  a general adapter/source approval.
- This inventory update keeps non-fixture sources, object stores, encoded predicates, projections,
  writes, external baselines, and superiority claims out of scope.

## CG-2.1e.17 local fixture scan target consistency

- The feature-gated local fixture helper now requires approval target URI and encoded-read readiness
  source URI evidence to match before it can invoke `VortexFile::scan` or
  `ScanBuilder::into_array_iter`.
- Missing readiness source URI evidence or mismatched target evidence blocks before scan and keeps
  `data_read=false`, `upstream_scan_called=false`, and fallback disabled.
- The local fixture exception remains exact-source, approval-gated evidence only, not a general
  public scan/read-start approval.
- This inventory update keeps non-fixture sources, object stores, encoded predicates, projections,
  writes, external baselines, and superiority claims out of scope.

## CG-2.1e.18 local fixture scan source evidence reporting

- The feature-gated local fixture execution report now exposes scan target URI, readiness source
  URI, and source/target match status.
- These evidence fields are emitted for successful fixture count scans and for blocked approval,
  target mismatch, and object-store rejection reports.
- The evidence does not make scan/read-start broadly execution-usable; it documents the exact source
  authorization for the existing local fixture exception.
- This inventory update keeps non-fixture sources, object stores beyond deterministic rejection,
  encoded predicates, projections, writes, external baselines, and superiority claims out of scope.

## CG-2.1e.19 explicit local encoded-count execution boundary

- `vortex_encoded_read_local_scan_count_api_boundary` is a separate narrow boundary from
  `vortex_encoded_read_public_api_boundary`.
- Only `OpenOptionsSessionExt::open_path`, `VortexFile::scan`, and `ScanBuilder::into_array_iter`
  are execution-usable, and only for approved local `.vortex` `CountAll` scans that sum returned
  Vortex array lengths.
- The CLI opt-in path is `shardloom vortex-encoded-read-spike ... --execute-local-count`; the
  default spike path remains report/probe-only.
- The broad public API inventory remains conservative for general scan/read-start, adapters,
  object-store targets, encoded predicates, projections, writes, external baselines, and superiority
  claims.
- This inventory update does not approve row reads, requested decode/materialization, Arrow
  conversion, object-store IO, writes, spill IO, or fallback execution.

## CG-2.1e.20 approved local scan naming normalization

- The approved local count path now uses `local_scan` status, mode, report-field, diagnostic, and
  human-text names.
- This keeps the public inventory aligned with CG-2.1e.19: the path is local `.vortex` scan/count
  only, not checked-in fixture only.
- The layout-driver `local-fixture-only` signal remains historical and unchanged; it is not part of
  this approved local scan report surface.
- This inventory update does not approve broader scan/read-start use, adapters, object-store
  targets, encoded predicates, projections, row reads, requested decode/materialization, Arrow
  conversion, writes, spill IO, or fallback execution.

## CG-2.1e.21 approved local scan result bridge

- The approved local scan/count report is now accepted by local query-primitive execution only
  through `execute_vortex_count_all_from_approved_local_scan_result`.
- The bridge verifies the local scan report is the narrow local `.vortex` `CountAll` array-length
  path and that approval target URI, local scan target URI, and encoded-read readiness source URI
  all match.
- Local execution can report `local_encoded_count_executed` and a known count value only after the
  approved local scan report proves data was read by the local scan and proves no rows, requested
  decode/materialization, Arrow conversion, object-store IO, writes, spill IO, external effects, or
  fallback execution occurred.
- `shardloom vortex-encoded-read-spike ... --execute-local-count` now surfaces the bridged local
  execution fields for auditability.
- This inventory update does not approve broader scan/read-start use, adapters, object-store
  targets, encoded predicates, projections, row reads, requested decode/materialization, Arrow
  conversion, writes, spill IO, external baselines, or fallback execution.

## CG-2.1e.22 stable explicit local encoded count command

- `shardloom vortex-count <dataset_uri>` remains metadata-only by default.
- `shardloom vortex-count <dataset_uri> --execute-local-encoded-count <memory_gb> <max_parallelism>`
  now exposes the approved local `.vortex` `CountAll` scan/count path without routing users through
  the spike command.
- The stable command uses the same narrow public API boundary: `OpenOptionsSessionExt::open_path`,
  `VortexFile::scan`, and `ScanBuilder::into_array_iter` for local array-length counting only.
- It preserves target/source-match evidence, arrays-read and rows-counted evidence, no row reads, no
  requested decode/materialization, no Arrow conversion, no object-store IO, no writes, no spill IO,
  no external effects, and no fallback execution.
- Broader scan/read-start use, adapters, non-local sources, object-store targets, encoded
  predicates, projections, benchmarks, external baselines, and CG closeout remain out of scope.

## CG-2.2a filtered-count readiness core contract
- CG-2.1, CG-2.1a, and CG-2.1b are complete.
- CG-2.2a adds `VortexFilteredCountReadinessRequest` and `VortexFilteredCountReadinessReport`
  planning/reporting only.
- CG-2.2a.1 blocker precision helper update is complete: `filtered-count` + `PredicateProvided` maps
  to `EncodedPredicatePath` even when encoded-data-path readiness is missing; missing
  encoded-data-path reports `BlockedByMissingEncodedDataPath`; non-`filtered-count` primitives
  remain `Unknown`; metadata predicate-proof remains deferred to explicit proof contract.
- Distinguishes `VortexFilteredCountCandidateSource::MetadataPredicateProof` vs
  `::EncodedPredicatePath`.
- Metadata-proof filtered count remains explicit and opt-in via `PredicateMetadataProofReady`;
  CG-2.2c admits it to metadata-only local execution only when a matching `CountWhere` request and
  metadata summary are supplied.
- Encoded-predicate filtered-count execution is not implemented.
- No scan/read-start, predicate evaluation, encoded-data read, row read, decode, materialization,
  `Arrow` conversion, object-store IO, writes, or fallback execution are added.
- CG-2.2b CLI integration is complete via `shardloom vortex-filtered-count-readiness-plan
  <candidate_source> <dataset_uri> [flags] [--format text|json]`.
- Keep CG-1 through CG-20 visible; active status remains in `phased-execution-plan.md`.
- The command does not execute filtered count, does not evaluate predicates, does not call
  scan/read-start APIs, and performs no metadata/footer open, encoded-data read, row read,
  decode/materialization, `Arrow` conversion, object-store IO, writes, or fallback execution.
- Encoded-predicate filtered-count execution remains blocked until a real encoded predicate path
  exists.

## CG-2.2c filtered-count metadata proof local guard

- `execute_vortex_count_where_from_filtered_count_metadata_proof` accepts only
  `MetadataPredicateProof` readiness for matching `CountWhere` requests with metadata summaries.
- Metadata-proven predicates can return metadata-only count results from segment metadata through
  the local execution report, preserving no encoded-data read, no row read, no
  decode/materialization, and no fallback.
- Encoded-predicate candidates are rejected by this guard and remain future work.
- This adds no encoded predicate evaluation, scan/read-start invocation, encoded-data traversal, row
  read, decode/materialization, Arrow conversion, object-store IO, write behavior, spill IO,
  external baseline invocation, or fallback execution.

## CG-2.2d filtered-count metadata proof report

- `VortexFilteredCountMetadataProofReport` classifies `CountWhere` plus a supplied metadata summary
  as `proof_ready`, `needs_encoded_predicate`, `missing_metadata`, or `unsupported`.
- Proof-ready reports carry the metadata-only count result and explicitly report no data read, no
  row read, no decode/materialization, no object-store IO, no write IO, and no fallback.
- Inconclusive metadata reports request encoded predicate evaluation without executing it.
- This adds no encoded predicate evaluation, scan/read-start invocation, encoded-data traversal, row
  read, decode/materialization, Arrow conversion, object-store IO, write behavior, spill IO,
  external baseline invocation, or fallback execution.

## CG-2.3a projection readiness semantic hardening

- CG-2.2, CG-2.2a.1, and CG-2.2b are complete.
- CG-2.3a semantic hardening is complete.
- `ShardLoom` now provides projection-readiness planning/reporting contracts
  (`VortexProjectionReadinessRequest` and `VortexProjectionReadinessReport`) without projection
  execution.
- Projection-readiness distinguishes metadata/schema projection candidates from encoded-column
  projection candidates:
  - metadata/schema projection remains explicit and requires `ProjectionSupported` plus
    `MetadataFooterReady`;
  - encoded-column projection candidates require `EncodedDataPathReady`.
- The contract remains report-only: no scan/read-start, no projection application, no encoded-data
  reads, no row reads, no decode, no materialization, no `Arrow` conversion, no object-store `IO`,
  no writes, and no fallback execution.
- Keep CG-1 through CG-20 visible; active status remains in `phased-execution-plan.md`.

## CG-2.3b projection readiness CLI integration

- CG-2.3b CLI integration is complete via `shardloom vortex-projection-readiness-plan
  <candidate_source> <dataset_uri> [flags] [--format text|json]`.
- Candidate sources are `metadata-schema-projection`, `encoded-column-path`, and `unknown`.
- The command emits report-only text/JSON fields for readiness status, planning mode, projection
  readiness, candidate source, readiness signals, no-op effect fields, and
  `fallback_execution_allowed=false`.
- The command does not execute projection, apply projection, call scan/read-start APIs, read
  metadata/footer or encoded data, read rows, decode, materialize, convert to `Arrow`, perform
  object-store `IO`, write data, call upstream scans, or attempt fallback execution.
- Projection execution remains blocked until a real encoded projection path or explicit
  metadata/schema projection execution capability exists.
