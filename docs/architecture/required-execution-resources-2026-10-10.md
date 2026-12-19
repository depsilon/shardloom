# Required execution resources

Status: implemented with complete local engine acceptance and independent
inspection. The [acceptance report](../benchmarks/required-execution-resources-2026-10-10.md)
records the exact source and evidence. Support, rendered-guide checks and hosted
integration in PR #1541 pass. This contract was directed by the maintainer
on October 10.
The typed-input work retains its separately frozen source and evidence.
Keep version 0.5.1 fixed. This work belongs to existing PERF-03/06/11/12 and
CG-19/20/21/23 owners; the six remaining areas, eight investigations and all
CG-1 through CG-23 remain visible.

## December 19 decision for local execution

Local SQL, DataFrame, CLI and embedded calls may omit either or both
resource values. Resolve one exact allocation when the operation starts.
Use explicit call settings first and inherit any other configured values.
For each remaining field the shared Rust runtime supplies a local estimate
and records the origin as `automatic`. A smaller deployment ceiling always
limits that estimate. An explicit value above a ceiling remains an error.

Use half of the smaller of total and currently available physical memory
in bytes, including any reported Linux control-group capacity and remaining
allowance. Use the process's available parallelism for the lane ceiling.
If memory cannot be established, request an explicit byte allocation.
Use one lane if CPU availability is unknown. Read only the needed values.
Reconsider capacity for each operation. Retaining a session never promotes
the first request's settings to an administrator policy.

Lazy declarations and metadata-only routing do not sample the host. Explicit
environment loading, managed platform declarations, the low-level resource
constructor and benchmark budgets still require complete values. Automatic
sizing changes how a local grant is requested. Admission, reservations,
bounded execution and deterministic failures continue to enforce it.
A grant covers tracked engine memory. Concurrent processes, client results
and other allocations can change total memory use independently.

This decision replaces the requirement below that callers always supply
both fields for local work. The October acceptance evidence still describes
the build that produced it.

## Contract

The remaining sections describe the October contract and its original
acceptance checks. The local request rules above supersede the corresponding
caller requirements here.

Every operation that inspects data, prepares input, consumes a producer, executes
a plan, spills or writes must resolve a complete, explicit memory and execution
parallelism allocation before beginning that work. Pure lazy construction and
side-effect-free capability/plan descriptions remain resource-free. Remove
built-in numeric memory/parallelism defaults from production entry points and
internal execution constructors; explicit fixture allocations remain legitimate.
Missing, malformed, nonpositive, overflowing or unauthorized values must fail
with a stable actionable configuration diagnostic. Never substitute a number or
infer permission from total host hardware.

An allocation can come from execution arguments, an explicitly configured
context/session, or a platform caller using the same configuration contract.
Configuration is immutable after resolution for one complete operation. Resource
inheritance and overrides need one shared rule: start from the configured
context/session allocation, apply only supplied validated call overrides, and
require both values in the final allocation. No call override may exceed an
explicit administrator ceiling. Retain per-field origin when an override changes
only one field; do not label the entire allocation as a single origin incorrectly.
No platform adapter or administrator policy is invented merely to complete local
configuration: provide the validation boundary and report the local policy scope.

`memory_gb` denotes GiB (2^30 bytes), as the existing public implementation uses.
The internal allocation is exact bytes with checked arithmetic. Provide an exact
byte configuration path so future platform allocations need not round up to whole
GiB; reject conflicting byte/GiB declarations. An integer execution-lane ceiling
is separate from any fractional CPU quota supplied by a deployment. Never map
host core count into caller authorization. Automatic sizing, scheduling,
capillary demand and admitted native spill continue inside the declared grant.

Environment variables remain usable only through deliberate validated loading;
module import must neither capture ambient budgets nor silently repair invalid
values. Loading a partial environment must identify the missing field. Explicit
execution configuration must not accidentally consult unrelated ambient values.

Preparation, execution, retained intermediates, spill and output must share the
same allocation and actual ownership accounting. Forwarding the same numbers to
separately created pools is insufficient when their allocations overlap. Sequential
stages may transfer an exhausted/released grant; overlapping retained state must
remain charged. Input Python objects, allocator overhead and unreviewed provider
allocations are not automatically covered by a native reservation counter.

## Shared configuration and provider ownership

`ExecutionResources` is the provider-neutral validated declaration. It has no
default constructor, retains exact bytes and per-field origins, and resolves
partial overrides against an explicit inherited declaration. Deployment ceilings
intersect with inherited ceilings; neither omission nor a larger override removes
an existing authorization limit. Invalid declarations use the existing stable
`SL_CONFIGURATION_ERROR` diagnostic. This object grants permission; it does not
reserve memory, authenticate a platform or measure resource use.

`ExecutionResourceLimits` may be configured without a job allocation. Clients,
contexts, sessions and lazy plans retain these ceilings in `resource_limits`
while `resources` remains unset. A later execution must provide both allocation
values and satisfy all inherited ceilings. Child sessions may tighten those
ceilings; an execution override cannot remove them. Contexts sharing a client
retain their own configuration without mutating that client. Direct context
`run`, `prepare` and `route` calls use the same inheritance and override rules as
SQL and DataFrame workflows; resource-free routing remains permitted.

Composition intersects every participating workflow's ceilings, including set
operations, joins, concatenation and typed subqueries used in predicates,
projections, grouping, ordering or windows. Source-free scalar subqueries retain
their limits too. The receiving workflow supplies the inherited job allocation;
composition does not take the other workflow's grant or silently lower the
receiver's grant. An incompatible inherited allocation fails before execution.
Ceiling-only workflows remain unconfigured until a complete allocation is given.

The existing `ResourceBudget` and `MemoryBudget` describe runtime task limits and
memory policy respectively. `LiveMemoryPool` and native leases track actual
admitted owners. Preserve those distinctions and map the resolved declaration
into the existing owners. Do not create another allocator or memory pool merely
to hold configuration.

Vortex-first decision: `wrap_vortex_concept` for caller policy around the existing
admitted Vortex session and host allocator. The provider inventory and RFC 0044
already establish those owners; Vortex does not supply ShardLoom's public
configuration inheritance or deployment authorization. This change introduces no
new provider, encoding, execution kernel or materialization boundary. Native
execution, buffer lifetime and output remain under the existing provider gates
and certificates, with no external executor or fallback.

## Report contract

### Scoped fixture reader ownership

The object-store, SQLite, local table manifest, metadata and checkpoint smoke
commands must use their resolved allocation for owned input and staging buffers.
Their fixture status does not permit an independent unbudgeted file read.
Iceberg's optional Avro manifest and Parquet data-file readers must consume an
already admitted encoded buffer and visit decoded batches individually, carrying
the same pool into each batch owner. They must not collect the complete decoded
source before checking its size or turn it into scalar row maps merely to count
metadata fields. Overlapping metadata input and decoded data compete for credits.

Vortex-first decision: `implement_shardloom_kernel` for this existing compatibility
import boundary. The pinned Vortex array/scan providers do not parse Iceberg Avro
manifests or Parquet input; the already approved Arrow Avro/Parquet readers remain
isolated in `shardloom-vortex`. Reuse their schema/projection helpers and the
existing `LiveMemoryPool`/`Budgeted` owners. No external execution or new memory
allocator is introduced. `Bytes::from_owner` retains the admitted encoded payload
through all Parquet slices without another payload copy.

These upstream decoders do not expose a general allocation hook. Encoded input is
reserved before allocation/read; a decoded batch is charged before handoff to the
caller, after the provider constructs it. Batch rows are shaped by available
credits, but this estimate cannot bound variable-width values or decompression.
Provider decode/decompression temporaries, metadata trees, report containers,
allocator overhead and process RSS remain outside the measured ownership scope.
The report must name this limitation. Tests must prove pre-read input denial,
shared-owner batch denial/retry, retained batch lifetime, projection correctness
and sequential reuse without whole-source decoded collection. Focused regressions
and all 16 source/feature gates passed for this correction. Hosted integration
subsequently completed in PR #1541, as recorded in the final receipt; the local
checkpoint retains its own source and test identities.

The local fixture implementation uses one `LiveMemoryPool` per complete command.
File and byte-range reads reserve their fixed extent before opening a payload;
size changes and invalid text release the reservation. SQLite's owned columns,
rows, cell strings, formatting and sort workspace compete for that same grant.
Object writes release the source buffer before readback, and table recovery keeps
overlapping manifest and sidecar buffers charged together. Partition and Hudi
directory names retain their credits until the owning report or traversal ends.
The fixed ten-record checkpoint smoke uses a separately named conservative
workspace reservation before directory creation, with exact-size readback. That
estimate is not an allocation measurement or permission for general query spill.
Success and post-admission error envelopes retain the declaration, admission,
live/peak reservations, denied-reservation count and explicit observation scope.
This includes invalid fixture arguments and runtime errors after workspace
admission. Fixed-fixture parsers return typed errors to the owning handler so
the workspace lease remains alive while the error report captures its fields.
Synthetic spill constructor failures report zero payload I/O; failures after
entering the I/O operation leave unmeasured activity unavailable.

A native provider's explicit resource-owner refusal remains authoritative in
the output renderer. An enclosing command workspace does not establish native
execution admission. Such a refusal retains the requested declaration and
unavailable native admission/usage fields; ordinary admitted command failures
still retain their actual workspace observations. The Windows platform test
exercises the provider refusal, and a portable renderer regression verifies
both cases under a live enclosing command allocation.

Generated object commit manifests and table sidecar records also retain their
text capacity in the command's pool. JSON escaping writes directly into the
admitted builder, including caller-controlled keys and paths. The shared writer
checks both reservation identity and payload capacity before admitting its
staging buffer. Static fixture literals own no heap capacity. A denied object
manifest restores the prior object and sidecar, while table records are admitted
before replacing the manifest. Source-write credits remain reusable for readback.

The text-based UDF and embedding fixtures reserve a conservative workspace before
parsing values. Its size grows with input rows and, for embeddings, UTF-8 input
and query bytes. It covers the input/output containers and overlapping numeric
summary construction; the lease remains attached to the returned report. The
fixed live, hybrid, distributed and local-table examples likewise admit their
bounded state and argument expansion before parsing or executing the fixture.
These reservations are explicitly identified as estimates, not measured heap
usage. Caller arguments, envelope serialization, allocator overhead and process
RSS remain excluded. They introduce no production job allocation or workload cap.

Synthetic spill write/read/roundtrip APIs require the caller's `LiveMemoryPool`.
Roundtrip admission covers retained payload capacity, expected readback extent
and the staging writer before filesystem effects. Readback allocates a fixed
admitted extent and rejects size changes; it cannot grow through `fs::read`.
Retained payloads keep their credits until the owning report drops. The older
bounded-spill planning API remains inert without resources; execution requires
its explicit owner-taking entry point and transfers the payload into its nested
report instead of cloning it. This is the existing synthetic payload contract,
not permission for query-data spill or a new Vortex persistence format. No new
provider is introduced: reuse ShardLoom's established reservation and staged I/O
boundary, with no external engine execution.

Preserve existing public evidence while distinguishing requested memory bytes
and maximum execution lanes, per-field configuration origin, admitted allocation
and policy reasons, measured live/peak native reservations, actual lane use when
measured, and actual spill events/bytes. Requested limits are neither preallocated
memory nor measured peaks. Maximum parallelism is permission, not utilization.
Missing measurements remain unavailable rather than zero. Do not claim a
whole-process RSS bound or complete provider accounting without separate proof.

Retained sessions preserve their lifetime high-water mark when a later operation
admits a smaller allocation. Keep `observed_native_peak_reserved_bytes` and the
resident peak fields in that lifetime scope. The additional
`observed_native_allocation_peak_reserved_bytes` covers reservations since the
current successful allocation admission, including every retained owner present
at entry and transient allocations released before reporting. Its separate
`allocation_memory_observation_scope` names those boundaries. A failed allocation
change preserves both observations; admitting even the same limit starts a new
allocation observation without replacing the pool or releasing any credits.
For a fixed pool, its one allocation spans the pool's lifetime. Native Python's
owner snapshot exposes both `peak_reserved_bytes` and
`allocation_peak_reserved_bytes`. Compare a call's grant with its allocation
peak; an older lifetime peak is not that call's usage. Uninstrumented paths retain
unavailable allocation measurements. Neither counter is process RSS.

## Grounded implementation boundaries

The initial inventory below describes the source before this change.

- `python/src/shardloom/runtime_defaults.py` currently resolves environment values
  at import and replaces missing/invalid values with 4 GiB and two lanes.
- Python terminal signatures embed those constants. `_terminal_resource_kwargs`
  validates positive values; direct client facades can omit both and reach the
  Rust fallback. Context/session constructors currently retain no allocation.
- `shardloom-cli/src/runtime_defaults.rs` repeats the environment fallback.
  `public_workflow_effective_resource_envelope` and the separate SQL source parser
  resolve independent numeric pairs; compatibility preparation forwards them.
- `VortexLocalPrimitiveResourceEnvelope`, `VortexLocalPrimitiveExecutionPolicy`
  and `VortexTopLevelExecutionProvider::default` still introduce native defaults.
  `ResidentVortexSession::new(memory_bytes, max_parallelism)` already requires both.
- Existing resource transport tests cover collect, writers, fanout, SQL,
  DataFrame and session requests. One test explicitly codifies invalid-environment
  fallback and must become a deterministic rejection regression.

These are starting points, not an exhaustive admission audit. Before editing,
inventory every executable production constructor, ingest and worker dispatch
route, distinguish report-only fixtures, and trace preparation ownership.

## Acceptance

Use one conformance matrix for CLI, persistent worker, Python direct client,
context/session, SQL/DataFrame, ingest/preparation, collect, incremental output,
every writer and the future in-process binding. Cover neither/one/both supplied,
configured inheritance, field overrides, invalid environment, overflow, booleans,
zero/negative numbers, administrator ceilings and source/result ownership across
preparation. Retain explicit fixture allocations throughout the existing suites.

Missing/invalid tests must observe zero producer pulls, zero prepared source opens,
zero output/spill creation and no fallback. Validate at the native boundary too,
so callers bypassing Python cannot obtain defaults. Exercise a valid operation
after rejection to prove cleanup and session reuse. Reports must bind declaration,
admission and actual measured evidence to the same operation. Update examples,
README doorway links, field guide, diagnostics, machine-readable schemas and
required broad/feature/public acceptance together. This is a deliberate public
configuration change, not a speedup claim or an artificial dataset-size ceiling.

## Eager boundaries and compatibility

Allocation validation precedes Python row inspection and cell encoding, pandas
record conversion, Arrow table/IPC conversion, calendar generation and session
preparation fingerprints. File/SQL declarations and inert batch factories remain
lazy. The existing declaration-only producer tests do not prove rejected execution
leaves a producer untouched; add explicit rejection tests for each work boundary.

This deliberately changes omitted-resource execution and the exported numeric
defaults. Migrate examples and fixtures to an explicit configured context or
execution allocation. Preserve resource-free discovery and lazy construction.
The historical defaults and host-detection options in RFC 0014 are superseded
for execution by this contract; no implicit hardware allocation is admitted.

The native session already owns an exact-byte LiveMemoryPool. Preparation's
NativeIngestMemory currently creates another pool. Trace and enforce their
lifetimes: sequential preparation may release its owner before query admission,
but retained or concurrent state cannot receive independent copies of the full
grant. The current worker retains only its latest prepared operation and clears
it before admitting a changed operation; preserve that behavior. Correct the
local-engine primitive path that currently forwards parallelism into a constructor
which replaces the request's memory budget with 4 GiB. Remove the ingest stream's
implicit 1-GiB prefetch allocation when no explicit native memory owner is supplied.

## Implemented source contract

The shared Rust and Python `ExecutionResources` declarations now validate exact
bytes, origins and intersected authorization ceilings without numeric defaults.
Python contexts, sessions and terminal calls resolve through that declaration;
CLI commands and persistent-worker requests validate it before data access.
`--resources-from-env` and `ExecutionResources.from_env()` deliberately load the
existing environment variables. Ordinary imports and requests do not consult
ambient resource settings. SQL text remains independent of the allocation.

Native session, policy and writer constructors require an allocation. Relational
compatibility preparation receives the existing session's `LiveMemoryPool`, so
retained input and preparation compete for the same credits. Sequential standalone
preparation creates its admitted owner only when needed. Writer refusal precedes
producer pulls and output creation; the shared-pool tests retain another input
owner across denial and verify a successful retry after credits are released.

PR review identified two additional admission gaps. Existing native `.vortex`
preparation now carries the resolved resources and shared pool through both CLI
and public workflow entry points. It reserves copy scratch before input inspection,
routes footer buffers through the existing reserved Vortex allocator, and reserves
the workspace writer's declared buffer capacity before staging output. Copies
preserve the original bytes and layouts. Pass-through preparation uses the same
footer admission and reports one admitted lane. Its reservation scope excludes
report objects and uninstrumented provider metadata; it is not a process-RSS bound.

The older `PreparedEncoded`, `SourceBackedEncoded` and `ReaderBackedEncoded`
top-level report kernels have no shared resource owner. Their public provider
dispatch now returns `encoded_facade_resource_admission` without executing a
kernel or issuing execution certificates. Capability discovery marks those three
rows unsupported. Ordinary SQL, Python and CLI operations use the separate admitted
native relational/Vortex primitive paths. The private legacy helpers remain as
test fixtures; a resource declaration alone does not authorize their execution.

Native Vortex primitive execution on non-Unix platforms now refuses with
`native_vortex_resource_admission` before source access or destination changes.
Those platforms do not yet implement the shared reservation owner used by the
Unix provider. This applies to direct, partitioned and row-export entry points,
including metadata-only count. The CLI retains the declared allocation while
leaving admission and measured usage unavailable. A numeric grant cannot certify
an executor without its memory owner. Three platform-specific regression tests
compile on Unix and run in the Windows compatibility lane; local Unix validation
does not establish that Windows runtime result.

A further review found that aggregate policy retained a 65,536-item floor even
for sub-MiB byte declarations. Aggregate item estimates now scale from exact
bytes; heavy-hitter windows and their route-specific choices can only narrow
that budget. The transformed dictionary cache also respects the smaller estimate.
These are policy estimates, not measured reservations for every hash-table or
tree allocation. A grouped grant below one estimated 128-byte item fails before
source opening or grouped-state construction. The same runtime-owner constructor
continues to accept nonaggregate projection/count/sort preparation.

The subsequent reader/writer ownership review extends that contract to the
remaining synchronous Vortex primitive sessions and preparation identity checks.
The reserved native allocator is installed before footer access. Partitioned
readers and later materialization passes retain the same session. Preparation
reserves its control/fingerprint scratch before source inspection, and retained
preparation identities carry metadata credits on the caller's pool.

Buffered writers reserve a conservative construction estimate before conversion;
native host allocations, the workspace writer buffer and footer reopening share
that owner. Structured Vortex exports pass their retained reader's pool into the
buffered writer. They cannot grant a second full budget while the reader remains
live. The estimate is identified as an estimate, and original input containers,
reader internals, provider allocations outside the host allocator and process RSS
remain excluded. Empty streams use the same admitted native-array provider as
nonempty streams and report its actual provider identity.

Compatibility preparation in a `vortex-write` build lacking
`universal-format-io` refuses before reading input or creating output: that build
has no resource-accounted compatibility reader. Default and full native builds
retain their separate coverage. CI additionally runs all CLI targets for this
reduced feature profile; refusal tests cover malformed inputs, tiny and adequate
grants, existing destinations and missing output directories.

All execution reports attach the declared bytes, lane maximum and origins.
Resident count, filtered count, unary, aggregate and relational paths attach the
actual admitted session snapshot after producing their native result buffers.
The memory scope is the session pool lifetime, including preparation and retained
owners; CLI envelope formatting, provider bypass allocations and process RSS are
outside that counter. Actual peak active lanes remain unavailable because there
is no measured lane-use counter. Legacy or uninstrumented paths retain explicit
unavailable admission/usage fields instead of presenting permission as measurement.

Spill evidence records actual activity. Weighted grouped count also records
cumulative native payload bytes written. Its disk quota separately includes
reserved workspace metadata, so those quantities cannot be compared as the same
measure. `execution_resource_spill_observation_scope` identifies payload-byte
coverage, an uninstrumented byte count, or observed absence of spill. No whole
process ceiling, new execution provider or performance improvement is claimed.

Initial resource rejection, shared ownership, worker reuse and report tests pass,
along with 16 fresh source/feature gates, 655 Python tests, 32,497 complete public
cases, retained streaming/type/pressure families and all 129 Full43 results.
Independent inspection verifies the immutable packet and all 66,055 authoritative
resource declarations. The report preserves the original reader's projection
counting failure and its separate correction. Support and rendered-guide checks
also pass. The two subsequent PR admission corrections pass 14 fresh source gates,
including 3,166 default tests, 1,338 native CLI tests, 2,534 native Vortex tests
and 17 example tests. Their separate correction evidence preserves the initial
complete-workflow source identity and does not attribute its timings to the
changed copy path. Hosted acceptance was still pending at this local checkpoint;
the final PR #1541 receipt records the subsequently completed integration.

The preceding shared reader/writer correction passes 16 fresh source gates: 3,166
default workspace tests, 1,339 native CLI tests, 2,546 native Vortex tests,
1,104 CLI tests in the reduced writer profile and 17 example tests, plus strict
lint, formatting, feature-isolation and Rust 1.96 checks. The native suites
retain 24 existing ignored Vortex cases and three non-Unix CLI cases ignored on
this host. Those three platform refusal cases separately passed on Windows for
the preceding reviewed commit. Later writer changes awaited hosted checks at
this checkpoint; final integration is recorded separately in the PR #1541 receipt.
The correction evidence preserves failed and deliberately interrupted attempts,
without assigning the original complete-workflow timings to this changed source.

The subsequent fixture I/O correction also passes all 16 fresh source gates:
3,181 default workspace tests, 1,355 native CLI tests, 2,551 native Vortex tests,
1,118 reduced writer-profile tests and 17 example tests. Formatting, strict lint,
feature isolation and Rust 1.96 checks pass. The 24 existing ignored Vortex cases
and three non-Unix CLI cases remain excluded from local pass counts. Its separate
evidence binds 1,041 runtime source files and preserves failed intermediate checks;
the original public-workflow and Full43 source identities remain unchanged.
