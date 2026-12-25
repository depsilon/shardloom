<!-- SPDX-License-Identifier: Apache-2.0 -->

# Installed native ShardLoom in Foundry

Status: accepted October 25 maintainer addition, queued after
[everyday analytical completion](phased-execution-plan.md#everyday-analytical-completion)
and before [AI data workflows](native-ai-data-workflows-2026-10-24.md).
The [active queue](phased-execution-plan.md) places consolidated dependency
maintenance immediately after ingestion, ahead of connected programming, I/O
and rich-data work. This integration consumes those shared capabilities.

Attach these three working deliverables to [RFC 0036](../rfcs/0036-foundry-integration-pack-availability-surface.md),
CG-18/CG-20/CG-21/CG-23 and RFC 0024 packaging. Foundry remains an optional
integration package for the standalone engine; its implementation is explicitly
requested in this queue. The current implementation program remains RFC 0044.
No new phase or competitive-gate identifier is introduced, and CG-1 through
CG-23 retain their independent acceptance requirements.

This intake is source and documentation review. No ShardLoom package has been
installed or executed in the maintainer's Foundry enrollment by this review.
Actual environment compatibility, permissions, transactions and performance
remain unproved. The supplied handoff reviewed `b9b842ef`; naming #1604 has
since merged at `3239ade0`. Published v0.7.0 and later source/builds have separate
identities. Existing Mac Full43 observations do not predict Foundry performance.

## Host and execution contract

Primary transform route: Foundry hosts the job; ShardLoom is the compute engine.

Use declared Foundry input handles, an optional thin adapter, the installed
native Python package and ordinary `import shardloom` / `sl.context(...)`, then
declared Foundry output transactions. Foundry schedules the job, grants access,
supplies the input snapshot and owns platform publication. ShardLoom owns query
planning/execution, native memory, workers, spill, cancellation and result
lifetimes. No Spark, DataFusion, DuckDB, Polars or other engine executes
unsupported ShardLoom work. Foundry hosting is compatible with that rule.

The November 8 maintainer clarification makes installed native packages in
ordinary single-node Python transforms the primary Foundry integration. Keep
four routes explicit:

| Route | Intended role |
| --- | --- |
| Native package in a single-node transform | Primary path for ordinary SQL/DataFrame use, datasets, incremental workflows and managed Iceberg. |
| BYOC transform | Packaging alternative when native dependencies require a controlled container. |
| External native worker with Foundry API/SDK access | Separate orchestration option with explicit compute host, scoped credentials, data access/export and publication contracts. |
| Compute Module | Optional request-serving adapter when its job and replica model fits the workload; neither primary nor required. |

Share native execution, schema/source identity, resources, dataset adapters and
result publication across the applicable routes. None may require callers to
go through a Compute Module to import the package or run a transform. Certify
each selected route on its own evidence; a successful transform does not imply
serving or scale-to-zero support, and missing Compute Module support does not
block a certified transform workload. All routes remain unproved in a real
enrollment until their acceptance runs succeed.

The [portable serverless addition](native-serverless-execution-2026-11-08.md)
queues shared worker and durable-artifact foundations after item 19, with one
actual host selected from workload and environment evidence. It preserves the
three deliverables below and gives Compute Modules no preferred-host status.

The existing [starter](../../examples/foundry-lightweight-transform/README.md)
builds a local CLI, imports from a checkout and writes simulated local outputs.
Its `foundry_compute_invoked=false` and other false invocation fields describe
that local proof. Preserve its historical evidence while separating real host
invocation from external query-engine execution in the new adapter's reports.
The [readiness ladder](../foundry/integration-pack-readiness.md) does not become
live-platform certification through a documentation change.

Palantir documents single-node `@transform.using(...)`, `.with_resources(...)`
and explicit input/output declarations. Pin and verify the actual transform
library APIs in the target enrollment before implementing the adapter.
[Transform documentation](https://www.palantir.com/docs/foundry/transforms-python/transforms).

## Three working deliverables

| Deliverable | Required working result |
| --- | --- |
| Native package and real Foundry proof | Install a pinned native package in the actual build and execution environments; read a declared fixture, compute with ShardLoom, commit output and independently read it back. |
| Scalable dataset adapter | Read multiple physical files as one logical relation; deliver native batch/file output with schema, explicit resources, spill, cancellation and failure-safe publication, without collecting the whole result. |
| Incremental and managed-table integration | Preserve explicit read/write modes, previous state, retries and upstream replacement; connect Foundry-managed Iceberg through the same engine interface and prove the admitted snapshot/append workflows. |

### Native package and environment proof

The [local Conda recipes](../../packaging/conda/README.md) track the Cargo
workspace version. The platform-specific `shardloom-native` package ships
the extension, the bundled release CLI and the optional transform adapter.
The [installed check](../../packaging/conda/shardloom-native/run_test.py)
runs in the recipe test prefix and each CI wheel environment. A grouped join
combines two Parquet parts and an Arrow lookup. The check verifies the
complete result before and after a declined handoff, including scratch
cleanup. The [wheel jobs](../../scripts/ci_native_package.py) require both
binary hashes and a matching interpreter and platform. Their local fixtures
do not establish enrollment compatibility or a managed commit. The separate
`shardloom-python` client can call a standalone CLI. It cannot supply
in-process native execution.

Use a supported wheel or the native package in the target environment.
Check the actual CPU, Python, libc, native dependencies and PyArrow on
both build and execution hosts. Verify Arrow interchange directly and
keep package provenance tied to the exact binaries. Changing a wheel tag
cannot alter the runtime's library requirements.

Use an approved private artifact to establish integration without requiring a
public conda-forge feedstock. Foundry supports backing repositories and pinned
library versions. Package publication and deployment retain their existing
authorization and provenance requirements; this queue entry publishes nothing.
[Library workflow](https://www.palantir.com/docs/foundry/transforms-python/use-python-libraries),
[Artifact repositories](https://www.palantir.com/docs/foundry/code-repositories/artifact-repositories-overview).

BYOC is an alternative when native environment requirements justify it, with
its own installed-package and execution proof. Current documentation says
Preview is unavailable for BYOC; recheck that limitation in the target version.
[BYOC documentation](https://www.palantir.com/docs/foundry/transforms-python/bring-container).

### Dataset and output adapter

Start with a small declared Arrow fixture using `LightweightInput.arrow()`,
`context.from_arrow_table(...)`, native computation and one complete output
write. `.arrow()` materializes the full dataset view, so this proves the
installation and transaction bridge only. For larger data, connect
transaction-scoped local staging first, then admitted batch/file or range access.
Foundry exposes `.path()`, `.filesystem()`, dataset/branch identity and input
transaction bounds. [Input API](https://www.palantir.com/docs/foundry/api-reference/transforms-python-library/api-lightweightinput).

Treat all physical input files as one logical relation: per-file aggregation
followed by concatenation is not a global aggregation. Bind prepared data and
reusable source work to dataset, branch, transaction/read mode, schema and
preparation settings. Avoid repeated downloads within a build while preserving
generation and authorization checks. Verify seek/range behavior, retained
owners, cancellation and cleanup before presenting a Python file object as a
native random-access source. Reuse the ingestion and universal-I/O contracts.

For ordinary tabular outputs, stream native Parquet parts or deliver bounded
Arrow results through the declared output. Execute once, preserve complete
schema and finalize the transaction deliberately. The documented
`path_for_write_table`, file-upload/schema-finalization APIs and
`path_for_object_store_write_table` are integration seams. The latter is a
transaction-mapped local S3 proxy, not a private physical cloud bucket.
Repeated `write_table(batch)` calls are not an established append contract.
[Output API](https://www.palantir.com/docs/foundry/api-reference/transforms-python-library/api-lightweightoutput).

Propagate read, compute, schema, write and finalization failures as failed
transforms. Prove that a deliberately failed write cannot report success or
replace a valid output with an incomplete/empty snapshot. Vortex output may be
governed custom data for a ShardLoom-aware downstream reader; storing a Vortex
file does not establish general Foundry tabular support.

### Managed Iceberg and incrementality

Palantir documents `TableInput`/`TableOutput`, `IcebergInput`/`IcebergOutput`,
`.arrow()` and `.write_table(...)` for single-node transforms. Foundry resolves
Iceberg reads/writes around the chosen compute library. Use that bridge to
prove managed-Iceberg integration without making a standalone Iceberg scanner
a prerequisite. This is a proposed ShardLoom integration with documented
platform interfaces, not a tested deployment.
[Iceberg transform API](https://www.palantir.com/docs/foundry/iceberg/python-transform-basics).

Distinguish Foundry datasets, Foundry-managed Iceberg, external virtual tables
and source-system pushdown. Verify each actual resource's authorized adapter;
managed-Iceberg support does not establish support for every Snowflake-backed
handle. External pushdown remains explicit external computation. A future
direct Iceberg client must honor snapshot and delete semantics rather than
glob Parquet files in storage.

Implement complete snapshot execution first, append-style workflows next, then
stateful updates/deletes and retries under separately proved capabilities.
Preserve `added`, `current` and `previous` read modes; an incremental aggregate
cannot replace its complete result using only newly added rows. Finite batch
streaming does not establish durable incrementality. Current Palantir
documentation lists single-node snapshot and append-only support, with
changelog incremental support absent; do not promise that unavailable boundary.
[Iceberg capability matrix](https://www.palantir.com/docs/foundry/iceberg/data-pipelines),
[Incremental Iceberg transforms](https://www.palantir.com/docs/foundry/iceberg/incremental-transforms).

## Resource, fidelity and governance acceptance

### Logical incremental maintenance within the stateful deliverable

The October 25 compact-structure addition extends the third deliverable with
explicit logical changes plus retained native operator state. Begin with a
limited append/update contract and maintainable counts/sums or a proved join
family, after snapshot and append transport work. The engine owns the shared
implementation under RFCs 0029/0034 and CG-17/CG-22; Foundry supplies an optional
platform integration and actual source-change semantics.

[DBSP](https://www.vldb.org/pvldb/vol16/p1601-budiu.pdf) formalizes incremental
database computation using streams and differences; [F-IVM](https://arxiv.org/abs/2303.08583)
combines maintained views and factorization. The proposed ShardLoom transfer
is exact update propagation through existing native state, not adoption of
either runtime and not a warm-data benchmark.

Require trustworthy change identity/ranges, source snapshots, schema/operator
compatibility, durable state ownership, checkpoint/recovery and publication of
state and output at one defined consistent point. Cover duplicate delivery,
retry/crash, gaps and reordered changes, upstream replacement, changed dimensions,
join fanout, deletions/retractions and recovery before claiming each capability.
A changed file is not a row changelog; unchanged bytes alone do not establish
unchanged logical meaning. Preserve platform restrictions: the snapshot/append
Iceberg boundary above does not become a changelog interface by this addition.

Counts and exact admitted sums may have direct delta rules. Removing a current
minimum/maximum needs additional retained information or explicit native
recomputation; floating order and decimal precision prohibit unconstrained
subtraction or reassociation. Compare each accepted update sequence against a
complete independent recomputation, including pressure/spill, state cleanup
and failed publication. Measure initial state creation, actual updates, recovery
and required outputs separately in the evidence; a changed-row ratio is not a
speed forecast.

The [rejected whole-file refresh adapter](native-changed-source-reuse-2026-10-20.md)
remains rejected under its original gates. It reused prepared source regions
while producing a complete new artifact; it did not implement logical incremental
query maintenance. This larger stateful capability is separate from first-ingest
optimization, finite batch streaming and independent Full43 queries.
### Host, resource and publication checks


- Map the job's declared allocation into ShardLoom memory and parallelism. Leave
  measured room for Python, input/output exchange and unaccounted codec owners.
  Do not derive the worker grant from physical-host capacity or claim engine
  credits are a whole-container memory ceiling. Keep spill in job-owned scratch
  with permission, quota, cancellation and cleanup; no arbitrary row ceiling.
- Test large integers, decimals, timestamps/timezones, binary, lists/structs,
  nulls, empty datasets and field order against real platform schemas. Fix
  unsupported combinations in shared type/adapter machinery; never stringify
  values silently. Keep media references/payload access separate from OCR or
  model execution.
- Preserve declared input/output authorization. Test denied access, branch
  isolation, source replacement, failed publication and retained-data isolation.
  Do not substitute hidden broad-credential reads. Redact credentials and
  respect markings, evidence visibility and export policies.
- Accept a realistic join/aggregation spanning multiple files, complete
  independent output readback and a deliberately failed publication. Record
  installed package identity, native execution/no-fallback evidence, snapshots,
  actual resource limits, output mode and cleanup. A tiny filter is the first
  deployment check, not final scalable-adapter acceptance.
- Freeze Foundry snapshots, resources, result semantics and output requirements
  for performance comparisons. Report routine engine time only; retain I/O,
  conversion and full-job clocks in diagnostics. The Mac Full43 remains a
  separate regression observation, not a Foundry performance prediction.

## Local integration and recovery

The [transform adapter](../../python/src/shardloom/foundry.py) uses one native
session through publication. The transform entry points require
`transport="native"` so a resident owner can check the same file declarations
across host calls. This requirement is specific to the transform adapter.
The platform resolves managed Iceberg snapshots and deletes. A file-only
managed handle must explicitly supply a resolved view. Raw table storage
roots and caller-provided manifests cannot stand in for the declared view.

Explicit RID, branch, transaction and snapshot pins require matching evidence
from the handle. A host can supply an unpinned view. A previous snapshot pin
requires the adapter's `previous_snapshot_id` attribute. For a typed empty
previous Arrow view the adapter passes the schema when the method accepts it.
Aliases can share one acquisition and memory charge within a job when the
handle, identity, view and declaration match. File hints retain their exact
text and field order. Arrow declarations use the same typed schema as the
native reader. A change to a caller's schema mapping cannot change a declared
view. Sharing an added view requires both ends of the interval. A managed
file handle must keep attesting that it supplies the resolved view through
publication.

Intact local directories retain their native membership checks. For selected
or nested sets, the adapter writes only an exact private file list and the
native readers open the original parts. The adapter also records a digest
of the selected names. It repeats the same local selection before handoff
and commit to catch new parts outside the original list. Unrelated file
types outside an explicit selection do not enter this digest. Filesystem
handles without a local path stage the selected bytes once per acquired
view. The native declaration
checks each file input in the resulting SQL or DataFrame plan against the
job's authorized roots, formats and schema hints before execution. File
generations and host identities are checked again before delivery and commit.
This covers files used by the returned plan. The platform still controls
permissions for arbitrary Python code in a transform.

The native plan retains its immutable declaration and input owners across
changes to spill policy. Each change starts with fresh preparation and
resource checks. Inspecting a plan leaves the active action untouched.

Parquet and governed Vortex file delivery use the shared writer, including
its validated row count, schema and source generation. The path property on
`LightweightOutput` receives one completed Parquet directory through
`write_table`. A table-only handle receives one Arrow table. A handoff
does not certify a host commit. A scope that supplies `commit()` must acknowledge
publication. The adapter checks the native file again after host callbacks
and before handoff. A Parquet staging path must retain the installed file
until explicit commit. A fresh replacement directory must also contain
only that part. On failure the adapter removes its own unchanged staging
file and preserves host edits. The host owns transaction rollback,
including rollback of filesystem uploads.

The transform entry points cap engine memory and worker count at the declared
job allocation. For Arrow handles, they charge the referenced buffers of each
acquired view and each export to the reserved headroom. Repeated aliases of
the same pinned view are charged once. The adapter checks the native output
buffer size when reported and the delivered table before it calls the host.
This limits admitted exchange bytes. The host allocates its `arrow()` view
before inspection, and process memory also includes Python and codec costs.
Large datasets should use the file path. Callers of the lower-level bind and
publish helpers own the surrounding job budget.

A `spill_dir` supplies private job scratch. Opt into native spill with explicit
`spill_quota_bytes` and `spill_buffer_bytes` on `map_foundry_resources`.
The existing native policy requires at least 32 KiB of disk quota and a 1 MiB
buffer within the engine allocation. Jobs check the applied policy and
cleanup for each sequential action before handing any output to the host.
The resource report counts those actions, total runs and peak spill bytes.
Local cancellation from a producer callback closes the producer, clears its
scratch and preserves the previous published contents. This does not verify
that a managed platform signals cancellation before its process deadline.
The quota covers spill files. Input staging, output and durable state still
need separate capacity in the host allocation.

The [incremental tests](../../python/tests/test_foundry_native_adapter.py)
exercise a narrower local contract. The host identifies an exact transaction
range and supplies a complete current view and, optionally, a trusted change
view. Inserts and deletes are declared row operations. A changed file or an
Iceberg append cannot establish which rows were deleted. The adapter supports
exact grouped counts and integer sums within the inclusive ±2^53 result bound.
Native relations merge signed counts, non-null counts and exact decimal sums
with the previous Vortex state. Complete snapshots remain authoritative when
the operator or selected types change. Invalid transitions fail before handoff.

Use a dedicated private directory on a local filesystem that supports hard
links and atomic replacement. The v2 checkpoint stores typed Vortex groups
separately from a checksummed manifest of at most 1 MiB. The writer hands
the complete replacement to the host for staging and checks the bound
state before computing its checksum. It then installs the pending manifest
without replacing another delivery. After the directory sync it checks the
inputs, staged output and both manifest slots before calling the host's
commit method. After acknowledgement it checks the Vortex generation and
both manifest slots before confirmation.

When an attempt fails, cleanup can withdraw the staged part, draft manifest
and unconfirmed groups only while their files and directories still match
the writer's records. A confirmed replacement retires the old Vortex file
under the same rule. Moved directories, changed files and unrelated entries
stay in place. Inspect those entries separately before removing them.
The writer lock serializes cooperating writers in this private directory.

If confirmation is interrupted, retry the same delivery against the same
replayable replacement target. A second handoff of that complete snapshot
can occur. The delta is applied only once. A different transaction, missing
parent or damaged payload cannot consume the pending state. A v1 checkpoint
requires a fresh complete snapshot at a new path. This protocol does not
provide a distributed atomic commit, standalone Iceberg CDC or permission
to replace an append-only platform output. See the
[managed incremental restrictions](https://www.palantir.com/docs/foundry/iceberg/incremental-transforms).

## Later boundaries and completion rule

Review Palantir's `foundry-platform-python` for external platform orchestration
when needed. Ordinary transforms should use their supplied authorized handles.
External production clients need scoped application authentication; do not
introduce service credentials into the first transform just to use an SDK.

Compute Modules and `python-compute-module` are optional later request-serving
work. Verify their current API maturity and payload protocol before adoption;
JSON item streaming is not Arrow batch transport, replica state is not durable
query state, and several replicas do not distribute one ShardLoom query.
A bounded externally scheduled worker may precede a complete ShardLoom REST
service, with its own job-protocol, security, package and native-execution
proof. Full REST serving retains its separate CG-23 acceptance. Foundry's
S3-compatible API is a later storage boundary and must preserve the platform's
branching/transaction contract. These options do not block the three batch
deliverables or authorize extra engines.

Replace the simulated starter with installed-package, transaction-backed
examples as these deliverables land, keeping local fixtures clearly labeled.
Update existing packaging and Foundry readiness records with actual evidence.
If enrollment access or a required platform capability is unavailable, retain
the concrete artifact and exact remaining live-proof gap; do not relabel local
simulation as successful Foundry integration.
