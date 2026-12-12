<!-- SPDX-License-Identifier: Apache-2.0 -->

# What recent engine and systems work means for ShardLoom

**Review window** September 12 through December 12, 2026. This is supporting
research for [item 20](phased-execution-plan.md#current-execution) and its
[design review](native-execution-design-review-2026-12-11.md). The phase plan
owns scope. The proposals here are hypotheses, with no new runtime dependency,
additional execution route, performance claim or change to the release gates.

**The strongest opportunity is to stop rediscovering which rows, values and
owners matter.** A reader that has proved every row survives can hand the
operator that fact. A join can sometimes prove its output still has the same
row order. A sink can retain the producer's result. Each fact has a limited
scope. A row mask can invalidate a dictionary summary, a duplicate can
invalidate row identity, and a reused path can point at a new generation.

We reproduced a wrong minimum and a spurious division by zero in the
pinned Vortex reader. An unrelated damaged data page also broke an Iceberg
partition query. The review distinguishes the repairs from proposals
that need independent evidence. Dates on pull
requests denote merges unless a release is cited. For managed services,
the evidence concerns the public contract. Internal algorithms are unknown.

## Decisions in order of value

| Priority | Decision | Evidence that would change it |
| --- | --- | --- |
| Correct now | Scope dictionary facts and fallible expressions to live rows. | Keep regression tests across future Vortex pins. |
| Correct now | [Remove the arbitrary first column from table projections](#prove-that-a-read-can-be-omitted). | A damaged unrelated page must leave the result intact. Require a failure on that page when it supplies a hidden delete key. |
| Verify now | Check both the semantic tree and the selected physical operators on the same action. | A surface-specific provider choice for equivalent bindings is a regression even with matching rows. |
| First candidate | Carry all or empty selections without ordinal storage. | Drop if downstream work recreates the ordinals or results, error order or credit change. |
| Second candidate | [Keep a whole session-owned segment through the scan](#when-a-cache-hit-still-copies-the-data). | The repeated-filter fixture copies two cache hits. Require exact ownership, bounded capacity and final release. Keep the current copy when any proof is missing. |
| Third candidate | Forward probe columns under a proven identity mapping. | Reject any missing match, duplicate, reordered row or skipped validation. |
| Conditional | Reduce equal group runs and retire state when order permits. | Require an exact proof and a workload that would actually avoid materialization or state. |
| Defer | New scheduling, background clustering, incremental windows, multi-target transaction promises. | These require independent demand, durability and authority evidence. |

The candidates use existing operators. DataFrame, SQL, typed relations, the
embedded workflow and the CLI must observe the same decision for equivalent
inputs, grants and demands. File adapters can supply facts and apply selections.
A caller never selects an algorithm.

## A provider assumption that failed a local test

[Upstream Vortex 0.96.0](https://github.com/vortex-data/vortex/releases/tag/0.96.0)
shipped December 1 with corrections to [subset dictionary
facts](https://github.com/vortex-data/vortex/pull/12053) and [fallible
predicates](https://github.com/vortex-data/vortex/pull/12214). ShardLoom
pins [0.93.0](../../Cargo.toml) with existing local patches. The classic
reader matters here. A feature in a newer scan implementation does not
establish behavior on the pinned reader.

A file can truthfully record that its codes reference every dictionary
entry. Project the seven nonzero positions of `[0,7,7,7,7,7,7,7]`. Before
the change, the minimum of the returned codes was reported as zero. A
predicate containing `49 / value` also failed on the excluded zero. Both
failures were reproduced at the layout reader. This establishes a provider
defect without asserting that a particular public query selected that kernel.

The [local reader](../../vendor/vortex-layout/src/layouts/dict/reader.rs)
now requires the complete source range and full returned code count before
retaining that fact. It handles delayed masks, evaluates fallible expressions
on live codes and restores surviving positions in the original mask by rank.
The same reader must still fail when the zero is selected again. The four
`dict_selection_` tests exercise the projection, predicate, extrema and
NULLs. The last case selects physical rows 1, 2, 3, 6 and 7. Codes at 1 and 7
are null. Row 3 has a valid code pointing to a null. A filter for `IS NULL`
must retain all three and leave the masked null at row 4 out. Keep the
full-domain control. Clearing every dictionary optimization would also hide
the original defect in a subset-only test.

Two ideas from [Vortex 0.97.0, December 9](https://github.com/vortex-data/vortex/releases/tag/0.97.0)
belong behind the same admission decision. [Avoiding irrelevant zone
tables](https://github.com/vortex-data/vortex/pull/12522) requires the
requested statistics to be disjoint from those stored, while preserving
required metadata validation. [Sparse string dictionary
projection](https://github.com/vortex-data/vortex/pull/11339) concerns V2.
First check the [existing gather](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_gather.rs)
and [handoff](../../shardloom-vortex/src/local_primitives/dictionary_handoff.rs).
Use repeated sparse codes, unique codes, NULLs and changed dictionaries.
Count domain bytes copied, selected values decoded and peak retained capacity.
Prefer a certified native provider before adding another remapping operation.

## Verify the action that actually ran

On November 27 Polars merged a [correction to the streaming SQL
plan shown by EXPLAIN](https://github.com/pola-rs/polars/pull/31138).
A similar blind spot was possible here. The
[semantic view](../../shardloom-vortex/src/local_primitive_native_pipeline.rs)
unwraps file kernels on purpose. A kernel and a chain of ordinary operators
can therefore have matching semantic trees and identical answers.

The [opt-in observer](../../shardloom-vortex/src/local_primitive_native_plan_observation.rs)
records a second, bounded view of the same compiled nodes. A file kernel
replaces its covered subtree in this view. Fused stages retain their boundary.
Neither view resolves another source or executes another plan. Unsupported
or oversized shapes are omitted as a pair. Instrumented tests require both.
Use the actual invocation count, reads and certificate alongside both views.
A selected operator can still process zero rows.

[Cross-interface tests](../../python/tests/test_native_shared_provider_binding.py)
cover a hidden cast, a mixed daily report and an aliased count. The report's
logical left input is a filter over three Vortex fields. One file projection
executes that input. All five callers record seven operator invocations.
The aliased footer count uses one invocation and no payload arrays. The
[negative control](../../shardloom-vortex/src/local_primitive_relational_provider_normalization_tests.rs)
removes file kernels in a test reference. Its semantic tree and values match,
while its physical observation changes. A directory and an explicit manifest
of two files add a second control. Both bind as a count over two union inputs.
Each caller records a single physical footer count and zero delivered input
rows. For file aggregates the physical trace also shows whether exact
footer statistics suffice or the aggregate must read values.

## Carry selections to the next operator

**DuckDB and Polars.** DuckDB merged [implicit scan selections](https://github.com/duckdb/duckdb/pull/30164)
and [avoiding filter-only column compaction](https://github.com/duckdb/duckdb/pull/30162)
on December 11. Its [December 8 inner join change](https://github.com/duckdb/duckdb/pull/29962)
uses exact membership under uniqueness. [Polars 2.2.0](https://github.com/pola-rs/polars/releases/tag/py-2.2.0)
on November 24 includes [preserving probe columns on eligible joins](https://github.com/pola-rs/polars/pull/30807).
These changes address different proofs. A mask can prove identity. A unique
build side proves at most one match per probe row. An inner join can still
drop a probe row.

1. [LocalSelection](../../shardloom-vortex/src/local_primitive_relational_selection.rs)
   reserves ordinal capacity before distinguishing all, none and sparse
   Vortex masks. Represent the first two by their extent. Apply the same
   cancellation, projection, batch-size, ownership and validation rules in
   `for_each_batch`. A gather such as `[1,1,0]` over three rows is never an
   identity. Check 0, 65,536 and 65,537 rows, a single missing position,
   NULLs and arbitrary gathers. Require zero ordinal capacity and writes on
   proven all or empty input, and check whether the consumer re-creates them.

   Start with the [typed filter](../../shardloom-vortex/src/local_primitive_relational_transform.rs)
   that passes a recipe mask directly to `from_mask`. On a 64-bit target, the
   [capacity rule](../../shardloom-vortex/src/local_primitives/native_capacity.rs)
   requests 16 KiB of indices for 8,192 rows and 128 KiB for 65,536.
   The next row widens the index type from two to eight bytes, so a 65,537-row
   extent requests 524,296 bytes. These figures follow from type widths and
   requested capacity. They do not measure savings. The [file scan](../../shardloom-vortex/src/local_primitive_relational_scan.rs)
   already caps batches at 8,192 rows and bypasses empty Bloom selections.
   Use that case as a negative control and test the width transition directly
   on the selection owner.

   The [existing contiguous selection test](../../shardloom-vortex/src/local_primitive_relational_selection_tests.rs)
   starts with an explicit vector of positions. Slicing that consecutive
   range avoids a second index at the consumer. The first vector has
   already been allocated. The [serial test observer](../../shardloom-vortex/src/local_primitives/native_local_selection_observation.rs)
   counts compact owners separately from U16 take arrays. Use both
   counts on a full mask and an empty mask. Check the reservation directly
   on the [wide case](../../shardloom-vortex/src/local_primitive_relational_compact_index_tests.rs),
   since that observer cannot see a wide allocation.

   A second concrete case is [set alignment](../../shardloom-vortex/src/local_primitive_prepared_relational.rs).
   `cast_batch` constructs a [U64 index](../../shardloom-vortex/src/local_primitives/native_relational_batch.rs)
   containing `0..rows` and shares it across fields. At 8,192 rows the index
   payload alone is 64 KiB per batch. An identity range could express the
   same selection. The [strict float regression](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
   shows why simply forwarding the batch would be wrong. The existing
   alignment can reject infinity in a column a later count never returns.
   Preserve that first error, lossless coercion, independent ownership of
   copied fields and the credits of any retained buffers. Count index bytes
   separately from the cost of validating and owning the aligned values.
2. The [join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
   already has [completed-build uniqueness evidence](../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
   and an [exact integer directory](../../shardloom-vortex/src/local_primitives/native_relational_join_integer.rs).
   A first experiment could use membership alone for a single exactly typed
   key with no residual, unvalidated build field or output that needs a build
   ordinal. A positive Bloom hit never proves membership. To forward the probe
   array itself, additionally prove the complete output mapping is identity,
   including order. One duplicate and one missing match can hide a wrong
   mapping behind the right length. Count gathers, copied and pinned bytes
   and verify release after the last consumer.
3. DataFusion's [November 27 Parquet fix](https://github.com/apache/datafusion/pull/27738)
   keeps row selections with surviving groups during runtime pruning and
   reordering. A mask is relative to an extent. Test the
   [early filter](../../shardloom-vortex/src/universal_format_io/demanded/early_filter.rs)
   with disjoint selected ranges, a removed middle group and a second filter.
   Check original ordinals, actual requested ranges and exact surviving rows.
   A [scan-order hint](https://github.com/apache/datafusion/pull/27450)
   merged December 5 is separate from permission to stop. Keep the existing
   [prefix barrier](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs)
   through filters. Include a late invalid row that would lose a top-K contest.

## Prove that a read can be omitted

**Apache Iceberg.** The [November 3 Rust 0.11.0 release](https://github.com/apache/iceberg-rust/releases/tag/v0.11.0)
includes [metadata-only projections](https://github.com/apache/iceberg-rust/pull/3117).
The implementation merged August 31. This concerns a projection of metadata,
with separate semantics from a general count. The
[table mapper](../../shardloom-vortex/src/universal_format_io/demanded/table/mapping.rs)
used to request the first physical column even when the query needed only
partition values. A damaged page in that unrelated column broke the query.
The [repair and controls](native-execution-design-review-2026-12-11.md#when-a-table-needs-no-physical-field)
use the existing reader's empty projection for exact row positions. The
label query now reads zero payload bytes. Requiring the hidden equality
key restores the read and the failure on a damaged page. Physical overrides,
position deletes across row groups and limits still apply. Account separately
for metadata, fingerprints and conversion of the visible result.

Iceberg Rust also merged [empty-manifest pruning](https://github.com/apache/iceberg-rust/pull/3708)
on November 17 and [negative predicate pruning](https://github.com/apache/iceberg-rust/pull/3888)
on December 11. [Unknown manifest counts](https://iceberg.apache.org/spec/#manifest-lists)
cannot prove emptiness. Both added and existing counts must explicitly be
zero. A singleton partition is insufficient for `!=` if the actual file
overrides that constant, a float lacks a NaN guarantee or another consumer
needs unfiltered input. Preserve [snapshot validation](../../shardloom-vortex/src/universal_format_io/demanded/table/iceberg.rs)
and output alias checks. Neither change requires extending the admitted
table versions.

**Snowflake.** [Inverse functions became generally available December 10](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-10-alter-function-inverse-function-ga).
Snowflake can rewrite equality when an inverse is declared with `RELY`.
The narrow analogue in [native predicate admission](../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs)
is an injective integer widening cast with an exactly representable literal.
Prove NULL, type and failure equivalence before sending the original column
predicate to the reader. `abs(x) = 3` has two preimages. A checked offset
can overflow on an otherwise discarded row. Compare first errors, bytes and
regions for selective, broad and invalid controls, without adding UDF trust
or external evaluation.

## Ownership lessons outside query engines

Two systems reached the same problem from different directions.

- **Inference serving.** [vLLM's October 29 change](https://github.com/vllm-project/vllm/pull/59131)
  in [v0.34.0](https://github.com/vllm-project/vllm/releases/tag/v0.34.0)
  reuses a compressed key/value gather for consumers of the same source
  group. The [December 7 TileKV preprint](https://arxiv.org/abs/2612.12029)
  studies CPU reads and representation conversion even with cached data.
  The shared question is how many times an already resident value moves.
- **Storage I/O.** [AWS C S3 1.5.0, October 27](https://github.com/awslabs/aws-c-s3/releases/tag/v1.5.0)
  added [caller-managed receive buffers](https://github.com/awslabs/aws-c-s3/pull/693).
  [1.5.3, December 4](https://github.com/awslabs/aws-c-s3/releases/tag/v1.5.3)
  corrected a body-read loop that could continue after failure or cancellation.
  Buffer ownership, publication and the last outstanding operation must agree.

### When a cache hit still copies the data

The [five-row fixture](../../shardloom-vortex/tests/fixtures/local_primitive_struct_five.vortex)
has a Struct root. The [source reuse test](../../python/tests/test_native_source_segment_reuse_binding.py)
binds the following query once and collects twice in a 64 MiB session with
one worker. It verifies the sum of 90, the same generation and complete
release. A second plan in its own session changes `value < 5` to
`metric < 50`. On this file that selects the same rows without repeating
the filter-only field.

```sql
SELECT SUM(metric) AS total
FROM 'shardloom-vortex/tests/fixtures/local_primitive_struct_five.vortex'
WHERE value > 1 AND value < 5
```

Observed byte counts on December 12, for the selected file segments only.
The columns describe different events and must not be added as file traffic.

| Upper bound and call | Completed file reads in bytes | Prior session hits in bytes | Copied into session | Copied for this scan |
| --- | ---: | ---: | ---: | ---: |
| `value < 5`, first | 684 | 0 | 684 | 684 |
| `value < 5`, second | 0 | 240 | 0 | 240 |
| `metric < 50`, first | 1,128 | 0 | 1,128 | Inactive |
| `metric < 50`, second | 0 | 240 | 0 | Inactive |

Follow the second call. The [session store](../../shardloom-vortex/src/resident_source_segment_cache.rs)
serves completed entries from earlier operations. [DeferredFileSegments](../../shardloom-vortex/src/resident_execution_context.rs)
returns the retained buffer on a hit. The [prepared aggregate](../../shardloom-vortex/src/local_primitive_prepared_aggregate.rs)
admits [scan-local reuse](../../shardloom-vortex/src/resident_segment_reuse.rs)
for the repeated filter-only field. On a local miss it copies the returned
host buffer into its own credited allocation. Both requests on this call
hit the session. The scan copied both, saw zero local hits and released its
credit at completion. A separate chunked-root control did not admit the
scan cache. These are fixture observations. They establish a second copy
on this path, without estimating its frequency or speed impact elsewhere.

Start with a completed session hit. Prove the held generation, segment,
exact byte range, whole allocation, alignment and capacity. Let the scan
hold the same immutable buffer under its own admission limits while the
allocation keeps a single memory charge. Require zero scan copies on those
two hits and no increase in file reads. Preserve both retention limits and
the first-call publication rules. Keep the bounded copy or decline retention
when a slice could pin an unproved coalesced parent.

Cancel during publication, replace the file at the same path, retain a slice
through eviction and close the original session. Credit must follow the last
live owner. A failed operation must never expose speculative cache contents to
a later execution. Also exercise an [input producer](../../shardloom-vortex/src/local_primitive_relational_batch_input.rs)
that returns empty batches before delivering rows. Cancel during one empty
pull. Require no further pulls after observed cancellation and no premature
completion without cancellation. An in-flight noncooperative callback remains
a separate lifetime.

### How local a proof can be

**Graphics.** [Unreal Engine 5.9, December 10](https://www.unrealengine.com/news/unreal-engine-5-9-is-now-available)
separates simple and complex instances in visibility culling. The
[October 9 H2-Ray preprint](https://arxiv.org/abs/2610.13498) organizes
traversal by region and density. A CPU analogue would preserve useful regional
proofs even when one zone remains uncertain. Visibility heuristics and
geometric proximity cannot certify the absence of a query result.

The [existing join](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
can use [whole-file facts](../../shardloom-vortex/src/local_primitive_relational_source_facts.rs)
to discharge earlier float validation. Before trying regional admission,
establish whether the pinned provider can certify aligned coverage, exact
NaN counts and finite extrema at that granularity. An integer zone summary
is insufficient. Put a NaN on an earlier match rejected by a later join.
Preserve first error, duplicate multiplicity, source order and reduction order
across unknown and certified regions. Stop if obtaining metadata consumes the
work it would avoid. No accelerator or new scheduler is implied.

## State can shrink only when its lifetime is proved

**Polars** shipped [equal dictionary code reuse](https://github.com/pola-rs/polars/pull/30812)
and [group run reduction](https://github.com/pola-rs/polars/pull/30813) in
[2.2.0](https://github.com/pola-rs/polars/releases/tag/py-2.2.0).
The [compact aggregate](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_compact.rs)
already receives resolved group ordinals. Try a checked count increment per
run only if selected validity is preserved. Contiguous group IDs need not
mean contiguous original rows. Alternate groups, change the dictionary,
insert a late invalid code and cross a batch boundary. Count state updates
and scratch bytes. Preserve the existing reduction order for floating sums.

**Apache DataFusion** merged a connected series of changes to [emit complete
groups under pressure on October 23](https://github.com/apache/datafusion/pull/26576),
[release table capacity on October 28](https://github.com/apache/datafusion/pull/26726)
and [release scratch on October 30](https://github.com/apache/datafusion/pull/26782).
A separate [November 5 fix](https://github.com/apache/datafusion/pull/26994)
kept a shared join map charged while a filter still referenced it.
[ShardLoom's spill reducer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_spill.rs)
already closes groups after ordering. Earlier retirement requires global
clustering across the entire source, including composed inputs. Sorted batches
can still yield `A,B,A`. Test a group split across batches, late errors,
retained outputs and actual scratch capacity. For the
[existing shared filter](../../shardloom-vortex/src/local_primitives/native_relational_probe_filter.rs),
drop the originating join first and the remapped consumer last. The words
must remain charged once through the last drop.

**Databricks** announced serverless DataFrame caching in
[public preview October 23](https://docs.databricks.com/aws/en/release-notes/product/2026/october).
The [derived DataFrame contract](https://docs.databricks.com/aws/en/compute/serverless/dataframe-cache)
separates retaining a snapshot from reconstructing an equivalent query.
[Resident results](../../shardloom-vortex/src/resident_session.rs) already
have independent ownership. Retain two consumers, replace the file, then
bind the same statement afresh. The consumers should see old values without
rereading. A stale file operation must fail and a fresh one must see new
values. A matching query string is insufficient cache identity.

The same [October notes](https://docs.databricks.com/aws/en/release-notes/product/2026/october)
record October 14 general availability of transactions across managed
Delta Lake and Iceberg tables. [Catalog commits](https://docs.databricks.com/aws/en/tables/features/catalog-commits)
supply an authority for those tables. The
[local fanout](../../shardloom-vortex/src/local_primitive_output_fanout.rs)
stages together and commits individually. One producer does not ensure
all-or-nothing visibility. Preserve the first durable file on cancellation
between commits. Verify its contents independently and remove unpublished
stages. An atomic cross-target contract would need an explicit authority.

## What stays out of the execution path

[Snowflake's December 4 automatic clustering release](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-04-optima-clustering-key-selection-ga)
includes cost and post-change monitoring. Keep ShardLoom's
[existing layout and scheduling decision](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real)
until attributable repeated reads or constrained workers justify a change.
An idle worker waiting on a held sink is insufficient evidence. A proposed
layout change must account for preparation, writes and subsequent workload
changes. No background rewrite belongs in an ordinary read.

The three ranked candidates remain conceptual. The table and dictionary corrections,
[strict float validation](native-execution-design-review-2026-12-11.md#one-collection-one-prepared-action)
and observation checks have executable regressions. Use the established
correctness, resource and ownership gates first. A lower work counter can
justify a later experiment. Only a
separately authorized comparison on a matching clock can support a performance
claim. The [existing measurement plan](native-execution-design-review-2026-12-11.md#what-to-measure-after-the-design-works)
retains the original observations, including unsuccessful cases.
