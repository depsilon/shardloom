<!-- SPDX-License-Identifier: Apache-2.0 -->

# What recent engine and systems work means for ShardLoom

**Review window** September 12 through December 12, 2026. This is supporting
research for [item 20](phased-execution-plan.md#current-execution) and its
[design review](native-execution-design-review-2026-12-11.md). The phase plan
owns scope. The operator changes below have local correctness and ownership
checks. They add no runtime dependency, execution route, performance claim or
change to the release gates.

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

| Decision | What changed | Boundary to check |
| --- | --- | --- |
| Correctness | Scope dictionary facts and fallible expressions to live rows. [Remove the arbitrary first column from table projections](#prove-that-a-read-can-be-omitted). | An unrelated damaged page must leave the result intact. A hidden delete key on that page still needs the read. |
| Shared planning | Compare the semantic tree and the selected physical operators on the same action. | Check equivalent bindings even when the rows already agree. |
| Selections | [Carry empty, full and contiguous selections to the consumer](#carry-selections-to-the-next-operator). | Require zero ordinal capacity for all three. Equal length alone cannot establish identity. |
| Cache ownership | [Share a complete session segment with the scan](#when-a-cache-hit-still-copies-the-data). | The second call shares 240 bytes. Preserve both limits, one physical charge and last-owner release. |
| Probe ownership | Reuse exact membership after a unique build and forward a proven whole integer column. | A missing row, duplicate, hidden build value, excessive capacity or unproved mapping must block the affected shortcut. |
| Predicates and dictionaries | Admit strict integer widening at binding. Remap repeated sparse text selections in first-reference order. | Keep fallible casts, unselected invalid values and dictionary changes observable at their original boundaries. |
| Snapshot metadata | Skip a manifest body with two proved zero live file counts. Carry table visibility by mask and resolve constant predicates by logical field. | Preserve unknown counts, generation, size, destination exclusions, physical overrides, delete keys and shared readers. |
| Aggregation | [Combine adjacent resolved count contributions](#state-can-shrink-only-when-its-lifetime-is-proved). | Preserve multiplicity, NULLs, overflow prefixes and floating order. Only a global ordering proof permits early group retirement. |
| Deferred | New scheduling, background clustering, regional join proofs, incremental windows and atomic publication across targets. | These require independent demand, coverage or commit authority. |

These changes use existing operators. DataFrame, SQL, typed relations, the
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
The [existing gather](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_gather.rs)
now uses the [handoff's sparse-domain rule](../../shardloom-vortex/src/local_primitives/dictionary_handoff.rs).
For host codes in a domain larger than four times the selected row count,
it sorts selected codes for lookup only. The first reference fixes the output
ordinal. The Vortex take and the independently credited copy still own
selection, validation and output. Without a repeat the sparse remap declines.

In the [65,536-value fixture](../../shardloom-vortex/src/local_primitives/native_relational_dictionary_gather_tests.rs),
seven selected positions reference three values. The earlier gather expanded
them to row values. The new one keeps the dictionary and code width with
168 bytes of mapping capacity on the 64-bit test host, under a 64 KiB
remaining grant. That figure excludes input, output and other workspace.
The checks change dictionaries across calls and cover duplicate codes,
NULL codes and values, invalid positions, selected and unselected invalid
UTF-8, low capacity, cancellation and a retained child after source release.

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
   passes a Vortex mask's full, empty or single-run extent through
   `for_each_batch`. A run produces native slices. An empty selection never
   calls the consumer. The [typed filter](../../shardloom-vortex/src/local_primitive_relational_transform.rs),
   [file scan](../../shardloom-vortex/src/local_primitive_relational_scan.rs)
   and [ranked payload](../../shardloom-vortex/src/local_primitive_relational_ranked.rs)
   use the same owner. A gap requires ordinals. Their width depends on the
   original source extent. An explicit gather like `[1,1,0]` can still repeat
   and reorder rows.

   [Boundary tests](../../shardloom-vortex/src/local_primitive_relational_compact_index_tests.rs)
   cover zero rows, 8,192, 65,536 and 65,537. On a 64-bit target the previous
   reservation requested 16 KiB, 128 KiB and 524,296 bytes for the three
   nonempty domains. The single-run controls fit with 1 KiB available.
   The [20,003-row ranked query](../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_tests.rs)
   returned one winner and reserved 16 KiB of local selection storage.
   The same result now requires zero bytes for that index. Ranking keys,
   original positions and the retained result still need storage.

   The same selection now reaches [lazy expressions](../../shardloom-vortex/src/local_primitives/native_relational_expression_selection.rs).
   A filter and a `CASE WHEN` condition consume the same true rows. An
   already materialized [Boolean column](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs)
   supplies its packed bits directly when every row is valid. Otherwise
   validity masks the true bits at their original offset. A NULL condition
   belongs to the false arm. Only live rows enter either arm,
   and evaluation keeps the true arm first even when the false rows come
   first in the output. Adjacent arms can be joined in source order.
   Gaps need an explicit restoration map.

   The same selection controls [subquery guards](../../shardloom-vortex/src/local_primitives/native_relational_subquery_ready.rs).
   An unguarded batch needs no row list. Resident and spilled predicates
   share the loop that visits selected rows and publishes three-valued
   results. Correlated requests only bind parameters for those rows.

   `COALESCE` carries original source coordinates across missing values.
   A wholly missing operand can be released. A complete answer from one
   operand or a sequence of adjacent prefixes needs no restore map. A
   later gap keeps earlier positions intact and introduces one machine
   word per destination row, including any final NULLs. The [selection tests](../../shardloom-vortex/src/local_primitives/native_relational_expression_selection_tests.rs)
   check nullable and nested inputs, sparse masks across the U16 boundary,
   fallible casts, cancellation and a constrained output grant. The
   [public query](../../python/tests/native_lazy_expression_cases.py)
   checks complete results and field demand through five interfaces on
   Vortex, Parquet and Arrow IPC. It puts invalid text exclusively in
   unselected casts and includes an unused wide field.

   Aggregate `FILTER` uses the same [Boolean selection](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_filter.rs).
   Every group keeps the identity assigned before filtering. A filtered
   measure borrows that mapping through the selection. An empty measure
   can therefore leave an existing group visible. Its count is zero and
   its missing aggregate values stay NULL. The [spill records](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_records.rs)
   keep the source ordinal, including when the value is absent in the
   middle of a selected interval. A collection skips missing strings
   before taking its ordering keys. A list retains its NULL elements.

   [Group and window queries](../../python/tests/native_aggregate_filter_cases.py)
   use the same input with two independent filters, tied and nullable
   order keys, a group with no qualifying rows and an empty scalar
   input. Each public surface checks values and types on Vortex,
   Arrow IPC and Parquet against an independent reference. The group
   reads six of eight columns. A frame also needs the row ID.

   In [set alignment](../../shardloom-vortex/src/local_primitive_prepared_relational.rs),
   `cast_batch` formerly built a U64 identity index before copying or casting
   any fields. At 8,192 rows the index payload alone was 64 KiB. The
   [output-only memory grant](../../shardloom-vortex/src/local_primitive_relational_selection_tests.rs)
   failed on that allocation. It now succeeds with a complete extent in the
   [payload reader](../../shardloom-vortex/src/local_primitives/native_payload_rows.rs).
   Nested parent masks still restrict child validity. Casts, independent
   payload ownership and [strict validation of hidden fields](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
   still apply.

   [Membership and grouped keys](../../shardloom-vortex/src/local_primitives/native_relational_set.rs)
   carry first occurrences in source order. During probing, a new key
   refers to the pending row in the input. After publication it refers
   to the same ordinal in the retained table. A duplicate can therefore
   match either an earlier batch or the current batch without retaining
   its payload twice.

   The [index](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
   admits a new position before publishing its bucket. The selection
   reserves for the source extent before optional caches. It allocates
   positions only on a gap. Each output chunk can independently prove
   that its rows form a single interval. The same rule applies to grouped
   DISTINCT values. Their output group IDs stay 64-bit.

   [Selection checks](../../shardloom-vortex/src/local_primitives/native_relational_set_selection_tests.rs)
   exercise duplicate runs, gaps at chunk boundaries, null measures,
   memory denial and both sides of the 65,536-row width boundary.

2. The [join](../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
   uses the existing [completed-build uniqueness proof](../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
   and [exact integer directory](../../shardloom-vortex/src/local_primitives/native_relational_join_integer.rs).
   An inner join with no residual or build-side field, including validation
   fields, needs only exact membership. A Bloom hit cannot authorize a match.
   The join stores an initial sequence of probe positions implicitly and
   expands it on a gap. It never records build ordinals in this case.

   [Serial and sealed join controls](../../shardloom-vortex/src/local_primitives/native_relational_join_identity_tests.rs)
   verify the output order, addresses, credits and release. Only a complete
   ordered mapping may forward a same-type native integer buffer with
   no NULLs and no separate validity storage. The buffer must belong to the active
   pool and retain no more capacity than an independent copy. A 12-byte
   column with 64 KiB alignment originally violated that last condition.
   It is now copied. Partial batches, unknown owners, attached delivery
   credits and slices also retain the independent copy. Cancellation on the
   first three rows of eight records three probes. A duplicate and a miss
   can preserve output length while invalidating identity.

3. DataFusion's [November 27 Parquet fix](https://github.com/apache/datafusion/pull/27738)
   keeps row selections with surviving groups during runtime pruning and
   reordering. The [early filter](../../shardloom-vortex/src/universal_format_io/demanded/early_filter.rs)
   retains original row ranges across pruned groups. In the
   [three-group Parquet test](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests.rs),
   each group has 8,195 rows. Eleven rows survive, including positions
   8,191 through 8,193 across a batch boundary. Only four data ranges
   are requested, the key and payload chunks from the first and last groups.
   The test compares each value, original position and file byte range.
   A [scan-order hint](https://github.com/apache/datafusion/pull/27450)
   merged December 5 is separate from permission to stop. Keep the existing
   [prefix barrier](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs)
   through filters. Include a late invalid row that would lose a top-K contest.

### Vortex-first provider check for the operator work

Use the pinned Vortex 0.93 providers inside the existing native execution
boundary (`use_vortex_native_provider`). `Mask::bit_buffer` already
distinguishes all, none and explicit bits. Carry its `AllOr` result inside
`LocalSelection`. Use native slices for one contiguous run and keep ordered
`take` for noncontiguous gathers. A full set input needs only the existing
cast, validation and owned output copy. Preserve the distinction between
known identity and an arbitrary selection of equal length.

For segment retention, `ByteBuffer` can share immutable bytes. Its logical
length cannot prove allocation capacity. Keep that proof with the session
entry that created the allocation. For joins, the provider cannot establish
relational uniqueness, membership or the order of output pairs. The existing
join owns those checks. Keep explicit residual evaluation and validation of
discarded fields. Reuse requires a proof about both rows and buffer lifetime.

The upstream host view exposes pointer, length and alignment. None establish
the original allocation or memory pool. An array owner can survive a rewrite
that replaces the values buffer. Bind the proof to the immutable buffer
itself in the [existing local provider patch](../../vendor/vortex-buffer/README.shardloom.md).
An outer metadata or delivery credit must obscure this proof. In particular
an input with a per-batch release obligation cannot escape into a later batch.

Use the existing execution certificates and memory, file and operator
observations. Check ordinal allocations, copies, retained bytes and final
release alongside complete results and errors. These changes must preserve
`fallback_attempted=false` and `external_engine_invoked=false`. They add
no decoding boundary or external execution provider. CG-5 and CG-6 still
require separate evidence.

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
cannot prove emptiness. ShardLoom's [snapshot reader](../../shardloom-vortex/src/universal_format_io/demanded/table/iceberg.rs)
checks the Avro writer schema before using file counts. Fields 504 and 505
must have the expected names and integer types and both values must be zero.
Absent, NULL or unproved counts keep the read. A negative count or conflicting
live row count is an error. With a proof the reader still captures the file
identity, validates its declared length and keeps it for replacement and
output alias checks. It skips the body, including Avro decoding.

[The controls](../../shardloom-vortex/src/universal_format_io/demanded/table_iceberg_manifest_tests.rs)
use a damaged body for the zero case, mix live and empty manifests and vary
field IDs, types, counts and file identities. Only metadata and manifest
lists are read for the proved-empty snapshot. Table versions and delete
semantics stay unchanged.

A negative comparison can exclude a group only with a proof for the actual
logical value. The [table mapper](native-execution-design-review-2026-12-11.md#table-visibility-and-predicate-evidence)
supplies constants to the ordinary region proof. The Iceberg fixture
retains a renamed physical override. The Delta fixture honors a declared
partition despite conflicting stored data. A floating projection, a
nullable input requiring validation, a snapshot with deletes, or a shared
unfiltered consumer keeps the read. File-relative offsets come from the
admitted inventory. A Vortex mask tracks visible rows with no identity
index, including on a projection that reads no data pages.

**Snowflake.** [Inverse functions became generally available December 10](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-10-alter-function-inverse-function-ga).
Snowflake can rewrite equality when an inverse is declared with `RELY`.
The narrow analogue in [native predicate admission](../../shardloom-vortex/src/local_primitive_relational_provider_plan.rs)
is an injective integer widening cast with an exactly representable literal.
The pinned provider's `Scalar::cast` uses checked integer conversions.
The [shared comparison binder](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs)
checks compatibility first. A strict widening of a direct integer column
can shed its cast when the target represents the entire source, nullability
is unchanged and the non-null literal fits the original domain. Reversed
operands use the existing comparison reversal. Narrowing, tolerant casts,
floating values, arithmetic and out-of-range literals keep their evaluation.

[Encoded controls](../../shardloom-vortex/src/local_primitive_relational_source_facts_native_tests.rs)
check both orientations, all six comparisons, aliases, NULLs, original values
and actual reads against the direct column. A no-match I8 fixture now reads
zero value bytes. A fallible conversion on a losing row still fails. Neither
the source provider nor any user surface has its own inversion rule.

A [five-interface test](../../python/tests/test_native_shared_provider_binding.py)
combines nullable I16 values, a reversed SQL comparison, dictionary text
and a stable ordered prefix across eight Parquet groups. With the #1733
binaries the DataFrame call recorded four operator invocations in each
of the six cases. With the new
binder the three nonempty in-domain cases record three and the zero
prefix records two. Both out-of-domain controls still record four. The
test compares full rows against a Python stable sort and checks the bound
and physical plans when observation is enabled. These counts describe
the fixture, with no timing inference.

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

Original December 12 observations before the sharing change, for selected file segments only.
The columns describe different events and must not be added as file traffic.

| Upper bound and call | Completed file reads in bytes | Prior session hits in bytes | Copied into session | Copied for this scan |
| --- | ---: | ---: | ---: | ---: |
| `value < 5`, first | 684 | 0 | 684 | 684 |
| `value < 5`, second | 0 | 240 | 0 | 240 |
| `metric < 50`, first | 1,128 | 0 | 1,128 | Inactive |
| `metric < 50`, second | 0 | 240 | 0 | Inactive |

On the original repeated-filter call, two session hits supplied both
requests. The scan copied both into its own cache, saw zero scan-local
hits and released its credits. A chunked-root control did not admit the
scan cache. These are fixture observations. They establish a second copy
without estimating its frequency or speed impact elsewhere.

After the change the second repeated-filter call still returns 90. The two
hits supply 240 bytes with **zero new file bytes, 240 shared bytes and zero
scan copies**. The CLI and Python checks retain both counters. The
[session store](../../shardloom-vortex/src/resident_source_segment_cache.rs)
returns its own clone only for a completed prior entry accessed by this
operation on the held source, with the same segment, pool, pointer, length,
alignment and capacity. [Scan retention](../../shardloom-vortex/src/resident_segment_reuse.rs)
keeps a separate admission limit. The payload carries one physical charge
through the final alias. Unproved slices still need a bounded copy or
decline. The first call has the same publication rule.

[Cache controls](../../shardloom-vortex/src/resident_source_segment_cache_tests.rs)
cover contention, independent limits, eviction, cancellation before
publication and a slice outliving the source cache. A failed operation
cannot publish speculative entries. The [input producer test](../../shardloom-vortex/src/local_primitive_relational_batch_input_tests.rs)
stops immediately after a cancelled empty pull and starts the next call at
the first row. An empty batch alone never signals end of input.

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
The [aggregate input](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs)
uses runs of already resolved group ordinals. It sums valid contributions,
including repeated or noncontiguous source positions from a join, and
updates each contributing run once. Scalar, ordinary, compact and typed
states share these rules. Integer and floating SUM and AVG also share
ordered visits for direct and matched inputs. Only COUNT combines updates.

[Run tests](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_partial_tests.rs)
reverse dictionary codes between batches. Over nine rows, five runs produce
five writes for `COUNT(*)`. Six valid values produce four writes for
`COUNT(column)`. The original star case wrote nine times. Ordinal traversal
requires no new scratch. An invalid final code still fails before reduction.
The overflow comparison initially caught a lost prefix. The corrected
grouped update preserves every contribution before overflow, and a scalar
mask update remains atomic. [Numeric controls](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_numeric_tests.rs)
compare exact state, failure position and ordering against per-row updates.

**Apache DataFusion** merged a connected series of changes to [emit complete
groups under pressure on October 23](https://github.com/apache/datafusion/pull/26576),
[release table capacity on October 28](https://github.com/apache/datafusion/pull/26726)
and [release scratch on October 30](https://github.com/apache/datafusion/pull/26782).
A separate [November 5 fix](https://github.com/apache/datafusion/pull/26994)
kept a shared join map charged while a filter still referenced it.
[ShardLoom's spill reducer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_spill.rs)
already closes groups after ordering. Earlier retirement requires global
clustering across the entire source, including composed inputs. Sorted batches
can still yield `A,B,A`. The batch controls retain that group. No new
global order assumption is made. The [shared filter test](../../shardloom-vortex/src/local_primitives/native_relational_join_identity_tests.rs)
drops the originating join first and its remapped consumer last. Its words
stay charged once through the last drop.

**Databricks** announced serverless DataFrame caching in
[public preview October 23](https://docs.databricks.com/aws/en/release-notes/product/2026/october).
The [derived DataFrame contract](https://docs.databricks.com/aws/en/compute/serverless/dataframe-cache)
separates retaining a snapshot from reconstructing an equivalent query.
The [resident result test](../../shardloom-vortex/src/resident_cross_query_tests.rs)
holds two consumers, replaces the file at its original path and binds
afresh. Both consumers see the original values without further reads.
The stale operation fails and the new binding sees the replacement.
A matching query string cannot identify a snapshot.

The same [October notes](https://docs.databricks.com/aws/en/release-notes/product/2026/october)
record October 14 general availability of transactions across managed
Delta Lake and Iceberg tables. [Catalog commits](https://docs.databricks.com/aws/en/tables/features/catalog-commits)
supply an authority for those tables. The
[local fanout](../../shardloom-vortex/src/local_primitive_output_fanout.rs)
stages together and commits individually. The [publication control](../../shardloom-vortex/src/local_primitive_relational_writer_tests.rs)
produces Vortex and JSONL files in one execution. It stages those complete
payloads again so it can cancel between commits deterministically. A new
session reopens the Vortex result after producer teardown. The JSONL target
and unpublished stages are absent. Atomic visibility across independent
targets would require a commit authority.

## What stays out of the execution path

[Snowflake's December 4 automatic clustering release](https://docs.snowflake.com/en/release-notes/2026/other/2026-12-04-optima-clustering-key-selection-ga)
includes cost and post-change monitoring. Keep ShardLoom's
[existing layout and scheduling decision](native-execution-design-review-2026-12-11.md#make-resource-ownership-and-adaptation-real)
until attributable repeated reads or constrained workers justify a change.
An idle worker waiting on a held sink is insufficient evidence. A proposed
layout change must account for preparation, writes and subsequent workload
changes. No background rewrite belongs in an ordinary read.

All seven [operator changes](phased-execution-plan.md#current-execution)
have executable correctness and ownership checks. A lower work counter
can justify a later experiment. Only
a separately authorized comparison on a matching clock can support a
performance claim. The [existing measurement plan](native-execution-design-review-2026-12-11.md#what-to-measure-after-the-design-works)
retains the original observations, including unsuccessful cases.
