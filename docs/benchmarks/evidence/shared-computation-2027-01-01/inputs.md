# Reuse in the shared aggregate program

[Execution plan](../../../architecture/universal-execution-efficiency-2027-01-01.md) ·
[Inheritance review](inheritance.md) · [First typed controls](typed.md)

## Preparing a recurring value

The historical [encoded reducer](../../../../shardloom-vortex/src/local_primitives/encoded_numeric_reduction.rs)
bound compatible measures to one physical input. The aggregate program
kept only its most recent input. An intervening column displaced the
preparation even when a later measure needed the very same array. In two
independent deliveries the interleaved test performed eight preparations.
The same control now requires four.

[Use links](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_inputs.rs)
are immutable per program. They point forward in evaluation order. Ordinary
direct fields and explicit aliases can nominate a candidate. The actual
array identity and live filter domain decide whether to use it. A different
input delivery has its own links in use and its own selection. First use
stays lazy. Canonical followers, hash work, independent selections and
specialized completions cannot manufacture a prepared owner. The last
eligible use releases the retained input. One-use plans need no extra
container. An overlapping input uses the existing pool and optional
headroom. A denied request leaves the existing ordered preparation in place.

This changes the lifetime of the value. Each SUM and AVG still updates an
independent accumulator. The earlier [shared decimal state](../../overall-workload-2026-12-22/shared-decimal-totals/README.md)
and [decimal prebinding](../../overall-workload-2026-12-22/bound-decimals-isolated/README.md)
experiments remain dropped. Overlapping retention, link inspection and
identity checks are extra work. The numerical arrays still have to be
constructed by the upstream expression and projection owners.

### Installed execution

The independent installed comparisons used the [same procedure and fixture](README.md)
as the first typed controls. Matched observations require the same answer,
output population, group population, joined rows and directly consumed
matches. The figures below count completed work in Q01.

| Input | Deliveries | Preparations before | Preparations after | Prepared values used again |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 2,384 | 16,688 | 11,920 | 4,768 |
| Direct Vortex | 2,384 | 16,688 | 11,920 | 4,768 |
| ORC | 2,386 | 16,702 | 11,930 | 4,772 |
| IPC | 2,384 | 16,688 | 11,920 | 4,768 |

Each reader still delivered 4,812,139 rows. All seven physical input
resolutions per delivery remained, with 33,684,973 decimal block rows,
four decimal passes per delivery and 307,976,968 cumulative numeric value
bytes built. No accumulator sharing or failed credit request contributed
to this change. The other 112 cases had no such reuse. In particular,
`volume_by_day` retained the specialized ordered count consumer over
32,768 rows on each input. It never requires a second numeric value.

## Computing over resident values

The existing [signed reduction](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_integer_blocks.rs)
now accepts supported intervals over multiple physical children and
[sparse exceptions](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_sparse.rs).
The single-leaf owner still handles its supported inputs first. Multiple
leaves reuse the checked resident traversal and its bounded, credited
descriptors. A selection is sliced in original coordinates and combined
with validity in borrowed words. A late refusal publishes no partial
total. A malformed referenced value fails before application.

The pinned Vortex sparse sum and extrema compute separate results.
ShardLoom needs the exact signed total, valid population and referenced
bounds together. Sparse access borrows the existing patch owner and fill.
It checks the complete increasing visible position domain and applies
multiplicity only to referenced fill values. No expanded default array
or replacement encoding is needed.

[Native controls](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_segment_tests.rs)
first observed zero direct rows for 13 segmented rows, eight sparse rows
and 1,687 selected rows. They now reach the common reduction. They cover
offsets, empty spans, signed widths and extremes, NULLs, an unsupported
late child, a bad final code, denied credit, cancellation and recovery.
These are original native representations supplied directly to the
production consumer. They do not imply that any particular file reader
supplies sparse patches.

## Reusing group ordinals across small deliveries

[The persistent set](../../../../shardloom-vortex/src/local_primitives/native_relational_set.rs)
already keeps the table, equality index and accumulated state. The earlier
batch lookup table discarded its exact identities at every short delivery.
[The bounded tile](../../../../shardloom-vortex/src/local_primitives/native_relational_short_groups.rs)
now lets that same lookup owner span several deliveries to the same
append-only integer grouping index. It keeps only an exact logical integer
or NULL and an already assigned group. No source array, position into a
previous delivery, dictionary code or partial group result crosses the
boundary. Rows reach the aggregate immediately in encounter order.

* Deliveries below 64 rows contribute to the current sample. A recurring
  domain with at least 64 observations and no more than half as many
  groups can fund 512 entries from the existing pool. Each interval ends
  within 1,024 rows. A new interval has to earn its own reservation.
* At most eight incoming values can use the inline ordinal buffer. A
  complete hit over resident integers also avoids key preparation.
  The [gather owner](../../../../shardloom-vortex/src/local_primitives/native_relational_numeric_gather.rs)
  reads visible primitive values or probes the eligible unpatched
  Vortex integer block. Dictionary codes resolve against the current
  label interval. A full-width signed unpack lacks a proof for its
  unsigned-to-signed scalar conversion. It keeps the ordinary order
  of access, as do nullable fields, patches and deferred values. A
  complete hit there avoids allocating the mapping. A miss gives that
  same prepared batch to the existing lookup and insertion code.
* A full table, a required index review, an incompatible domain or
  pressure prevents direct use. The optional owner is dropped on
  pressure, transitions and before merging. A hash alone never proves
  group equality. Larger batches keep the original group strategies.

[The span control](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_short_tests.rs)
previously made 2,000 exact index lookups for 800 deliveries of one to four
rows. It now requires fewer than 500. Another control transfers 14
positions, ten through dictionary labels, over a packed block boundary.
Separate dictionaries with labels split between two backing arrays
reassign codes and introduce a new value. Three complete prepared
spans reuse nine positions. The fourth needs one new exact lookup.
The controls compare first-seen order and counts, reorder a field,
exercise a missing field, revoke optional headroom, cancel and start
again on the same pool. A failed or cancelled update cannot publish
a successful worker contribution.

## Combined updates and partial ownership

The earlier [compact numeric block](../../../../shardloom-vortex/src/local_primitives/compact_numeric_block.rs)
and [grouped preparation experiments](../../../architecture/native-grouped-preparation-2026-10-24.md)
showed how to share group access across compatible measures. The common
[typed pages](../../../architecture/native-grouped-state-access-2026-10-31.md)
can now consume an exact integer SUM or AVG and one or more independent
counts over the same population in one ordinal traversal. The
[combined update](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_companions.rs)
keeps a count weight across consecutive equal ordinals. A star counts
every row. A named count on the same field counts only valid values.
The total still owns its own non-NULL population. A dictionary value
originally prevented even a star from qualifying. The 2,055-row control
now loads the additive input through its usual preparation. A named count
still requires matching ready validity before admission.

A preflight checks the count and exact sum bounds of every group against
the widest possible incoming prefix. This adds work proportional to the
number of groups. A short input below the live group count keeps the
ordinary loop. The proof must cover every state before the first update.
Mixed count domains, filters, floating-point semantics, unsupported
representations and uncertain arithmetic keep declared measure order.
[Side-by-side controls](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_companions_tests.rs)
compare typed and ordinary states and final results in both measure orders
over 1, 13 and 1,025 groups. They exercise NULLs, both signed extremes,
count overflow and a sum near promotion. One or two extra count traversals
per eligible 4,096-row block become unnecessary. No accumulator is shared.

The [partial merge](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_typed_state.rs)
uses the existing group reconciliation map once. Compatible integer and
count states merge directly in typed storage. A total that needs wider
arithmetic stays unchanged until the promotion owner accepts it.
[32,768-row controls](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_partition_tests.rs)
split 1,024 groups into 1, 4 or 16 contiguous partitions with disjoint,
alternating and completely overlapping key populations. Four disjoint
partitions previously made 1,536 general state merges. All 1,536 now use
the typed owner. Every mapping entry and overlap is checked independently.
Count overflow and canonical followers preserve their original behavior.

## Installed verification and unresolved work

At `d86a9dec07313c9718d6244a31fde3b8421f041f`, the observation-enabled
release build ran all 22 analytical controls and seven operator controls
on each of Parquet, direct Vortex, ORC and IPC. All 116 complete answers
passed the independent checks. Output population, final groups, aggregate
input population, assembled matches, direct contributions and ordinal rows
agree with the [typed controls](typed.md). The diagnostic build reported
`fallback_attempted=false`, `external_engine_invoked=false` and
`claim_gate_status=not_claim_grade`.

Use the [before](inputs-before.csv) and [after](inputs-after.csv) columns
for the 11 named controls on all four providers. Fields first instrumented
in the later revision are absent from the earlier table. Each row gives
completed counts for one control. Bytes in the mapping columns count
cumulative capacity, independent of live reservation peaks.

| Q17 source | Key preparations before | After | Direct spans | Rows in direct spans | Of those, dictionary rows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Parquet | 2,059 | 1,164 | 895 | 1,875 | 1,548 |
| Direct Vortex | 2,059 | 1,183 | 876 | 1,839 | 1,515 |
| ORC | 2,067 | 1,193 | 874 | 1,837 | 1,510 |
| IPC | 2,059 | 1,171 | 888 | 1,873 | 1,548 |

Every Q17 control assigned 4,823 rows and finalized 167 groups. Q08 also
avoided 496–504 preparations. In contrast, Q13 reused 1,749 positions per
provider with all 61 preparations still needed. The table adds exact-value
checks and optional retained entries. Dispatch count and source delivery
are unchanged. No rows are buffered between invocations.

Both the 13-group constrained control and the 4,096-group control combine
32,768 or 32,769 rows per provider. For 4,096 groups, 16,386–24,576 states
use the typed merge and zero require the general merge. The group remap
itself remains. At this revision Q03 merged 15, 3, 15 and 1 partials
across the four readers in table order. The 8,871, 7,060, 8,871 and 4,548
incoming mappings are the baseline for the [5D ownership decision](grouping.md).
The
[exact DISTINCT controls](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge_tests.rs)
retain set union across overlapping partials, remapped ordinals, filters
and NULLs, including pressure and cancellation. The new additive paths
cannot combine DISTINCT populations.

### Diagnostic build identity

| Artifact | SHA-256 |
| --- | --- |
| Native extension | `9053876fa80f8ca4ab40b33a455eba5d4b2984103cc1196b67b17b6dc0449794` |
| CLI | `4aa36fd8986a6c1cc82be67aee8af97301215369e2e7362d4f5fdc7268d7125b` |
| Installed wheel | `6894bbe97105a1b45b97950becd821cf602eae74f2ebeb61de98a0e54ce58d0e` |

Reproduce with the [observation build and fixture instructions](README.md#measurement-limits-and-reproduction).
Use the [admission checks](memory.md) for subsequent reservation evidence.
The original installation did not collect those boundaries. This result
establishes work avoided in the named domains. It leaves the measured
performance decision open. G223 and G246 retain their respective roles.
