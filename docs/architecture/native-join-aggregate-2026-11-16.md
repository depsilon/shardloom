# Direct aggregate consumption of exact join matches

## Status and work unit

Accepted for implementation by the November 16 maintainer feedback. This is an
item-20 shared execution extension under RFC 0044. The unique-dimension stage is
locally retained: all 630 declared requests pass, with complete engine time
94.178862655 → 91.576505630 seconds. Direct execution activates in 40 requests;
that subset changes from 5.718050585 to 5.596205335 seconds. Most of the total
difference is on inactive paths, and both original large star requests regress.
These single observations do not establish a causal or large speedup.
[Complete acceptance and limits](../benchmarks/native-join-aggregate-2026-11-16.md).
Hosted integration remains pending. The unfinished
item-19 spatial draft is preserved separately; its required roadmap remains open.

For admitted unique inner dimension joins, let the existing aggregate consume
matched source values before constructing joined payload columns. Start with
both existing star join orders and the single-measure report shapes. Preserve
the ordinary native execution of other shapes and representations. Runtime
uniqueness comes from completed exact indexes, including duplicates across build
batches, rather than schema declarations or benchmark identities.

## Reading the completed join report

The December 15 update keeps the `shardloom.native_join_work.v1` object,
its field names, types and counters. The `direct_aggregate.strategy` string
now reads `exact_join_positions_in_original_update_order`. Readers that
compare the string should also accept the historical value
`exact_unique_inner_matches_in_original_update_order`. Earlier builds
printed that value even for non-inner joins and for no activity at all.
The corresponding scope description now refers to exact positions.

Both labels describe the same update order. Neither establishes a join
kind or proves that a request used direct aggregation. Use the bound
request for the join kind. Check `chains_considered` and the decline
counters for admission. `source_batches_direct` counts actual input
batches presented to the shared consumer. `match_rows` counts positions
over every stage, including preserved probes with a null build value.
`aggregate_rows` counts final positions delivered directly to grouping.
An unmatched build row produced by the join's finish operation contributes
to the result through a normal batch. It does not increment either direct
row count. A successfully probed batch can deliver zero positions.

This clarification applies to [the shared join renderer](../../shardloom-cli/src/native_join_work_evidence.rs)
and the [grouped join controls](../../python/tests/native_join_selection_cases.py).
Archived reports retain their original strings and counters.

## Candidate for ordered range reduction

A sealed join can lend positions to the existing source range reducer when
the grouped state admits an exact, ordered merge. Use the same scan, grants,
first-seen group order, native keys and aggregate finalizer as an unjoined
input. Keep the build on the coordinator and share its immutable index and
matched-row bitmap. Each worker must validate the complete declared output
in the ordinary order and release the probe before reading another batch.
The coordinator drains partials in source order and emits unmatched build
rows once, after all successful probes. An error or cancellation cannot
publish a partial or a build tail.

Admit one direct join with any bound column projections on the probe or
output. The position consumer uses the original column origins. If a batch
needs ordinary execution, replay its bound projections on the appropriate
side of the same join. Apply only the output projections to the build tail.
Filters, expressions and stateful steps cannot enter this replay.

A range-capable source, the normal worker grant and mergeable measures are
required. COUNT, MIN and MAX retain their existing merge rules.
For integer SUM and AVG, each probe contributes at most one signed 64-bit or
narrower unsigned value. Every partial sum over at most `u64::MAX` probes
then fits the existing exact signed 128-bit accumulator. Apply the original
ordered updates to any build tail. Keep floating sums, unsigned 64-bit sums
and any unproved binding on the original ordered consumer. A physical
decline inside a range must reuse its sealed join and the same aggregate
state. No second read, worker pool, external execution or grouped output
cache is permitted.

This is an implementation candidate. The December 15 measurement predates
it. Worker counts indicate an admitted width and do not measure concurrency
or demonstrate a speedup.

## Candidate for grouped keys on the nullable side

For a LEFT or FULL join, lend the existing optional build positions to
grouping until the join flush returns. A missing position contributes
SQL NULL and never addresses a build row. Keep present values on their
original native owners, including segmented keys. COUNT over a flat
column can use the same validated positions to read validity only. A
missing match and a stored NULL contribute zero to COUNT(column) and
one to COUNT(*). A group containing only missing or null values still
exists. Reuse the ordinary ordered count updates for masks and positions.
Use this only on admitted numeric, boolean, text and binary fields, including
typed all-null columns. A numeric value measure must still receive its
flat owner. Reuse the checked Vortex take for deferred columns, numeric
measures requiring it and hidden selections. Bind it on the first such use
in a frame. Keep the original column and row validation order, including
floating values and hidden text.

Vortex supplies native takes for arrays. For resident group keys the
existing ShardLoom view can instead reference the exact nullable join
coordinates. It still publishes only first-seen groups. Missing rows
must compare and hash exactly like a stored NULL. Test empty builds,
all-present and mixed frames, duplicate builds, large integer values,
invalid selected values, repeated group keys and mixed borrowed and
selected fields. The measured December 15 integration predates this work.

## Semantic and ownership contract

- Admit resident unconditioned inner equijoins with nonempty keys, direct column
  mappings and equivalent pure aliases. A left-deep dimension chain may resolve
  each probe key back to its original fact input. Spill, grouping sets, effectful
  intermediate stages and correlated execution retain their existing owners.
- Build dimensions in the original execution order. Reuse the completed native
  index, optional dense integer lookup and retained build owners. A non-unique
  dimension uses the already-built ordinary join; it must not re-read a source.
- Carry bounded, credited source ordinals. Each join flush preserves the existing
  validation phase for every declared field, including fields discarded by a
  retained mask and rows rejected by a later join. Do not validate only final
  survivors or prepare deferred, unobserved source domains early.
- First admit one ordinary numeric measure, with no DISTINCT, FILTER, decimal
  transform or mixed-measure sequencing. Group identities use the existing exact
  key equality and first-observed group interning across dictionaries and chunks.
  Retain only observed group combinations.
- Preserve aggregate phases: complete the group batch, reserve existing state,
  prepare the admitted measure, then apply its original ordered updates. The
  current numeric owner sums integer inputs exactly while they fit in i128
  and preserves compensated addition on overflow. Floating SUM retains ordered
  F64 addition. Never reorder a compensated or floating sum.
- Borrow immutable native value owners when their physical and validation
  contracts permit it. Unknown physical storage keeps ordinary native execution;
  no eager decode may be introduced solely to decide optimization eligibility.
- Reuse aggregate state and finalization. Only unique group payloads and ordinary
  final result arrays are constructed on the direct path. All source references,
  ordinal selections, group state and escaping output keep their memory credits.
  Cancellation and checked arithmetic remain active throughout.

This changes the producer/consumer boundary. It does not revive the rejected
join-to-ranking payload-mapping experiment or introduce another join-result
cache. Passing deferred joined arrays into the old aggregate interface would not
establish the requested capability.

## Vortex-first provider check

Decision: `implement_shardloom_kernel` through the existing join, key, grouping
and aggregate owners. The pinned Vortex 0.93.0 source was checked at
`vendor/vortex-array/src/aggregate_fn/{accumulator_grouped.rs,fns/sum/grouped.rs,fns/sum_v2/grouped.rs}`
and the array builtins. Its grouped reductions consume already grouped arrays;
they do not preserve ShardLoom's exact join-validation and ordered compensated
SUM contract. Constructing grouped lists would also reintroduce an intermediate.
Native Vortex arrays, validity, dictionaries and host allocator remain the value
and ownership providers. No dependency or query-engine integration is added.
`fallback_attempted=false`; `external_engine_invoked=false`.

Physical borrowing uses Vortex's `SliceReduce` over known host primitive, boolean
and validated view leaves, after resolving only transparent single-chunk/slice
coordinates. Offset-backed VarBin values retain their original bytes and native
offset owner; selected-value checks preserve the original join boundary. No
view expansion or whole-domain payload preparation is performed for admission.
The first join still performs its ordinary complete key preparation; subsequent
keys have already crossed the preceding join's validation barrier. Unknown
encodings and nullable-parent expressions keep ordinary native execution.

The transfer from [EmbeddingBag](https://docs.pytorch.org/docs/2.15/generated/torch.nn.EmbeddingBag.html)
is the combination of lookup and reduction without expanded intermediate
payloads. It is a design analogy, not copied implementation or a claim that this
general technique is new. [Vortex arrays](https://docs.vortex.dev/concepts/arrays)
remain the native representation. ShardLoom-specific work is admission,
validation, resource ownership and integration with shared exact consumers.

## Evidence selected before implementation

Use all 630 cases of the existing dense-integer-join cohort, including its 600
original requests and 30 versioned controls. No case is selected or omitted by
timing, outcome or predicted activation. This keeps both star orders and nearby
duplicate, outer, semi/anti and row-output controls across the existing formats
and public surfaces. The local `join-aggregate-2026-11-16/selection-r1.json` binds
every identity to the original selection and protocol before candidate code.
Reuse prior candidate observations only after exact request, runtime, input,
reference, resource and engine-clock verification. No Full43, full11k or new
competitor observation is part of this unit.

Before scoring, prove zero intermediate joined payload construction at admitted
edges, unchanged selected validation and contribution order, credited ownership,
and public route convergence. Test invalid intermediate values even when a later
join rejects the row, duplicate dimensions, null and missing keys, distinct
codebooks, multiple chunks, aliases, high group cardinality, tiny/empty inputs,
memory refusal, cancellation and result lifetime. Run the required source and
installed-package checks. Compare the complete cohort's engine-time sums and
preserve all regressions. No speedup or broad capability claim follows from this
design or reduced work counts.

The focused tests exercise both star orders, intermediate and final aliases,
multiple batch sizes, SUM/AVG/MIN/MAX/COUNT, nullable measures, empty scalar and
grouped results, missing keys and duplicate dimensions across build chunks.
Different dictionary codebooks produce the same logical groups across file
chunks; 2,049 observed groups exercise state growth. Negative tests preserve
the earlier join's numeric validation even when a later join rejects the row,
ordered floating cancellation and overflow, and hidden unselected bad values.
Memory denial and cancellation refund match frames and query state; completed
native group output remains owned after its prepared source is dropped.

The first broad native run exposed shared key metadata growth in the temporal
grid pressure control. A focused regression test reproduced an 80-byte variable
domain replacing the ordinary 16-byte view owner. Borrowed offset metadata now
lives in its own credited allocation, preserving the original shared slot size.
The regression test passes, including admission denial and credit release; the
full native pressure suite also passes at its unchanged grant. Existing source-
demand tests now assert zero joined copies and exact direct validation counts
for admitted joins while retaining the ordinary-path expectations elsewhere.

Debug work observations require zero intermediate joined rows and payload
cells on the admitted path. Completed certificates also expose considered and
declined chains, admitted and declined source batches, matched rows, selected
validation cells and aggregate contributions in `join_work.direct_aggregate`.
These are work observations, not timing claims. The normal representation
choice remains authoritative: unsupported borrowed leaves use the already-built
ordinary native joins. Float16, nested/extension leaves, numeric dictionaries
and nullable-parent expressions are outside this first physical admission.

Formatting, strict default/native lint, full default/native tests, all-feature
and no-default checks, actual Rust 1.96 compatibility and all 456 isolated
installed-package tests pass. The installed fixture checks both orders and
aliases across all five interfaces and three formats. Its first assertion
incorrectly equated Vortex validation-cell counts across different intermediate
declarations; the corrected test checks each exact count and unchanged match
and aggregate contributions. Only that Python test changed after the release
build, with complete source correspondence and binary identities retained.
All 1,260 result packets replay against independent references. The standalone
offline replay passes 130 corruption controls and executes no queries.

## Hosted integration

[PR #1696](https://github.com/depsilon/shardloom/pull/1696) merged as
`8969fc817dbbbefd7cf7f5f623899107617a61cd` after all 58 PR checks and review passed.
[CI on that exact merge](https://github.com/depsilon/shardloom/actions/runs/43999158038)
passes. All 54 required main checks pass; the separate Cloudflare Workers failure
is covered by the maintainer's existing exception. This hosted result does not
change the original performance observations, scoped admission or remaining work.

## Later separate admission

Exact duplicate multiplicities may later feed COUNT when group dependencies and
validation permit collapsing pairs. Extrema require their own proof. General
SUM/AVG multiplicity transformations, vector-neighbor composition, source-demand
pruning and adaptive scheduling are separate work; none is implied by stage one.

## Membership as a source of probe positions

A left semi or left anti equijoin asks whether a probe has a witness.
It contributes at most one row per probe even if many build keys agree.
The completed native membership set can therefore supply probe positions
to the same grouped consumer as a unique inner join. Apply this only to
an unconditional equality on bound fact columns with no build value to
return or validate. A null probe key has no witness. A left anti join
keeps it, including when the build has a null. SQL null-aware subqueries
retain their independent three-valued semantics.

Keep the existing build order, index, lookup and runtime-filter policy.
In particular, a positive membership filter cannot prune an anti join.
Use one equijoin loop for materialized rows and for borrowed positions.
A membership stage adds no build coordinate. Later stages can only select
the original probe or an actual earlier dimension. A slice can remain
borrowed. A gather reserves space only for sources that have coordinates.

Validate declared output in stage order before any subsequent probe.
No earlier check can disappear because a later stage drops the row.
A duplicate inner dimension still expands every pair on its existing
owner. A residual condition, outer join or unsupported physical input
keeps ordinary native processing. Preserve exact result order, cancellation,
charged memory, deterministic errors and the existing work certificate.
The November timings apply only to their original scope.
