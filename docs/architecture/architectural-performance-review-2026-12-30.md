# Where the shared engine can remove work

[Item 20 and execution order](phased-execution-plan.md#cpu-shared-execution-and-vortex-work-queue) ·
[Original operator controls](operator-experiments-2026-12-17.md) ·
[Source and resource contracts](native-execution-design-review-2026-12-11.md)

## Review coverage

The December 30 architectural performance review applies to one
Vortex-normalized Rust plan. Carry the smallest exact result a consumer
can use. Retain valid bindings for the operation and completed state for
compatible consumers. The phase plan owns the sequence and status.
These notes give the evidence, integration points and counterexamples.

| Sections | Scope and disposition |
| --- | --- |
| 1–4, 27 | Size the opportunity from [G216](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/README.md). Use whole queries to select controls. |
| 5–7 | P0 checked grouped reduction and foreign-key preaggregation. P1 dimension-to-group ordinals, selective maps and shared build restrictions. |
| 8–10 | P0 operation-bound Vortex scan state. P1 sparse projection and exact remaining obligations. |
| 11–12 | P0 direct HAVING, exact aggregate reuse and recalculated replay demand. |
| 13–15, 19 | P1 bounded grouping and decimal blocks. P2 compact positions. Require an actual redundant decode or gather for further ranking work. |
| 16–18 | P1 mixed validation and late payloads. P2 integer dictionaries, indexed pages where available, partial coverage and ORC ranking. Keep sparse IPC as a transfer control. |
| 20–21 | P2 cross-stage admission. Protect peak live ownership and native spill in each change. |
| 22–23 | P3 fixed-budget read-only concurrency and bounded multi-sink fanout require separate deployment evidence. |
| 24–26, 28–30 | Apply the review's dependencies and controls. Defer blanket thread, SIMD, cache, scheduler and API changes. No benchmark-specific routing. |

## Size of the opportunity

The measured source `51e4349c0` and reviewed PR snapshot `d0c0105f9` differ
only in documentation and the Python receipt test. Both have
`shardloom-vortex` tree `d6480f8e13bd4272c01978604d45e577a503374f`.
Use the [recorded executable identities](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/environment.json).
The source check does not reproduce those binaries.

Sum `after_engine_ns` in the [444 paired observations](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/pairs.csv)
once per input and [primary investigation](../../benchmarks/traditional_analytics/query_surface/overall_workload/impact.py).
The first row combines selective joins, direct joins and repeated inputs.
The clock includes every operator in each request.

| G216 engine seconds | Cases | Parquet | Direct Vortex | ORC | IPC | Combined |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Joins and repeated inputs | 42 | 2.002 | 3.745 | 2.556 | 1.680 | 9.983 |
| Grouping and DISTINCT | 31 | 0.830 | 1.295 | 1.142 | 0.762 | 4.029 |
| Other | 38 | 1.175 | 1.883 | 1.767 | 1.038 | 5.864 |
| All | 111 | 4.008 | 6.923 | 5.466 | 3.479 | 19.876 |

The first two rows cover 70.5% across inputs. The 42 account for 92.9%,
74.7% and 62.9% of the **net** Parquet workflow difference to DuckDB,
DataFusion and Polars respectively. With only positive differences in each
denominator and numerator, those shares are 64.0%, 53.6% and 57.9%.
Use each [rival's own eligible rows](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/cases.csv)
and SQL-through-Arrow clock. Remove Q01 and `monthly_like` for 109 common
cases and the eight uncapped Polars comparisons for 101. Rival engine
clocks are unavailable.

The 2× objective is a scenario. With 0.399 s outside the engine held
fixed, halving 4.407 s requires 1.805 s in the engine, about 55% less.
Even zero engine work for the 42 leaves 2.405 s. The two grouped star
requests alone cost 0.152 s on Parquet. A local win cannot establish
the broader objective. The 105 later calls spend 97.6% inside the engine.
Six first calls account for 263.9 of 271.6 ms in Arrow export. Leave
delivery and broad API tuning out of the analytical queue.

## TPC-H by shared work

Apply the [existing disjoint categories](../benchmarks/overall-workload-2026-12-22/shared-typed-group-merges/tpch.md)
to the same G216 pairs. These 22 are already included above.

| Diagnostic family | Queries | Parquet engine, ms | Four inputs, s | Share of 7.447 s |
| --- | --- | ---: | ---: | ---: |
| Keys through grouping | 03, 05, 09, 10, 18 | 483.0 | 2.407 | 32.3% |
| Other joins, grouped subqueries and conditional sums | 07, 08, 11, 12, 13, 15, 17, 20 | 448.4 | 2.073 | 27.8% |
| Decimal expressions and filters | 01, 06, 14, 19 | 364.4 | 1.852 | 24.9% |
| Repeated probes, existence and exclusions | 02, 04, 16, 21, 22 | 228.2 | 1.115 | 15.0% |

## Work counts

Use independent renamed fixtures and existing [native test observations](../../shardloom-vortex/src/local_primitives/native_relational_observation.rs).
Record actual branch and decline reason, eligible and visited rows, operator
inputs and outputs, grant peaks, release and first error. An unobserved
counter stays unknown. A debug fixture establishes reach only on that fixture.

| Boundary | Counts to compare in the same units |
| --- | --- |
| Build and matches | Build and indexed rows, distinct keys, probes, matches, rejected pairs, detached rows, coordinate bytes |
| Group and expression | Resolutions, reused ordinals, ordinal bytes, projected vs directly reduced values, contributions and groups published |
| Completion and replay | Partial groups, merged groups, HAVING survivors, payload gathers, materialized cells, recorded and replayed rows, passes, copies, output and spill bytes |
| Native scan | Bounded executions, task contexts, filter decompositions, projection futures constructed and polled, segment requests vs actual reads, decoded arrays and payloads |
| Compatibility readers | Physical ranges and bytes, pages skipped, rows decoded and selected, repeated fields, coverage hits, eviction and declined credits |
| Decimal and memory | Block rows, sequential additions, promotions, overlapping backing owners, peak reservations, optional and returned credits |

### Execution controls

The December 30 debug controls on the G216 runtime count work within
one invocation. They use the shared relational consumer and fixture
inputs independent of the timing cohort.

| Rust test and branch | Direct observation | Counterexample and scope |
| --- | --- | --- |
| [Repeated dimension coordinates](../../shardloom-vortex/src/local_primitive_relational_join_chain_range_tests.rs) on one lane | A complete four-row map serves more than three quarters of later probes. The terminal calculation still constructs 32,763 product values and assigns 32,763 group ordinals. | The first dimension has duplicate keys. Do not treat it as a unique foreign-key join. NULL, missing, duplicate and outer cases deny a complete second map. A late overflowing product publishes no group. |
| [Bounded filtered DISTINCT](../../shardloom-vortex/src/local_primitive_relational_provider_tests.rs) on 98,304 rows | One preparation, at least 12 bounded executions and exactly 98,304 requested rows in each case. The sparse predicate delivers two rows with empty intervening pages. The dense one delivers all rows with no empty page. | Count pages across all borrowers after the scan drains. These are execution requests. Actual read bytes and future polls remain unknown. A simpler COUNT used another consumer and cannot establish this branch. |
| [Ordered HAVING feeding membership](../../shardloom-vortex/src/local_primitive_relational_source_demand_group_range_tests.rs) | Four lanes complete 98,319 groups and hand off 124 keys. Both one and four lanes decode 294,957 rows once and replay all 294,957 once for 372 outputs. | Serial delivery never uses the parallel completion callback. A final decimal error still fails an empty selection. Blocked or cancelled consumers return their credits. |

These observations are compiled only in debug tests. The scan counters
use a shared test owner and all three fixtures check results independently.
No new production grant or execution policy is required. The tests check
release of retained state at the owning boundary. Peak simultaneous
reservations and time saved remain unknown.

```sh
cargo test --offline --locked -p shardloom-vortex --features release-user-surfaces --lib -- \
  bounded_scan_accounts_for_empty_pages group_range_tests:: chain_tests:: \
  physical_groups_align_unfiltered ordered_filtered_ranges_keep_one_sort --test-threads=3
```

## Grouped contributions

The [match reducer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs)
requires ungrouped state for calculated scalar totals. Grouped calculations
can still [project numeric values](../../shardloom-vortex/src/local_primitives/native_relational_match_measures.rs)
before resolving ordinals. [G217](../benchmarks/overall-workload-2026-12-22/shared-shared-grouped-match-products/README.md)
rescanned signed inputs for a bound. Its target engine sum fell by 55.521 ms
but the complete Parquet workflow rose by 96.744 ms. Keep it dropped.

Use existing validation, type or exact source bounds before mutation.
Prove operand access, every checked signed add, subtract or multiply,
and every accumulator prefix safe in the original order. Preserve COUNT(*)
versus non-NULL counts, empty SUM, compatible AVG, shared expressions,
hidden validation and lazy branches. An unproved intermediate, changed
selection or late error uses the ordinary checked path. Never switch
after publishing partial results.

The [complete map](../../shardloom-vortex/src/local_primitive_relational_join_dimension.rs)
caches physical rows. A worker may map a validated dimension row to its
own group ordinal only if that row determines the entire group key.
Resolve first occurrences through the existing exact index. Different
rows can share one group. Invalidate on rebind, owner change or merge.

For a unique sealed inner equality join, compare N ordinary weighted
products with K contributions, the **sum** of distinct qualifying keys
in each local state. Charge N partial updates, K resolutions, clearing,
merge and backing capacity. Preserve first encounter and exact counts.
Decline unknown uniqueness, many-to-many or outer semantics, unresolved
pair predicates, changing weights, unsafe per-row or factored intermediates,
floating reassociation, rounded decimals and inadequate credit. Cancellation
of a later term cannot excuse a prior overflow. Never scan to price admission.

On the hash-matched G216 Parquet inputs, split each physical input in order
into equal contiguous partitions. For each partition count and sum scores
by uid, then multiply each present subtotal by the single matching weight
in `dim100000` and combine by segment and region. The 100,000 unique keys
cover every fact. Scores lie in [−10,000, 10,000] and weights in [1, 13].
The absolute bound for any prefix is 650 billion on these inputs.
Compare counts and weighted sums to the per-row calculation with exact
integers. All 391 groups matched on each input at all three splits.

| Five million rows | One state | Four states | Twenty states |
| --- | ---: | ---: | ---: |
| Uniform products | 100,000 | 400,000 | 1,836,200 |
| Skewed products | 99,999 | 382,417 | 929,798 |

This independent arithmetic check shows why the lifetime of the partial
state matters. A page-local table can lose much of the reuse. Neither the
model nor the review's randomized examples establish native reach, memory
safety or a speedup. Include near-unique, missing, NULL, duplicated and
out-of-order keys, shifted owners, pressure, cancellation and late overflow.

## Vortex scan lifetime

A [file scan](../../shardloom-vortex/src/local_primitive_relational_scan.rs)
already shares a prepared reader. Each bounded [provider execution](../../vendor/vortex-layout/src/scan/repeated_scan.rs)
constructs a task context and, when filtered, [filter state](../../vendor/vortex-scan/src/execution/filter_expr.rs).
611 is the arithmetic page count at 8,192 rows for an uninterrupted five
million rows. Exclusions and actual page boundaries determine the real count.

Keep immutable decomposition, layout, projection and static file evidence
inside the admitted generation. Start with unchanged predicate order.
Keep scratch and compatible observations lane-local, masks and evidence
page-local and arrays credited through their last consumer. Invalidate
on dynamic version, predicate, selection, extent or statistics changes.
Test bounded multiple splits and safe reordering separately. Preserve
ordered publication, cancellation, errors, per-page pruning and one worker
authority. Require provider version and certificate evidence.

[Projection construction](../../vendor/vortex-layout/src/scan/tasks/mod.rs)
precedes the filtered mask to overlap dense reads. Its existence does
not prove I/O. Check sparse, empty and dense masks, wide projections
and repeated filter fields. Lend an encoded leaf only for the same
segment, layout, generation, dtype and covered rows. Check
[alignment](../../shardloom-vortex/src/local_primitive_relational_scan_parallel.rs)
against remaining obligations after exact predicate installation.
Keep residuals, hidden fields, chunk lengths and price checks. Direct
Vortex used 226.5 ms on the four wide lookups versus 15.7 on Parquet,
yet only 0.691 ms on the wide sums versus 296.659. Preserve both controls.

### Scan decisions

[G220](../benchmarks/overall-workload-2026-12-22/shared-static-page-filters/README.md)
shares immutable predicate groups within one admitted static scan.
A single split has no later split to benefit from its final ordering.
The ordinary multi-split and dynamic paths keep their version and
selectivity checks. Do not lend a mask, mutable scratch or a finished
array to the next page. The observed empty pages establish selectivity.
They cannot establish a read of a projected leaf. Delaying the whole
projection would also move synchronous construction errors and could
lose sharing between live requests for the same segment.

[G221](../benchmarks/overall-workload-2026-12-22/shared-bounded-vortex-leaves/README.md)
reduced per-leaf ownership and queueing, and
[G222](../benchmarks/overall-workload-2026-12-22/shared-aligned-file-probes/README.md)
removed eleven chunk crossings on a controlled filtered join. Both
lost on the complete reader cohort and were dropped. On December 30 the
maintainer skipped further Vortex-only work, including the proposed
leaf-read diagnostic. No performance decision was made for that idea.
Shared changes still require direct Vortex verification.

## Sealed builds

[G223](../benchmarks/overall-workload-2026-12-22/shared-sealed-dimension-matches/README.md) gives
[ordinary rows](../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
and [direct aggregates](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
one owner for scheduling, retention, input validation and sealing.
A projected-key control retained 130 of 32,768 rows. The control with
an outlier kept them all. Both checked duplicates and late matches.
A probe filter remains bound to its own input. Projection, conditional
counts, correlated probes and paired witnesses keep their obligations.

For a validated signed dimension, the sealed unrestricted unique inner
index can now distinguish an unknown lookup from a matched ordinal
or a proved miss. NULL cannot match under that equality. Ordered
selections preserve every required parent coordinate. The all-hit
case still borrows its parent. Duplicates and residuals use the
ordinary matcher. The [earlier selected-build trial](../benchmarks/overall-workload-2026-12-22/shared-selected-build/README.md)
and G223's Vortex result both caution against equating fewer retained
rows with faster execution. Measure any expansion separately.

## Completed aggregates

[G224](../benchmarks/overall-workload-2026-12-22/shared-completed-group-thresholds/README.md)
applied HAVING after the final merge. The test gathered 124 of 98,319
groups. The membership consumer still replayed all 294,957 rows.
Drop the early threshold and keep the original [completion path](../../shardloom-vortex/src/local_primitive_relational_group_completion.rs).

[G225](../benchmarks/overall-workload-2026-12-22/shared-completed-sum-reuse/README.md)
retained the qualified key and exact sum together. The binder proved
an identical held input, full population, projected fields, signed key
and decimal measure. It recomputed the remaining read count while
preserving the same fields and checks. The outer aggregate consumed
one contribution per matching probe, preserving duplicate dimensions.
Different populations, insufficient headroom and wide arithmetic kept
ordinary matching.

This removed the 4,881,060-row replay on Parquet, ORC and IPC and a
second full delivery on direct Vortex. All 24 smaller checks also
delivered fewer rows and used less peak native credit. The repeated-input
query improved on all four readers. Drop the change on the full Parquet
decision. Reconsider only with a different mechanism and a control that
distinguishes it from this [earlier reduction in copies](../benchmarks/overall-workload-2026-12-22/grouped-join-filters/README.md)
and G225. Preserve [physical demand](../../shardloom-vortex/src/local_primitive_relational_source_demand.rs)
and [input uses](../../shardloom-vortex/src/local_primitive_relational_batch_input.rs)
for every remaining consumer.

## Groups and decimals

[G227, bounded integer measures](../benchmarks/overall-workload-2026-12-22/shared-small-integer-groups/README.md)
folded a bounded signed key and one resident value into exact subtotals.
A 65,536-row control needed no input ordinal vector and at most 2,176
representatives. An initial regression on constant ranges required
the existing ordered index for monotone prefixes. All 192 generated
controls and 444 scored answers matched. Across four inputs, the seven
bucket queries fell by 229.569 ms and the eight two-key controls rose by 14.159 ms.
The complete Parquet workflow rose by 2.437 ms. Drop this change.

[G228, conditional measures](../benchmarks/overall-workload-2026-12-22/shared-conditional-group-measures/README.md)
prepared one predicate using the original expression owner. The same
comparison or its opposite could feed up to two signed contributions.
Only 11,310 of 4,074,576 projected i64 values remained in 32 generated
checks. Both builds passed 512 independent answers each. Across the
four inputs the eight comparison and conversion calls fell by 174.244 ms.
All 444 scored answers matched. The complete Parquet workflow
rose by 31.971 ms. Drop this change.

[G226, touched decimal groups](../benchmarks/overall-workload-2026-12-22/shared-touched-decimal-groups/README.md)
kept the existing [dense reducer](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_decimal_blocks.rs)
for up to eight groups. The trial added 16 exact tagged partials above
that bound. On an independent 4,096-row page, four returning ordinals
needed 16 merges and shuffled unique keys needed 3,855. Both originally
required 3,855 checked additions. Separate generated inputs confirmed
reach on Q03, Q09, Q10 and Q18. Checked all six physical widths, NULLs,
repeated selections, cancellation and the first invalid value. All 64
independent controls and 444 scored answers passed. The complete
Parquet workflow rose by 55.501 ms. Drop the extension and keep the dense reducer.

## Positions and winners

Prefer exact metadata, constants, ranges, runs, valid masks or dictionary
codes before expanded positions, group ordinals or match references.
Use exact typed state when it can finish the consumer. Check the cost
of composing, rebasing and validating a selection. A bitmap loses
duplicates and arbitrary order. A local u32 can replace a widened
coordinate only with checked extent, offsets and sentinel semantics.
Preserve owner, field, policy and subset proofs through each consumer.

[Completed ranking](../benchmarks/overall-workload-2026-12-22/shared-completed-total-ranking/README.md)
already reduced one final sorter from 31,019 to 20. Require a functional
dependency before delaying upstream attributes. Preserve rejected-group
checks, first encounter, NULL ordering, ties, late winners and exact
dictionary ordering through Top-K, windows and gather. Compare against
the [dropped ordinal trial](../benchmarks/overall-workload-2026-12-22/shared-ranked-source-ordinals/README.md).

[G229, checked join handoff](../benchmarks/overall-workload-2026-12-22/shared-join-output-handoff/README.md)
required the identical page, grant, field type and every ordinal in
order. Five of seven independent join controls reused 6,208,560 values.
The flat dimension fixture expanded 146,616 entries. The seven join
controls showed no such expansion. The customer ranking still needed
fields from a deferred input before the 20 winners were known. Across
the four inputs the five chains fell by 124.858 ms. All 444 scored
answers matched. The complete Parquet workflow rose by 25.735 ms. Drop
the implementation and retain the negative controls in the trial commit.

## Reader evidence

- [G230, mixed validation](../benchmarks/overall-workload-2026-12-22/shared-mixed-field-validation/README.md) separated keys, mandatory checks
  and safe late payloads. Four separate scans needed 1,976,227 late
  rows from 11,106,620 candidate rows without saving compressed bytes.
  The controls preserved invalid discarded values, prefix errors,
  cancellation and tight grants. All 444 scored results matched.
  The complete Parquet workflow rose by 56.535 ms. Drop G230.
- All 17 Parquet input digests matched the [G216 inventory](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/paired_resources.json).
  Across 118 row groups and 1,709 chunks, no footer reported a column
  or offset index. Require separate indexed fixtures for page selection,
  with dictionary ranges, corrupt metadata, fragmented masks and nested
  controls. Reading the flat integer data-page headers separated 1,238
  dictionary-only, 161 mixed and 88 plain chunks. All 8,320 data pages
  for the 32 wide measures used RLE dictionary codes. An [Arrow type hint](../../vendor/parquet/src/arrow/array_reader/primitive_array.rs)
  repacks decoded integers. [G231](../benchmarks/overall-workload-2026-12-22/shared-integer-code-totals/README.md) used original codes after
  exact metadata declined. Both builds passed 376 independent checks
  including mixed pages and constrained memory. All 444 scored results
  matched. Engine time on the 16 wide-scan requests rose by 62.501 ms.
  The complete Parquet workflow rose by 193.044 ms. Drop G231.
- [Chrysalis coverage](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs)
  already reuses eligible complete regions. Price fields separately for
  one local generation. A dense 250,000 × 32 × 8-byte projection is 64 MB
  before overhead, beyond the 32 MiB optional ceiling. Measure partial
  hits and eviction before attempting retention. Test generation changes.
- [Rank admission](../../shardloom-vortex/src/universal_format_io/demanded/ranked_admission.rs)
  cannot price a second read from ORC stripe totals. Require validated
  stream extents and real skipped work for disjoint runs. The [earlier
  stripe trial](../benchmarks/overall-workload-2026-12-22/shared-ranked-stripe-selection/README.md)
  stays dropped. Check partial runs, dense winners, required fields,
  filtered ranking, invalid late streams and the same sparse IPC controls.

## Resource ownership

Charge the maximum live overlap of readers, backing buffers, maps,
indexes, partials, output, consumer state and spill. Retain an existing
owner only when the full allocation fits. A small slice can pin a huge
input. Preserve FlowInventory, ScarcityLedger, EndoPulse and ProofBound
checks where applicable. Use the existing range admission for a proved
cross-stage transfer. Size capillary work after pruning using bytes,
encoding, selected rows, fanout and state. A change must remove an actual
handoff or repeated admission. Earlier claim balancing and publication
trials stay dropped. No CPU study or worker profiling.

The [spill-enabled recorder](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs)
can use 64-row copies. Require bounded consumers and overlapping writer
and merge credits before increasing that unit. Check tight grants, stalled
first range, slow sink, partial refusal, late error, cancellation, retry,
a small job after a large one and exact release.

## Deployment evidence

The sequential workload has 109 distinct profile, grant and SQL hash
combinations. Keep repeated applications separate. Compare the existing
[serving policy](../../shardloom-vortex/src/resident_session.rs) with exclusive
reconfiguration for fixed read-only 1×4, 2×2 and 4×1 concurrency at
equal total resources. Check service throughput, queue delay, median
and p95, interference, cancellation, I/O, coverage loss and peak memory.
Preserve prepared identity and invalidation. Require a real remote workload
and explicit authorization for effects.

[Multi-output execution](../../shardloom-vortex/src/local_primitive_relational_writer_fanout.rs)
already shares a completed replay. Test bounded immutable batches only for
compatible incremental consumers. Keep the credit through the slowest
reader, apply backpressure and preserve staged isolation, spill, cleanup,
independent readback and all-required publication. A failed writer must
leave no partial public result.

## Decision record

For each mechanism record the parent and candidate, exact source and
binary identities, field and selection proofs, branch and decline counts,
work saved and added, transfer across inputs, size and skew limits,
peak state, adverse controls, all regressions and the retain or drop
decision. Use renamed inputs and changed cardinality, order, selectivity,
generation and memory pressure. Run the [focused profiles](request-costs-2026-12-17.md#verification)
and [shared checks](phased-execution-plan.md#5-worker-settings-and-whole-workload-acceptance).
Keep diagnostics outside scored execution.

Apply the [existing decision](../skills/benchmarking.md#overall-parquet-workload-from-december-22)
once per shared candidate against its immediate retained parent.
Use the same 17 sources, 2 GiB or 256 MiB, four workers, five-second
limit, no warmup or retry, all 111 Parquet SQL-through-Arrow calls and
444 verified results. Require matching cast, certificates, ownership,
resource and no-fallback evidence. Retain a lower complete total.
Preserve the reference on a tie or loss and disqualify invalid runs.
Record correctness repairs separately. Use the [supplemental reader rule](../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md#comparing-a-change-to-one-reader)
only for a proven isolated change. Keep original observations and saved
rivals. No public ranking, expanded capability or change to CG-1 through CG-23.
