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
  or offset index. See the [separate indexed controls](#physical-page-coordinates).
  Reading the flat integer data-page headers separated 1,238
  dictionary-only, 161 mixed and 88 plain chunks. All 8,320 data pages
  for the 32 wide measures used RLE dictionary codes. An [Arrow type hint](../../vendor/parquet/src/arrow/array_reader/primitive_array.rs)
  repacks decoded integers. [G231](../benchmarks/overall-workload-2026-12-22/shared-integer-code-totals/README.md) used original codes after
  exact metadata declined. Both builds passed 376 independent checks
  including mixed pages and constrained memory. All 444 scored results
  matched. Engine time on the 16 wide-scan requests rose by 62.501 ms.
  The complete Parquet workflow rose by 193.044 ms. Drop G231.
- [Chrysalis coverage](../../shardloom-vortex/src/universal_format_io/demanded/coverage.rs)
  retains its earlier eligibility rules. [G232](../benchmarks/overall-workload-2026-12-22/shared-mixed-column-coverage/README.md)
  tested retaining eligible dates and decimals, reading the remaining
  fields fresh and preserving small records on oversize demand. A
  separate warm fixture reused 51,009 field rows with no reads. Both
  builds passed 344 independent answers. All 444 scored results matched.
  The complete Parquet workflow rose by 847.241 ms. Drop G232.
- [Rank admission](../../shardloom-vortex/src/universal_format_io/demanded/ranked_admission.rs)
  cannot price a second read from ORC stripe totals. The [earlier
  stripe trial](../benchmarks/overall-workload-2026-12-22/shared-ranked-stripe-selection/README.md)
  stays dropped. The maintainer limited new work to the shared engine
  after G232. No new reader-specific changes or timing runs followed.
  All four inputs still verify changes to the common engine.

### Physical page coordinates

On a separate 32,768-row nullable integer fixture, [the same positions](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/indexed_pages.rs)
selected seven values on four of 32 pages. The control used the ordinary
selection and cursor with the provider's optional offset index. It checked
each original value, physical position, requested extent and read count.
Totals include the required offset index and dictionary. They exclude
the same initial file admission. These are requested bytes.

| Encoding | Whole chunk | Seven positions | Every other row | 32,512 rows |
| --- | ---: | ---: | ---: | ---: |
| Plain | 229,648 | 29,076 | 230,024 | 230,024 |
| Dictionary | 79,729 | 38,724 | 80,108 | 80,108 |

A dense or fragmented mask touched every page. The dictionary can be
read after the first selected data page, so compare extents including
multiplicity independently of read order. The ordinary reader handled
an absent or damaged index. A list with two elements per row exposed
twice as many leaf values as root rows.

Moving only one data page's first row forward by one preserved sorted
offsets and lengths. The provider paired row 20,483 with the preceding
row's NULL instead of 465. This test modifies the index in memory and
checks the unchanged file separately. **Reject direct index trust.**
A production reader must obtain row boundaries independently, for
example from flat data page headers, account every physical request
and remain in the admitted chunk. Earlier complete checks still apply.
No indexed dispatch was added and no frozen query was timed for this test.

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
combinations. The existing [load harness](../../shardloom-vortex/src/resident_serving_load_harness.rs)
mixes writes with reads on a generated fixture. Neither represents an
application's fixed read-only service mix. Defer the 1×4, 2×2 and 4×1
comparison until that mix and an equal total grant are available.

[Multi-output execution](../../shardloom-vortex/src/local_primitive_relational_writer_fanout.rs)
already shares a completed replay. [Local publication](../reference/resident-native-results.md#local-file-publication-and-recovery)
is atomic per file. A failure can leave earlier files published. Existing
correctness and failure tests do not measure representative ETL throughput
or establish group rollback. Defer bounded batch fanout until the input,
consumer mix and slowest sink are specified. No remote effects, writer
timing or serving tests are part of the sequential decision.

## Series 2

**Dropped on December 31.** G233 through G240 all lost on the
complete Parquet workflow. The maintainer dropped the remaining
proposals. Item 9 stopped before timing and items 10–15 were never
tried. These notes preserve the original scope and controls.

[Implementation order](phased-execution-plan.md#series-2--work-between-analytical-operators) ·
[Admission and acceptance](#series-2-evidence) · [Earlier controls](#execution-controls)

The second review concerns the representation passed between operators.
Use one native plan and preserve the retained work in G219, G220 and G223.
The review started from [PR 2018 at 0ebba3b39](https://github.com/depsilon/shardloom/commit/0ebba3b39f1b75a87cfe2d1e9cc8b04a3483f81e).
G231 subsequently dropped. Always compare with the immediate retained
parent on entry to a trial. Leave the original eight pre-review items
and discarded mechanisms closed.

### Where the work is

In the [G223 cases](../benchmarks/overall-workload-2026-12-22/shared-sealed-dimension-matches/cases.csv),
filter to `profile=tpch` for all 22. Require `common=True` only for
the four-engine comparison. Q01 has a DataFusion fractional-result
mismatch. It still counts in ShardLoom's own 22 and 111. The saved
numbers come from one local observation per request at four workers.

| Sum over 22 engine clocks, ms | [G216](../benchmarks/overall-workload-2026-12-22/shared-inherited-match-checks/cases.csv) | G223 |
| --- | ---: | ---: |
| Parquet | 1,523.943 | 1,506.967 |
| Direct Vortex | 2,701.756 | 2,712.978 |
| ORC | 1,997.378 | 1,978.900 |
| IPC | 1,223.714 | 1,221.334 |

Across the common 21 Parquet calls the SQL-through-Arrow totals were
1,362.361 ms for ShardLoom, 552.114 for Polars, 697.298 for DuckDB and
739.641 for DataFusion. Selecting the fastest eligible rival separately
on each call gives 550.640 ms. The six joins Q03, Q05, Q07, Q08, Q09 and
Q10 contribute 324.517 ms of the 811.721 ms difference. Q09 has the
largest absolute difference and Q16 the largest ratio. IPC still takes
1,082.131 ms on these calls. Format differences include execution effects.

These are whole-query priorities. No comparison measures a recoverable
operator cost or establishes a ranking. At the G223 total of 1,584.897 ms
for all 22 workflows, halving elapsed time at fixed overhead would require
removing 52.59% of engine time. That would reduce the entire 111-call
workflow by about 18.25% if the other 89 were unchanged. Look for work
shared with those requests. Do not set the acceptance gate from this
hypothetical calculation.

### 1. Composite suffix lookup

The [composite restriction](../benchmarks/overall-workload-2026-12-22/shared-join-components/README.md)
already reduced an independent build from 664,000 rows to 35,540.
[G229](../benchmarks/overall-workload-2026-12-22/shared-join-output-handoff/README.md)
counted 5,227,860 transferred cells in Q09, including 3,920,895 decimals.
Those counts include transfers between stages. First locate the actual
pair index and the earlier match in the same consumer. Check
[sealed inner positions](../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs),
[physical row translation](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
and [the matched frame](../../shardloom-vortex/src/local_primitives/native_relational_match_frame.rs).
Distinguish [pair filtering](../../shardloom-vortex/src/local_primitives/native_relational_join_paired.rs)
from the join that returns exact positions.

Prove complete unique parent identity, inner equality lineage, compatible
types and the same generation. Reuse a matched parent ordinal to locate
a bounded suffix bucket. Retain suffixes and physical build positions
under one grant in encounter order. Replace the composite index for
admitted plans. Never keep both or assume fixed fanout. Count hashes,
parent lookups, suffix comparisons, bucket lengths, gathers, decimal
materializations and simultaneous bytes. Include duplicate suffixes,
NULL gaps, renamed aliases, changed equality order, nonunique parents,
skew and a late invalid build. Check misses against complete coverage.

[Drop G233](../benchmarks/overall-workload-2026-12-22/shared-parent-suffix-lookup/README.md). A separate join reused 261,393 parent
positions. A single sealed directory also served the source filter.
All 192 independent answers agreed. The Parquet decision increased by
56.987 ms even though Q09 engine time fell by 5.988 ms on that input.
The data still crossed the same joined output boundaries.

### 2. Determined group fields

[Completed ranking](../benchmarks/overall-workload-2026-12-22/shared-completed-total-ranking/README.md)
reduced the Q10 prefix to 20 rows from 31,019. Before grouping, prove
each removed field depends on a complete determinant, including each
additional dimension edge. Use [credited contributions](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_group_products.rs)
and preserve the first position and physical representative through
merges. Require the determinant in the original group or an equivalent
proof in both directions. Keep order date for ties when needed. Validate
all fields and finalize losing totals before gathering display fields.
Test unmatched NULLs, several keys with the same attributes, duplicates,
late errors, unexpectedly large pinned owners and equal ranks.

[Drop G234](../benchmarks/overall-workload-2026-12-22/shared-probe-group-identity/README.md). The independent Q10 control replaced 62,234
of 93,253 full-key resolutions with a same-batch probe ordinal. It
still validated 2,049,146 cells. Without a global dependency proof,
different probe records must compare full keys. All 192 additional
answers matched. The Q10 engine saving was 0.442 ms on Parquet, and
the full workflow increased.

### 3. Weighted conditional joins

The [crossed-filter control](../benchmarks/overall-workload-2026-12-22/shared-crossed-source-filters/README.md)
still indexed 1,220,000 keys. For selective details, group qualifying
rows by exact key and group with a checked multiplicity. Stream the
opposite side and contribute its condition once per matching weight
through [match measures](../../shardloom-vortex/src/local_primitives/native_relational_match_measures.rs).
Preserve duplicate orders, three-valued predicates, checked counts and
a real group when both contributions are zero. Reject broad domains,
order dependence and unaffordable maps. Count avoided index entries
and pair visits against map updates and the reverse scan.

[Drop G235](../benchmarks/overall-workload-2026-12-22/shared-weighted-conditional-joins/README.md). The independent Q12 control reduced 1,220,000
indexed keys to 23,651 for three inputs. The original build was already
ordered. Holding the large side and testing every row against the
detail domain cost more on every admitted Q12 input. The 192 renamed
answers matched. Keep this direction closed without a way to avoid
the full reverse probe.

### 4. Ordered decimal predicates

Extend [Boolean result words](../benchmarks/overall-workload-2026-12-22/shared-boolean-result-words/README.md)
only for filter conjunctions. Bind compatible bounds on a single
coefficient, then update a TRUE selection over the required domain.
Finish each fallible segment in the original error order before advancing.
An invalid first operand at row 100 can precede a second operand at row 2.
Cover NULLs, scales, inclusive and exclusive bounds, lazy branches,
projected Boolean results, and selected versus required errors. Count
coefficient visits, validation, masks, conversions and live products.

[Drop G236](../benchmarks/overall-workload-2026-12-22/shared-ordered-decimal-filters/README.md). The 384 renamed controls passed. One
selection replaced five Boolean outputs on the independent Q06 input.
Parquet Q06 engine time fell by 10.803 ms, but the other 110 workflows
outweighed that gain. The trial runtime was removed. Keep the ordered
error controls for any different mechanism.

### 5. Private decimal width

Prove the complete coefficient interval at binding using logical
precision, signs and scale alignment. Compute separate bounds for every
addition, rescale and product. A scale-two precision-15 coefficient plus
one unit fits i64. Multiplication requires its own proof. Keep private
storage narrow only when the [next consumer](../../shardloom-vortex/src/local_primitives/native_decimal_reduce.rs)
can borrow it. Count allocation and widening copies. Keep logical types,
checked evaluation, cancellation, rounding, nulls, first errors and
Decimal128 at the public boundary. Test extrema and off-by-one limits.
Leave shared SUM and AVG trials closed.

[Drop G237](../benchmarks/overall-workload-2026-12-22/shared-narrow-private-decimal-coefficients/README.md). The next operator borrowed every narrow
buffer on the independent control. The change saved 82,184,720
cumulative value bytes across eleven calls. All 384 renamed controls
agreed. Parquet engine time for the ten exposed requests rose by 27.262 ms.
The complete workflow rose by 89.774 ms. Remove the trial runtime.

### 6. Restrict before recording

The [group-domain fixture](../benchmarks/overall-workload-2026-12-22/shared-group-domains/README.md)
sent 4,823 of 4,881,060 details into grouping. Measure the separate
[replay recorder](../../shardloom-vortex/src/local_primitive_relational_batch_replay.rs)
before changing it. Every consumer must prove the same necessary domain
over the same snapshot. An unrestricted third use vetoes deletion.
Retain only required columns and original positions after mandatory
validation. Each fact enters the average once before duplicate matches
are restored. Preserve rounding, order, spill and first errors. Report
source decode, recorded rows, retained capacity and replay visits apart.

[Drop G238](../benchmarks/overall-workload-2026-12-22/shared-restricted-replay-domain/README.md). Across the 320 controls the recorder reduced
replayed rows from 5,945,520 to 3,966,724. All answers matched. The
Parquet workflow rose by 304.461 ms. Keep G223 and remove the candidate.

### 7. Paired existence summaries

The [prior consumer](../benchmarks/overall-workload-2026-12-22/shared-chain-reductions/README.md)
still revisited detail rows. Prove equivalent witness populations and
predicates. Merge empty, one distinct identity and multiple identities
for both the complete and qualifying populations, plus the checked
number of qualifying rows. Contribute that count only for multiple
overall identities and exactly one qualifying identity. Exclude SQL
NULLs from inequality witnesses. Apply country or similar restrictions
after classification. Test all two-way splits, repeated and absent
identities, unknown predicates and duplicate dimension multiplicity
against literal EXISTS and NOT EXISTS semantics.

[Drop G239](../benchmarks/overall-workload-2026-12-22/shared-counted-inequality-witnesses/README.md). The shared population removed 2,359,296
replayed rows across 320 controls. Q21 improved, but the 111 Parquet
workflows rose by 321.317 ms. Keep G223 and remove the candidate.

### 8. Dimension chains

Compose only complete, sealed, unique relationships through the
[existing join owner](../../shardloom-vortex/src/local_primitive_relational_join_aggregate_probe.rs).
Count saved probes per constructed mapping, discarded rows and the
overlap of old and new allocations. Compare one-use keys, very selective
fact filters and duplicate chains. Retain the pairwise equality for Q05,
the opposing pairs for Q07 and the whole denominator for Q08.

[Drop G240](../benchmarks/overall-workload-2026-12-22/shared-composed-sealed-dimensions/README.md). Across the independent controls, 256,284
matches skipped a later lookup and 3,035,061 intermediate cells.
The five Parquet requests took 12.169 ms more engine time. Drop G240
and keep G223 after the full workflow rose by 367.062 ms.

### 9. Conditional decimal sums

Fold selected values directly into an independent numerator and retain
the denominator's domain. An empty input and only TRUE rows with NULL
values produce NULL. A single ELSE zero makes an otherwise NULL sum zero.
Preserve lazy evaluation, scale, exact finalization and division errors.
Count complement, restoration and CASE allocations. This differs from
[G228's grouped signed contributions](../benchmarks/overall-workload-2026-12-22/shared-conditional-group-measures/README.md).

### 10. Group identity before DISTINCT

Resolve one global group per eligible sealed row using the complete
attribute tuple before inserting membership. Merge by set union across
different parts with the same tuple and overlapping suppliers. Keep
NULL-sensitive exclusions and equal strings from different dictionaries
exact. Count group resolutions and membership probes separately.

### 11. Correlated branches

Build on [the retained branch restriction](../benchmarks/overall-workload-2026-12-22/shared-branch-join-domains/README.md).
Retain conjunctions within each arm, allow overlapping eligibility bits
and intersect with probe possibilities only for a necessary test. Keep
the full residual authoritative. Compare overlapping ranges, cross-arm
false positives, UNKNOWN values and invalid later predicates.

### 12. Stream build counts

Validate build-only conditions once, accumulate exact multiplicities
and release comment payloads at the last use. Preserve NULL-sensitive
patterns and the zero-match output of a preserved outer row. Check
duplicate matches, output order and early release under tight grants.

### 13. Reversed existence

Use a small exact preserved-side identity set and stream witnesses into
membership bits. Keep every duplicate preserved row. Finish any
independent average over its original population first. Distinguish
NULL outer and witness keys, absence and an unfinished witness scan.

### 14. Ordered detail retention

Require certified global key order across all ranges before closing
a group. Retain necessary detail only to the proved boundary, including
groups spanning several batches. Test a stalled earliest range,
oversized groups, ties, late errors and shuffled controls. Leave
[G225's general replay change](../benchmarks/overall-workload-2026-12-22/shared-completed-sum-reuse/README.md)
dropped.

### 15. Remaining populations

Check min and max summaries with all tied rows for Q02 and Q15. For
Q11 require identical validated input populations for the independent
threshold and final groups. For Q20 measure remaining payload visits
after domain propagation. Decide each mechanism separately and record
why it is applicable or declined.

### Series 2 evidence

For each mechanism, name the current caller, semantic proof, retained
parent, discriminating control and rejection conditions before coding.
Use independent renamed fixtures with dense, sparse, skewed, duplicate,
NULL-heavy and low-memory inputs. Verify answers, first errors, order,
cancel, refund, retry, late invalid values and generation changes.
Use existing [decision rules](#decision-record) and the following record.

| Scope | Record actual work before and after |
| --- | --- |
| Admission | Eligible plans, admitted plans, declines by reason and rows reached |
| Join | Build rows, indexed keys, probes, matches, rejected pairs, bucket widths and physical gathers |
| Group | Resolutions, reused identities, contributions and partial merges |
| Decimal | Coefficient visits and widths, allocated bytes, widening, validations and masks |
| Replay | Recorded rows, retained and copied bytes, visits and spill |
| Intermediate results | Rows, cells, transfers and bytes produced or removed |
| Ownership | Simultaneous backing bytes, peak reservations, lifetime, cancellation and release |
| Timing | Target subset, other TPC-H requests, remaining 89 and all 111, with each clock separate |

An unavailable counter stays unavailable. Identify fixtures separately
from the scored requests. Count work inside ordinary execution or in
separate correctness controls. Leave added counters out of timed builds.
Compare all four inputs serially and keep every individual regression.
One complete Parquet SQL-through-Arrow decision follows correctness,
ownership and resource checks. Require all 444 answers and unchanged
no-fallback evidence. A losing candidate keeps its evidence and loses
its runtime changes. No Vortex-only investigations or CPU studies.

## Series 3

The [December 31 queue](phased-execution-plan.md#series-3--physical-representation-and-throughput)
tests whole pipelines. The maintainer supplied a summary of 2,272
observations from independent C, LLVM and PyArrow experiments on x86-64
Linux. These are hypotheses for this Rust engine. The raw package was
not available here. Keep their numbers separate from local runs.

### Universal execution contract

The December 31 implementation brief supersedes the original five-step
order. This map follows the live Rust callers after closing Series 2.
One engine makes the physical choice. Providers prove access and implement
the chosen operation. A sequential provider can use ordinary native
operators immediately. Additional proofs permit specialization. A new
provider does not need a new aggregation, join or scheduler.

| Existing boundary and caller | Evidence and shared decision | Control that can disprove the choice |
| --- | --- | --- |
| `shardloom-plan/src/scan.rs` → `PreparedColumnarSource` in `universal_format_io/demanded.rs` | Keep `SourceDemand` semantic. Bind actual generation, projection, selection, order, validation, extent, workspace and replay at the held reader. `NativeIoCapability` in `shardloom-core/src/native_io_decisions.rs` describes finished work only. | Same file type, different frame, selection, borrowed owner or generation. Unknown evidence grants no permission. |
| `run_aggregate_node` → `metadata_count::complete` → `Execution::consume_metadata` and the native integer totals | Complete from exact metadata first. Let compatible blocks contribute valid values, repeated codes and checked totals before dense expansion. Keep ordinary primitive intake available before committing. Use the existing aggregate finalizer for aliases, precision, overflow and NULLs. | Unused dictionary entries, malformed IDs, dictionary resets, V1/V2 levels, mixed plain pages, late corruption, short reads, selected rows, cancellation and a repeat after failure. |
| `demanded/chunks.rs`, `parquet_decoder.rs`, `resident_columnar_coverage.rs` and bound local reads | Keep independently selected inputs under their existing physical leases. Reuse only complete evidence for the identical source, range, field and representation. Account for the full backing owner until the last borrower releases it. | Expand a projection in one session, change the generation, constrain optional credit and compare against a new session. No query answer cache or duplicate read after a cursor advances. |
| `Join::consume_equijoin` → `Join::lookup` → `RowIndex` in `native_relational_index.rs` and `native_relational_index_adaptive.rs` | Check completed probe behavior before interleaving independent bucket loads. Keep equality, collisions, NULLs, cancellation and ordered output in the existing probe. Preserve direct, run and selective maps. | Use several index sizes and hit rates, transitions, composite and duplicate keys, skew, residuals, outer joins, semi/anti joins, short tails and a late fallible key. |
| `demanded/independent.rs`, `generic_decoder.rs` and `batch_work.rs` → `batch_input`, `batch_parallel` and `scan_parallel` | Bind independent regions, exact frame geometry, `can_resize`, `handoff`, `select_region` and `Usage::admits_independent_read` separately. Use available estimates of bytes, selected rows and state with `shardloom-exec/src/adaptive_work.rs`. | Adjustable versus fixed batches, a stream versus an indexed source, a borrowed versus transferable buffer, ordered versus mergeable consumers. |
| `local_primitive_relational_ranges.rs`, `range_budget`, `range_claims` and `range_assist` | Choose existing Ranges, Yielding, Claims, Batches or Assist at admission. Separate lanes, independent units, in-flight owners, decoder continuations and operator tiles. Two queued batches can mean four owners per reader including sender and receiver. Count workspace, live chunks, worker state, merge and output once. | Compare direct and ordered work, one pending batch and admitted assistance. Stall the first owner or sink, cancel, inject late failure and run a small request after a large one. No second pool or queue. |
| `universal_format_io/first_batch_profile.rs` → `sql_local_source_runtime.rs`, `vortex_ingest.rs` and the compatibility writer | Take one bounded look at admitted values. Distinguish unknown, sampled and saturated evidence. Lower a supported objective with the same physical plan and reservations throughout `local_primitive_columnar_compat_sink.rs` and `local_primitive_columnar_compat_batches.rs`. | Compare identical, eleven-value and high-cardinality sliced decimals, NULLs, values outside i64, actual physical leaf types, empty output, memory pressure, aliases and a distribution shift. |
| `local_primitive_relational_credit_window.rs` → prepared execution, Arrow, Python and CLI consumers | Preserve the explicit fixed memory partition. For independently held projections, prove exact cumulative rows across variable batches before the completion callback certifies success. FIFO acknowledgement and last physical release are separate events. | Under/overproduction, unexpected empty batches, remaining aliases, consumer errors, early close, both credits occupied, deadline and late source replacement. |
| `native_relational_aggregate_integer_totals.rs` and `native_relational_expression_decimal.rs` | Check real release instructions under the existing thin LTO and one codegen unit. Require legal operand domains, exact semantics and full-pipeline exposure. | Signed extremes, arbitrary initialized NULL slots, sparse validity, selected-only errors, widened products, precision boundaries and cancellation. |

The [G231 trial](../benchmarks/overall-workload-2026-12-22/shared-integer-code-totals/README.md)
already visited original dictionary codes. Four wide scans used 97.341 ms
less engine time together, but the complete Parquet workflow took
193.044 ms longer. It expanded repeated IDs in scratch and supplied no
reusable input for the next projection. The new question is whether
preserving runs **and** reusable physical input can help. Compare visits,
dense expansion, actual reads and reservations on the same widening
sequence. Avoid a histogram until reuse justifies its charged counts and
touched list. [G232](../benchmarks/overall-workload-2026-12-22/shared-mixed-column-coverage/README.md)
tried merging independently retained decoded fields. Do not reopen that
staging policy. Existing native coverage must retain precedence.

The [earlier probe experiment](../benchmarks/overall-workload-2026-12-22/shared-probe-batches/README.md)
batched observations and gathers. The new control must expose actual
independent bucket reads before comparison. The [range results](../benchmarks/overall-workload-2026-12-22/shared-range-balance/README.md)
already cover pending depth and assistance. Require a previously unavailable
safe handoff or cost distinction. Leave broad assistance, speculative work,
blanket balancing and PGO out. Preserve the G224–G230 decisions, including
completed thresholds and sums, smaller reservations, conditional groups,
whole-page handoff and mixed-field validation.

The maintainer also supplied 360 independent Linux observations on a
shared PyArrow loop. Overlap helped compressed output on three inputs,
lost on others and hurt uncompressed IPC by up to 35.9%. These numbers
motivate producer and consumer controls. They cannot select by provider
name or predict a ShardLoom result. For storage, the December 31 maintainer
direction limits this pass to untimed write, reopen and read checks.
Read savings and break-even remain unmeasured. The same restriction
applies to delivery through final acknowledgment.

For every decision record reached callers, declines, boundaries of
the eligible population, work removed and added, grants, physical
retention, exact checks, unfavorable controls, observed regressions,
disposition and next dependency. Bound opportunity by the measured
eligible fraction. Even doubling an entire tenth of execution gives
at most 1.053× overall. A query's elapsed time is only an upper bound
on any one operator. No static choice follows from a file extension,
a benchmark identity or a prior execution certificate.

### Managed output

A high-cardinality Decimal128(15, 2) column with Snappy and byte-stream
splitting reduced the supplied dense and filtered medians by 38.1% and
26.7%. The eleven-value control slowed by 21.1% and more than doubled
in size. The [compatibility sink](../../shardloom-vortex/src/local_primitive_columnar_compat_sink.rs)
already budgets page and dictionary state. Choose only within that
budget and before the first page. Sample once from a converted batch.
For the first candidate, require a flat Decimal128 with INT64 storage,
enough valid samples, many distinct coefficients and stable higher
bytes. Keep the current policy on insufficient proof, repeated values,
nested fields, other widths and sparse samples. Protect field names,
order, scale, statistics, Snappy, page and row-group limits, empty
outputs and cancellation. Check abrupt distribution changes and exact
negative values. No hidden conversion or second scan. Zstandard for
remote storage, deltas for ordered keys and plain high-entropy fields
need independent evidence before a trial.

### Output overlap

The supplied compressed IPC stream improved by 17.7% against sequential
execution and 21.1% against per-batch acknowledgement. The [October
acceptance](native-output-window-integration-2026-10-19.md) concerns
a different, immutable memory workload. Extend its [actual-plan
admission](../../shardloom-vortex/src/local_primitive_relational_credit_window.rs)
only when one held, immutable source and the final row-count contract
are proved. Start with fixed-width projections. Carry the same two
credits, 4 MiB total and 2 MiB batch bounds, timeout and FIFO sequence.
A delivery credit does not release retained Arrow owners. Validate the
generation before success even after delivering the last row. Exercise
the exact limits, replacement, a stalled reader, cancellation, refusal,
arithmetic, filtering and final errors. No new producer pool, implicit
prefetch, unbounded queue or change to ordinary collection.

### Memory latency and scheduling

The supplied pipelined join gained 7.8–11.7% with complete matches and
lost 5.3–18.3% at a 5% match rate. Measure eligible calls and exact
matches on both sides of this distinction before spending scratch.
Exclude direct, run, consecutive, duplicate and unsealed cases. Keep
the existing [row index](../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
and exact comparison. If exposure warrants it, test a bounded group
of independent safe lookups with a maximum of 32 pending positions.
Use completed past probes for admission. Resolve collisions, NULLs,
first errors and publication in encounter order. Decline on low hit
rate or insufficient credit. Preserve cheap misses. No unconditional
prefetch, unsafe loads or speculative evaluation of fallible rows.

The [earlier worker observations](../benchmarks/overall-workload-2026-12-22/worker-stage-costs/README.md)
include five units on four lanes. The supplied review estimates a
67.95 ms difference between the longest and mean workers across ten
historical stages. Overlap and tracing preclude a savings estimate.
Check safe page boundaries, independent build preparation and transfer
to the next ready consumer with existing admission and remaining credit.
Test a stalled first owner, cancellation and late failure. Exclude
generic larger batches, splitting the final row group by default and
aggressive staged prefetch. CPU and worker profiling stay paused.

In the supplied trials, a 57.6% integer kernel gain narrowed to 3.0% on
a 32-column scan. A 19.9% isolated multiply gain became a 4.6% loss on
a dense scan. Check the ordinary release instructions first. Keep
signed checked arithmetic, overflow, cancellation and public precision.

### Provider inheritance

G243 establishes a starting point. The live callers above still have
different permissions. In independent renamed controls, all 88 plans
used native operators, but only eleven of the 22 cases delivered equal
scan populations across all four inputs. The ORC route copied 4,362,253,723
bytes into native intake. Owner transfer, selection and work admission
must be verified separately. These counts do not measure elapsed cost.

| Boundary | Proposed change and proof required |
| --- | --- |
| Decoder to resident source | A decoder that reserves each exact buffer in the active pool may lend that buffer under its existing lease. Preserve structural credit through the last array or slice. A batch-wide credit, unverified custom capacity, synthetic column or shortened view cannot provide this proof. Use a complete projected batch and a retained eight-byte slice as opposing controls. |
| Source demand to range execution | Separate evidence for key-first physical reads from ordinary validated selection. Use held region boundaries, covered bytes, ownership and operator requirements to choose admitted work. Keep fixed frames, cancellation, ordered release and ordinary sequential execution. Validate with a single region, short and skewed regions, partial grants and obstructed consumers. |
| Encoded values to aggregate | Prefer Vortex constant, dictionary, run-end and primitive owners. Borrow physical codes at the approved decoder boundary only while their dictionary and scratch are charged. Check mixed input and referenced entries against ordinary execution. On G243 the four wide scans used 315.966 ms of the 4,556.643 ms Parquet workflow. Their 248.886 ms of engine work is an upper bound for this kernel. Halving all four engine times, with other costs fixed, would yield at most 1.028× overall. |
| Sealed build to join | Exercise the existing exact probe with real, ordered hits, collision chains and ineligible populations. On G243 the combined engine time of the join and TPC-H families was 2,363.575 ms, or 51.9% of the complete Parquet workflow. Only one of the nine separate join controls used interleaving. Never apply that broad fraction to this kernel. |
| Profile to writer | Follow the actual sample and physical leaf through native and compatibility planning, reservation, staging, publication and reopen. Account for distribution changes and for a cheap reader. A new layout needs its own complete cost comparison. |
| Bound source to consumer | Verify the producer can prove complete fixed-width output on this generation. Follow every credit through acknowledgment and every backing buffer through final release. Compare both expensive and inexpensive consumers. |
| Release binary to decision | Reconcile compiler output, arithmetic checks and applicable complete workflows. Keep optional acceleration conditional. No worker profiling or resumed unrelated trials. |

**Decoder ownership.** A private, unchanged flat batch can report its
exact allocation multiple for this read. The ordinary intake still
validates the complete Arrow data. It can keep a buffer only if the
decoder used the receiving pool, its full capacity including padding
fits the copy budget, and it has no offset or alignment problem. The
existing payload lease follows that buffer. The native structural lease
is attached separately. IPC reads establish the proof anew on each
frame. A stored frame, prefix, synthetic field, table remap, stream,
unverified type or opaque public buffer keeps ordinary admission.

On the 64-row ORC control, copying fell from 512 bytes to zero. A final
eight-byte slice retained exactly 512 payload bytes plus structural
credit. The mixed ORC control retained nine independent allocations
including nullable text, decimal and Boolean buffers. A final slice of
its integer child kept only 776 payload bytes. The IPC control alternates
compressed, stored and compressed input. Only compressed allocations
received this proof. Complete release, cancellation, pressure and reuse
are checked in [retained.rs](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/retained.rs)
and [ipc_transfer_tests.rs](../../shardloom-vortex/src/universal_format_io/demanded/ipc_transfer_tests.rs).

#### Decisions for the integrated build

The [execution map](#universal-execution-contract) identifies callers and
reusable owners. The [control results](../benchmarks/overall-workload-2026-12-22/shared-provider-inheritance/README.md)
record production use, reserves, declines and regressions. G244 is one
integration. Its overall comparison cannot identify a separate timing
effect for each change. The decisions below distinguish implemented
behavior, correctness fixes and conditional experiments.

1. **Bind the reader once.** Prove independent offsets and exact
   extent separately. `LocalColumnarSource` combines the
   [held coordinates](../../shardloom-vortex/src/universal_format_io/demanded/source.rs)
   of every file. Incompatible or overflowing coordinates keep sequential
   access. A message count permits a directory proposal only. The bound
   projection and existing grants still have to prove ranges, staging,
   replay and exact output independently. Key-first access requires
   independently selectable payload columns, including when the key is
   hidden. No extra source pass, row dispatch or capability derived from
   a certificate. Future providers can supply the same evidence.
2. **Fold signed values where they live.** Keep metadata priority, then
   use the [same count, total and referenced bounds](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_integer_blocks.rs)
   for native constant, dictionary and run-end arrays and for original
   packed IDs, weighted runs and plain values from a held column.
   Only complete legal domains qualify. A selected subset, incompatible
   type, covered native value or low grant can decline before intake.
   Once the cursor advances, malformed levels, runs or codes fail the
   request. Preserve the charged 1,024-row tiles, cancellation and aggregate
   finalizer. Preserve compressed coverage only under the original
   generation and optional credit. Defer a frequency array. In the mixed
   control only 126 of 2,052 IDs remained after weighting existing runs,
   with 128 dictionary entries across resets. Adding a counter and touched
   list needs evidence of reuse beyond these runs.
3. **Pipeline eligible lookups.** Keep the [existing equality and collision walk](../../shardloom-vortex/src/local_primitives/native_relational_index_pipeline.rs).
   In a finished, unique inner build with at least 1,024 keys and no
   cheaper index, bind one or two infallible signed keys for a range of
   at least 256 rows. At least 56 of the first 64 ordinary probes must
   match. Those probes contribute once. Carry 16 heads on the stack, then
   compare and publish in order. Short, sparse, residual,
   duplicate, run, direct, summary and other join paths stay ordinary.
   The 8, 16 and 32 controls verify equivalence. A dense prefix can still
   be followed by misses. There is no evidence selecting a fastest width.
4. **Charge live work once.** A cursor serves several pending owners.
   The [range budget](../../shardloom-vortex/src/local_primitive_relational_range_budget.rs)
   separates a proved reader cost from each held batch, worker summary
   and task. Count four owners with two pending, three with one pending.
   Shorten the queue only to admit another region. A lending reader
   shares its cursor and waits for a free task before advancing. Keep the
   conservative per-owner cost when lifetimes are inseparable. A full
   decoder buffer can also carry its original lease as described above.
   Include IPC metadata for each allocation and its padded capacity
   in replay admission. This corrects an undercharge. Size decoder
   continuations independently of kernel invocations. Ordered, partial
   and sequential execution use the same memory and cancellation rules.
5. **Repair statistical evidence.** The [bounded profiler](../../shardloom-vortex/src/universal_format_io/first_batch_profile.rs)
   hashes full Decimal128 coefficients and dereferences dictionary values.
   Missing evidence stays unknown. At 257 distinct hashes the sample can
   provide a lower bound but no ratio. Keep the 1,024-row and 256-hash
   limits. Slices, NULLs, high bits, repeated and eleven-value inputs,
   unsupported values and saturation exercise this correctness fix.
   A partial sample never proves uniqueness.
6. **Choose a writer objective from held values.** Share the
   [bounded occupancy test](../../shardloom-vortex/src/writer_physical.rs)
   with native numeric compression probes. Collisions weaken its lower
   bound. A complete admitted probe may avoid a native dictionary. An
   eligible first batch can instead request byte separation. Providers
   without a matching implementation keep their current encoding.
   Borrow only existing host buffers. Empty writes preserve the schema.
   Correct the overcharge by reserving the translated schema once. Charge
   per retained physical leaf and row group. Use the same descriptor
   for preflight, pressure flush, submission and reporting. Wide flat
   and nested writes now fit their original grants.
7. **Lower the first physical choice.** The [Parquet writer](../../shardloom-vortex/src/local_primitive_columnar_compat_design.rs)
   requires an actual flat INT64 decimal leaf of matching precision
   10–18 and scale. It examines 512–1,024 coefficients. Each half must
   have at least 128 valid values, more than half distinct by the lower
   bound, and the full prefix must pass that test too. Require magnitudes
   below 2⁴⁸. Keep Snappy and charge 96 KiB only for each eligible interner
   that can be admitted. Under pressure allow plain encoding. The choice
   lasts for the file. A later shift to repetition can make the file
   larger. No new storage latency claim or codec tuning follows.
8. **Deliver bounded output.** Reuse the [two-slot window](../../shardloom-vortex/src/local_primitive_relational_credit_window.rs)
   only on explicit demand for a scan or projection with 1–64 outputs
   and no filter, offset, limit, spill, replay or dynamic producer.
   Immutable memory keeps the original Int64 partition contract through
   65,536 rows, including empty input. A held file must prove more than
   2,048 rows, Boolean or primitive output and enough remaining credit.
   Each batch must deliver 1–2,048 rows without exceeding the remaining
   count. Both paths require FIFO acknowledgment, exact completion and
   final validation. Two 2 MiB slots, a 4 MiB limit and a 1,024-byte
   ledger bound logical delivery. Retained aliases keep their payload
   credits. Short files and uncertain extents keep ordinary demand.
   Defer further overlap choices until consumer costs can be measured.
9. **Use proven arithmetic domains.** Keep the existing bound on the
   full decimal product when operand precisions sum to at most 38.
   Validate both operands and the output at the original scale. Outside
   the proof keep checked multiplication. Inspect the arm64 extension
   and compare full and selected results. Defer a second multiply path,
   a blanket SIMD replacement and compiler tuning. Instruction counts
   alone cannot establish their complete cost.
10. **Verify inheritance.** Check the same operators across readers
    and all five entry points. Compare movement, grants and independent
    values on generated sources. Shared execution can leave different
    scan populations and physical costs. Keep the analytical decision
    on unchanged inputs, the separate untimed writer and stream controls,
    and the stop for maintainer review. No broader rollout, new queue,
    profiling, rival run or support claim follows from this pass.

### Remaining decisions

[PR #2019](https://github.com/depsilon/shardloom/pull/2019) and
[PR #2020](https://github.com/depsilon/shardloom/pull/2020)
resolved the decisions reopened after G244. The table records the gaps
at review time. The [acceptance record](#architectural-acceptance)
links them to the final controls.

| Missing decision | Existing caller and extension | Verification |
| --- | --- | --- |
| What can this source supply and how much independent work exists? | Use the held projection, extent and reader workspace in range admission. Keep unknown sizes unknown. Bind the overlap choice before starting workers. Leave source demand, completed observations, physical boundaries and the compute pool intact. | Same work on multiple providers, capability decline within a provider, narrow and wide work, denial, cancellation, recovery and live owners. |
| Which columns benefit when only some dictionaries fit? | Extend the shared numeric probe on values already held by the writer. Lower the objective with the provider's translated schema and actual interner grants. Preserve native compression decisions for unsupported layouts. | Verify physical leaf encodings, allocation counts, single production, schema and independent readback under full, partial and denied grants. |
| Does the consumer need a second outstanding batch? | Use the existing credit ledger and observe FIFO demand only on explicitly admitted file delivery. Keep the original fixed memory partition, alias owners and final validation. | Check immediate, delayed and changing demand, error order, cancellation, short tails, aliases and final drain. |

The work kept the existing region boundaries and bounded queues. The
writer and streaming checks were untimed. A single integrated comparison
cannot attribute elapsed time to an individual decision.

#### Inheritance criteria

The review at `49411e613` separated shared algorithms from the decisions
that activate them. Use the [ten phases](phased-execution-plan.md#series-3--physical-representation-and-throughput)
to track the following requirements. Earlier integration results remain
attached to the revisions that produced them.

| Decision owner | Evidence required for completion |
| --- | --- |
| Bound source and demand | A sequential provider reaches ordinary native operators. A provider can add physical operations without changing those operators. Equivalent held evidence leads to the same decision. Different representations within one format can yield different decisions. |
| Aggregate and selection | Exact metadata, encoded contributions and ordinary values reach the same logical results and finalizer. Selection policy runs independently of physical mappings. A committed failure preserves the first diagnostic and never replays the source. |
| Range controller and buffer owners | Each consumer accounts for its actual simultaneous owners. Denial, cancellation, late error, recovery and final release hold across different reader representations. |
| Writer planning | Native ingestion and eligible exports use common value evidence. Fanout shares only observations of the same interval. Each writer independently applies its supported objective and owns its physical plan. |
| Delivery | Held exact output, original producer effects and actual consumer capabilities jointly determine admission. Complete the acknowledgment and generation barriers before certification. |
| Runtime and adapters | No completed-operation report grants permission. Physical bindings stay inside providers. All supported entry points reach the same native engine. No fallback, duplicate scheduler or implicit preparation. |
| Evidence | Identify tested production paths, conservative refusals, unsupported combinations and deferred work. Preserve the analytical decision separately from the architectural assessment. |

#### Source extent and live ownership

The [bound demand](../../shardloom-vortex/src/universal_format_io/demanded/evidence.rs)
borrows its generation, projection and selected groups. It separates
a complete population from a pruned or bounded one and from unverified
framing. A directory can establish independent reads without proving
the total. Conversely, successful text discovery can establish the
total without any offsets. A predicate, prefix, ranking pass or table
mapping prevents the use of that count for full output. The plan still
has to prove it preserves rows. Reading a directory just to activate
delivery is excluded.

The [range budget](../../shardloom-vortex/src/local_primitive_relational_range_budget.rs)
prices the live cursor once when every contributing region establishes
that separation. The same consumer decision applies to Parquet chunks
and ORC stripes. Ordered delivery holds the queued batches plus a blocked
sender and one receiver. An operator releasing its input synchronously
needs one batch. Recording, spill and combined estimates keep the
conservative charge. Lending shares a single cursor. Assistance must
fund a complete portion per lane independently of queue depth. Fixed
state, task reservations, reader limits, live memory and available
compute lanes constrain admission before the deeper queue wins a tie.
The actual leases stay with each allocation. Native ranges keep their
existing file and array owners and use the same controller.

The two-region control reads 16,386 rows through each provider.
Under the same constrained grant within each file, the direct MAX
uses two workers while the ordered scan remains serial. Both return
all expected values, including the short final batch. A one-worker
pool limit restores the deeper queue when a shallow one cannot add a
reader. The controls account for optional column coverage, reclaim it
and check final release. An indexed IPC file supplies 3,501 rows only
after a funded directory. Its addresses alone and a bounded prefix
decline. Text discovery supplies 3,151 or 32,777 rows regardless of
offsets. Provisional Avro framing supplies no exact count. See the
[range controls](../../shardloom-vortex/src/local_primitive_relational_ranges_tests.rs)
and [physical reader controls](../../shardloom-vortex/src/local_primitive_relational_source_demand_orc_range_tests.rs).
These are architectural and correctness results with no separate
performance attribution.

#### One scalar integer input

The [relational producer](../../shardloom-vortex/src/local_primitive_relational_batch_integer.rs)
claims an eligible independent input once. Complete counts and column
statistics have priority. A name-aligned file must prove every requested
field. An unavailable fact cannot be mixed into subsequent contributions.
A [bound input](../../shardloom-vortex/src/universal_format_io/demanded/integer_input.rs)
ties the ordered physical slots to a complete, unfiltered generation.
Existing native coverage wins. Denied optional credit leaves the ordinary
native producer unopened. A committed error ends the request.

The reader owns the projection mask, page and definition decoders, borrowed
dictionary and compressed chunks. The common
[destinations](../../shardloom-vortex/src/local_primitives/native_integer.rs)
check logical and valid counts against contributions, reject missing
required values and validate every range before ordered merging. The
memory grant includes those destinations, the binding and the peak
physical workspace. Existing native arrays, weighted runs, original codes
and ordinary signed values use the same exact integer state. Aliases and
COUNT, SUM, AVG, MIN and MAX finish through native scalar finalization.

The [independent test adapter](../../shardloom-vortex/src/universal_format_io/demanded/integer_input/fixture.rs)
reads real held stripes, supplies borrowed runs and nullable codes, and
leaves SQL and scheduling to the engine. Its [relational request controls](../../shardloom-vortex/src/local_primitive_relational_source_demand_integer_facts_tests.rs)
compare against ordinary intake, verify exact metadata precedence, deny
credit, corrupt a later code, change validity and extent, cancel and reuse
the prepared source with the original reservation. This fixture makes no
claim about production ORC dictionary access. Production Parquet coverage
includes original IDs, V1 and V2 pages, mixed encodings, dictionary resets
and tight grants. The 117 focused checks and release-feature Clippy passed.
No additional timing or reduction in compressed I/O is claimed.

#### Share physical evidence, region selection and late materialization

The held source binds independent coordinates, projected roots, scope, and
visibility separately. Sequential streams, record offsets, indexed messages and
complete boundaries have different proofs. The reader can price a projection
without promising exact row selection. Frame addresses give no row count.
Decoder resizing and per-buffer ownership stay with the actual decoder and
allocation. The semantic demand and completed capability reports grant no access.

A single cursor owns region advancement, extent checks and read accounting for
both direct chunks and decoded intake. Static union pruning and runtime filtering
use the same typed region proof against current held facts. A runtime key in one
of four stripes previously delivered 16 ORC rows. With trustworthy statistics
both physical readers deliver the four matching-region rows, and each still
delivers 16 when statistics are absent. An empty range of matches opens no data.
Prefixes, snapshot deletes and unsupported mappings retain their obligations.

The rank decision compares key, unavoidable directory and payload costs against
a complete read. One control admits the same 12-region key plan and a single
256-row winning region on Parquet and indexed IPC. The stream declines before
consumption. Only a proved row selector and reusable keys can admit the sparse
all-region case. Key planning binds required fields and residual obligations
before physical field resolution. Independent IPC windows under test-supplied
coordinates reach the common evaluator on 4,097 rows and reject a short key
read. Production IPC uses its proved region access. Provider code retains page
masks, frame offsets, decode and validation.

The release-feature suite passed 561 tests including `runtime_regions_use_only_the_current_held_statistics`,
`ranked_projection_binds_the_same_regions_and_refuses_unpriced_frames` and
`independent_key_windows_inherit_hidden_filter_and_selection_completion`.
One frozen attribution diagnostic stayed ignored. Release-feature Clippy passed.
The controls carry no performance decision.

#### Numeric writer evidence and one output replay

The writer previously made its file choice from the first delivered fragment.
A real fanout with 256-row fragments never reached the minimum 512 observations
even with 16,385 input rows. The first regression also exposed a missing
binding for stored decimals. The same fixture initially reported zero separated
columns. Canonical and stored coefficients now use the actual borrowed width
and the addressed validity range. No encoded column is expanded for profiling.

Both relational and primitive producers use `replay::Output` to capture the
existing credited stream, seal it, and stage each writer once. A bounded prefix
of at most 1,024 already admitted rows can be shared by root field within this
one replay. The optional working and compact vectors use native capacity
credits. Insufficient headroom or a field without accessible values leaves the
provider's existing objective. Neither an ordinal nor a saturated sample is
evidence of uniqueness. A complete probe can omit a dictionary only for the
exact valid population. An incomplete prefix may suggest byte separation on a
translated INT64 decimal or a dictionary preference under pressure. It cannot
authorize omitting a dictionary from an unrelated native block.

The default native ingest layout and eligible zoned query exports consult the
same dictionary decision. The export compressor still considers the other
registered schemes. Unknown dictionary rules, opaque arrays, constrained or
fragmented flat layouts and destinations without this objective keep their
admitted representation. Parquet binds one translated schema, actual leaf
count, per-column properties, page targets and interner reservations. Each
destination owns its own final physical choices and publication checks.

Untimed controls passed for 69 selected Rust tests and two native Python tests.
A test-only witness captured at writer construction proved the default ingest
and export decisions. Ingestion initially missed the witness even with correct
readback. Upstream Vortex and Parquet readers checked complete values, including
65,537 ingested rows, an 8,193-row sliced producer and the three-output
16,385-row replay. Python checked ordinary native export and a single fanout
over 65,537 rows with a changing distribution, sparse NULLs and wide decimals.
Only the eligible price column used byte-stream splitting. Pressure,
cancellation, staging failure and final credit release are separate controls.
Release-surface Clippy and three narrower writer/reader feature combinations
passed. The existing ignored timing exercise stayed excluded. These are
architecture and correctness results. No writer latency comparison was run.

#### Producer and consumer delivery

Removing the Python eligibility check exposed a one-shot input as an
immutable scan. The public producer test selected two credits for its three
rows. Preparation now carries the original effect on the resident owner,
including across session copies. A private decoder batch still needs its
own ownership proof. The same test now opens each producer exactly once,
delivers the three rows in order and declines overlap.

The [native admission](../../shardloom-vortex/src/local_primitive_relational_credit_window.rs)
combines an exact cardinality-preserving projection with the consumer's
requested FIFO protocol, live slots, byte limits and batch boundaries.
Direct demand and requested overlap share one execution and completion
call. Only the explicitly requested FIFO promises final acknowledgment.
The Python channel still holds one queued event plus one under consumption.
A fixed-partition consumer can accept the native memory contract. File
delivery requires variable partitions. An unknown extent, insufficient
file credit or an effectful source keeps one-at-a-time demand. No header
pass is started for delivery.

The [public checks](../../python/tests/test_native_output_window_binding.py)
exercised SQL and DataFrame projections of 5,157 CSV and Parquet rows.
Complete text discovery suffices without a record index. Both unindexed
streaming IPC and file addresses alone preserved ordinary delivery.
A held, paid row directory admitted the same indexed input, while a prefix
or changed generation did not certify success. The 26 focused Rust checks,
57 observation-feature Rust checks, six targeted binding tests, 14 Python
observation checks and release-surface Clippy passed. These suites overlap.
They include limits, retained aliases, cancellation and source replacement
after the last acknowledgment. No delivery timing was collected.

#### Source commitment and reuse

A second request after an injected ranked payload failure originally
returned an ordinary admission miss. A second read was already illegal.
The [existing source state](../../shardloom-vortex/src/local_primitive_relational_batch_input.rs)
now makes that distinction once. A ready producer can begin its original
read. Only a declared, completed replay can supply another consumer.
A committed failure rejects subsequent ranked, integer and ordinary demand
in the same execution. The original consumer error still propagates.

The integer, ranking and range decisions share the check for an already
opened cursor or a paid directory visit. An unsuccessful cost probe leaves
the original data cursor available. Its header bytes are still recorded.
Decisions consult the held source, its current use and the resource owner.
Completed capability reports only describe the resulting work. No extra
queue, source scan, allocation or retry was introduced.

The [lifecycle regression](../../shardloom-vortex/src/local_primitive_relational_source_demand_ranked_lifecycle_tests.rs)
verifies unchanged callback counts, rejected certification and recovery in a
new execution. The 92 targeted release-feature controls cover rank, integer
contributions, directory refusal, original owner release and declared replay.
The final focused check and release-surface Clippy passed.

#### Independent provider controls

The [contribution fixture](../../shardloom-vortex/src/universal_format_io/demanded/integer_input/fixture.rs)
supplies short borrowed dictionaries and repeated values from held ORC stripes
and IPC messages. It uses the normal region reader, scalar admission, checked
populations, merge and finalizer. Only this test adapter produces codes from
these inputs. The production page reader still consumes original Parquet IDs.
No IPC or ORC file acquires that ability by supplying a row count.

The [same-file control](../../shardloom-vortex/src/local_primitive_relational_source_demand_integer_facts_tests.rs)
initially failed with a funded IPC directory because the admission check only
recognized regions present at open. Exact coordinates now come from a held
region list or a validated cumulative directory. A complete demand must
cover that directory. Record offsets and discovered counts cannot substitute
for coordinates. With addresses alone or no usable workspace, ordinary
execution returns the same aliases, count, mean, sum and extrema. With both
proofs and the test adapter, the same 12,291 rows contribute runs and codes
without a relational payload batch. Final owner release returns to zero.

| Evidence varied | Shared behavior exercised |
| --- | --- |
| Complete, incomplete and inconsistent statistics | Exact facts precede value contributions. Reads with missing facts still check the requested values. |
| Validation, cancellation and credit | The ORC fixture rejects invalid codes, inconsistent validity and short input after commitment. It records one start per execution and restores the grant before the next request. Denied optional credit never starts the adapter. |
| Addresses, hidden keys and payload coordinates | [Materialization controls](../../shardloom-vortex/src/universal_format_io/demanded/contract_tests/materialization.rs) use priced Parquet and IPC regions and decline a sequential stream. The test reads the winning two-row IPC message, selects the second value and completes the staged result. Only whole messages are addressable by this reader. |
| Reader and allocation lifetimes | The same budget distinguishes direct, ordered and assisted work. Unique, already credited and unverified buffers exercise transfer, retention and copy through the last alias. |
| Destination and consumer | Numeric observations require an eligible destination. Unsupported objectives retain their admitted encoding. Exact output, eligible producer effects and FIFO capacity together allow requested overlap. |

All 122 targeted controls and feature Clippy passed. These are untimed
inheritance checks. There is no additional directory read, writer pass,
operator or runtime registration for the test provider.

#### Production entry points and providers

The [public fixture](../../python/tests/native_adaptive_resource_cases.py)
runs the same 257 input records, with shuffled order, variable strings and
nullable integers, on nine format declarations and ten physical inputs.
[All five entry points](../../python/tests/test_native_shared_provider_binding.py)
compare exact rows and schemas. The first four run in-process with process
launch denied. Only the explicit CLI case starts a binary.

| Entry | Binding that reaches the resident relational engine | Delivery exercised |
| --- | --- | --- |
| Lazy DataFrame | [Connected declarations](../../python/src/shardloom/_connected.py) bind a typed plan or SQL in the selected session. | Collect, write, direct demand and requested overlap. |
| Python SQL | [Session SQL](../../shardloom-python/src/session.rs) binds named owners and a SQL declaration. | Collect, write, direct demand and requested overlap. |
| Typed relation | The same session binds the relation and its declared inputs. [Plan preparation](../../shardloom-python/src/plan.rs) calls `prepare_admitted`. | Collect, write, early close and both delivery policies on the same prepared plan. |
| Embedded workflow | [Workflow preparation](../../shardloom-cli/src/native_runtime_workflow.rs) binds command arguments with the session grant. | Collect, write, early close and both delivery policies. |
| CLI | [Prepared commands](../../shardloom-cli/src/public_prepared_command.rs) use the same workflow preparation. SQL and typed requests converge at [native binding](../../shardloom-cli/src/public_relational_native_declaration.rs). | Collect and write. The subprocess transport rejects the explicit window before producer demand. |

For each file row below, all five entries ran two hidden-field predicates,
projection and sort. Each also ran a single-source read and a union with
direct Vortex under both 16 MiB with one worker and 128 MiB with two workers.
That gives 100 projection checks and 200 single or mixed reads. Another 80
writes combine Parquet and IPC, order the result and reopen eight output
formats at both grants. TSV is input-only in this matrix. Read and write
checks require the declared resources, a native decision report,
`fallback_attempted=false` and `external_engine_invoked=false`.
The controls remain `claim_gate_status=not_claim_grade`.

| Input | Evidence, decision and owner | Refusal or failure control |
| --- | --- | --- |
| Vortex | Held layouts and fields feed the native scan. Hidden predicates stay in scan demand. Regional aggregates and owned results retain native arrays. | Reopen individual imported fields and read results after source teardown. |
| Parquet | Held statistics, roots and physical IDs permit exact facts, staged keys or original-code reduction. The admitted reader owns selected compressed bytes. | Mixed pages, unsupported measures, corrupt final payload, rejected credit and changed generations. |
| IPC file | Priced independently addressable messages support region retrieval. The existing paid row directory can prove extent. Framing and shared backing allocations stay with the decoder. | Addresses alone decline overlap. Prefix, dictionary, small grant and replacement controls cannot invent exact coordinates. |
| IPC stream | Sequential framed intake supplies the same native operators. | No file index or implicit replay. A malformed stream fails once. |
| ORC | Checked stripe and file facts allow metadata, pruning and independent reads. Exact decoded allocations in the same pool keep their credit. | Inconsistent statistics require values. A partial view cannot inherit a full transfer proof. |
| Avro | Held record offsets can fund independent block reads. Block decoding and framing validation remain mandatory. | Provisional framing cannot certify the population. Invalid blocks, cancellation and later reuse are checked separately. |
| CSV and TSV | Checked discovery and replay can establish extent separately from offsets. A fixed-width CSV projection reaches requested delivery. | Invalid discarded values still fail discovery. Record framing alone never proves output. |
| JSON and JSON Lines | The text reader binds projected and hidden fields and keeps validation on discarded values. | Alias and compression controls check declared input rules. No independently selectable rows are assumed. |
| Iceberg, Delta and Hudi | [Table tests](../../python/tests/test_native_table_binding.py) bind a current or historical snapshot across all five entries. Mappings, partitions and deletes precede native selection, joins and aggregation. | A physical file count cannot certify visibility. Invalid snapshots and unsupported states fail before publication. |
| In-memory Arrow and native arrays | SQL, typed declarations and DataFrames hold immutable memory, native results or Arrow owners. Only verified buffers move. The other entries accept declared values through [command inputs](../../shardloom-cli/tests/public_memory_inputs.rs). | A process cannot borrow a live Python object. Exhausted credit, conflicting names and aliases preserve owner lifetimes. Constant, dictionary, run-end and primitive reduction are exercised directly in Rust. |
| External batches | [Typed declarations and SQL](../../python/tests/test_native_input_ownership_binding.py) bind factories before demand. [DataFrame and SQL terminals](../../python/tests/test_native_binding.py) preserve order, close and original effects. | A live callback cannot be supplied as workflow command arguments or a CLI pointer. Denial precedes demand. Cancellation, close and late exceptions prevent publication, preserve retained results and permit a new execution. |

[Delivery controls](../../python/tests/test_native_output_window_binding.py)
retain a batch across early termination and session close. Both a typed
projection and an embedded workflow subsequently complete direct and FIFO
consumption of 5,157 rows with the same preparation. The final alias releases
the remaining credit. Ordinary collection has no consumer acknowledgment.

The focused public run passed 79 distinct Python tests and seven CLI memory
tests. The [physical controls](#independent-provider-controls) exercise grant
denial, cancellation and recovery at their shared owners. The table records
representative paths. The shared owners carry the fault injection tests.
Only supported physical operations are admitted. No new transport or
reader was registered.

#### Writer admission after G244

The original grant treated all dictionary candidates as a unit. On
two separate six-leaf controls at 3 MiB this left zero dictionaries.
The [writer](../../shardloom-vortex/src/local_primitive_columnar_compat_design.rs)
now subtracts the first conversion and footer requirement from available
credit and keeps the existing one-eighth cap. If every candidate fits,
the provider keeps its ordinary policy. Otherwise, consider flat integer
and decimal leaves with a repeated domain in schema order. The shared
probe compares up to 16 exact values, including high bits, and requires
at least 128 valid rows in each half. With at most four bits per code,
the prefix can support a compact dictionary without assuming how often
any future data will be read. Distributions can change after binding.

Reserve the optional index list before storing any preferences. Charge
each selected interner to the same writer owner at 96 KiB. Concurrent
denial leaves the writer on plain encoding for those candidates.
Byte separation keeps its separate INT64, schema and diversity checks.
The native Vortex probe accepts all canonical decimal widths through
128 bits for the existing proof that a dictionary cannot win. No new
provider, codec or second read is involved.

The [persisted controls](../../shardloom-vortex/src/local_primitive_columnar_compat_design_tests.rs)
now observe two dictionary leaves on each 3 MiB input. A second control
with zero, one, two, three and five available slots selected zero, one,
two, two and five interners. Checks cover high bits, hash collisions,
slices, NULLs, nested leaves, a distribution shift, physical column
metadata and final release. Keep the admission change for review.
No elapsed storage cost or change to existing input files follows.

### Series 3B

The December 31 review identified seven gaps in the implementation measured
by G245. Keep the measured revision and its disposition unchanged. The
[Series 4 plan](universal-physical-execution-parity-2027-01-01.md) inherits these
changes and extends their tests. The following controls are untimed.

| Boundary | Implemented owner and decision | Counterexample and limit |
| --- | --- | --- |
| Staged selection | `early_filter_inventory` and the range budget account for projected keys across a whole group, positions, descriptors, decoder and live output. The existing pool funds the interval before the key cursor. | Two compressed 1,048,576-row groups reproduced a 5 MiB reservation failure. The same query completes by declining staging before the read. Ample credit exercises staging. Further overlap and failure controls belong to §12. |
| Observation interval | `writer_physical/prefix` uses the actual midpoint. The pending encoder in `local_primitive_columnar_compat_design` can retain fewer than 1,024 rows across short frames under the live grant. Decimal coefficients keep their logical identity across narrower copies. | Previously 512 rows split into 512/0 on replay. Irregular direct frames and replay now match whole inputs at 511, 512, 600, 639, 640, 1,023, 1,024 and 1,025 rows. Tests inspect persisted encodings and reopened values with full, partial and denied interner grants. Insufficient prefix credit seals the observed interval early. |
| Fanout | Prepared sinks declare no request, a complete probe or a prefix. `local_primitive_relational_output_replay` combines compatible requests and seals evidence for the one captured result. | Native and Parquet writers lower independently. A truncated observation cannot justify a full-domain native decision. Missing credit leaves the ordinary writer available. |
| Explicit preparation | `demanded/complete` binds ordered region work, continuation and first-frame profiling. `generic` distinguishes query, preparation and public export. Allocation-level proof survives only matching projections and pool identity. | Same-pool ORC preparation originally copied 126,843 bytes. Prove held payload transfer independently of query eligibility. Sequential IPC, text, mixed or unproved buffers keep validated intake. A reader capability never grants an arbitrary buffer. |
| Projected reads | `projected_selection` binds physical operations to the real shared preflight, cost, selection and completion path. `parquet_decoder` supplies the physical implementation. | The independent message adapter opens held IPC regions through that boundary. Production IPC has no equivalent key-first claim. Missing evidence declines before commitment. |
| Mixed providers | `native_adaptive_resource_cases.py` identifies the two operands with asymmetric keys, payloads, NULLs, framing and deterministic order. | Missing, duplicated and exchanged inputs change the oracle. The five entry points cover 300 reads including joins, 80 write/reopens and ten fanouts. These cases establish the exercised combinations only. |
| Interfaces | Rust `OutputConsumer` carries the actual proof from Python stream and CLI producers through relational Arrow and batch forwarding to the existing ledger. | The unpublished Rust callback changed from Boolean to typed. No supported workspace caller needs a Boolean overload. Keep a single contract, explicit activation and the public transports. |

`retained_projected_keys_preserve_hidden_filter_key_and_release_baseline` exercises
both projections under one and four worker grants. The regression test
`fixed_key_geometry_does_not_inherit_a_prior_groups_width` isolates
a second admission error. With feedback from a wider earlier group, a later
window could contract after the reader priced its descriptors. Key windows now
bind the priced geometry before opening the group. Other decoder continuations
still adapt. The two controls check distinct lifetimes.

Physical branches remain at provider boundaries. `admission` and dataset
manifests resolve declarations and identity. `generic_decoder` constructs
physical cursors. `projected_read` binds costs and retrieval. Integer pages
interpret physical schema, codes and levels. Each sink translates schema and
encoders. Source and destination labels report those implementations.
Selection, staged memory, ingestion eligibility, observation scope and FIFO
admission must use supplied evidence. Completed telemetry cannot grant them.
The decisions below apply to the original Series 3 revision.

### Architectural acceptance

The [final build](../benchmarks/overall-workload-2026-12-22/shared-physical-execution-decisions/README.md)
closes the [ten steps](phased-execution-plan.md#series-3--physical-representation-and-throughput)
for the existing execution contract. Each decision below has a production
caller and an executable control. A missing proof rules out an optional
operation before consumption. A failure during execution ends that request.

| Requirement | Evidence and boundary |
| --- | --- |
| Sequential access and incremental capabilities | [Five public entry points](#production-entry-points-and-providers) give a sequential IPC stream and an indexed file the same relational work. A file can independently supply addresses, costs or a funded row directory. Only the proved properties apply. |
| Equivalent facts and shared aggregate semantics | [Scalar intake](#one-scalar-integer-input) and [independent controls](#independent-provider-controls) converge on the same native finalizer for metadata, original codes, runs and values. Test adapters supplying codes for ORC and IPC do not grant those readers production code access. |
| Selection, completion and error order | [Priced key and payload decisions](#share-physical-evidence-region-selection-and-late-materialization) keep mappings inside readers. IPC can retrieve winning messages. Exact row retrieval needs a separate proof. A [committed failure](#source-commitment-and-reuse) cannot reopen a producer. |
| Resource grants and lifetime | [Two readers under one grant](#source-extent-and-live-ownership) distinguish synchronous reduction from ordered delivery. Credit for a retained alias survives the last acknowledgment. |
| Writing and delivery | [Ingestion, export and fanout](#numeric-writer-evidence-and-one-output-replay) share eligible numeric evidence. Each destination owns its encoding and reservations. [Delivery](#producer-and-consumer-delivery) requires both the original producer and an explicitly capable consumer. |
| Engine boundaries | [Bound evidence](#source-extent-and-live-ownership) comes from the current owners. Completed observations describe what happened. The public matrix uses the existing Vortex engine, range scheduler and memory pool. No implicit conversion pass, extra scheduler or external execution was added. |

The [comparison and verification](../benchmarks/overall-workload-2026-12-22/shared-physical-execution-decisions/README.md#verification)
record the release build, tests, files and scope. Provider-specific
read costs and legal physical operations still vary. A new provider must
bind its generation, mappings and owners and demonstrate each operation.
This work adds no file format or public transport. The CPU and worker
studies remain paused. Public support claims are unchanged.

### Series 3 evidence

For G244 the [December 31 decision](phased-execution-plan.md#series-3--physical-representation-and-throughput)
groups all ten steps into a single build. Verify each change independently
without timing, then run the 111 statements once per input. Preserve the
ordinary comparison below and the complete implementation for review
even on a tie or loss. The maintainer authorized no separate writer or
stream timing. The untimed file and delivery checks establish correctness,
resource use and physical reach only.

- For newly written output, use separate deterministic sources and
  destinations. Compare the retained writer and candidate under equal
  limits. Check payloads independently, page metadata, generation and
  peak leases. Check write and reopen separately. Verify the same
  dense and filtered calculations on both outputs.
  Preserve the original replay files and every unsuccessful observation.
- For an opt-in stream, verify every returned value and final status.
  Compare the same consumers with ordinary demand and bounded overlap,
  including completion after the final acknowledgment. Keep this separate
  from collection, persistence and one-time preparation.
- Shared changes affecting ordinary collection use the [frozen
  decision](#decision-record) against the retained parent. No CPU
  campaign, new competitor calls, blanket repetitions or change in
  precision, memory or fallback policy. A resource or correctness
  failure invalidates the candidate irrespective of its timing.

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
