# What the ClickBench work can still teach the shared engine

December 22, 2026 · [Item 20](phased-execution-plan.md#remaining-work-within-item-20) · RFC 0044

**The main opening is between operators.** The engine already owns selected
rows, dictionary codes, match positions, compact group pages and bounded
ordering. A few of the older techniques depend on a physical Vortex file.
Others already have an equivalent in the shared reducer. The first question
for an optimization is where a validated fact or an owned buffer stops
being usable by the next operator.

In the saved diagnostic, six queries reached join probes. **Zero of the
six** recorded a chain considered by the existing direct join aggregate.
That distinction matters. A faster hash lookup alone cannot remove the
cost of producing another set of joined values. Start by investigating the
projection and validation boundaries around those joins. Use the operator
trace to price that work before choosing the implementation order.

## Which historical run was last?

The later preparation-contract run finished on **November 3 UTC**.
The earlier strategy extract covers the fastest prepared run among these
three. The [complete records](../benchmarks/overall-workload-2026-12-22/shared-execution/full43-history.csv)
give the individual clocks and result digests. Each pass executed each
statement once over 99,997,497 input rows with a 24 GiB limit and up to
12 workers. Every result digest agrees across the three archived
summaries, with 381 delivered rows per pass.

| Input and revision | Full43 engine, s | Under 1 s | Under 100 ms |
| --- | ---: | ---: | ---: |
| Direct Parquet `448653dd2` | 528.630235292 | 13 | 4 |
| [Prepared Vortex `f0bf6d46e`](../benchmarks/evidence/native-adaptive-prepared-full43-2026-11-02.json) | 40.592222712 | 25 | 10 |
| [Later prepared Vortex `d8c433fe8`](../benchmarks/evidence/native-preparation-contracts-2026-11-02/acceptance.json) | 44.580467538 | 24 | 10 |

The [later decision](../benchmarks/native-preparation-contracts-2026-11-02.md)
included preparation. Q6 crossed one second, from 0.982684208 to
1.002637667 s. The runtimes differ. The submitted text differed from
the stored corpus on 35 direct and two prepared statements, including
the prepared byte differences on Q28 and Q29. Do not divide these
totals to estimate a format effect or compare them to today's 111.

The [strategy extract](../benchmarks/overall-workload-2026-12-22/shared-execution/last-full43-strategies.csv)
matches the **earlier** prepared record. The reports mark 26 filter
pushdowns, Q1 metadata, Q7 footer completion, different DISTINCT
reductions on Q9–12 and Q14, deferred measures on Q22–23 and Q31–33,
and final-winner materialization on Q24–27. The two prepared runs agree
on the recorded output strategies and partition counts. Seven requests
report 64 partitions. Q19 changes its projected time field to a prepared
minute value. Empty fields do not prove a kernel ran.

For a tighter source comparison, the [same-build probe](../benchmarks/evidence/native-source-strategy-probe-2026-11-02/acceptance.json)
checked seven statements and 46 output rows per input. It took
98.624293789 Parquet and 9.732908874 prepared Vortex engine seconds.
Q19 and Q34 account for 74.8% of the net difference. Q3 went the
other way. Check the derived field and complete-key ownership
separately. A partition label or a fast fixture cannot prove either
in an ordinary request.

The [history inputs](../benchmarks/overall-workload-2026-12-22/shared-execution/history-inputs.json)
record source revisions and checksums. The [offline tests](../../python/tests/test_query_surface_historical_evidence.py)
reconcile the prepared results against checked-in receipts, including
all 43 answer digests, and the direct total against the reference
observation. The original direct per-request summary is local. No
historical pass was rerun. The [shared group controls](../../python/tests/native_group_reach_cases.py)
use independent generated data, ordinary source names, late winning
groups, a derived minute and signed totals. They check full answers and
requested source fields through five public entry points on Parquet,
IPC, ORC, direct and prepared Vortex. All 125 results agreed. For
ranked counts, filtered counts and counts grouped by a derived minute,
both Vortex inputs reported the native `SimpleAggregate` certificate.
Its identifier includes `scalar` even for these grouped results. The
other inputs reported relational batches. First-occurrence groups and
mixed measures reported relational batches on all five inputs. Each
layout and shape agreed across entry points.

This difference matters for the next transfer. A faster relational
group index can help only when that consumer runs. Test its eligibility
at the shared key or measure owner and verify which provider uses it.
A matching result does not establish use of a historical kernel.

## How to use a prior implementation

Start from the latest retained shared engine. Keep current correctness
fixes and subsequent performance gains intact. When a mechanism is
already connected, extend the evidence or its regression tests. When a
connection is missing, use the historical implementation as a worked
example for **a new trial** in today's owner. Do not restore an older
branch, replace a current operator with its historical version, add a
parallel route or add its old timing savings to the current result.

A small wiring correction that changes execution receives the same
checks as a new implementation. Keep the actual immediate parent and
candidate identifiable. Advance the reference only on a verified
improvement across all 111 SQL-to-Arrow calls. Preserve a losing result
separately and continue from the unchanged retained parent.

## What was checked

- [History index](../benchmarks/overall-workload-2026-12-22/shared-execution/history.csv)
  pins 213 first-parent changes at or before `a4209a3d7`. The original
  query set and coverage checker are already in `9b54669e1` (#1301).
  The abbreviated subjects and branch labels in the index are for locating diffs.
  One topic per change is a reading aid. A path or message hit can be a
  test, runner, documentation update or historical result.
- The path search found 79 changes and the message search found 33.
  After removing overlap there were 88 unique hits. Another 125 changes
  connect early mechanisms to the later shared operators, controls and
  ordinary public requests. The index does not imply 213 retained
  optimizations. Unmerged local experiments are covered only where the
  repository has a decision record.
- Inspect the first-parent diffs, including the restoration in
  `c069aff9d` that kept residual columns during recount. Check today's
  callers, the [October decisions](native-engine-optimization-acceptance-2026-10-23.md),
  [November inventory](native-optimization-inventory-2026-11-13.md),
  [public request checks](native-request-optimization-coverage-2026-12-12.md)
  and [source-aware review](source-aware-execution-review-2026-12-13.md).
  Do not infer current reach from the original PR title.
- Compare the SQL shape of all 111 [Parquet requests](../benchmarks/overall-workload-2026-12-22/README.md)
  with admission conditions. Only the 15 independently checked diagnostic
  captures supply operator-level observations. They used the earlier
  instrumented native source corresponding to `427d9dcc6`. The subsequent
  [first-use change](../benchmarks/overall-workload-2026-12-22/first-use/README.md)
  kept the scored native binaries identical. The instrumented executable
  remains separate.

Reproduce the named history searches in a full clone. Use `git diff
<commit>^1 <commit>` for a merge as well as for a single-parent change.

```sh
git log --first-parent --format=%H a4209a3d7 -- \
    '*[cC]lick[bB]ench*' '*[fF]ull43*' '*[qQ]19*' '*[qQ]33*' \
    '*[qQ]29*' '*[qQ]3[456]*'
git log --first-parent --format=%H -i --grep='clickbench\|full43\|\bq[0-9]' a4209a3d7
```

## Where the paths meet

1. Python [plan collection](../../shardloom-python/src/plan.rs) calls
   [`execute_native_with_inputs`](../../shardloom-cli/src/native_runtime_operation.rs).
   Typed and SQL declarations use the same prepared native operation.
   Entry points can differ in how they describe a source and consume the
   completed result. Retain one binding, execution, budget and certificate.
2. [Source registration](../../shardloom-vortex/src/local_primitive_relational_bind.rs)
   keeps a prepared local columnar input in `batch_sources`.
   `SourceIndex::Batch` becomes `ScanSource::Batch`. The
   [provider view](../../shardloom-vortex/src/local_primitive_relational_provider_view.rs)
   requires `ScanSource::File` for an equivalent Vortex file kernel.
   Consequently the old file scanner cannot be assumed to run on Parquet.
   A decline before consumption leaves the bound relational operation
   responsible for execution. Never replay consumed input on failure.
3. [Source demand](../../shardloom-vortex/src/local_primitive_relational_source_path.rs)
   carries projections, transforms and safe probe constraints.
   [Batch admission](../../shardloom-vortex/src/local_primitive_relational_batch_parallel.rs)
   checks the current grant before independent ranges run.
   [`run_aggregate_node`](../../shardloom-vortex/src/local_primitive_prepared_relational.rs)
   handles exact metadata counts, spill, list reduction, position-based
   joins, parallel scans and ordinary batch consumption under one bound
   operation. The shared [aggregate](../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs)
   owns state, ordered merges and finalization.
4. The [file aggregate](../../shardloom-vortex/src/local_primitives.rs)
   can select [count workers](../../shardloom-vortex/src/local_primitives/aggregate_count_workers.rs)
   and [winner-only DISTINCT](../../shardloom-vortex/src/local_primitives/winner_distinct.rs).
   Leave layout inspection at that boundary. Move reusable *semantics*
   such as an exact key identity, a checked selection or a contribution
   count into the bound consumer only where a second consumer needs it.

## Ten work items

| Item | Historical idea and current proof | Next test or decision |
| --- | --- | --- |
| 1. First use | #1411, #1593, #1656, #1733 and #1851–52. The [lazy model prototype](../benchmarks/native-expanded-shared-mechanisms-2026-11-04.md) broke fresh type hints and source inspection. The new public surface keeps plan metadata native and defers optional services. | **Completed first.** Keep the introspection and binding tests. The first PyArrow import is still visible. Leave row delivery closed. |
| 2. Selection and demand | #1334–35, #1424, #1613, #1626, #1629, #1722–23 and #1737. The shared reader accepts demanded fields and positions. Packed masks appeared in six captures. | Carry the same selection across filters, expressions and reduction. Record selected positions, decoded rows and physical bytes separately. A rejected index probe alone saves no file read. |
| 3. Join to aggregate | #1594, #1695–96, #1746, #1767, #1809, #1867 and #1878. Exact integer directories, membership, validated probe rows and position aggregation exist. Six probe captures used zero direct aggregate rows. | Test computed measures over existing matched rows. Check both duplicate and unique builds, nullable outer matches, residual predicates, dictionary changes and overflow. Preserve ordinary fanout when uniqueness cannot be proved. |
| 4. Late materialization | #1359, #1424, #1656, #1738 and #1815. Hidden validation and output ownership can differ. The ranked operation can validate a key prefix before copying payload. | Reuse proofs for the same source generation and selected coordinates. Require the same first invalid value, including malformed losers and unselected output fields that must still be validated. Measure payload cells, retained bytes and actual reads separately. |
| 5. Compact groups and measures | #1337–38, #1426, #1447–48, #1451, #1454, #1467, #1493, #1615, #1618–19, #1627 and #1790. The [compact table](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_compact.rs) already holds typed states. | Test binding a validated typed block once across compatible decimal expressions and several measures. Never reorder floating updates or combine distinct values by adding overlapping counts. |
| 6. Dictionary and DISTINCT | #1427–28, #1452, #1484–88, #1566, #1573, #1724, #1854 and #1876. Four captures entered code preparation. [Exact merging](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_distinct_merge.rs) already unites overlapping groups. | Check whether the same domain is revalidated or rehashed on a change of owner. Reuse per-domain identity only with complete value equality across epochs, slices and NULLs. Use a changing dictionary as the adverse case. |
| 7. Ordered output | #1352, #1461, #1594, #1656, #1738, #1792 and #1816. Bounded prefixes and completed-group ordering already exist. In the wide Top-K trace the prefix validator saw 5,000,000 rows. | Preserve stable ties, offsets and hidden errors. Separate the cost of decoding projected columns from copying winners. A prefix validation count does not prove payload was read twice. |
| 8. State ownership | #1362, #1464, #1526, #1643, #1651, #1739, #1856 and #1870. Existing worker grants, Capillary memory leases and PulseWeave decisions bound the operators. | Admit work from actual range size, overlap and pressure. Verify credit through last consumption, cancellation, failed growth and recovery. Require evidence of a wait before changing scheduling. |
| 9. Layout and ingest | #1344–49, #1358–60, #1368, #1420–26, #1460–63 and #1492. Derived fields, text layout, compressed blocks and source dictionaries have different admission requirements. | **Park the writer.** Use existing evidence only when the source proves the transform and generation. Revisit with independently read-back files in a separate writer decision. |
| 10. Generality | #1301–05, #1331, #1497, #1500, #1593, #1733 and #1881. Coverage scripts, query names, timed controls and preparation recipes have no place in runtime dispatch. | Require ordinary renamed schemas, changed batch boundaries, source permutations, independent expected results and equivalent public entry points before scoring a change. |

## What transfers from the named queries

The query numbers below identify the old ClickBench records. A TPC-H
query with the same number has a different plan.

| Historical work | Safe transfer to a shared consumer | What rules out a direct transplant |
| --- | --- | --- |
| [Q19, #1447](q19-complete-key-partitions-2026-09-19.md) | Partition by the **complete key** before reducing. The [three-key workers](../../shardloom-vortex/src/local_primitives/triple_count_workers.rs) reconcile dictionaries and preserve tie order. | A numeric key, minute and text count is a specific shape. Neither an arbitrary composite key nor the most common key in a single batch proves the global winner. |
| [Q33, #1448](q33-exact-partition-reduction-2026-09-19.md) | A sample can select a storage strategy. The [pair workers](../../shardloom-vortex/src/local_primitives/pair_partition_workers.rs) still reconcile late duplicates and complete keys. | The four `pair_group` requests use SUM ordered by the keys. The old COUNT-ranked late-measure rule cannot be assumed. |
| [Q36, #1451](q36-weighted-integer-partitions-2026-09-19.md) | Pass completed integer counts as weights, then select from **complete partitions**. Compare [weighted counts](../../shardloom-vortex/src/local_primitives/numeric_count_partitions.rs) with existing shared count pages before adding storage. | One partial winner per input chunk can lose the true winner. Counts cannot replace ordered floating sums, arbitrary measures or overlapping DISTINCT sets. |
| [Q29, #1452](q29-utf8-dictionary-validation-2026-09-20.md) | Validate a new UTF-8 key once and reuse its hash and validated bytes after proving full equality. Continue to check new domains. | The earlier owned-count rewrite was dropped. Hash equality, an integer code or a reused address alone proves neither identity nor validity. |
| [Q34–35, #1427–28](q34-q35-reconciliation-screen-2026-09-20.md) | An exact first-pass histogram can avoid a recount where every retained count is proved. Preserve exact refinement when its credit runs out. | The later growth-only, arena-only and validation-only ideas were dropped. `text_int` orders by composite key. A string-frequency shortcut changes that operation. |
| [Closed source order, #1453](source-order-candidate-filter-2026-09-20.md), [#1454](compound-group-storage-2026-09-20.md) | Once admission is closed, a cheap component can reject impossible matches before visiting text. Keep updating admitted groups. Compact pages can store the exact survivors. | An ordered or HAVING-dependent result can still admit a late winner. The same rejection cannot skip a required validation. |
| [Winner-only DISTINCT, #1485](winner-only-distinct-screen-2026-09-29.md) and [mixed workers, #1486](mixed-distinct-worker-screen-2026-09-29.md) | A second measure may be deferred only if it cannot change membership or order. A mixed partial retains the original fold order. | **Zero of six** `COUNT(DISTINCT …)` requests fit the old winner-only contract. Positions 9, 20, 47 and 85 are scalar. Position 59 filters groups and orders by day. Position 105 orders by the distinct result itself. |
| [#1487](dense-string-count-screen-2026-09-30.md), [#1488](dictionary-preparation-screen-2026-09-30.md) and [#1493](performance-post033-intake-2026-09-30.md) | Dense pages, bounded dictionary preparation and once-per-block numeric dispatch are useful where the same owner survives. | Do not duplicate existing cached hashes, preunion or providers. Require the trace to identify a repeated transition or a missing consumer. |

## What stays out

- The explicit [Parquet reference recipe](../../shardloom-vortex/src/native_artifact_parquet_readback.rs)
  checks seven derived fields for ClickBench preparation. Layout names and
  benchmark-specific semantics stay in preparation and oracle code. The
  ordinary source profiler has negative tests for misleading field names.
  The removed dashboard and old fixed worker floor are not runtime targets.
- Keep the [forced dictionary](source-dictionary-screen-2026-09-26.md),
  [forced FSST](fsst-consumer-screen-2026-09-26.md) and
  [duplicate packed predicate](packed-numeric-provider-screen-2026-09-27.md)
  proposals closed. The later [FSST consumer](native-fsst-consumer-2026-11-15.md)
  can reject impossible candidates on an already admitted representation.
  It does not justify rewriting the input.
- Preserve the initial failed existence-join control and the revised
  [retained exact-key implementation](native-engine-optimization-acceptance-2026-10-23.md#final-coherent-acceptance).
  Keep complete comparisons on hash collisions. The original
  validation-skipping sort copy and the duplicate
  [dictionary expression](shared-domain-expression-audit-2026-09-26.md)
  remain excluded.

## Proof and remaining work

The [observations](../benchmarks/overall-workload-2026-12-22/shared-execution/reach.csv)
record positive span entries and certificate counters. A span proves the
function was entered. A branch may still decline. For example, direct
join aggregation only records a considered chain when sealing starts.
The [admission code](../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
walks plain projections and position-capable joins. The
[measure check](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_matches.rs)
excludes decimal source and output measures. The captures establish zero
direct consumption. They do not identify every individual reason for a
decline. The position-only path is valid for other ordinary queries.

All 44 [ordinary controls](../benchmarks/overall-workload-2026-12-22/shared-execution/controls.csv)
passed on `a4209a3d7` with 28 Vortex library cases, one CLI case and 15
Python methods. They cover public grouping, DISTINCT, nullable and duplicate joins, metadata
counts, pruning, staged reads, error ordering and bounded output. The
[shared Python cases](../../python/tests/test_native_shared_provider_binding.py),
[grouped-state cases](../../python/tests/test_native_grouped_state_binding.py)
and [bounded ordering cases](../../python/tests/test_native_bounded_ordering_binding.py)
use independent small fixtures. The native controls include invalid losing
keys, an actual global winner outside every chunk's top one, dictionary
changes, pressure and late duplicates. The CLI test checks real parallel
aggregate and early-filter counters. The Rust library checks used
`--profile ci-native --features release-user-surfaces`. The Python tests
used the first-use source with the retained native extension and CLI.

For a change to proceed, record an eligible positive control and an adverse
decline, verify actual work removed and preserve complete answers, resource
limits, cancellation and deterministic errors. Run a single scored pass
over the same 111 Parquet cases after validation. A lower complete sum of
SQL declaration, collection and Arrow return against the last retained
build wins. Keep setup and engine clocks separate. Retain the independently
verified cast in the local decision and exclude it from rival ratios. Use
saved rivals only. This review changes no runtime policy, input recipe,
competitive gate or performance reference.
