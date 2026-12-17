<!-- SPDX-License-Identifier: Apache-2.0 -->

# What ordinary ShardLoom requests spend time doing

December 17, 2026 · diagnostic evidence for [item 20](phased-execution-plan.md#remaining-work-within-item-20)

**Fresh DataFrame requests spend most of setup compiling Python source.
Large prepared joins spend substantial time converting text they will discard.**
The narrowest fix is different in each case. The first needs less code on the
import path. The second needs a proof about specific rows in a specific native
array. Neither requires a second execution path.

These are [84 instrumented observations](../benchmarks/evidence/native-request-costs-2026-12-17/requests.csv).
They explain where to look. Use uninstrumented requests for decisions about
speed. The [phase plan](phased-execution-plan.md#remaining-work-within-item-20)
owns the order and acceptance criteria.

## Two findings to follow to their owners

### The hidden join values

Prepared Vortex request 791 joined five million fact rows to an entity table,
grouped the matches and returned 31 rows. The measured engine interval was
1,344.202 ms. [The recorded stages](../benchmarks/evidence/native-request-costs-2026-12-17/observations.csv)
and [their callers](../benchmarks/evidence/native-request-costs-2026-12-17/consumers.csv)
distinguish three different costs.

| Active on at least one instrumented thread | Calls | Elapsed ms |
| --- | ---: | ---: |
| Hidden value validation, including children | 24,420 | 1,219.241 |
| Payload text conversion inside hidden validation | 6,898 | 972.405 |
| Vortex offset reads | 617 | 23.107 |

The middle row sits inside the first. A further conversion took 1,542 ns
under final top-k. Together they account for all 6,899 payload text
conversions. The text conversion family was the only observed family for
356.401 ms. This is elapsed coverage across threads. Reads can overlap
conversion and include waiting. None of these durations predicts the gain
from changing a particular encoding or the cost of physical disk access.

The [match frame](../../shardloom-vortex/src/local_primitives/native_relational_matches.rs)
walks columns in order. A matched value can owe a validation even when it
never reaches a key, a measure or the output. The [bound column](../../shardloom-vortex/src/local_primitives/native_relational_match_source.rs)
already remembers some successfully checked build rows. The [shared validator](../../shardloom-vortex/src/local_primitives/native_payload_validation_typed.rs)
can inspect selected offsets, dictionary entries and views. A failed proof
goes through the existing value checks. Query errors remain observable.

The trace establishes ancestry. It has no field labels at the conversion
site. A file containing FSST, OnPair and dictionaries cannot tell us which
values reached that site. The missing observations are source and field
ordinal, physical encoding at selection, validity mask, row coordinates,
proof result and conversions per batch. A proof can apply only while
the owner, generation, validity and covered positions still agree.
Malformed unused dictionary entries must stay unobserved. An invalid
selected value must fail in the same order, even when later discarded.

### Six declarations for one action

The [DataFrame adapter](../../benchmarks/traditional_analytics/query_surface/adapters.py)
constructs two file inputs, an equality join, a scoped projection, a grouped
sum, a sort and a limit. The [connected graph](../../python/src/shardloom/_connected.py)
batches contiguous typed operations and sends string expressions to the
[SQL binder](../../python/src/shardloom/_relational_sql.py). Every one of
the twelve traced DataFrame joins had this sequence.

| Stage | Why the declaration exists | Boundary to test |
| --- | --- | --- |
| Typed, typed | One native scan per source | Keep a single owner for each source and its lifetime. |
| SQL | The join condition is a string | Preserve scope and the right binding. |
| SQL | The projection renames fields on both sides | Keep alias order, ambiguity and unknown-field errors. |
| SQL | The grouped sum is supplied as an expression string | Preserve the aggregate type, NULL rules and whole-stage binding for mixed expressions. |
| Typed | Sort and limit share a native relation | Retain tie order and the declared null policy. |

Each action had one native session, admission, bind, compile and execution.
There is no evidence of six executions. The SQL binder itself accounted
for 4.48 ms over these twelve joins. A large setup improvement needs a
different intervention. Any consolidation belongs in the existing graph
and Rust binder. Keep the submitted strings and compare against both the
direct SQL and typed relation actions. Adding a special parser for a test
query would leave the general problem intact.

These [small Parquet controls](../benchmarks/evidence/native-request-costs-2026-12-17/observations.csv)
have identical case and answer digests across interfaces. Each number is
one observation in milliseconds. Declarations can move between setup and
collection across interfaces. Compare the complete action as well.

| Request and interface | Setup | Collect before engine | Engine | Collect after engine | Delivery |
| --- | ---: | ---: | ---: | ---: | ---: |
| 20 DataFrame join | 64.826 | 5.477 | 1.759 | 0.176 | 0.186 |
| 797 SQL join | 0.766 | 0.702 | 1.019 | 0.004 | 0.210 |
| 798 typed join | 0.642 | 0.580 | 1.033 | 0.004 | 0.223 |
| 63 DataFrame top-k | 65.442 | 2.855 | 2.132 | 0.177 | 0.262 |
| 801 SQL top-k | 0.716 | 0.627 | 1.767 | 0.005 | 0.271 |
| 802 typed top-k | 0.619 | 0.520 | 1.790 | 0.005 | 0.270 |
| 4 DataFrame window | 66.283 | 5.111 | 1.324 | 0.177 | 0.118 |
| 805 SQL window | 0.898 | 0.599 | 0.875 | 0.004 | 0.192 |
| 806 typed window | 0.798 | 0.502 | 0.904 | 0.004 | 0.196 |

## Inside the public action

The balanced subset contains 72 DataFrame requests. Each of six shapes ran
once for every combination of four sizes and three formats. The six
additional SQL materializations and six interface controls remain separate.
The rows below sum the same 72 observations in milliseconds.

| Part of the action | Total | Selected exclusive costs within this part |
| --- | ---: | --- |
| Setup and declaration | 4,811.503 | Package compilation 3,965.275, dataclass creation 499.928, dependencies 143.78, package execution 130.53, source reads 29.80 |
| Inside collect before engine | 407.135 | Lazy compilation 159.39, metadata 104.89, runtime 40.29, Python binding 25.50, Rust preparation 20.02, Rust declaration 12.59 |
| Engine as reported | 5,933.956 | Parallel attribution below |
| Outer timer edges | 0.003 | Difference between the measured guard and engine counter |
| Inside collect after engine | 13.512 | Report assembly 7.065, Python envelope 3.67, native delivery 1.83 |
| Delivery and consumption | 10.849 | Row delivery 5.27, field mapping 2.58, result access 1.83 |
| Complete action | 11,176.956 | Includes collect of 6,354.605 |

Compilation of `query.py` alone took 2,579.742 ms and `client.py` took
611.372 ms. The package had no precompiled Python files in this source
checkout. A reused interpreter or an installed wheel may behave differently.
The worker had already loaded the native library. Fresh worker launch,
harness imports, loading the library and checking answers are outside the
public action. This is a first-use measurement with uncontrolled file caches.

[Caller detail](../benchmarks/evidence/native-request-costs-2026-12-17/dataframe.csv)
also separates file opening (1.693 ms) from reading Parquet footers
(75.191), Vortex footers (26.349) and IPC footers (0.996).
Creating the worker pool accounted for 39.465 ms. Native binding took
4.859 ms, lowering 3.302 ms, typed lowering 1.349 ms, resolution 2.846 ms,
installation 2.014 ms and compilation 0.261 ms. The resource helpers
merged limits 2,532 times and resolved them 684 times. Repetition alone
cannot establish that a policy or a fresh limit check is redundant.

### Engine overlap

The [worker intervals](../benchmarks/evidence/native-request-costs-2026-12-17/engine.csv)
cover 2,776.606 ms with at least two different categories active at once.
The left column includes overlap with other categories. The right excludes
it. A waiting coordinator can overlap productive work. Use the disjoint
[combinations](../benchmarks/evidence/native-request-costs-2026-12-17/overlap.csv)
to reconcile elapsed time, never a sum of the left column.

| Deepest measured category | Active ms | Only category active, ms |
| --- | ---: | ---: |
| Group state | 1,811.483 | 932.955 |
| Windows | 1,226.265 | 1,218.707 |
| Text conversion | 1,065.284 | 373.020 |
| Value gathering | 1,055.308 | 96.609 |
| Other value validation | 882.508 | 76.525 |
| Source decode | 375.448 | 114.380 |
| Source identity | 144.986 | 25.267 |
| Offset reads | 108.725 | 11.212 |

Prepared top-k 792 spent 637.932 ms in execution. Payload copying was
active for 521.225 ms including children and 488.197 ms excluding them.
The top-k consumer accounted for 418.455 ms of gather activity and final
ordering for 89.294 ms. Offset reads covered 9.394 ms. A range worker
spanned 632.942 ms, including waits. Treating that interval as time spent
reading would point at the wrong component.

## Where the work belongs

The [structural research](native-execution-structural-research-2026-12-12.md#decisions-in-order-of-value)
records the underlying sources. The [component inventory](source-aware-execution-review-2026-12-13.md#what-an-ordinary-request-can-use)
distinguishes applied behavior from advice. These are decisions about
ShardLoom's own components. The external engines supply no execution.

| Research or observation | Existing owner and decision | Evidence that controls the decision |
| --- | --- | --- |
| Polars and DuckDB selection and join work | [Selections](../../shardloom-vortex/src/local_primitive_relational_selection.rs) and [match identity](../../shardloom-vortex/src/local_primitives/native_relational_join_identity_tests.rs) already carry identity and source order. Extend the selected-value contract for hidden join fields and top-k. | Reject foreign owners, duplicates masquerading as identity, unseen invalid values and holes. Prove fewer conversion calls on selected rows. |
| DataFrame declarations and native initialization | [Graph binding](../../python/src/shardloom/_connected.py) owns composition. [The native session](../../shardloom-python/src/session.rs) owns declarations. Keep expression semantics and validation in Rust. | Compare the three interface triples, including scoped strings. Count native method calls, public setup, binding and complete consumption separately. |
| First import and repeat use | [Query construction](../../python/src/shardloom/query.py) and [the client](../../python/src/shardloom/client.py) own first-use imports. Avoid loading optional features on ordinary scans. | Record bytecode actually available. Preserve a fresh action, an installed client, reused dependencies, export identity and a replaced registration. A faster setup cannot reverse a lost engine decision. |
| Top-k and rich values | [Record validation](../../shardloom-vortex/src/local_primitives/native_payload_validation.rs) visits nested parents and decimals in field order. [Streaming order](../../shardloom-vortex/src/local_primitives/native_relational_sort_streaming.rs) still owes errors on discarded rows. | Reuse selected coordinates and leaf proofs. Compare a late bad loser with a bad key, null parents, invalid offsets, signed zero and ties. Keep scratch charged through consumption. |
| DataFusion state lifetime | [Aggregate spill](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_spill.rs) uses complete-order evidence. [Group ordinals](../../shardloom-vortex/src/local_primitives/native_relational_aggregate_ordinals.rs) own remapping. Frame state belongs with the window, under the same grant. | Distinguish key insertion, resize, remap and partial merge. Require global order before freeing a group. Test A, B, A across batches, a skewed partition, retreating bounds, sparse outliers and NULL. |
| Iceberg visibility and Snowflake predicate inversion | The [table reader](../../shardloom-vortex/src/universal_format_io/demanded/table/iceberg.rs) and [expression binder](../../shardloom-vortex/src/local_primitives/native_relational_expression.rs) can use proved constants, empty manifests and exact integer widening. Keep those decisions in source demand. | Keep delete keys, missing counts, physical overrides and lossy casts observable. Measure footer work and demanded bytes apart from offset reads and decode. |
| Databricks snapshot identity | [Generation validation](../../shardloom-vortex/src/source_identity.rs) and [resident reuse](../../shardloom-vortex/src/resident_source_segment_cache.rs) bind data to its owner. The 72 DataFrame calls had 116,333 generation checks. Coalesce only within the same proven lifetime. | Replace the path while the old result is held. A fresh bind sees new data. Stale actions fail. A sparse Chrysalis proof covers exactly the recorded generation, fields and positions. |
| Inference serving and storage I/O | [Segment ownership](native-execution-structural-research-2026-12-12.md#ownership-lessons-outside-query-engines) already distinguishes a hit from an avoided copy. Capillary units retain credit until consumers finish. | Require one physical charge, bounded reads, last-owner release and no cancelled publication. Compare same-generation reuse and disjoint ranges under pressure. |
| Skew, placement and adaptation | [PulseWeave](../../shardloom-exec/src/pulseweave.rs) can propose a grant. The [pool](../../shardloom-exec/src/compute_pool.rs) and [work sizer](../../shardloom-vortex/src/native_work_sizing.rs) apply limits. Keep automatic feedback conditional. | Order 7 needs measured imbalance after pruning, busy and blocked workers, queue depth and a slow consumer. No additional scheduler. |
| Reports and public result delivery | [The native backend](../../python/src/shardloom/_native_backend.py) and [result models](../../python/src/shardloom/models.py) translate the same terminal evidence. Low measured cost puts this after the operator work. | Check field order, certificate, refusals, explicit export and complete delivery. Avoid materializing the same values twice or moving required work into an accessor. |
| Ingest and persistence | [Bounded ingest](../../shardloom-vortex/src/ingest_bounded_layout.rs) and [writer probes](../../shardloom-vortex/src/vortex_ingest_layout_probe.rs) own producer progress and layout choices. [PR 1807](https://github.com/depsilon/shardloom/pull/1807) addressed the stall and discarded dictionary work. | Prepared requests reuse files. Evaluate preparation independently with readback of real Vortex payloads. A placeholder cannot prove persistence. Order 6 requires repeated same-region misses before adaptive layout work. |
| Historical drops | Keep [retired mechanisms](source-aware-execution-review-2026-12-13.md#further-decisions) out until a physical precondition changes. This includes speculative preparation, duplicate overlap queues and Resonance. | Record the original failure, changed proof, actual caller and a negative control. Separate a correctness repair from a speed decision. |

## Verification

The diagnostic used the original frozen inputs, expected answers and
request order. The public declarations and collection clocks come from
the [ordinary adapters](../../benchmarks/traditional_analytics/query_surface/adapters.py).
The [verification packet](../benchmarks/evidence/native-request-costs-2026-12-17/README.md)
documents scope, attribution and replay limits. Run the offline check from
the repository root.

```sh
python3 -IB docs/benchmarks/evidence/native-request-costs-2026-12-17/verify.py
```

For changes at these owners, use the native feature and the project's
matching Python build. Use the native test environment with PyArrow, setting
`SHARDLOOM_NATIVE_TEST_LIBRARY` and `SHARDLOOM_SURFACE_TEST_BINARY` to
the matching extension and CLI binary.

```sh
cargo test -p shardloom-vortex --lib --profile ci-native --features release-user-surfaces native_relational_matches::coverage_tests
cargo test -p shardloom-vortex --lib --profile ci-native --features release-user-surfaces native_payload::validation_tests
PYTHONPATH=python/src:python/tests SHARDLOOM_REQUIRE_NATIVE_PYTHON=1 python3 -B -m unittest \
  test_native_join_aggregate_binding.NativeJoinAggregateTests.test_both_join_orders_and_pure_aliases_converge_on_shared_execution \
  test_native_join_demand_binding.NativeJoinDemandTests.test_fresh_count_mixed_multiway_and_rich_consumers_match_all_interfaces_and_formats \
  test_native_dataframe_aggregate_binding.DataFrameAggregateBindingTests.test_untyped_or_scoped_reductions_bind_the_whole_stage_once
```

Check nonzero discovery and run the workspace, feature and wheel gates
for changed code. Preserve original failures and complete populations under
the [benchmark policy](../skills/benchmarking.md). A single diagnostic
cannot establish a product speedup, cross-engine standing, repeated-use
performance or remote behavior.
