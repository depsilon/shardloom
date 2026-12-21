# Read the first physical row of a unique join key

**Retain `f32e37fc1` over [`62760f2e1`](../shared-members/README.md).**
The 489 complete workflows fell from 24.481609 to 24.410754 s. Engine
time fell by 0.000652 s. The 1,125 workflows together saved 0.006230 s.
These are small differences in one pass. The join family itself took
longer in aggregate.

## Which work went away

A [sealed row index](../../../../../shardloom-vortex/src/local_primitives/native_relational_index.rs)
with no duplicate links has at most one physical row per entry. It
cannot have a hot duplicate group. The index skips the group size
scan and the [shared join](../../../../../shardloom-vortex/src/local_primitives/native_relational_join.rs)
can emit a matched position without constructing a duplicate iterator.
Only a proved sequence permits using the entry number directly.
Otherwise the stored first position preserves gaps from skipped NULL
keys. The ordinary linked and hot-group iterators keep their order
for duplicate builds. No second index or format-specific route is needed.

The [ordinal tests](../../../../../shardloom-vortex/src/local_primitives/native_relational_join_ordinal_tests.rs)
include an index with 160 groups, two skipped NULL keys and both
consecutive and sparse key values. They compare inner and full joins
with the reference across batch boundaries, including repeated probes
and the unmatched tail. Before the change the control recorded 160
group size checks. Three existing controls built 4, 2 and 2 match
iterators respectively. The unique cases now report zero for those
operations. These debug counters are absent from the scored binaries.

## Results

Each column sums 159 requests in seconds. Polars Parquet uses saved
observations. It has no comparable engine clock. File preparation is
separate. Twelve original controls are included only in the combined
decision and all-request totals.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom CSV | ShardLoom ORC | ShardLoom Avro | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.798 | 2.801 | 2.823 | 2.811 | 2.807 | 2.807 | 2.804 |
| Engine execution | Unavailable | 3.951 | 3.675 | 10.238 | 4.898 | 28.976 | 5.151 | 5.120 |
| Other work inside `collect()` | Unavailable | 1.150 | 0.909 | 56.830 | 0.922 | 0.914 | 0.986 | 0.982 |
| **Public `collect()`** | **2.043** | **5.100** | **4.583** | **67.069** | **5.819** | **29.890** | **6.137** | **6.101** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.018 | 0.016 | 0.017 | 0.020 | 0.021 |
| **Complete workflow** | **9.126** | **7.915** | **7.401** | **69.910** | **8.647** | **32.714** | **8.965** | **8.926** |

| Set | Engine before (s) | Engine after (s) | Workflow before (s) | Workflow after (s) | Faster workflows |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original 489 including the controls | 12.762638 | 12.761986 | 24.481609 | 24.410754 | 372 |
| Excluding the first CLI launch, 488 | 12.759236 | 12.758655 | 24.438999 | 24.365097 | 372 |
| Original joins excluding controls, 102 | 4.353761 | 4.393050 | 6.981840 | 6.998861 | 86 |
| Of those, the three largest joins | 1.180632 | 1.226143 | 1.269006 | 1.314281 | 2 |
| Prepared Vortex joins, 34 | 2.353516 | 2.426531 | 3.222932 | 3.292446 | 23 |
| Direct Vortex joins, 34 | 2.361380 | 2.439625 | 3.233556 | 3.309696 | 15 |
| Four additional formats, 636 | 49.300713 | 49.262823 | 120.171534 | 120.236160 | 405 |
| All 1,125 | 62.063351 | 62.024810 | 144.653144 | 144.646914 | 777 |

The matched 318 saved 0.057952 s in execution and 0.118462 s in the
workflow. Prepared Vortex added 0.057407 s and 0.044720 s respectively.
The 489 setup total fell 0.043818 s. A single pass cannot establish
that the index change caused a setup improvement. Public collection
across all 1,125 increased from 124.742940 to 124.781015 s.

### Where the largest joins diverged

Of the 102 original joins, 81 improved in execution. The five-million-row
Parquet and IPC joins saved 5.824 and 6.983 ms. Request 791 rose from
0.633769 to 0.692087 s on prepared Vortex and from 0.633713 to 0.688580 s
on direct Vortex. All four joins produced 4,901,137 matched positions.
Their saved join work records match their respective parents exactly.
The Vortex inputs account for 63,714,781 logical validation cells each,
compared with 14,703,411 on each of the other two inputs. These counts
include fields covered by prior proofs. They are not decode counts.

The [ten additional fields](../../../native-requests-operator-trials-2026-12-16/README.md)
include text and nested values. Probe read requests rose from 612 to
671 on prepared Vortex and from 613 to 676 on direct Vortex while the
bytes read fell on both. Neither observation isolates a cause. Preserve
the original failure order when examining whether held source facts can
reduce the validation demand.

## Controls and replay

One isolated execution per request used two workers and a 2 GiB grant.
All 1,125 answers agreed, including the checks on 21 tolerance fields.
The [receipts](runs.json) pin both revisions and both native binaries.
All [80 supplementary inputs](candidate/sources.csv) match the paired
parent. Four direct Vortex files differ from the historical writer.
The comparison reused Polars and ran no fallback.

Formatting, Clippy, 3,442 workspace tests, 5,293 Vortex feature tests
(42 ignored), 1,406 CLI tests, 13 optimized join controls and 646
installed wheel tests passed. The checks also covered 343 declarations,
28 typed windows, 560 surface results, 18 installed declaration pairs
and 14 matrices. The receipt records skips in the source suites.

```sh
python3 -IB docs/benchmarks/native-requests-formats-2026-12-19/first-use/verify_first_use.py --unique-positions --regressions
```

The [verifier](../verify_first_use.py) reconstructs the clocks and checks
the paired inputs from the archived records. The additional join work
and positional read counts above come from local result packets. Full
packet replay requires those files.
