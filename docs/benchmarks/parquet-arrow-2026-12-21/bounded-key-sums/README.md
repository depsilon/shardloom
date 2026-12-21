# Ordering groups by their complete integer keys

At 5M rows the two-key query fell from **522.136 to 57.157 ms** through
Arrow. Its engine time went from 521.457 to 56.489 ms. The four workers
read the same 26,072,279 data bytes and decoded the same 5M rows in both
runs. They emitted **39,956 partial groups** instead of 4,139,019.

Keep the bound for the [large Parquet profile](../README.md). The complete
26-query engine sum fell from 1,214.600 to 626.703 ms. SQL through Arrow
fell from 1,240.637 to 658.275 ms. Separately, the 489-workflow decision
**lost**. Its engine sum fell 0.068005 s, but setup rose 0.349480 s.
Keep [the earlier workflow reference](../../native-requests-formats-2026-12-19/first-use/relational-key-values/README.md)
for that comparison. Do not combine the two populations into a score.

## Why a worker can stop adding some groups

For an order on every group key, a worker that has already seen K distinct
better keys knows a worse key cannot reach the first K globally. K includes
the offset. A credited heap indexes existing group ordinals. Before later
batches update the same aggregate, discard strict losers only. Equal keys
can still win and need every contribution. Keep the ordinary final merge,
ordering and pagination. The bound does not cap memory for descending
arrivals that continually displace earlier winners.

The proof requires a nonexpanding input, an integer order, exact mergeable
integer sums or averages and compatible optional counts. Unplaced nulls,
deferred measures, unsupported encodings and insufficient headroom keep
ordinary validation and execution. A slice contained in one resident
primitive chunk shares the existing checked view. An earlier unscored
fixture showed that overlooking this slice prevented the bound from
activating on in-process readers. The corrected fixture verified 127 rows
at offset 17 across five entry points, four formats and one or four workers.
On four-worker Parquet all five exposed 2,523 final groups for 32,768
distinct keys and validated 144 prefix rows.

| Two-key query | 1M before | 1M after | 5M before | 5M after |
| --- | ---: | ---: | ---: | ---: |
| Engine, ms | 136.795 | 19.511 | 521.457 | 56.489 |
| SQL through Arrow, ms | 137.428 | 20.047 | 522.136 | 57.157 |
| Partial groups emitted | 961,920 | 33,711 | 4,139,019 | 39,956 |
| Partial groups merged | 721,385 | 25,248 | 3,103,908 | 30,073 |
| Final groups | 858,739 | 32,807 | 2,529,988 | 36,566 |
| Prefix rows validated | 858,739 | 1,000 | 2,529,988 | 1,000 |

## Remaining costs

The 5M string filter (23.52%), Top 100 (23.41%) and string DISTINCT
(18.50%) together account for 65.42% of the 377.606 ms sum of positive
SQL-through-Arrow differences to the fastest saved rival per query.
The same total at 1M is 97.422 ms. See [all changes](changes.csv).
Nine of the 26 engine observations and 12 SQL-through-Arrow observations
were slower. One observation per case cannot establish repeatability.

Inspect Chrysalis column reuse before changing scheduling. On the new
build, the two-key request reused 2.65M of 3M requested field rows at
1M and none of 15M at 5M. The prefix filter reused 1.65M of 2M and
0.5M of 10M respectively. At 5M, string DISTINCT, Top 100 and the
prefix filter each copied over 29 MB of column buffers. The [work
counters](work.csv) record four source workers on all three, with
four, one and four operator workers. Worker counts cannot establish
queue waits. Coverage and credit peaks are high-water observations.
They do not measure final residency, RSS or time spent waiting.

## Reproduction and controls

The [native packet](scale.json) uses source `9203b181990bddc9a8817177076bd9368fae083e`
on the same Apple M5 as the [saved four-engine pass](../baseline.json).
Use the [frozen protocol](../../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/README.md)
for the clock boundaries and answer contract. One registered context per
size ran the 13 queries in order with four requested workers, 2 GiB for
ShardLoom, no warmup, no retries and no affinity. The verifier checked
the same worker digest, inputs, ordered results and settings before
reusing Polars, DuckDB and DataFusion. No comparison engine ran again.

Recheck the native and original portable packets offline from the repo root.

```sh
driver=benchmarks/traditional_analytics/query_surface/arrow_comparison/packet.py
data=docs/benchmarks/parquet-arrow-2026-12-21
python3 -B "$driver" "$data/bounded-key-sums/scale.json"
python3 -B "$driver" "$data/baseline.json"
```

[Run identities](runs.json) bind both sets of totals, file digests,
validation counts and the original decision rules. For the older protocol,
[observations](observations.csv) and [public clocks](public-clocks.csv)
join on sequence and packet digest. [ORC and direct Vortex](formats.csv)
use separate blocks and [independently read back files](sources.csv).
All 833 current requests passed. Preserve historical failures 789, 792
and direct Vortex 794 in their original records. CSV, TSV and Avro were
paused. No Full43, cross-machine or general competitive claim follows.

## 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.015 | 1.628 | 5.065 | 4.903 |
| Engine execution | 132.478 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.820 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 143.298 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.305 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 145.603 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 150.619 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.707 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.168 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.664 | 2.216 | 3.436 | 2.304 |
| low_group | 6.720 | 3.993 | 3.611 | 3.390 |
| high_group | 15.517 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.047 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.284 | 13.373 | 2.076 | 2.207 |
| top_k | 26.405 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.899 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.321 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.042 | 3.850 | 4.591 | 3.834 |
| left_join | 6.023 | 4.355 | 5.274 | 3.964 |
| window | 1.820 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5341×.

## 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.206 | 0.851 | 5.490 | 2.284 |
| Engine execution | 494.226 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.916 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 501.141 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.308 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 503.450 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 507.656 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.358 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.006 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.418 | 5.364 | 9.620 | 5.273 |
| low_group | 25.829 | 9.821 | 9.461 | 7.145 |
| high_group | 36.693 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.157 | 43.826 | 69.191 | 57.473 |
| string_distinct | 74.451 | 69.079 | 4.584 | 6.606 |
| top_k | 103.902 | 16.004 | 18.689 | 15.522 |
| string_filter | 93.013 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 15.898 | 4.681 | 7.641 | 5.770 |
| inner_join | 31.685 | 8.971 | 9.287 | 7.762 |
| left_join | 26.185 | 11.350 | 15.652 | 10.390 |
| window | 3.063 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.6214×.

## Fresh-process regression checks

Each format column below covers 159 calls in seconds. The matched 318
are Parquet and IPC. The 12 additional entry point controls count in
the 489 once. The saved Polars Parquet result uses the older comparison
contract. DuckDB and DataFusion have no corresponding run on this set.
Both new format blocks ran with two workers and 2 GiB under the same
limits as the 489. Keep them outside the 489 decision.

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.810 | 2.812 | 2.814 | 2.838 | 2.810 |
| Engine execution | Unavailable | 3.860 | 3.553 | 4.784 | 4.992 | 5.023 |
| Other work inside `collect()` | Unavailable | 1.152 | 0.907 | 0.926 | 1.000 | 0.984 |
| **Public `collect()`** | **2.043** | **5.012** | **4.461** | **5.710** | **5.992** | **6.007** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.022 | 0.021 |
| **Complete workflow** | **9.126** | **7.839** | **7.290** | **8.541** | **8.852** | **8.838** |

| Requests | Engine before | Engine after | Setup change | Workflow before | Workflow after |
| --- | ---: | ---: | ---: | ---: | ---: |
| Matched 318 | 7.434098 | 7.413434 | +0.230274 | 14.947094 | 15.128588 |
| Prepared Vortex 159 | 5.069930 | 5.022801 | +0.111959 | 8.788525 | 8.838412 |
| Entry point controls 12 | 0.016930 | 0.016718 | +0.007248 | 0.162735 | 0.168879 |
| All 489 | 12.520958 | 12.452953 | +0.349480 | 23.898355 | 24.135879 |
| ORC 159 | 4.797934 | 4.784210 | +0.117650 | 8.433404 | 8.541276 |
| Direct Vortex 159 | 5.070548 | 4.991651 | +0.144836 | 8.769504 | 8.852486 |

Across all 489 requests, public collection improved from 15.668564 to
15.556972 s and complete workflow rose 0.237524 s. The 459 DataFrame
setups account for 0.327216 s of the setup increase. This comparison
cannot assign the change to any specific import or declaration stage.
Separate fresh source imports, wheel imports and repeated calls in a
diagnostic before deciding what to move across the language boundary.
