# Rank completed counts in integer key order

**Keep `415d1893b` over `e9251a996`.** The 489 workflows took 23.322528 s,
down from 23.409247 s. All 833 requests matched. Both original engine
cohorts and both additional input formats improved. The separate 26
Parquet queries cost 2.857 ms more. Their high-cardinality query uses
[`SUM` ordered by key](../../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/cases.json)
and cannot demonstrate a benefit from the new count merge.

## What accounts for the change

| Engine clock | Parent | Candidate |
| --- | ---: | ---: |
| Original 489, s | 11.802112 | 11.726969 |
| Matched Parquet and IPC 318, s | 6.956299 | 6.893535 |
| Prepared Vortex 159, s | 4.831921 | 4.819677 |
| ORC 159, s | 4.681650 | 4.640596 |
| Direct Vortex 159, s | 4.871047 | 4.826910 |
| Separate scale 26, ms | 633.051 | 635.908 |

The 12 original high-cardinality groups fell from 757.027 to 679.725 ms.
Eleven improved. The other 477 requests together increased from
11.045085 to 11.047244 s. These rows isolate the target from unrelated
movement in the overall result.

| Ranked counts across five formats | Parent engine, ms | Candidate engine, ms | Faster |
| --- | ---: | ---: | ---: |
| 4,097 rows | 3.445 | 3.412 | 3/5 |
| 100,003 shuffled rows | 20.119 | 18.521 | 4/5 |
| 1M rows | 152.949 | 132.991 | 5/5 |
| 5M rows | 1,098.385 | 986.387 | 5/5 |

The table selects `high_cardinality_group` from [the original requests](observations.csv)
and the [two additional inputs](formats.csv). At 5M rows the three original
requests account for 654.910 → 590.727 ms of these totals. The two large
sizes each include one request per format. Their timings overlap the
tables above and below.

## What is new

An [earlier alignment trial](../../native-requests-formats-2026-12-19/first-use/aligned-counts/README.md)
visited overlapping integer slots together but still offered every
candidate to the ranking heap. The [terminal merge](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_owners.rs)
now uses the requested key direction to decide ties as it walks those
slots. Once the heap is full, an equal count cannot beat an earlier
key in that order. If the order omits the key, encounter position still
settles equal counts. The merge checks both contributions for every
shared key before pruning and publishes winners by their original
ordinals. It uses no new directory or result buffer.

The [fixture](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate_count_owners_tests.rs)
submitted 4,096 tied groups for one position before the change and one
after it. Other checks cover both directions, gaps and holes, unsigned
limits, all-null measures, a losing count that overflows, cancellation,
and refused memory. The [public test](../../../../python/tests/test_native_grouped_state_binding.py)
checked 31 exact winners with nullable input across all five interfaces
on Parquet, IPC and Vortex. The counters ran only in the fixtures.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [indexed set parent](../indexed-set-input/README.md). Each case
ran once, with a 2 GiB budget, no warmup and no retry. The original 489
workflows use two workers. Each displayed format below has 159 matching
requests in seconds. The 489 include Parquet, IPC, prepared Vortex and
12 interface controls. The controls stay in the decision and out of the
format columns. ORC and direct Vortex are separate checks. Polars Parquet
uses the saved public calls. Only the large Parquet profile has a matching
DuckDB and DataFusion comparison.

The two scale tables use the [frozen Parquet protocol](../README.md)
with four workers and the saved Polars, DuckDB and DataFusion runs.
Each size has 13 queries. The second table for each size measures SQL
construction through Arrow return in milliseconds. Engine execution sits
inside collection. Do not add overlapping clocks or combine these cases
with the fresh-session decision. Single observations cannot establish
repeatability.

Recompute the tables, check the recorded parent, reconcile all 807
fresh-session clocks and verify the 26 ordered scale results from the
repository root with Python 3.13. The portable check uses saved digests
and aggregates for the small requests. Rechecking those individual
answers requires the original request packets.

```sh
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py ranked-key-sweep
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.789 | 2.787 | 2.810 | 2.809 | 2.795 |
| Engine execution | Unavailable | 3.698 | 3.196 | 4.641 | 4.827 | 4.820 |
| Other work inside `collect()` | Unavailable | 1.146 | 0.899 | 0.929 | 0.985 | 0.979 |
| **Public `collect()`** | **2.043** | **4.843** | **4.095** | **5.569** | **5.812** | **5.799** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.650** | **6.899** | **8.396** | **8.642** | **8.615** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.007 | 1.628 | 5.065 | 4.903 |
| Engine execution | 131.928 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.713 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 142.642 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.267 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 144.909 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 149.916 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.510 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.062 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.578 | 2.216 | 3.436 | 2.304 |
| low_group | 6.593 | 3.993 | 3.611 | 3.390 |
| high_group | 15.910 | 7.474 | 12.266 | 6.207 |
| multikey_group | 19.864 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.671 | 13.373 | 2.076 | 2.207 |
| top_k | 26.270 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.407 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.259 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.007 | 3.850 | 4.591 | 3.834 |
| left_join | 5.943 | 4.355 | 5.274 | 3.964 |
| window | 1.843 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5169×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.252 | 0.851 | 5.490 | 2.284 |
| Engine execution | 503.980 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.999 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 510.979 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.334 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 513.313 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 517.565 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.568 | 4.184 | 5.645 | 4.270 |
| selective_filter | 7.901 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.561 | 5.364 | 9.620 | 5.273 |
| low_group | 27.348 | 9.821 | 9.461 | 7.145 |
| high_group | 36.487 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.017 | 43.826 | 69.191 | 57.473 |
| string_distinct | 75.885 | 69.079 | 4.584 | 6.606 |
| top_k | 106.262 | 16.004 | 18.689 | 15.522 |
| string_filter | 96.140 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.271 | 4.681 | 7.641 | 5.770 |
| inner_join | 31.754 | 8.971 | 9.287 | 7.762 |
| left_join | 27.348 | 11.350 | 15.652 | 10.390 |
| window | 3.022 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.6742×.
