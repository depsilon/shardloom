# Keep range task memory reserved through ordered consumption

Retain the lifetime correction. At a full 32 MiB limit, the first merge
previously observed 33,550,336 reserved bytes and the next 33,546,240.
Both were one 4,096-byte task short. A new grant could use those bytes
while the previous result was still being consumed.

The [controller](../../../../shardloom-vortex/src/local_primitive_relational_ranges.rs)
now holds the task reservation across the merge callback, including
failure. It also drops an unconsumed result before its reservation.
The payload retains its own independent owner. No worker count, queue
width, file reader, operator, public API or writer changed.

The [two-lane test](../../../../shardloom-vortex/src/local_primitive_relational_ranges_tests.rs)
fills every byte except the two task reservations. Both streaming and
partial reductions now see 33,554,432 bytes and then 33,550,336, with
the original balance after release. The range suite also exercises
cancellation, failure priority and ordered consumption.

## What changed in the measured build

Revision `939371c172a376c7097e8a6bea320a151ebdd648` includes the accounting
change and the [unscored setup and worker study](../shared-costs/README.md).
The [deferred Python experiment](../deferred-scalars/README.md) is excluded.
The 489 engine sum fell from 12.452953 to 12.391911 s and the complete
workflow fell from 24.135879 to 24.091930 s. Matched engine time rose
0.016372 s while prepared engine time fell 0.074462 s. The earlier
[23.898355 s workflow](../../native-requests-formats-2026-12-19/first-use/relational-key-values/README.md)
remains the best observation for that population.

Across 26 large queries engine time rose from 626.703 to 640.342 ms.
SQL through Arrow rose from 658.275 to 672.349 ms. Twenty engine
observations and 19 public observations were slower. Preserve
[the changes by query](changes.csv) and the earlier scale reference.
The retention decision is based on the accounting invariant.

The release checks covered 400 public controls across five input forms
and five surfaces. The [writer tests](../../../../shardloom-vortex/src/vortex_ingest_numeric_encoding_tests.rs)
compared real Vortex payloads, readback and encoding decisions. They
confirmed both retained probes. The [20-source readback](../../evidence/native-request-costs-2026-12-17/README.md)
remains the writer comparison. Reading a prepared file does not exercise
its writer.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [ordered grouping parent](../bounded-key-sums/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py range-ownership
```

### Comparable formats in seconds

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.816 | 2.815 | 2.833 | 2.817 | 2.815 |
| Engine execution | Unavailable | 3.872 | 3.557 | 4.842 | 4.973 | 4.948 |
| Other work inside `collect()` | Unavailable | 1.158 | 0.907 | 0.922 | 0.989 | 0.988 |
| **Public `collect()`** | **2.043** | **5.030** | **4.465** | **5.764** | **5.962** | **5.937** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.022 | 0.022 |
| **Complete workflow** | **9.126** | **7.863** | **7.296** | **8.614** | **8.800** | **8.773** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.044 | 1.628 | 5.065 | 4.903 |
| Engine execution | 132.643 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.691 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 143.334 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.374 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 145.708 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 150.753 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.841 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.178 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.648 | 2.216 | 3.436 | 2.304 |
| low_group | 6.834 | 3.993 | 3.611 | 3.390 |
| high_group | 16.253 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.536 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.365 | 13.373 | 2.076 | 2.207 |
| top_k | 25.885 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.093 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.298 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.968 | 3.850 | 4.591 | 3.834 |
| left_join | 6.060 | 4.355 | 5.274 | 3.964 |
| window | 1.793 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5367×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.294 | 0.851 | 5.490 | 2.284 |
| Engine execution | 507.700 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.202 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 514.902 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.401 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 517.302 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 521.597 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.616 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.165 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.316 | 5.364 | 9.620 | 5.273 |
| low_group | 26.422 | 9.821 | 9.461 | 7.145 |
| high_group | 36.755 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.579 | 43.826 | 69.191 | 57.473 |
| string_distinct | 75.350 | 69.079 | 4.584 | 6.606 |
| top_k | 108.663 | 16.004 | 18.689 | 15.522 |
| string_filter | 96.809 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.698 | 4.681 | 7.641 | 5.770 |
| inner_join | 32.952 | 8.971 | 9.287 | 7.762 |
| left_join | 27.110 | 11.350 | 15.652 | 10.390 |
| window | 3.162 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.7094×.
