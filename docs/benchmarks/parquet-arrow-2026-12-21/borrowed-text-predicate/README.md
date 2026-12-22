# Borrowed text predicates and prefix selection

**Drop the combined change.** All 833 answers matched on `ae25ccec5`.
The original 489 workflows rose from 23.322528 to 24.074373 s.
Their engine time rose from 11.726969 to 12.018285 s. All 16 original
families increased in aggregate including ones with no prefix predicate.
The broad change cannot be attributed to a particular function from
these observations. Keep the [ranked count parent](../ranked-key-sweep/README.md).

## What the scale test caught

The complete 26-query engine sum fell from 635.908 to 561.940 ms. The
5M prefix query alone fell from 95.389 to 18.225 ms. Its SQL-through-Arrow
time fell from 96.140 to 18.947 ms. The other queries offset part of
the gain. The [original string test](../../../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
filters by character length. It cannot measure this mechanism.

The trial shared SQL pattern classification, mapped a literal prefix to
its half-open UTF-8 range in scan demand, and borrowed native text owners
for remaining filter and CASE expressions. A separate fixture went from
reading three groups to one, including a plain and a dictionary case.
At 5M, the file has **no** group that can be eliminated by label range.
The [recorded counters](../scale-review/counters.json) show the held
source delivered three groups from prior coverage. The new key scan
checked 4,250,000 other labels and decoded 132,927 payload rows. Before
the trial, coverage supplied one group, 4,750,000 rows were decoded
and the late predicate still processed all five million. The change
also increased prior reuse, so the full timing difference cannot be
assigned to the predicate alone.

The next experiment should remove residual per-row work by reusing
already admitted source predicates, without changing the common
expression evaluator. Keep complete SQL wildcard and Unicode semantics,
nullable keys, validation of discarded data, bounded state and
independent result verification.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [ranked count parent](../ranked-key-sweep/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py borrowed-text-predicate
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.902 | 2.902 | 2.905 | 2.905 | 2.901 |
| Engine execution | Unavailable | 3.774 | 3.278 | 4.727 | 5.017 | 4.952 |
| Other work inside `collect()` | Unavailable | 1.188 | 0.938 | 0.957 | 1.024 | 1.014 |
| **Public `collect()`** | **2.043** | **4.962** | **4.216** | **5.683** | **6.042** | **5.966** |
| Result delivery | 7.032 | 0.018 | 0.018 | 0.018 | 0.023 | 0.023 |
| **Complete workflow** | **9.126** | **7.883** | **7.136** | **8.606** | **8.970** | **8.890** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.496 | 1.628 | 5.065 | 4.903 |
| Engine execution | 122.459 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 11.335 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 133.794 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.538 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 136.332 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 141.828 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.186 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.761 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.823 | 2.216 | 3.436 | 2.304 |
| low_group | 6.773 | 3.993 | 3.611 | 3.390 |
| high_group | 16.302 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.681 | 12.191 | 16.132 | 14.600 |
| string_distinct | 18.468 | 13.373 | 2.076 | 2.207 |
| top_k | 26.621 | 5.544 | 5.839 | 5.167 |
| string_filter | 4.855 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.684 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.249 | 3.850 | 4.591 | 3.834 |
| left_join | 6.489 | 4.355 | 5.274 | 3.964 |
| window | 1.934 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.3901×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.542 | 0.851 | 5.490 | 2.284 |
| Engine execution | 439.481 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.467 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 446.947 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.446 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 449.394 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 453.936 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.949 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.747 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.928 | 5.364 | 9.620 | 5.273 |
| low_group | 26.806 | 9.821 | 9.461 | 7.145 |
| high_group | 38.736 | 17.478 | 25.523 | 14.015 |
| multikey_group | 59.980 | 43.826 | 69.191 | 57.473 |
| string_distinct | 77.697 | 69.079 | 4.584 | 6.606 |
| top_k | 108.384 | 16.004 | 18.689 | 15.522 |
| string_filter | 18.947 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 17.156 | 4.681 | 7.641 | 5.770 |
| inner_join | 33.545 | 8.971 | 9.287 | 7.762 |
| left_join | 27.783 | 11.350 | 15.652 | 10.390 |
| window | 3.278 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.3663×.
