# Exact source intervals and bounded ordering pages

**Keep this build.** On the 5M Parquet probes the prefix filter used
83.73% less engine time and Top 100 used 33.51% less. Both improved
at 1M. All 833 answers matched on `21a11a79c` against the retained
[dictionary build](../dictionary-consumption/README.md).

## Results by query

| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |
| --- | ---: | ---: | ---: | ---: | ---: |
| `string_filter` | 5,000,000 | 106.616 | 17.343 | -83.73% | 6.15× |
| `string_filter` | 1,000,000 | 18.022 | 4.420 | -75.48% | 4.08× |
| `top_k` | 5,000,000 | 102.335 | 68.042 | -33.51% | 1.50× |
| `top_k` | 1,000,000 | 25.789 | 17.441 | -32.37% | 1.48× |
| `inner_join` | 5,000,000 | 30.235 | 24.766 | -18.09% | 1.22× |
| `inner_join` | 1,000,000 | 8.400 | 7.357 | -12.42% | 1.14× |
| `string_distinct` | 5,000,000 | 15.121 | 15.354 | +1.55% | 0.98× |
| `string_distinct` | 1,000,000 | 5.597 | 5.703 | +1.90% | 0.98× |

## Workload decision

Across each set of 13 queries, engine time fell from 122.310 to
100.273 ms at 1M and from 453.350 to 324.284 ms at 5M. The 489
engine total moved from 11.773522 to 11.745951 s. The 26 large
probes together used 424.557 ms, down 26.25%. Two-key grouping
rose 0.544 ms at 1M and 1.039 ms at 5M. String DISTINCT increased
slightly at both sizes. The original 12 character-length filters
increased from 458.799 to 463.887 ms. They cannot use a literal
prefix. Single observations cannot distinguish small changes from
run variation.

The three public ratios improved by 0.05% on the 489 fresh calls,
15.98% at 1M and 27.69% at 5M. Their [equal-weight geometric mean](../workloads.md)
fell 15.32%. The 489 comparison alone also passed. The separate engine
comparison fell 16.36% with the same weights. The two earlier trials
had a different parent. Their individual savings cannot be added.

## What the shared operators did

The [prefix filter](../exact-source-intervals/README.md) recognizes
a literal prefix and passes an exact UTF-8 interval to the shared
reader. At 5M the parent evaluated one row at a time on the label.
The new reader examined 4,250,000 key rows and decoded 132,927
selected payload rows. That replaced 4,750,000 rows decoded before
filtering on the parent. It also reused 1,500,000 field rows, up
from 500,000. At 1M it examined 450,000 keys and decoded 14,160
payload rows. Actual data bytes **rose** from 1,323,738 to 1,918,245
at 1M. The gain includes changes in coverage and how work was done
after reading. No counter here measures individual comparisons
inside the Vortex provider.

For a dense integer build, an exact interval already applied to the
sealed join key can discharge the membership test. Duplicates still
produce their matches. The 5M inner join selected the same 100,361
probe rows from 5M on both builds. A separate fixture confirmed that
8,192 additional membership checks went away. No isolated time for
that step is available.

For [Top 100](../ordered-page-cutoff/README.md), a page can lose
only after the current winner boundary proves it cannot change the
prefix. A tied first key still needs comparison when a later key
can win. The operator validates the same rows in the same order and
compacts winners once per admitted batch. It has yet to avoid
reading the original payload.

| Rows | Validated on both | Prefix batches | Rows detached | Ordering payload bytes copied |
| ---: | ---: | ---: | ---: | ---: |
| 5M | 5,000,000 | 2,460 → 620 | 27,080 → 13,600 | 986,997 → 495,779 |
| 1M | 1,000,000 | 500 → 140 | 20,100 → 9,400 | 732,607 → 342,632 |

[Ordering counters](ordering.json) cover the operator. The [intake
counters](work.csv) cover a different boundary. At 5M both builds
copied 30,719,502 intake bytes. At 1M the total increased from
6,696,263 to 6,892,286. The counters describe a combined trial.
They cannot assign a timing improvement to an isolated change.

From the repository root, `python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/workloads.py`
rebuilds the per-query deltas and workload tables. With the original
sealed output directory, reproduce the counters with

```sh
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/scale-review/counters.py "$comparison" --studies dictionary-consumption scale-intervals-and-ordering
```

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [dictionary consumption parent](../dictionary-consumption/README.md). Each case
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
inside collection. The [decision](../workloads.md) compares each workload with its own
parent before weighting the three ratios. Do not add overlapping clocks.
Single observations cannot establish repeatability.

Recompute the tables, check the recorded parent, reconcile all 807
fresh-session clocks and verify the 26 ordered scale results from the
repository root with Python 3.13. The portable check uses saved digests
and aggregates for the small requests. Rechecking those individual
answers requires the original request packets.

```sh
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py scale-intervals-and-ordering
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.818 | 2.817 | 2.817 | 2.814 | 2.816 |
| Engine execution | Unavailable | 3.696 | 3.210 | 4.526 | 4.837 | 4.827 |
| Other work inside `collect()` | Unavailable | 1.162 | 0.915 | 0.923 | 0.987 | 0.992 |
| **Public `collect()`** | **2.043** | **4.858** | **4.125** | **5.450** | **5.824** | **5.819** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.016 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.693** | **6.958** | **8.283** | **8.658** | **8.656** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.105 | 1.628 | 5.065 | 4.903 |
| Engine execution | 100.273 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.427 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 110.700 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.277 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 112.976 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 118.082 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.807 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.241 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.835 | 2.216 | 3.436 | 2.304 |
| low_group | 6.605 | 3.993 | 3.611 | 3.390 |
| high_group | 15.922 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.482 | 12.191 | 16.132 | 14.600 |
| string_distinct | 6.227 | 13.373 | 2.076 | 2.207 |
| top_k | 17.990 | 5.544 | 5.839 | 5.167 |
| string_filter | 5.034 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.323 | 1.970 | 2.800 | 2.241 |
| inner_join | 7.945 | 3.850 | 4.591 | 3.834 |
| left_join | 6.819 | 4.355 | 5.274 | 3.964 |
| window | 1.853 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.0708×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.149 | 0.851 | 5.490 | 2.284 |
| Engine execution | 324.284 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.884 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 331.168 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.295 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 333.463 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 337.613 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.502 | 4.184 | 5.645 | 4.270 |
| selective_filter | 7.881 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.707 | 5.364 | 9.620 | 5.273 |
| low_group | 26.968 | 9.821 | 9.461 | 7.145 |
| high_group | 37.196 | 17.478 | 25.523 | 14.015 |
| multikey_group | 59.168 | 43.826 | 69.191 | 57.473 |
| string_distinct | 15.924 | 69.079 | 4.584 | 6.606 |
| top_k | 68.600 | 16.004 | 18.689 | 15.522 |
| string_filter | 18.010 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.127 | 4.681 | 7.641 | 5.770 |
| inner_join | 25.486 | 8.971 | 9.287 | 7.762 |
| left_join | 26.915 | 11.350 | 15.652 | 10.390 |
| window | 3.127 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 2.7346×.
