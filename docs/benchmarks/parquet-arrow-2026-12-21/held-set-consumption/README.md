# Count a held input and its filtered subset

Drop this trial from the retained build. Engine time for the 18 original
`UNION` cases fell from 0.516954 to 0.327592 s. Across the original
489 it rose from 12.391911 to 12.480571 s. The complete workflow rose
from 24.091930 to 24.524615 s. Matched and prepared engine totals both
increased. Across the 26 scale requests engine time rose from 640.342
to 652.467 ms and SQL through Arrow from 672.349 to 686.314 ms.
[Per-query changes](changes.csv) include the losses.

The trial grouped all keys of an immutable source and a proved subset.
For `UNION DISTINCT` this preserves the earliest left key, including
NULLs. For `UNION ALL` a complete grouped count can combine the whole
count with a filtered count. A nullable argument must contribute to
neither count when NULL. The predicate must still run. This rewrite
excluded one-shot producers, partial consumers, computed keys, different
sources, private field collisions and unproved memory bounds.

## What the counters show

The [scan counts](scans.csv) cover all 30 union requests across three
sizes, two operations and five input forms. The 24 with fewer delivered
rows were individually faster. The two million-row queries on each
affected input went from 1,348,776 and 1,000,017 delivered rows to
1,000,000 each. IPC retained replay on all six requests. A file's
batch count does not establish its row count. Investigate a checked,
generation-bound batch directory before revisiting this trial.

Each scan count was extracted from the local report after matching the
SHA-256 of its compressed packet. The portable verifier checks the
association with both runs, output counts, reductions and measured engine
changes. Recovering the counters independently requires those packets.
The original post-run verifier declined to start during another local
build. Only the unscored verification was resumed, using the original
observations. No timed request was repeated.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [range reservation parent](../range-ownership/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py held-set-consumption
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.900 | 2.899 | 2.913 | 2.890 | 2.899 |
| Engine execution | Unavailable | 3.842 | 3.623 | 4.769 | 5.004 | 5.002 |
| Other work inside `collect()` | Unavailable | 1.187 | 0.936 | 0.956 | 1.016 | 1.015 |
| **Public `collect()`** | **2.043** | **5.029** | **4.558** | **5.725** | **6.020** | **6.017** |
| Result delivery | 7.032 | 0.018 | 0.018 | 0.018 | 0.022 | 0.023 |
| **Complete workflow** | **9.126** | **7.947** | **7.475** | **8.657** | **8.932** | **8.938** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.611 | 1.628 | 5.065 | 4.903 |
| Engine execution | 137.117 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 11.251 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 148.368 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.527 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 150.895 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 156.506 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.251 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.299 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.793 | 2.216 | 3.436 | 2.304 |
| low_group | 6.498 | 3.993 | 3.611 | 3.390 |
| high_group | 16.210 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.589 | 12.191 | 16.132 | 14.600 |
| string_distinct | 18.354 | 13.373 | 2.076 | 2.207 |
| top_k | 27.224 | 5.544 | 5.839 | 5.167 |
| string_filter | 19.552 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.789 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.396 | 3.850 | 4.591 | 3.834 |
| left_join | 6.575 | 4.355 | 5.274 | 3.964 |
| window | 1.976 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.6466×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.426 | 0.851 | 5.490 | 2.284 |
| Engine execution | 515.350 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.541 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 522.891 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.491 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 525.383 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 529.808 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.747 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.204 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.627 | 5.364 | 9.620 | 5.273 |
| low_group | 27.115 | 9.821 | 9.461 | 7.145 |
| high_group | 38.822 | 17.478 | 25.523 | 14.015 |
| multikey_group | 58.399 | 43.826 | 69.191 | 57.473 |
| string_distinct | 77.875 | 69.079 | 4.584 | 6.606 |
| top_k | 107.738 | 16.004 | 18.689 | 15.522 |
| string_filter | 98.276 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 17.204 | 4.681 | 7.641 | 5.770 |
| inner_join | 33.427 | 8.971 | 9.287 | 7.762 |
| left_join | 27.236 | 11.350 | 15.652 | 10.390 |
| window | 3.137 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.7692×.
