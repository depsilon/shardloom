# Deferring Python scalar declarations

Drop this experiment. It reduced setup by 0.217462 s across 489 requests
and lowered 426 individual workflows. The complete workflow still rose
from 24.135879 to 24.453943 s. Both native artifacts matched the
[retained parent](../bounded-key-sums/README.md) byte for byte.
The next build starts from that parent.

The experiment deferred the typed column and literal classes and avoided
loading the typed predicate machinery for raw SQL join conditions. It
preserved 4,663 public signatures and type hints, 245 declarations,
18 paired installed checks and 400 public input and surface controls.
The [trial record](runs.json) retains the source and tree identities for
the unshipped change.

## Where the time went

The 318 matched workflows fell 0.154798 s and the 159 prepared workflows
fell 0.110339 s. The 12 interface controls rose 0.583201 s. In particular,
the [CLI join at slot 795](observations.csv) went from 26.187 to
615.445 ms inside collection. Its native execution went from 3.175 to
6.964 ms. The [complete request](public-clocks.csv) rose from 43.233
to 631.357 ms. Those observations do not identify the cause of the CLI
delay. The original slot remains in the decision. No replacement was run.

The 489 engine sum fell from 12.452953 to 12.422811 s. Separately, the
26-query engine sum rose from 626.703 to 629.037 ms. SQL through Arrow
rose from 658.275 to 660.225 ms.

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py deferred-scalars
```

### Comparable formats in seconds

| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.733 | 2.751 | 2.758 | 2.760 | 2.737 |
| Engine execution | Unavailable | 3.865 | 3.544 | 4.786 | 4.955 | 4.994 |
| Other work inside `collect()` | Unavailable | 1.143 | 0.904 | 0.921 | 0.985 | 0.976 |
| **Public `collect()`** | **2.043** | **5.007** | **4.448** | **5.707** | **5.940** | **5.970** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.758** | **7.216** | **8.482** | **8.722** | **8.728** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.006 | 1.628 | 5.065 | 4.903 |
| Engine execution | 131.765 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.591 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 142.356 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.312 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 144.668 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 149.674 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.501 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.086 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.631 | 2.216 | 3.436 | 2.304 |
| low_group | 6.890 | 3.993 | 3.611 | 3.390 |
| high_group | 15.691 | 7.474 | 12.266 | 6.207 |
| multikey_group | 19.814 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.453 | 13.373 | 2.076 | 2.207 |
| top_k | 26.177 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.367 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.410 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.924 | 3.850 | 4.591 | 3.834 |
| left_join | 5.941 | 4.355 | 5.274 | 3.964 |
| window | 1.787 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5209×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.251 | 0.851 | 5.490 | 2.284 |
| Engine execution | 497.273 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.717 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 503.990 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.310 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 506.300 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 510.551 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.107 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.055 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.454 | 5.364 | 9.620 | 5.273 |
| low_group | 26.105 | 9.821 | 9.461 | 7.145 |
| high_group | 36.918 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.654 | 43.826 | 69.191 | 57.473 |
| string_distinct | 73.791 | 69.079 | 4.584 | 6.606 |
| top_k | 103.671 | 16.004 | 18.689 | 15.522 |
| string_filter | 96.357 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.253 | 4.681 | 7.641 | 5.770 |
| inner_join | 30.682 | 8.971 | 9.287 | 7.762 |
| left_join | 26.421 | 11.350 | 15.652 | 10.390 |
| window | 3.084 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.6349×.
