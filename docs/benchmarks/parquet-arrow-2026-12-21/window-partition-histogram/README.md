# Window partition ordering, December 21

**Drop.** Keep the [ranked count build](../ranked-key-sweep/README.md).
The window experiment reused the exact integer range already proved by
the shared ordering kernel. Complete, narrow domains could supply ordered
partition IDs without hashing the partition or sorting representative
rows. Missing IDs stayed empty. A separate slot represented nulls.
Sparse or unproved inputs kept ordinary grouping.

All 833 ShardLoom requests passed. The decision uses the complete original
489 workflows including the 12 interface controls. Their engine total fell
from 11.726969 to 11.607914 seconds, but their complete workflow rose
from 23.322528 to 23.327137 seconds. Setup rose by 88.425 ms against an
83.122 ms collection reduction and 0.695 ms delivery reduction. These
single observations do not establish a setup effect from a Rust window
change. They do not meet the prospective rule for retention.

| Window request | Cases | Lower engine time | Parent engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: | ---: |
| LAG | 9 | 6 | 355.641 | 196.988 |
| LEAD | 9 | 1 | 344.837 | 350.355 |
| Row number | 9 | 9 | 109.838 | 88.605 |
| Rolling | 12 | 5 | 453.495 | 453.851 |
| All matched and prepared windows | 39 | 21 | 1,263.812 | 1,089.799 |
| Separate ORC and direct Vortex windows | 26 | 14 | 821.097 | 706.682 |

The 26 large Parquet queries rose from 635.908 to 705.197 ms of engine
time. At 5M rows the two-key group and string DISTINCT contributed
43.859 and 20.273 ms of that increase. The window query itself changed
by 0.003 ms. The [per-query observations](changes.csv) cannot attribute
the other operators' changes to partition ordering.

The retained source excludes the experimental code. Regression tests on
the trial tree exercised late signed limits, holes, nulls, stable ties,
two coordinate widths, memory refusal and cancellation. See the recorded
[build checks](runs.json) and [window requests](observations.csv).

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py window-partition-histogram
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.819 | 2.818 | 2.815 | 2.821 | 2.823 |
| Engine execution | Unavailable | 3.638 | 3.166 | 4.609 | 4.803 | 4.787 |
| Other work inside `collect()` | Unavailable | 1.154 | 0.912 | 0.930 | 0.997 | 0.987 |
| **Public `collect()`** | **2.043** | **4.792** | **4.078** | **5.539** | **5.799** | **5.774** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.022 | 0.020 |
| **Complete workflow** | **9.126** | **7.628** | **6.913** | **8.370** | **8.641** | **8.618** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.147 | 1.628 | 5.065 | 4.903 |
| Engine execution | 134.887 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.942 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 145.829 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.277 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 148.106 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 153.253 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.831 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.153 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.663 | 2.216 | 3.436 | 2.304 |
| low_group | 6.485 | 3.993 | 3.611 | 3.390 |
| high_group | 15.623 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.557 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.680 | 13.373 | 2.076 | 2.207 |
| top_k | 26.724 | 5.544 | 5.839 | 5.167 |
| string_filter | 19.479 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.637 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.370 | 3.850 | 4.591 | 3.834 |
| left_join | 6.255 | 4.355 | 5.274 | 3.964 |
| window | 1.795 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5725×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.369 | 0.851 | 5.490 | 2.284 |
| Engine execution | 570.310 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.498 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 577.807 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.475 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 580.282 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 584.652 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.876 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.171 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.645 | 5.364 | 9.620 | 5.273 |
| low_group | 27.064 | 9.821 | 9.461 | 7.145 |
| high_group | 37.004 | 17.478 | 25.523 | 14.015 |
| multikey_group | 101.026 | 43.826 | 69.191 | 57.473 |
| string_distinct | 96.477 | 69.079 | 4.584 | 6.606 |
| top_k | 107.784 | 16.004 | 18.689 | 15.522 |
| string_filter | 94.581 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.993 | 4.681 | 7.641 | 5.770 |
| inner_join | 32.645 | 8.971 | 9.287 | 7.762 |
| left_join | 27.319 | 11.350 | 15.652 | 10.390 |
| window | 3.066 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.9543×.
