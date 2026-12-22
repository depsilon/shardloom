# Exact source intervals

**Retained by explicit maintainer exception on December 22.**
The exception applies to `e0eab4b0656121d45cd5bf5f7bd0bcb8a3c3b92a`.
The original decision and recorded values below remain unchanged.
The [later combined change](../scale-intervals-and-ordering/README.md)
already includes these changes and additional ordering work. Count
the original observation once.

**Exclude this revision under the original decision.** All 833 answers
matched on `e0eab4b06`. The 489 workflows rose from 23.322528 to
23.425143 s (+0.44%). Their engine time rose from 11.726969 to
11.741315 s (+0.12%). The 26 scale probes fell from 635.908 to
544.991 ms of engine time (−14.3%). Keep the
[ranked count parent](../ranked-key-sweep/README.md). The recorded
decision concerns the combined change. It does not settle the effect
of the prefix rewrite alone.

## Where the workloads differ

The [large prefix query](../../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/cases.json)
fell from 17.496 to 4.157 ms at 1M and from 95.389 to 18.154 ms at
5M. It matches the start of a string. The [original string filter](../../../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
uses character length, so a literal prefix bound cannot help it.
The [work counts](work.csv) at 5M show 132,927 payload rows decoded
after selection versus 4,750,000 rows decoded before filtering on
the parent. Key inspection still took place. Coverage increased from
500,000 to 1,500,000 field rows and copied intake buffers fell from
28,494,876 bytes to zero. The file's label ranges overlap, so skipping
whole groups on the prefix cannot explain the gain. Prior reuse also
changed.

The trial classified eligible SQL patterns once and supplied exact
UTF-8 intervals to the existing scan. It left general text evaluation
unchanged. A second change reused a completed interval as an exact
membership proof for a sealed dense integer build. It still performed
the join, including duplicate matches. The 5M inner join went from
31.058 to 25.752 ms with the same 101,361 reported decoded rows.
No isolated timing for either mechanism was taken.

On separate Parquet fixtures the prefix reduced three groups to one
and the dense build removed a second membership pass over 8,192 rows.
Controls included nullable inputs, literal wildcard escapes, UTF-8
upper endpoints, missing bounds, holes, changed keys, duplicate
matches, broad-filter abandonment and Vortex range pruning. An initial
attempt lost pruning for a fused bound. The tested revision restored
it before scoring. Any narrower successor must preserve those cases,
check the general SQL matcher and identify its workload decision
before running. A new result cannot replace this one.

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py exact-source-intervals
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.815 | 2.814 | 2.816 | 2.809 | 2.812 |
| Engine execution | Unavailable | 3.689 | 3.201 | 4.649 | 4.843 | 4.838 |
| Other work inside `collect()` | Unavailable | 1.154 | 0.907 | 0.926 | 0.982 | 0.983 |
| **Public `collect()`** | **2.043** | **4.843** | **4.108** | **5.576** | **5.825** | **5.821** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.674** | **6.938** | **8.408** | **8.655** | **8.654** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.028 | 1.628 | 5.065 | 4.903 |
| Engine execution | 118.127 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.399 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 128.526 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.299 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 130.825 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 135.854 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.595 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.075 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.663 | 2.216 | 3.436 | 2.304 |
| low_group | 6.751 | 3.993 | 3.611 | 3.390 |
| high_group | 15.951 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.274 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.509 | 13.373 | 2.076 | 2.207 |
| top_k | 26.065 | 5.544 | 5.839 | 5.167 |
| string_filter | 4.802 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.311 | 1.970 | 2.800 | 2.241 |
| inner_join | 7.968 | 3.850 | 4.591 | 3.834 |
| left_join | 6.038 | 4.355 | 5.274 | 3.964 |
| window | 1.852 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.2639×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.185 | 0.851 | 5.490 | 2.284 |
| Engine execution | 426.864 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.923 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 433.787 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.315 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 436.101 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 440.286 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.424 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.048 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.722 | 5.364 | 9.620 | 5.273 |
| low_group | 26.638 | 9.821 | 9.461 | 7.145 |
| high_group | 37.275 | 17.478 | 25.523 | 14.015 |
| multikey_group | 59.189 | 43.826 | 69.191 | 57.473 |
| string_distinct | 76.060 | 69.079 | 4.584 | 6.606 |
| top_k | 108.460 | 16.004 | 18.689 | 15.522 |
| string_filter | 18.829 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.810 | 4.681 | 7.641 | 5.770 |
| inner_join | 26.433 | 8.971 | 9.287 | 7.762 |
| left_join | 27.260 | 11.350 | 15.652 | 10.390 |
| window | 3.139 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.2308×.
