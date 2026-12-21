# Reuse a held source across a set and its filtered subset

**Keep `e9251a996` on top of `8ebb1f696`.** All 833 ShardLoom requests
matched their independent answers without fallback. The original 489
workflows took 23.409247 s, down from 24.073309 s. Engine time decreased
in both original input cohorts. The separate 26 Parquet queries contain
no set reduction, so their change cannot establish a benefit from the
rewrite.

| Engine clock | Parent | Candidate |
| --- | ---: | ---: |
| Original 489, s | 12.375171 | 11.802112 |
| Matched Parquet and IPC 318, s | 7.424699 | 6.956299 |
| Prepared Vortex 159, s | 4.936717 | 4.831921 |
| ORC 159, s | 4.810636 | 4.681650 |
| Direct Vortex 159, s | 4.957983 | 4.871047 |
| Separate scale 26, ms | 646.009 | 633.051 |

## Where work changed

The [first trial](../held-set-consumption/README.md) lacked complete
IPC row counts. It remains excluded from the comparison chain. Here
the [shared reader](../../../../shardloom-vortex/src/universal_format_io/demanded/independent.rs)
holds one charged directory of batch coordinates on a complete IPC file
source. Binding can price the grouping before it consumes any input rows.
Range workers use those same coordinates. Choosing replay under pressure
still permits reuse of the directory. An unindexed stream keeps its
original replay contract.

The [set proof](../../../../shardloom-vortex/src/local_primitive_relational_filtered_set.rs)
requires the same held input, identical direct columns and a whole left
side. A distinct union with a subset needs only the complete left keys.
For a qualifying grouped `COUNT` over `UNION ALL`, the count of all left
occurrences plus the filtered count preserves duplicates and nulls. The
predicate remains a checked expression, including when it only reads a
hidden field. Early limits, changed projections and one-shot producers
keep the original behavior.

| Original 36 set requests | Fewer rows delivered | Faster | Parent engine, ms | Candidate engine, ms |
| --- | ---: | ---: | ---: | ---: |
| EXCEPT | 3/9 | 5/9 | 368.435 | 217.130 |
| INTERSECT | 3/9 | 7/9 | 108.135 | 67.038 |
| UNION ALL | 9/9 | 9/9 | 271.470 | 66.243 |
| UNION DISTINCT | 9/9 | 9/9 | 249.090 | 130.296 |
| Total | 24/36 | 30/36 | 997.129 | 480.707 |

Across the [60 set pairs](scans.csv) including ORC and direct Vortex,
36 delivered fewer rows and all 36 ran faster. The other 24 already
read once. Delivered rows fell from 24,779,530 to 22,082,000. Each pair
links to the original packet digests and records the output cardinality.
The 12 IPC set requests alone fell from 466.569 to 147.843 ms. These are
overlapping subsets. The counts describe rows delivered to consumers,
which can differ from physical file reads and decoded rows.

The [focused fixtures](../../../../shardloom-vortex/src/local_primitive_relational_filtered_set_tests.rs)
cover the original 14 versus 10 delivered rows on indexed IPC, serial and
parallel reads, refused credit, file replacement, unknown extents, null
arguments and the replay contract. The package passed 38 native binding
tests and 400 public controls. CSV, TSV and Avro remain outside this run.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [dictionary validation parent](../complete-domain-validation/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py indexed-set-input
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.792 | 2.793 | 2.813 | 2.814 | 2.797 |
| Engine execution | Unavailable | 3.722 | 3.234 | 4.682 | 4.871 | 4.832 |
| Other work inside `collect()` | Unavailable | 1.146 | 0.900 | 0.923 | 0.984 | 0.979 |
| **Public `collect()`** | **2.043** | **4.868** | **4.134** | **5.605** | **5.855** | **5.811** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.677** | **6.944** | **8.435** | **8.690** | **8.629** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.944 | 1.628 | 5.065 | 4.903 |
| Engine execution | 131.481 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.630 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 142.110 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.263 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 144.373 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 149.317 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.573 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.085 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.624 | 2.216 | 3.436 | 2.304 |
| low_group | 6.322 | 3.993 | 3.611 | 3.390 |
| high_group | 15.808 | 7.474 | 12.266 | 6.207 |
| multikey_group | 19.860 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.741 | 13.373 | 2.076 | 2.207 |
| top_k | 26.503 | 5.544 | 5.839 | 5.167 |
| string_filter | 17.758 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.304 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.996 | 3.850 | 4.591 | 3.834 |
| left_join | 5.907 | 4.355 | 5.274 | 3.964 |
| window | 1.835 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5066×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.182 | 0.851 | 5.490 | 2.284 |
| Engine execution | 501.571 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.954 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 508.525 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.295 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 510.820 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 515.001 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.485 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.014 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.522 | 5.364 | 9.620 | 5.273 |
| low_group | 27.509 | 9.821 | 9.461 | 7.145 |
| high_group | 36.808 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.586 | 43.826 | 69.191 | 57.473 |
| string_distinct | 75.079 | 69.079 | 4.584 | 6.606 |
| top_k | 103.752 | 16.004 | 18.689 | 15.522 |
| string_filter | 95.867 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.672 | 4.681 | 7.641 | 5.770 |
| inner_join | 32.176 | 8.971 | 9.287 | 7.762 |
| left_join | 26.475 | 11.350 | 15.652 | 10.390 |
| window | 3.057 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.6770×.
