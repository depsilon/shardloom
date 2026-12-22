# Checked text and secondary ordering keys

Drop this candidate. Keep the [mixed grouping build](../mixed-group-intake/README.md).

## What changed

The candidate reused validation of integers and text from the exact owned
reader through direct projections. Numeric ordering could keep a dictionary
for the payload. When a page tied the worst first key already in a full
stable prefix, the operator compared all remaining keys before discarding
that page. The check did not cover expressions, callers' arrays, spill,
filters, or held Vortex files. Ordering still validated every input row.

On an independent 49,152-row input, two aliases caused 98,304 redundant
text checks in the parent. The candidate needed none. A third key, a late
winner, nulls and equal keys tested stability. The separate corrupt losing
text fixture failed before delivering any result. No scoring timers or
instrumentation were added for these controls.

## What the full comparison showed

The [three-workload score](../workloads.md) rose 1.09%. The original
489 workflows rose 0.20%, the 1M total fell 3.15%, and the 5M total rose
6.46%. On the engine clock, the original 489 rose from 11.489792 to
11.509986 seconds. The large suites moved from 98.632 to 95.166 and
320.701 to 341.717 milliseconds respectively.

Top 100 improved at both sizes on the engine clock.

| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |
| --- | ---: | ---: | ---: | ---: | ---: |
| `top_k` | 5,000,000 | 68.596 | 60.596 | -11.66% | 1.13× |
| `top_k` | 1,000,000 | 17.018 | 13.727 | -19.34% | 1.24× |

The [reader counters](work.csv) show fewer columnar buffer bytes copied.
The [ordered input counters](counts.json) show unchanged prefix batch
counts, detached rows and payload bytes copied for the prefix. These counts
do not establish how often a first-key tie avoided heap work.

| Input rows | Reader bytes copied, parent → candidate | Prefix batches | Rows detached | Prefix payload bytes copied |
| ---: | ---: | ---: | ---: | ---: |
| 1,000,000 | 6,598,183 → 5,136,092 | 140 | 9,400 | 342,632 |
| 5,000,000 | 30,310,286 → 21,195,567 | 620 | 13,600 | 495,779 |

Eleven of the thirteen 5M queries took more engine time. The four largest
increases were high-cardinality grouping, low-cardinality grouping,
two-key grouping and the broad filter. None uses the Top 100 projection.
A single pass cannot attribute these increases to the change.
The sixteen original Top-K cases took 507.167 ms in the parent and
509.091 ms in the trial. The eight ORC and direct Vortex cases together
went from 972.342 to 967.330 ms.

## Verification

Candidate `14a5bb96e0a3f57d9cb525bac8368cce141bd779` used 405 focused tests,
5,298 optimized Vortex tests, 3,434 workspace tests, 1,375 CLI tests and
43 public binding tests. The optimized suite left 42 ignored tests. CSV,
TSV, delimited and Avro tests were filtered out by name. The release passed
400 reference controls and all 833 answers. The candidate source stays out
of the retained build. To reproduce the cross-check from the original
sealed comparison directory, run the following from the repository root.

```sh
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/scale-review/counters.py \
  "$comparison" --studies mixed-group-intake ordered-dictionary-payload | \
  diff - docs/benchmarks/parquet-arrow-2026-12-21/ordered-dictionary-payload/counts.json
```

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [retained mixed grouping build](../mixed-group-intake/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py ordered-dictionary-payload
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.820 | 2.820 | 2.816 | 2.819 | 2.818 |
| Engine execution | Unavailable | 3.570 | 3.194 | 4.513 | 4.747 | 4.733 |
| Other work inside `collect()` | Unavailable | 1.161 | 0.916 | 0.925 | 0.994 | 0.992 |
| **Public `collect()`** | **2.043** | **4.731** | **4.110** | **5.438** | **5.742** | **5.725** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.022 |
| **Complete workflow** | **9.126** | **7.568** | **6.946** | **8.271** | **8.582** | **8.564** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.065 | 1.628 | 5.065 | 4.903 |
| Engine execution | 95.166 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.472 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 105.638 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.252 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 107.890 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 112.955 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.798 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.185 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.746 | 2.216 | 3.436 | 2.304 |
| low_group | 5.724 | 3.993 | 3.611 | 3.390 |
| high_group | 15.685 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.094 | 12.191 | 16.132 | 14.600 |
| string_distinct | 6.122 | 13.373 | 2.076 | 2.207 |
| top_k | 14.248 | 5.544 | 5.839 | 5.167 |
| string_filter | 5.341 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.351 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.955 | 3.850 | 4.591 | 3.834 |
| left_join | 5.918 | 4.355 | 5.274 | 3.964 |
| window | 1.787 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.0000×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.329 | 0.851 | 5.490 | 2.284 |
| Engine execution | 341.717 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.094 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 348.811 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.385 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 351.196 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 355.526 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 19.578 | 4.184 | 5.645 | 4.270 |
| selective_filter | 9.919 | 5.681 | 8.548 | 7.424 |
| broad_filter | 19.818 | 5.364 | 9.620 | 5.273 |
| low_group | 29.067 | 9.821 | 9.461 | 7.145 |
| high_group | 42.594 | 17.478 | 25.523 | 14.015 |
| multikey_group | 62.489 | 43.826 | 69.191 | 57.473 |
| string_distinct | 20.032 | 69.079 | 4.584 | 6.606 |
| top_k | 61.221 | 16.004 | 18.689 | 15.522 |
| string_filter | 18.323 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.473 | 4.681 | 7.641 | 5.770 |
| inner_join | 25.486 | 8.971 | 9.287 | 7.762 |
| left_join | 27.341 | 11.350 | 15.652 | 10.390 |
| window | 3.185 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 2.9730×.
