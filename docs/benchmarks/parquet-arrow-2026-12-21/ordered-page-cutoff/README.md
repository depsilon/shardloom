# Comparing pages to the current Top-K boundary

**Leave this revision out.** All 833 answers matched on `0219b6bc2`.
The original 489 workflows rose from 23.322528 to 23.395689 s
(+0.31%). Their engine total fell from 11.726969 to 11.697338 s.
The 26 Parquet scale probes fell from 635.908 to 603.305 ms of
engine time. The ranked count build remains the retained parent.

## What changed

The trial validated small pages in source order but compacted the
winning prefix once per admitted input batch. Once the retained rows
filled the limit plus offset, an integer first key could rule out
strictly worse pages. Equal keys still competed when a secondary key
could decide the result. Later equal rows with no secondary key
could not displace stable winners. Nullable or incompatible keys kept
the full comparison. Rejection never skipped input validation.

The [ordering counters](ordering.json) and [engine rows](work.csv)
for the same Top 100 query separate less ordering work from less
reading. Every input row still went through validation. At 5M both
runs reused 250,000 field rows and read about 27.3 MB. At 1M the
parent reused 900,000 field rows and the trial reused 850,000.
The smaller input is not a fixed-coverage comparison.

| Rows | Engine ms, parent → trial | Input batches | Prefix batches | Rows detached | Ordering payload bytes copied |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1M | 25.685 → 17.001 | 140 | 500 → 140 | 20,100 → 9,400 | 732,607 → 342,632 |
| 5M | 105.634 → 70.723 | 620 | 2,460 → 620 | 27,080 → 13,600 | 986,997 → 495,779 |

The fixtures cover offsets, late ties, null placement, multiple keys,
projected Arrow inputs, replay, invalid losing rows, cancellation and
limited credit. The next question is how much payload can be avoided
at the source while preserving the same checks. Repeating this
compaction trial cannot answer it.

Rebuild `ordering.json` from the two sealed local result directories.

```sh
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/scale-review/counters.py "$comparison" --studies ranked-key-sweep ordered-page-cutoff
```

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py ordered-page-cutoff
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.820 | 2.815 | 2.817 | 2.813 | 2.815 |
| Engine execution | Unavailable | 3.688 | 3.194 | 4.541 | 4.834 | 4.802 |
| Other work inside `collect()` | Unavailable | 1.157 | 0.910 | 0.927 | 0.990 | 0.984 |
| **Public `collect()`** | **2.043** | **4.845** | **4.104** | **5.468** | **5.824** | **5.786** |
| Result delivery | 7.032 | 0.017 | 0.016 | 0.016 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.681** | **6.935** | **8.301** | **8.659** | **8.621** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.065 | 1.628 | 5.065 | 4.903 |
| Engine execution | 125.275 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.903 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 136.178 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.278 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 138.456 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 143.520 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.818 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.165 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.710 | 2.216 | 3.436 | 2.304 |
| low_group | 6.743 | 3.993 | 3.611 | 3.390 |
| high_group | 16.119 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.634 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.519 | 13.373 | 2.076 | 2.207 |
| top_k | 17.545 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.699 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.406 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.028 | 3.850 | 4.591 | 3.834 |
| left_join | 6.308 | 4.355 | 5.274 | 3.964 |
| window | 1.825 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.4854×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.252 | 0.851 | 5.490 | 2.284 |
| Engine execution | 478.030 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.119 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 485.149 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.345 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 487.494 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 491.746 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.680 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.210 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.774 | 5.364 | 9.620 | 5.273 |
| low_group | 26.104 | 9.821 | 9.461 | 7.145 |
| high_group | 37.035 | 17.478 | 25.523 | 14.015 |
| multikey_group | 59.040 | 43.826 | 69.191 | 57.473 |
| string_distinct | 76.355 | 69.079 | 4.584 | 6.606 |
| top_k | 71.372 | 16.004 | 18.689 | 15.522 |
| string_filter | 99.904 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 17.137 | 4.681 | 7.641 | 5.770 |
| inner_join | 33.010 | 8.971 | 9.287 | 7.762 |
| left_join | 27.955 | 11.350 | 15.652 | 10.390 |
| window | 3.171 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.6373×.
