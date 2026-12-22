# Same-file Parquet comparison, December 21

Follow the [ordered group change](bounded-key-sums/README.md),
[worker and first-use study](shared-costs/README.md),
[dictionary coverage trial](covered-domains/README.md),
[deferred declarations](deferred-scalars/README.md),
[range memory correction](range-ownership/README.md),
[set consumption trial](held-set-consumption/README.md),
[dictionary validation](complete-domain-validation/README.md),
[indexed set inputs](indexed-set-input/README.md),
[ranked group counts](ranked-key-sweep/README.md),
[window partition trial](window-partition-histogram/README.md),
[borrowed text trial](borrowed-text-predicate/README.md),
[exact source intervals](exact-source-intervals/README.md),
[Top-K page trial](ordered-page-cutoff/README.md) and
[dictionary consumption](dictionary-consumption/README.md) for subsequent decisions.
The five trials from the window histogram through dictionary
consumption share the ranked count parent and missed the
original 489-workflow decision. The maintainer retained dictionary
consumption on December 22. [Three workload comparisons](workloads.md)
now include both the 1M and 5M probes in the decision. The
[combined filter and ordering build](scale-intervals-and-ordering/README.md)
improved all three workloads on top of dictionary consumption. Its
per-query table uses the immediately preceding build.

The [scale analysis](scale-review/README.md) separates the costs of adding
rows, changing row-group width and reusing prior columns. It includes
the 96-answer unscored diagnostic, pinned implementation references and
an ordered set of shared engine changes to test. The [workload
breakdown](scale-review/exposure.md) identifies the queries that drive
the largest costs and compares their scan and ownership counters.
The [Vortex comparison](scale-review/vortex-demand.md) checks the two
5M layouts against the matched Parquet cases on the retained mixed
grouping build. It sets the next three execution priorities.
The [join analysis](scale-review/join-fields.md) traces ten saved
requests to the first difference in projected fields.

The first set trial and dictionary validation share the range correction
as their parent. The second set trial uses the retained dictionary change.
The table below preserves the original four-engine comparison.

All **104** local observations matched the independent ordered answers.
The [profile and clock definitions](../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/README.md)
cover 13 requests at each size. This profile supplements the
[original workflow comparison](../native-requests-formats-2026-12-19/README.md).
The earlier first-use and Python delivery clocks stay separate.

The biggest gap in the original comparison was inside the shared aggregate. On 5M rows its workers emitted
4,139,019 partial groups, merged 3,103,908 and exposed 2,529,988 groups to the
ordering prefix for 1,000 rows of output. Native execution took 521.457 ms of
the 522.136 ms SQL-to-Arrow interval. This makes ordered key reduction a more
promising test here than changing the public wrapper.

| Share of positive SQL-through-Arrow gaps to the fastest rival per query | 1M | 5M |
| --- | ---: | ---: |
| Two-key grouping | 58.82% | 56.64% |
| String prefix filter | 7.79% | 10.89% |
| Top 100 | 9.88% | 10.39% |
| String DISTINCT | 7.47% | 8.45% |
| All four combined, before rounding | 83.97% | 86.38% |

For each query subtract the smallest rival time and clamp negative differences
to zero before summing. The positive differences totaled 212.921 ms and
844.425 ms respectively. The ratios below instead use all queries equally,
including the 1M window. One observation per cell provides prioritization
evidence only. The supplied Linux medians use a different build and machine.

## Conditions

- Apple M5, macOS 27.2.1, CPython 3.13.13, four requested workers or target
  partitions, no CPU affinity. Each engine used one registered context per
  size and ran without a warmup. The first request includes any lazy startup
  that occurs after registration.
- ShardLoom native source `1118f3395e0c018dba09fc9cb5150b71e3b46bb7` from
  [the retained key change](../native-requests-formats-2026-12-19/first-use/relational-key-values/README.md).
  Harness `e860dc366a7d1faa067911062e001d87601fdcb4`. Polars 2.2.0,
  DuckDB 2.0.1, DataFusion 55.0.0, PyArrow 26.0.1 and NumPy 2.5.5.
- Four regenerated files matched the original SHA-256 and length records.
  Complete ordered column names and values were checked after Arrow return.
  Numeric equality here allows an exactly integral double, integer or decimal.
  In particular, the two-key sum uses these different Arrow types across engines.
  The [packet](baseline.json) records every schema and result digest.

## Offline reproduction

Run the verifier from the repository root without installing or running any
comparison engine. It checks the frozen inputs, answers, case order, native
evidence and clock arithmetic. The compact packet preserves the digest of the
full local receipt set. It omits machine paths, full per-worker transcripts and
unrelated counters.

```sh
python3 -IB benchmarks/traditional_analytics/query_surface/arrow_comparison/packet.py docs/benchmarks/parquet-arrow-2026-12-21/baseline.json
```

## 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 3.545 | 1.628 | 5.065 | 4.903 |
| Engine execution | 250.202 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.618 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 260.820 | 68.758 | Unavailable | Unavailable |
| Arrow export | 1.798 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 262.618 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 266.163 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 13.431 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.156 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.577 | 2.216 | 3.436 | 2.304 |
| low_group | 6.298 | 3.993 | 3.611 | 3.390 |
| high_group | 15.533 | 7.474 | 12.266 | 6.207 |
| multikey_group | 137.428 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.987 | 13.373 | 2.076 | 2.207 |
| top_k | 26.206 | 5.544 | 5.839 | 5.167 |
| string_filter | 19.075 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.490 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.980 | 3.850 | 4.591 | 3.834 |
| left_join | 6.138 | 4.355 | 5.274 | 3.964 |
| window | 1.865 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.9102×.

## 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 2.046 | 0.851 | 5.490 | 2.284 |
| Engine execution | 964.399 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.643 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 971.042 | 201.724 | Unavailable | Unavailable |
| Arrow export | 1.387 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 972.428 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 974.475 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 13.598 | 4.184 | 5.645 | 4.270 |
| selective_filter | 7.973 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.592 | 5.364 | 9.620 | 5.273 |
| low_group | 25.960 | 9.821 | 9.461 | 7.145 |
| high_group | 36.458 | 17.478 | 25.523 | 14.015 |
| multikey_group | 522.136 | 43.826 | 69.191 | 57.473 |
| string_distinct | 75.918 | 69.079 | 4.584 | 6.606 |
| top_k | 103.273 | 16.004 | 18.689 | 15.522 |
| string_filter | 96.213 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.325 | 4.681 | 7.641 | 5.770 |
| inner_join | 31.140 | 8.971 | 9.287 | 7.762 |
| left_join | 26.838 | 11.350 | 15.652 | 10.390 |
| window | 3.052 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 4.2597×.
