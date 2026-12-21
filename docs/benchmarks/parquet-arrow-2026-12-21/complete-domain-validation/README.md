# Validate complete dictionary ranges and reject invalid live codes

Retain this change. A four-row synthetic dictionary with two labels
could panic inside a Vortex take when a selected code was negative.
The [selection boundary](../../../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary.rs)
now checks selected, present integer codes against their actual label
domain before indexing. A malformed code outside the selected slice or
under a null parent is unobserved. Both retained and discarded output
reject an observed invalid code. The 833 timed requests had valid answers.
The safety finding came from a separate fixture.

For eligible text and binary dictionaries, a complete range now uses the
same referenced-label checks as a permutation. The [join fixture](../../../../shardloom-vortex/src/local_primitives/native_relational_match_coverage_tests.rs)
covers 8,192 consecutive rows and a 6,144-row slice. Each considered
129 distinct codes with no gathered codes and at most 129 UTF-8 checks.
The [validation tests](../../../../shardloom-vortex/src/local_primitives/native_payload_validation_dictionary_tests.rs)
exercise flat and recursive records, masked children, signed and unsigned
overflow, slices, empty inputs and the first invalid text in output order.
The optional proof keeps its existing domain limit and memory refusal.
It does not carry results between dictionaries. Vortex may still realize
a shared dictionary. Retained results own their output.

## Decision

Engine time across the 489 fell from 12.391911 to 12.375171 s. The 318
matched requests moved from 7.429806 to 7.424699 s and the 159 prepared
requests from 4.948339 to 4.936717 s. The complete 489 workflow moved
from 24.091930 to 24.073309 s. This small difference meets the decision
rule. One pass cannot separate that difference from normal variation.

Keep the scale regression visible. The 26 engine observations totaled
646.009 ms against 640.342 ms. SQL through Arrow rose from 672.349 to
678.065 ms. Sixteen engine observations and sixteen public observations
were slower. [Per-query changes](changes.csv) preserve both clocks.
The [set trial](../held-set-consumption/README.md) used the same parent
and is excluded from this build.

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py complete-domain-validation
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.818 | 2.817 | 2.834 | 2.813 | 2.817 |
| Engine execution | Unavailable | 3.869 | 3.556 | 4.811 | 4.958 | 4.937 |
| Other work inside `collect()` | Unavailable | 1.154 | 0.906 | 0.928 | 0.990 | 0.986 |
| **Public `collect()`** | **2.043** | **5.023** | **4.462** | **5.739** | **5.948** | **5.923** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.016 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.858** | **7.295** | **8.589** | **8.782** | **8.761** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.120 | 1.628 | 5.065 | 4.903 |
| Engine execution | 135.207 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 11.057 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 146.264 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.293 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 148.557 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 153.676 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.999 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.101 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.701 | 2.216 | 3.436 | 2.304 |
| low_group | 6.639 | 3.993 | 3.611 | 3.390 |
| high_group | 15.868 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.119 | 12.191 | 16.132 | 14.600 |
| string_distinct | 17.615 | 13.373 | 2.076 | 2.207 |
| top_k | 26.349 | 5.544 | 5.839 | 5.167 |
| string_filter | 20.021 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.570 | 1.970 | 2.800 | 2.241 |
| inner_join | 9.553 | 3.850 | 4.591 | 3.834 |
| left_join | 6.287 | 4.355 | 5.274 | 3.964 |
| window | 1.855 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.5876×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.242 | 0.851 | 5.490 | 2.284 |
| Engine execution | 510.802 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.023 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 517.825 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.322 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 520.147 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 524.389 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.837 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.207 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.520 | 5.364 | 9.620 | 5.273 |
| low_group | 26.648 | 9.821 | 9.461 | 7.145 |
| high_group | 37.330 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.101 | 43.826 | 69.191 | 57.473 |
| string_distinct | 79.072 | 69.079 | 4.584 | 6.606 |
| top_k | 108.386 | 16.004 | 18.689 | 15.522 |
| string_filter | 97.194 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.341 | 4.681 | 7.641 | 5.770 |
| inner_join | 31.804 | 8.971 | 9.287 | 7.762 |
| left_join | 26.928 | 11.350 | 15.652 | 10.390 |
| window | 3.021 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.7058×.
