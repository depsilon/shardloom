# Mixed text and integer grouping

**Retain `56f775ef9` by exception.** All eight mixed Parquet cases
improved, using 106.749 ms less engine time. All 833 answers passed.
The [three-workload score](../workloads.md) rose 0.40%, which would
ordinarily keep the parent. The 489 workflows rose 0.14%. SQL through
Arrow rose 0.45% at 1M and 0.60% at 5M. The original score and the
two controls remain part of this decision. One observation per query
cannot establish how much of those increases would repeat.

On the engine clock, the 489 fell from 11.637208 to 11.489792 seconds.
The two larger profiles rose from 98.461 to 98.632 ms and from 318.867
to 320.701 ms respectively. The equal-weight engine change was −0.18%.
Neither scale suite exercises a mixed key. The benefit to a supported
operation across four sizes warrants retaining this build as the next
parent. This exception creates no tolerance for future regressions.

## Mixed requests in the original 489

The DataFrame queries group an integer with text. DISTINCT pairs
`group_key` with `short_text`. SUM groups `signed_value` by
`group_key` and `category`. The tables use engine time. Data bytes
read, rows decoded and partial and final group counts agree across
each pair. The counts describe the reader and worker stages, before
any final ordering or limit. All sixteen observations had zero field
rows from previous coverage.

| Rows | Operation | Parent ms | Trial ms | Change | Data bytes | Partial / final groups | Copied bytes | Retained coverage bytes |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4,097 | DISTINCT | 0.589 | 0.517 | -12.32% | 3,530 | No partials | 20,643 → 58 | 98,943 → 0 |
| 4,097 | SUM | 0.642 | 0.616 | -4.02% | 13,966 | No partials | 40,970 → 144 | 157,214 → 0 |
| 100,003 | DISTINCT | 2.600 | 1.555 | -40.18% | 82,096 | 120 / 60 | 458,096 → 754 | 1,853,118 → 0 |
| 100,003 | SUM | 2.735 | 2.098 | -23.29% | 288,985 | 200 / 100 | 17,134 → 1,872 | 3,106,878 → 0 |
| 1,000,000 | DISTINCT | 20.336 | 9.185 | -54.83% | 818,544 | 120 / 60 | 5,002,649 → 7,134 | 19,801,966 → 0 |
| 1,000,000 | SUM | 20.496 | 13.477 | -34.25% | 2,870,012 | 200 / 100 | 5,760 → 17,712 | 33,289,076 → 0 |
| 5,000,000 | DISTINCT | 96.455 | 43.305 | -55.10% | 4,091,546 | 120 / 60 | 24,994,374 → 35,438 | 20,911,443 → 0 |
| 5,000,000 | SUM | 95.697 | 62.048 | -35.16% | 14,348,007 | 200 / 100 | 28,800 → 87,984 | 33,535,760 → 0 |

| Operation | Parent ms | Trial ms | Change |
| --- | ---: | ---: | ---: |
| DISTINCT | 119.980 | 54.562 | -54.52% |
| SUM | 119.571 | 78.240 | -34.57% |
| All eight | 239.551 | 132.802 | -44.56% |

The shared binder recognizes one integer key and one text key in
either order for exact reductions. On an independent Parquet miss
the reader checks that only one projected field has a dictionary and
the rest are integers. It can hand the codes to the existing group
directory without expanding text for speculative reuse. A partial
or complete coverage hit still uses the available values. Integer
views borrow their owner. Dictionary slots remain local to a verified
domain, and the logical keys survive changes in code assignment.

The 5M DISTINCT copied 35,438 bytes instead of 24,994,374. SUM
copied **more** bytes at both 1M and 5M. The zero retained bytes
refer to optional source coverage. They do not describe total memory
or imply that later requests cannot benefit from previously cached
input. These observations combine reader, grouping and join input
corrections. They cannot apportion the gain between those changes.

The measured parent predates the join input correction in the
[held probe record](../held-probe-pages/README.md). The measured
candidate includes that correction. The mixed queries contain no
joins. The integration checks preserve the caller's page size for
a small explicit request and for ineligible operators.

## Controls at 1M and 5M

The separate SQL programs group **two integers**, take DISTINCT
on one text column or count by a single high-cardinality key.
All six of these engine times rose. The full scale tables below
include all 26 observations on the common SQL-through-Arrow clock.

| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |
| --- | ---: | ---: | ---: | ---: | ---: |
| `multikey_group` | 5,000,000 | 57.054 | 57.399 | +0.60% | 0.99× |
| `multikey_group` | 1,000,000 | 19.627 | 19.740 | +0.58% | 0.99× |
| `string_distinct` | 5,000,000 | 15.243 | 15.427 | +1.21% | 0.99× |
| `string_distinct` | 1,000,000 | 5.494 | 5.635 | +2.57% | 0.97× |
| `high_group` | 5,000,000 | 35.624 | 36.313 | +1.93% | 0.98× |
| `high_group` | 1,000,000 | 14.983 | 15.242 | +1.72% | 0.98× |

## Verification

From this directory, `python3 -IB ../scale-review/mixed_groups.py`
checks [the saved counters](groups.json) against the paired packet
identities and renders both mixed tables. Adding `--extract PARENT TRIAL`
reads the two retained packet directories and checks the digests,
answers, native execution status and clocks. `python3 -IB ../workloads.py`
rebuilds the query and workload comparisons. None of these commands
runs a query.

The focused tests cover key order, physical codes, aliases, nulls,
duplicate values, changed dictionaries, offset, corruption in a late
chunk, partial reuse, memory reclamation and denied credit. The
65,539-row fixture exposed 32 expanded text batches on the parent.
Keeping the source dictionary alone still required 65,875 general
index calls. Borrowing the integer side brought that count to 339
in the measured implementation's development check. These counts
come from separate tests and add no instrumentation to the scored run.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [held probe parent](../held-probe-pages/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py mixed-group-intake
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.818 | 2.817 | 2.814 | 2.814 | 2.817 |
| Engine execution | Unavailable | 3.573 | 3.180 | 4.511 | 4.742 | 4.723 |
| Other work inside `collect()` | Unavailable | 1.155 | 0.908 | 0.922 | 0.985 | 0.985 |
| **Public `collect()`** | **2.043** | **4.728** | **4.088** | **5.433** | **5.727** | **5.709** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.017 | 0.021 | 0.021 |
| **Complete workflow** | **9.126** | **7.563** | **6.922** | **8.263** | **8.562** | **8.547** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.114 | 1.628 | 5.065 | 4.903 |
| Engine execution | 98.632 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.550 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 109.182 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.334 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 111.517 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 116.631 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.003 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.165 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.779 | 2.216 | 3.436 | 2.304 |
| low_group | 5.624 | 3.993 | 3.611 | 3.390 |
| high_group | 15.875 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.302 | 12.191 | 16.132 | 14.600 |
| string_distinct | 6.232 | 13.373 | 2.076 | 2.207 |
| top_k | 17.595 | 5.544 | 5.839 | 5.167 |
| string_filter | 5.160 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.370 | 1.970 | 2.800 | 2.241 |
| inner_join | 7.948 | 3.850 | 4.591 | 3.834 |
| left_join | 6.720 | 4.355 | 5.274 | 3.964 |
| window | 1.859 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.0413×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.137 | 0.851 | 5.490 | 2.284 |
| Engine execution | 320.701 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.814 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 327.515 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.302 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 329.817 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 333.954 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.618 | 4.184 | 5.645 | 4.270 |
| selective_filter | 7.943 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.490 | 5.364 | 9.620 | 5.273 |
| low_group | 24.325 | 9.821 | 9.461 | 7.145 |
| high_group | 37.085 | 17.478 | 25.523 | 14.015 |
| multikey_group | 58.077 | 43.826 | 69.191 | 57.473 |
| string_distinct | 16.035 | 69.079 | 4.584 | 6.606 |
| top_k | 69.137 | 16.004 | 18.689 | 15.522 |
| string_filter | 17.774 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.539 | 4.681 | 7.641 | 5.770 |
| inner_join | 25.192 | 8.971 | 9.287 | 7.762 |
| left_join | 26.678 | 11.350 | 15.652 | 10.390 |
| window | 3.058 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 2.7054×.
