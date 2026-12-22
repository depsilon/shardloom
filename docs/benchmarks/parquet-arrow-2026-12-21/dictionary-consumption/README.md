# Preserving a text dictionary through the first reduction

**String DISTINCT used 79.90% less engine time at 5M and 67.19% less at
1M.** These are the two affected queries. The parent took 4.98 and
3.05 times as long respectively. Both read the same bytes.

| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |
| --- | ---: | ---: | ---: | ---: | ---: |
| `string_distinct` | 5,000,000 | 75.228 | 15.121 | -79.90% | 4.98× |
| `string_distinct` | 1,000,000 | 17.062 | 5.597 | -67.19% | 3.05× |

Across all 26 probes, engine time fell 9.47%. The equally weighted
change across the 489, 1M and 5M workloads was −5.75% on engine
clocks and −5.22% on public clocks. [Recompute the comparisons](../workloads.md)
from the saved observations with `python3.13 -IB ../workloads.py`
from this directory.

**Retain this change by maintainer decision.** All 833 native answers matched on
`27ff6ad58`. The 489 workflows rose from 23.322528 to 23.478866 s
(+0.67%). The engine component rose from 11.726969 to 11.773522 s.
The separate 26 scale probes fell from 635.908 to 575.660 ms of
engine time. The reader, validation and batch sizing changes were
tested together.

The [original record](runs.json) keeps its failed workflow comparison.
The maintainer chose this exact build as the new parent on December 22.
Across each set of 13 queries, engine time fell 7.29% at 1M and
10.05% at 5M. The [three workload comparison](../workloads.md)
also records the change through Arrow return for both sizes. Preserve
the 489 increase and the separate exact parent of every earlier trial.

## Where the work went

The [scale probe](../../../../benchmarks/traditional_analytics/query_surface/arrow_comparison/fixture.py)
orders all distinct labels. The [original request](../../../../benchmarks/traditional_analytics/query_surface/expanded_catalog.py)
uses both `group_key` and `short_text`, then limits the output.
A gain on a one-column dictionary is poorly represented in that
decision. The 12 original DISTINCT calls totalled 305.597 ms on the
parent and 304.230 ms here. Six were faster.

| Rows | Engine ms, parent → trial | Data bytes on both | Transferred bytes, parent → trial | Copied bytes, parent → trial |
| ---: | ---: | ---: | ---: | ---: |
| 1M | 17.062 → 5.597 | 1,485,932 | 8,903,513 → 4,000,000 | 6,696,220 → 4,579,120 |
| 5M | 75.228 → 15.121 | 7,008,828 | 49,126,486 → 20,000,000 | 30,719,502 → 20,278,960 |

[Both builds](work.csv) read all 20 row groups at each size. No fields
came from a prior value cache. The two DISTINCT observations fell by
71.572 ms together. The other 24 probes rose by 11.323 ms together.
A single pass cannot assign those other movements to this change.

## What reached the operator

A separate 65,536-row fixture checked the existing dictionary map
inside the shared grouping owner. The first miss selected ordinary
metadata to prepare a possible future cache entry. The map received
zero dictionary rows. Preferring encoded metadata on a miss alone
still gave zero. One native chunk held dictionary codes over an
offset-based text domain. The key owner understood the chunked form
with view-based labels but lost this representation.

The trial kept complete cache hits. For an eligible miss it let a
single unfiltered text grouping use dictionary metadata and extended
the existing chunk admission to original host codes and proven text
offsets. It held the input credit through the final consumer. With
space for a full source batch, all 65,536 rows reached the existing
map in eight batches. With a tighter grant it retained the smaller
pages. A second fixture used 2,048 labels, changed the dictionaries
between groups and required the final corrupt group to fail even
under a limit. Both serial and parallel answers were checked. These
are fixture observations. No added timers or debug counters ran
inside the scored comparison.

Keep mixed grouping keys in the queue. Do not attribute a gain to
a different query or add this saving to another trial against the
same parent.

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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py dictionary-consumption
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.817 | 2.815 | 2.814 | 2.812 | 2.816 |
| Engine execution | Unavailable | 3.709 | 3.212 | 4.631 | 4.853 | 4.839 |
| Other work inside `collect()` | Unavailable | 1.158 | 0.911 | 0.921 | 0.992 | 0.988 |
| **Public `collect()`** | **2.043** | **4.867** | **4.123** | **5.552** | **5.844** | **5.827** |
| Result delivery | 7.032 | 0.017 | 0.017 | 0.016 | 0.022 | 0.022 |
| **Complete workflow** | **9.126** | **7.700** | **6.954** | **8.382** | **8.678** | **8.665** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.101 | 1.628 | 5.065 | 4.903 |
| Engine execution | 122.310 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.792 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 133.102 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.329 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 135.431 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 140.532 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.786 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.106 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.658 | 2.216 | 3.436 | 2.304 |
| low_group | 6.796 | 3.993 | 3.611 | 3.390 |
| high_group | 15.991 | 7.474 | 12.266 | 6.207 |
| multikey_group | 19.927 | 12.191 | 16.132 | 14.600 |
| string_distinct | 6.188 | 13.373 | 2.076 | 2.207 |
| top_k | 26.331 | 5.544 | 5.839 | 5.167 |
| string_filter | 18.989 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.292 | 1.970 | 2.800 | 2.241 |
| inner_join | 8.971 | 3.850 | 4.591 | 3.834 |
| left_join | 6.615 | 4.355 | 5.274 | 3.964 |
| window | 1.883 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.3667×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.178 | 0.851 | 5.490 | 2.284 |
| Engine execution | 453.350 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 7.021 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 460.371 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.351 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 462.722 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 466.900 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.601 | 4.184 | 5.645 | 4.270 |
| selective_filter | 8.025 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.740 | 5.364 | 9.620 | 5.273 |
| low_group | 27.530 | 9.821 | 9.461 | 7.145 |
| high_group | 37.040 | 17.478 | 25.523 | 14.015 |
| multikey_group | 58.126 | 43.826 | 69.191 | 57.473 |
| string_distinct | 15.708 | 69.079 | 4.584 | 6.606 |
| top_k | 102.905 | 16.004 | 18.689 | 15.522 |
| string_filter | 107.350 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.225 | 4.681 | 7.641 | 5.770 |
| inner_join | 30.948 | 8.971 | 9.287 | 7.762 |
| left_join | 27.560 | 11.350 | 15.652 | 10.390 |
| window | 3.142 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 3.2967×.
