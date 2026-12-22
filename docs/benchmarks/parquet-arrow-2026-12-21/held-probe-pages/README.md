# Borrow held Vortex input across bounded join frames

**Keep `1e6c79e3a`.** On the 5M inner join, engine time fell 0.51%
for prepared Vortex and 1.54% for direct Vortex. Each delivered
611 probe batches instead of 2,442. All 833 native answers matched
the independent references. The immediate parent was the
[interval and ordering build](../scale-intervals-and-ordering/README.md).

## Where the work changed

The two Vortex inputs each had 25 single-stage unique or membership
joins. All 50 used fewer probe batches. The 1M full outer and 5M inner
examples have different semantics and cannot measure growth with row
count. The table of all joins includes these examples. Three duplicate
builds per input used the ordinary join throughout.

| Join | Vortex | Parent ms | Trial ms | Change | Probe batches | Match frames | Validation obligations |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 5M inner | Prepared | 627.981 | 624.798 | -0.51% | 2,442 → 611 | 2,442 | 63,714,781 |
| 5M inner | Direct | 636.772 | 626.934 | -1.54% | 2,442 → 611 | 2,442 | 63,714,781 |
| 1M full outer | Prepared | 226.637 | 224.859 | -0.78% | 489 → 123 | 489 | 13,000,000 |
| 1M full outer | Direct | 226.678 | 224.807 | -0.83% | 489 → 123 | 489 | 13,000,000 |

| Vortex | Joins | Fewer batches | Faster | Parent ms | Trial ms | Change |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Prepared | Unique or membership | 25/25 | 24/25 | 1932.843 | 1902.210 | -1.58% |
| Prepared | Duplicate control | 0/3 | 3/3 | 82.251 | 81.329 | -1.12% |
| Direct | Unique or membership | 25/25 | 25/25 | 1941.242 | 1892.254 | -2.52% |
| Direct | Duplicate control | 0/3 | 2/3 | 82.547 | 82.257 | -0.35% |

| Join | Vortex | Probe reads | Probe bytes | Peak reserved bytes, whole query |
| --- | --- | ---: | ---: | ---: |
| 5M inner | Prepared | 611 → 634 | 574,181,420 → 573,039,808 | 55,343,429 → 55,271,907 |
| 5M inner | Direct | 618 → 611 | 554,680,536 → 555,080,268 | 54,888,211 → 54,875,743 |
| 1M full outer | Prepared | 123 → 131 | 115,053,796 → 114,691,852 | 19,786,439 → 19,743,943 |
| 1M full outer | Direct | 124 → 124 | 111,194,592 → 111,194,592 | 19,450,149 → 19,488,805 |

Each format delivered 1,707 probe batches across the 25 requests,
down from 6,770. Each retained 6,769 match frames and 168,194,299
selected-field obligations. A proof can discharge multiple obligations
at once. The shuffled prepared anti join rose from 12.961 to 13.172 ms.
The direct 1M duplicate control rose from 64.776 to 65.240 ms.

Read counts and completed bytes cover the held probe file alone.
They include repeated and coalesced reads. The prepared file used
more reads in both examples. The improvement is in how often the
operator sets up its input. These observations do not establish
less physical I/O. The direct full join reserved slightly more
memory at peak.

## How the operator preserves the result

The [join planner](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate.rs)
checks for a single exact integer-key stage. The
[scan](../../../../shardloom-vortex/src/local_primitive_relational_source_path.rs)
can lend an immutable file batch of up to 8,192 rows when memory,
projection and predicate checks permit it. The
[match owner](../../../../shardloom-vortex/src/local_primitives/native_relational_join_matches.rs)
keeps the original 2,048-row boundaries even with sparse matches.
Ordinary consumption also respects those boundaries if a batch cannot
use direct positions. Serial and parallel probes share these rules.
No field was removed from the [validation list](../scale-review/join-fields.md).

The [fixture](../../../../shardloom-vortex/src/local_primitive_relational_join_aggregate_range_tests.rs)
checks nulls, sparse pages, the last selected invalid value, untouched
invalid values outside the selection, constrained memory, release and
cancellation. With only 4 MiB available, the request kept the smaller
input pages and returned identical results.

### Entry point checks after the timing pass

The release test for [joins across input pages](../../../../python/tests/test_native_grouped_state_binding.py)
found that CLI SQL tied input size to its result sink. With direct column
aliases, all three SQL callers used smaller batches than the DataFrame
and typed relation. The correction on `a0dccb7e4` lets this blocking
reduction borrow the admitted input independently of its output sink.
Simple projections can rename or borrow columns. Filters and computed
expressions retain their evaluation boundaries.

The original and aliased Vortex queries each used three probe batches,
nine match frames and 11,406 matches across CLI SQL, Python SQL,
embedded workflow, DataFrame and typed relation. All five callers also
agreed for Parquet and Arrow IPC. An explicit 512-row limit still
produced 32 batches for the separate 16,384-row Rust fixture.
These were correctness checks. The timings in this report belong
to `1e6c79e3a` alone.

## Separate Parquet probes

These queries do not use the held-file change. The 1M inner join
rose slightly. The movements here and in the duplicate controls give
context for the uncertainty in a single pass.

| Query | Rows | Parent ms | Trial ms | Change | Parent ÷ trial |
| --- | ---: | ---: | ---: | ---: | ---: |
| `inner_join` | 5,000,000 | 24.766 | 24.409 | -1.44% | 1.01× |
| `inner_join` | 1,000,000 | 7.357 | 7.381 | +0.32% | 1.00× |
| `left_join` | 5,000,000 | 26.259 | 25.449 | -3.08% | 1.03× |
| `left_join` | 1,000,000 | 6.336 | 6.236 | -1.58% | 1.02× |

Across all 13 queries per size, engine totals moved from 100.273 to
98.461 ms at 1M and from 324.284 to 318.867 ms at 5M. The original
489 moved from 11.745951 to 11.637208 s. The [workload comparison](../workloads.md)
shows the original workflow down 1.31% and the two SQL-through-Arrow
totals down 1.67% and 1.68%. The equal-weight changes were −1.55% for
public clocks and −1.47% for engine clocks. Only the former determines
retention.

## Check the joins

From this directory, run `python3.13 -IB ../scale-review/held_pages.py`.
It verifies the paired [counter extract](joins.json), including
56 request identities on each build, matching file contracts and unchanged
match and validation counts. With the original packet directories, use
`--extract PARENT TRIAL` and compare stdout with the saved extract.
The [reader](../scale-review/held_pages.py) verifies the compressed
packets, child results, native execution status and clocks during
extraction.

## How to read the tables

The [run record](runs.json) links all 833 successful native requests to
the [interval and ordering parent](../scale-intervals-and-ordering/README.md). Each case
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
python3.13 -IB docs/benchmarks/parquet-arrow-2026-12-21/verify_trials.py held-probe-pages
```

### Comparable formats in seconds


| Clock | Polars Parquet | ShardLoom Parquet | ShardLoom IPC | ShardLoom ORC | ShardLoom direct Vortex | ShardLoom prepared Vortex |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Setup and declaration | 0.052 | 2.774 | 2.773 | 2.799 | 2.801 | 2.779 |
| Engine execution | Unavailable | 3.677 | 3.191 | 4.514 | 4.781 | 4.756 |
| Other work inside `collect()` | Unavailable | 1.135 | 0.892 | 0.922 | 0.978 | 0.971 |
| **Public `collect()`** | **2.043** | **4.812** | **4.083** | **5.436** | **5.759** | **5.727** |
| Result delivery | 7.032 | 0.016 | 0.017 | 0.017 | 0.020 | 0.020 |
| **Complete workflow** | **9.126** | **7.602** | **6.873** | **8.251** | **8.580** | **8.527** |

### 1,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 5.040 | 1.628 | 5.065 | 4.903 |
| Engine execution | 98.461 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 10.303 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 108.763 | 68.758 | Unavailable | Unavailable |
| Arrow export | 2.310 | 0.969 | Unavailable | Unavailable |
| Execution through Arrow | 111.073 | 69.727 | 64.142 | 57.891 |
| SQL through Arrow | 116.113 | 71.355 | 69.207 | 62.794 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 15.590 | 7.784 | 3.854 | 9.117 |
| selective_filter | 4.168 | 4.165 | 4.030 | 4.771 |
| broad_filter | 4.495 | 2.216 | 3.436 | 2.304 |
| low_group | 6.687 | 3.993 | 3.611 | 3.390 |
| high_group | 15.705 | 7.474 | 12.266 | 6.207 |
| multikey_group | 20.195 | 12.191 | 16.132 | 14.600 |
| string_distinct | 6.033 | 13.373 | 2.076 | 2.207 |
| top_k | 17.169 | 5.544 | 5.839 | 5.167 |
| string_filter | 5.116 | 2.478 | 2.989 | 3.106 |
| nullable_agg | 4.344 | 1.970 | 2.800 | 2.241 |
| inner_join | 7.970 | 3.850 | 4.591 | 3.834 |
| left_join | 6.749 | 4.355 | 5.274 | 3.964 |
| window | 1.891 | 1.962 | 2.309 | 1.888 |

Geometric mean versus fastest rival per query = 2.0449×.

### 5,000,000 Parquet rows

| Clock, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| SQL declaration | 4.128 | 0.851 | 5.490 | 2.284 |
| Engine execution | 318.867 | Unavailable | Unavailable | Unavailable |
| Other work inside `collect()` | 6.722 | Unavailable | Unavailable | Unavailable |
| Public `collect()` | 325.589 | 201.724 | Unavailable | Unavailable |
| Arrow export | 2.233 | 1.005 | Unavailable | Unavailable |
| Execution through Arrow | 327.822 | 202.729 | 189.361 | 150.130 |
| SQL through Arrow | 331.950 | 203.580 | 194.850 | 152.414 |

| Query, ms | ShardLoom | Polars | DuckDB | DataFusion |
| --- | ---: | ---: | ---: | ---: |
| scan_sum | 16.334 | 4.184 | 5.645 | 4.270 |
| selective_filter | 7.854 | 5.681 | 8.548 | 7.424 |
| broad_filter | 15.486 | 5.364 | 9.620 | 5.273 |
| low_group | 26.444 | 9.821 | 9.461 | 7.145 |
| high_group | 36.424 | 17.478 | 25.523 | 14.015 |
| multikey_group | 57.741 | 43.826 | 69.191 | 57.473 |
| string_distinct | 15.833 | 69.079 | 4.584 | 6.606 |
| top_k | 68.010 | 16.004 | 18.689 | 15.522 |
| string_filter | 17.434 | 4.216 | 7.256 | 7.994 |
| nullable_agg | 16.279 | 4.681 | 7.641 | 5.770 |
| inner_join | 25.047 | 8.971 | 9.287 | 7.762 |
| left_join | 26.037 | 11.350 | 15.652 | 10.390 |
| window | 3.028 | 2.925 | 3.753 | 2.770 |

Geometric mean versus fastest rival per query = 2.6901×.
