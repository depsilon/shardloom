# Combine join membership with live scan masks in native words

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the scan change.** All 444 answers matched. Total engine
time across the four inputs fell by 108.325 ms. The 111 Parquet
workflows took 11.847 ms more. Keep the previous implementation.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.053979 | 4.060591 | 4.451159 | 4.463006 |
| Direct Vortex | 6.891611 | 6.877602 | 7.411299 | 7.400161 |
| ORC | 5.528202 | 5.490576 | 5.913700 | 5.883591 |
| Arrow IPC | 3.541357 | 3.478056 | 3.929952 | 3.870889 |

Revision `15fcc6d0e59a0579511ab4276ef1f71acbd8d204` compared with
[Complete dimension matches](../shared-complete-dimension-matches/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The candidate processed a scan selection in words of 64 positions.
A full word of non-null signed keys could borrow the underlying slice.
For a sparse mask only the live positions reached the exact lookup or
hash. The scan kept its original row coordinates. The first rejection
required a bitmap lease, and a declined lease left exact work at the join.

- A control compared 300 combinations of row count, nulls, mask
  alignment and partially applicable restrictions with an independent
  per-row answer. It tested empty words, repeats, shifted masks and
  release after the last owner. Other cases covered the signed limits.
- With 1,199 mixed keys, two filters left 86 non-null text values to
  hash and no hash slots. The previous scan already skipped rejected
  values. This check guards that behavior and measures no saving.
- Independent fixtures kept all 288 ordered-join answers, key counts,
  ordered rows and directory bytes. All 192 chain answers, match counts,
  validated cells and aggregate rows agreed. Both fixtures included
  all four inputs at one and four workers. The ordered controls peaked
  at 9,593,892 reserved bytes in both builds.
- All 49 validation stages passed. The focused suite passed 312 tests.
  After a lint cleanup, 81 focused tests passed again. Workspace tests
  passed along with 1,971 native tests (six ignored), 66 CLI unit tests
  and 75 public checks. No CPU study or new rival pass ran.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Filtered keys in a long join chain | 4 | 645.950 | 645.567 |
| Other joins with ordered keys | 20 | 2,151.687 | 2,119.154 |
| Two grouped star joins | 8 | 631.831 | 624.571 |
| Chained date and decimal grouping | 4 | 440.874 | 436.501 |
| Additional grouped join chains | 16 | 1,889.465 | 1,866.801 |
| Date range after row comparisons | 4 | 423.223 | 418.042 |
| Two fanout joins | 8 | 500.388 | 496.663 |
| Other grouped dimension joins | 8 | 411.253 | 396.827 |
| Mixed range and membership joins | 4 | 445.198 | 443.651 |
| Other multi-input reductions | 32 | 3,552.694 | 3,511.660 |
| Paired text alternatives | 4 | 363.893 | 355.449 |
| Other grouped join chains | 12 | 1,525.572 | 1,511.353 |
| Wide integer Top-K | 12 | 928.825 | 928.121 |
| Joins | 96 | 4,152.080 | 4,076.352 |
| TPC-H | 88 | 7,589.158 | 7,501.281 |
| Grouping | 100 | 3,590.052 | 3,618.393 |
| Top-K | 36 | 2,003.595 | 2,006.794 |
| Lookups | 36 | 1,086.569 | 1,103.209 |
| Wide scans | 16 | 444.388 | 440.400 |
| Filters | 40 | 635.813 | 640.764 |
| Distinct | 20 | 246.633 | 249.960 |
| Sets | 8 | 183.887 | 185.930 |
| Windows | 4 | 82.975 | 83.741 |
| All queries | 444 | 20,015.149 | 19,906.825 |

Subsets overlap. The four-input totals for joins and TPC-H fell by
75.728 and 87.877 ms, respectively. Grouping increased by 28.341 ms.
Parquet joins rose by 2.460 ms. The one pass cannot separate the
effect of the change from unrelated variation. The parent remains
the [retained comparison](../shared-complete-dimension-matches/comparison.md).
