# Follow exact sliced and chunked group keys through shared joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. The new reader admitted sliced
date keys on the release build. Vortex Q03 fell from 215.778 to
148.030 ms. The decision uses the complete Parquet workflow, which
rose by 19.569 ms. Combined engine time rose by 27.480 ms. Keep the
prior reference. One observation per call cannot establish how much
of the movement came from run-to-run variation.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.199605 | 4.210307 | 4.589339 | 4.608908 |
| Direct Vortex | 6.927321 | 6.914312 | 7.443483 | 7.436696 |
| ORC | 5.617440 | 5.666141 | 6.006161 | 6.053611 |
| Arrow IPC | 3.630572 | 3.611658 | 4.024708 | 3.998724 |

Revision `033ae6b0d4ced54545843208f1912b985998f485` compared with
[Carried group keys](../shared-carried-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The prior join accepted a single extension array. The release client
split the filtered column across 298 batches. One slice covered parts
of two date arrays. Looking through just one outer slice still missed
the direct group update. The trial walked only chunk and slice
coordinates, coalescing adjacent intervals of the same immutable
owner. It kept validity and filter coordinates on the original leaf,
charged the largest underlying page, and bounded depth and fanout.

- The original single-slice test failed on the parent. The extended
  test checks every nullable day across a chunk boundary, including
  an empty child and a repeated interval. The pressure test covers
  one logical row on a 4,096-row encoded page. Excessive nesting
  and fragmentation declined before publishing any prepared key.
- On the separate release control all four inputs processed 144,965
  matches and 485,491 validated cells into 25,298 groups directly.
  Vortex had reported zero direct groups on the parent. All 32
  independent join controls agreed. The 238 focused tests, 1,921
  native tests with six ignored, 65 CLI tests, workspace gates and
  release checks passed. Worker profiling remained paused.
- Vortex Q03 peak native reservations were 70,873,246 bytes before
  and 71,449,086 after. The largest reservation on a 256 MiB request
  was 58,935,010 before and 58,990,695 after. These figures
  measure live grants. Process memory was outside this check. The other Vortex requests together
  rose by 54.740 ms. The four ORC wide scans still took less than
  one millisecond combined.

The first five rows are overlapping subsets of the families below.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Chained date and decimal grouping | 4 | 437.412 | 372.550 |
| Other grouped join chains | 12 | 1,523.924 | 1,523.576 |
| Two grouped star joins | 8 | 990.571 | 993.197 |
| Two fanout joins | 8 | 539.168 | 539.414 |
| Wide integer Top-K | 12 | 913.766 | 919.469 |
| Joins | 96 | 4,437.406 | 4,443.510 |
| TPC-H | 88 | 7,736.755 | 7,744.645 |
| Grouping | 100 | 3,561.469 | 3,567.075 |
| Top-K | 36 | 1,984.853 | 1,994.298 |
| Lookups | 36 | 1,078.651 | 1,075.921 |
| Wide scans | 16 | 426.113 | 427.780 |
| Filters | 40 | 637.823 | 638.691 |
| Distinct | 20 | 244.503 | 245.011 |
| Sets | 8 | 184.414 | 183.079 |
| Windows | 4 | 82.950 | 82.408 |
| All queries | 444 | 20,374.937 | 20,402.417 |
