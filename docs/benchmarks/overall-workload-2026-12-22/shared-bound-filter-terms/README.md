# Bind literal bounds and evaluate remaining comparisons together

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain under the Parquet rule.** All 444 answers matched.
The 111 Parquet workflows took 33.228 ms less. Engine time fell
on Parquet, direct Vortex and ORC. Arrow IPC was slower on 95
of 111 calls and its increase exceeded those three gains. The total
engine time across all inputs rose by 224.684 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.062068 | 4.026145 | 4.461359 | 4.428131 |
| Direct Vortex | 6.948437 | 6.941303 | 7.469288 | 7.464531 |
| ORC | 5.510959 | 5.471307 | 5.902878 | 5.860122 |
| Arrow IPC | 3.500695 | 3.808088 | 3.891741 | 4.222040 |

Revision `431e958e5d211b771f251e02874a03c1a349bbf5` compared with
[Packed join ranks](../shared-shared-packed-rank/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[Paired changes](comparison.md) · [Every call](pairs.csv) ·
[Input identities and peak native reservations](paired_resources.json)

The parent could place a row comparison above a scan before seeing
literal bounds in the same filter. A later bound in that conjunction
then missed source pruning. The binder now holds up to four eligible
column comparisons per join side for one typed block. On a standalone
scan it submits the literal terms together under one lowering grant.
A reader may still decline the entire bound. All remaining comparisons
use the existing filter evaluator.

The [earlier experiment](../shared-crossed-source-filters/README.md)
traversed previously installed operators. This change stays within one
conjunction. Terms must have a typed recipe and compatible, unrestricted
storage. Independent filters, callbacks, limits, offsets, computed
projections and fallible expressions keep their order.

- The parent read all eight regions in the join control and all
  four in the single scan. This build reads two and one respectively.
  The five public interfaces agreed on a mixed filter with duplicate
  keys and NULLs. All 130 focused tests passed, including swapped
  aliases, a middle NULL, late overflow, invalid floating values,
  explicit limits and credit release.
- Across 192 held-out join calls at 64 MiB with one and four workers,
  96 placed bounds last. On those calls, Parquet delivered 758,870
  rows instead of 2,429,716. Each of the other three inputs delivered
  784,564 instead of 2,526,480. All 192 corresponding single-scan
  cases agreed. When bounds came last, each input delivered 619,372
  rows instead of 2,361,288. The respective peaks for the two sets
  stayed at 21,401,263 and 21,351,529 native bytes. These controls
  cover sorted, shuffled and skewed data with NULLs, broad, selective
  and empty ranges.
- All 55 checks passed, including workspace formatting, Clippy and
  tests, 1,974 selected native tests with six ignored, 66 CLI tests,
  the installed package and 26 supplemental surface checks.
- The date-range join fell from 92.501 to 58.978 ms on Parquet,
  124.118 to 116.454 on direct Vortex, 118.439 to 85.113 on ORC
  and 87.765 to 56.407 on IPC. The IPC median paired engine change
  across all 111 calls was +0.824 ms. Its largest increases were a
  point lookup (+38.46 ms) and two wide scans (+32.55 and +28.16 ms).
  Those statements have no mixed filter. This single observation
  cannot explain the broad IPC increase. Compare the next independent
  pass and retain these measurements unchanged.

The subsets above the family rows overlap them. Only the final row
counts each statement on each input once.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Date bounds and paired comparisons | 4 | 422.822 | 316.951 |
| Other selective joins | 16 | 1,739.160 | 1,751.892 |
| Selective key chain | 4 | 615.993 | 615.894 |
| Two grouped star joins | 8 | 632.324 | 640.155 |
| Two fanout joins | 8 | 501.924 | 511.929 |
| Other grouped dimension joins | 8 | 396.574 | 399.068 |
| Mixed range and membership joins | 4 | 450.741 | 461.025 |
| Paired text alternatives | 4 | 364.310 | 363.201 |
| Wide integer Top-K | 12 | 922.714 | 939.264 |
| Joins | 96 | 4,152.687 | 4,197.511 |
| TPC-H | 88 | 7,581.443 | 7,544.801 |
| Grouping | 100 | 3,613.567 | 3,651.799 |
| Top-K | 36 | 2,002.021 | 2,047.468 |
| Lookups | 36 | 1,082.498 | 1,137.739 |
| Wide scans | 16 | 432.349 | 506.696 |
| Filters | 40 | 641.041 | 640.195 |
| Distinct | 20 | 248.127 | 249.153 |
| Sets | 8 | 185.498 | 187.412 |
| Windows | 4 | 82.927 | 84.069 |
| All queries | 444 | 20,022.159 | 20,246.842 |
