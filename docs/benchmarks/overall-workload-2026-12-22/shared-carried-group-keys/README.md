# Reuse sealed keys and carry checked group domains across joins

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain.** All 444 answers matched. Parquet SQL through Arrow fell
by 19.669 ms. Combined engine time fell by 54.008 ms. The small
movements in this single pass cannot establish repeatability. The
direct Vortex date grouping still missed the new path on the Python
release control. Its specific performance gap remains open.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.215122 | 4.199605 | 4.609008 | 4.589339 |
| Direct Vortex | 6.968995 | 6.927321 | 7.487379 | 7.443483 |
| ORC | 5.629315 | 5.617440 | 6.019617 | 6.006161 |
| Arrow IPC | 3.615513 | 3.630572 | 4.008609 | 4.024708 |

Revision `99282362244e3d518e74c858f551e42d7369dd06` compared with
[Exact source integer aggregates](../shared-exact-source-integer-aggregates/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

An intervening join can retain a group key from its sealed build.
The column, extent and prepared key come from the same native batch.
A complete storage proof covers plain or filtered integer pages,
unpatched packed values, a single global frame of reference and
admitted temporal storage. A constant run keeps one value and its
original logical length. Every segment must qualify before publication.
Incomplete, restricted or oversized domains keep the ordinary selection.

- The native control with nullable days, repeated group labels and
  duplicate matches agreed at one and four workers. Four workers
  grouped 32,763 rows directly. Other controls checked cancellation,
  short memory grants, empty tails and a late patched page.
- All 32 independent join controls matched on answers, match counts,
  validated cells and aggregate rows. The release checks also covered
  48 separate nullable decimal pages, the public interfaces, shared
  workers and exact scalar statistics. The focused suite passed 236
  tests, the broad native profile passed 1,919 with six ignored and
  the CLI profile passed 65. The workspace and packaging checks passed.
- A temporary native probe grouped 25,298 rows directly in the chained
  date control. The Python release control on the same file still
  recorded zero direct groups on Vortex. Its first build split 591,275
  rows over 298 batches. A separate unscored check located the decline
  at an outer slice around the temporal extension. The timed Vortex
  Q03 rose by 4.401 ms. Follow up on that exact representation before
  claiming the direct route works across entry points.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Chained date and decimal grouping | 4 | 431.095 | 437.412 |
| Other grouped join chains | 12 | 1,528.667 | 1,523.924 |
| Two grouped star joins | 8 | 995.335 | 990.571 |
| Two fanout joins | 8 | 538.416 | 539.168 |
| Wide integer Top-K | 12 | 914.771 | 913.766 |
| Joins | 96 | 4,461.966 | 4,437.406 |
| TPC-H | 88 | 7,749.351 | 7,736.755 |
| Grouping | 100 | 3,571.846 | 3,561.469 |
| Top-K | 36 | 1,988.210 | 1,984.853 |
| Lookups | 36 | 1,079.747 | 1,078.651 |
| Wide scans | 16 | 429.913 | 426.113 |
| Filters | 40 | 636.618 | 637.823 |
| Distinct | 20 | 244.163 | 244.503 |
| Sets | 8 | 184.534 | 184.414 |
| Windows | 4 | 82.597 | 82.950 |
| All queries | 444 | 20,428.945 | 20,374.937 |

The first five subsets overlap the family rows. Arrow IPC Q19 had the
largest individual increase at 7.6 ms. The CSV includes every change.
Worker utilization and competitor measurements remain paused.
