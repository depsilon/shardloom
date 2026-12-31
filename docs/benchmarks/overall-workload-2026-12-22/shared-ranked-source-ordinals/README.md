# Reuse the shared winning order and compact source positions for ranked reads

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers matched. The Parquet workflow rose by
198.091 ms. Across the four inputs Top-K engine time rose by 65.610 ms.
The other families also slowed in this observation. The trial cannot
isolate the cause of that wider change. Retain the carried group keys
reference and move on to selective reads.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 4.199605 | 4.359209 | 4.589339 | 4.787430 |
| Direct Vortex | 6.927321 | 7.144666 | 7.443483 | 7.686879 |
| ORC | 5.617440 | 5.821233 | 6.006161 | 6.230542 |
| Arrow IPC | 3.630572 | 3.772416 | 4.024708 | 4.188157 |

Revision `cc9fa78b3cd8505682c6d7c954805f764e3a2f56` compared with
[Carried group keys](../shared-carried-group-keys/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The shared rank operator already orders the winning keys. This trial
kept that order through the second read. It supplied a checked Vortex
sequence for unit-step row numbers, kept a permutation from rank to
source order and delivered the selected fields without sorting again.
A repeated alias could borrow a winning key instead of copying it.

- A million-position sequence under a 2 MiB grant exercised repeated
  positions and values through `u64::MAX`. The parent declined direct
  gathering for that input. The tests checked every permutation from
  zero through seven rows, duplicate coordinates, incomplete delivery,
  cancellation and release. A Parquet alias control reused 16 ranks
  and 32 projected key cells. A Vortex control reused 34 ranks and
  102 projected key cells.
- Each build returned the expected 96 answers for six separate selection
  shapes on four inputs at one and four workers, with first and repeated
  calls. The 133,201-row fixture had late winners, aliases, ties, missing
  values and a filter. The source-demand counters showed no change in
  read bytes or decoded rows where available. For the one-worker Parquet
  projection with 140 winners the ordering copy counter fell from
  25,390 to 23,112 bytes. That local reduction did not improve the
  complete workload. No additional ORC reader changes were in this run.
- The focused profile passed 153 tests. The broader native profile
  passed 1,925 with six ignored. The CLI profile passed 65. Workspace
  and installed checks passed, including 50 public tests and 25 more
  join, ranking and provider tests. Independent controls verified 32
  join answers, 56 source totals and 48 decimal page cases.

| Query subset across four inputs | Calls | Prior engine, ms | Trial engine, ms |
| --- | ---: | ---: | ---: |
| Wide integer Top-K | 12 | 913.766 | 944.068 |
| Filtered Top-K | 16 | 784.322 | 809.908 |
| Chained date and decimal grouping | 4 | 437.412 | 449.865 |
| Other grouped join chains | 12 | 1,523.924 | 1,585.635 |
| Two grouped star joins | 8 | 990.571 | 1,015.776 |
| Two fanout joins | 8 | 539.168 | 559.025 |
| Joins | 96 | 4,437.406 | 4,623.639 |
| TPC-H | 88 | 7,736.755 | 7,965.841 |
| Grouping | 100 | 3,561.469 | 3,680.089 |
| Top-K | 36 | 1,984.853 | 2,050.463 |
| Lookups | 36 | 1,078.651 | 1,134.470 |
| Wide scans | 16 | 426.113 | 462.126 |
| Filters | 40 | 637.823 | 653.488 |
| Distinct | 20 | 244.503 | 252.943 |
| Sets | 8 | 184.414 | 190.275 |
| Windows | 4 | 82.950 | 84.192 |
| All queries | 444 | 20,374.937 | 21,097.524 |

The specific subsets overlap their family totals. Each family row
counts each statement once per input. The total covers 444 calls.
