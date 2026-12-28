# Avoid redundant progress checks in shared row operations

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain `fb962db69`.** Parquet SQL through Arrow fell from
6.367578825 s to 6.093148457 s across 111 requests. All four
inputs improved, from 32.430572530 s to 31.425214414 s in total.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.964179 | 5.697568 | 6.367579 | 6.093148 |
| Direct Vortex | 10.602751 | 10.354524 | 11.115053 | 10.864180 |
| ORC | 8.510793 | 8.244416 | 8.900317 | 8.631040 |
| Arrow IPC | 5.652047 | 5.444259 | 6.047623 | 5.836847 |

Revision `fb962db69baa1bc8ddf08d8a52072e64ba3ebd38` compared with
[shared live reductions](../shared-live-reductions/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The group and join loops already check cancellation before and during
a batch. Use those boundaries for short lookups in the shared row
index. Keep checks during long collision chains and before publishing
new keys, duplicate links or replacement storage. Standalone lookups
still check on entry and exit. Numeric DISTINCT counts visited entries
while regrouping keys, including iterations without a swap.

Focused tests cover collisions, cancelled or expired work, directory
growth and release of the memory grant. The ordinary independent
decimal, ordering, set and four-input fixtures also passed.

| Family across four inputs | Prior SQL through Arrow, s | Current, s |
| --- | ---: | ---: |
| Joins | 7.54946 | 7.23523 |
| DISTINCT | 0.72960 | 0.48276 |
| Grouping | 5.32166 | 5.12158 |
| TPC-H | 10.99642 | 10.77792 |

These totals use all requests, including the independently verified
cast. The [CPU study](../worker-scaling-progress/README.md#cpu-use-by-family-and-input)
used a separate run on the same build. The whole-workload CPU goal
remains open.
