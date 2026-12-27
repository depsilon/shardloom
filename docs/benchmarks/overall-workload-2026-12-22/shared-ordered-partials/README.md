# Append proven decimal group ranges at their common boundary

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 3.829 ms. That difference is small for a single
pass. The direct Vortex engine total rose 11.181 ms.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.514381 | 7.512482 | 7.908729 | 7.904900 |
| Direct Vortex | 13.010394 | 13.021574 | 13.518414 | 13.527382 |
| ORC | 11.474111 | 11.458734 | 11.853620 | 11.843339 |
| Arrow IPC | 7.011963 | 7.007699 | 7.388293 | 7.383069 |

Revision `322450af000185aab0c220271e104404fbdcb441` compared with
[shared witness ranges](../shared-witness-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The group directory reuses the same signed order proof as the
[existence checks](../shared-witness-ranges/README.md).
The [aggregate](../../../../shardloom-vortex/src/local_primitives/native_relational_aggregate.rs)
combines the one possible common group and appends the remaining decimal
SUM and AVG totals in bounded chunks. It transfers the owned key batches
with their reservations. Both inputs must have checked monotone keys.
The engine retains exact group lookup when order changes. Mixed measures
and distinct values keep their original state and ordinal mapping.

| Q18 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 165.029 | 444.121 | 245.401 | 145.633 |
| Trial | 148.112 | 423.065 | 215.469 | 125.561 |

All 20 independent checks per input passed. The Parquet control again
merged 1,220,003 local groups into 1,220,000 completed groups from four
workers. The test fixture checked ascending and descending inputs with
both signed endpoints, an entire worker of equal keys, NULL totals, an
independent suffix and a late reversal. It compared each intermediate
group, sum and mean against serial output and counted two shared
boundaries and 248 appended groups.
