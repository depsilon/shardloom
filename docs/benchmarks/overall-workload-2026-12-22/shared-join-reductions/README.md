# Reduce calculated join outputs in their probe ranges

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Retain the change.** All 444 answers matched. The complete Parquet
workflow improved by 313.349 ms. Engine totals fell on every input.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 7.897156 | 7.580511 | 8.290313 | 7.976965 |
| Direct Vortex | 13.567452 | 13.094047 | 14.076166 | 13.602466 |
| ORC | 12.293003 | 11.523649 | 12.680052 | 11.908135 |
| Arrow IPC | 7.379726 | 7.086374 | 7.760261 | 7.467485 |

Revision `df60ce386ec78edcf5dd6b3d9be18244896dceb9` compared with
[shared resident ranges](../shared-resident-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [join stage](../../../../shardloom-vortex/src/local_primitive_relational_join_stage.rs)
keeps row-local predicates and projections on the probe ranges when
aggregate partials combine exactly. Position-based reductions retain
priority. If the source cannot lend independent ranges, the original
probe uses the completed build. The coordinator appends unmatched build
rows once and checks output precision during finalization.

| Parquet engine, ms | Q12 | Q14 | Q19 |
| --- | ---: | ---: | ---: |
| Parent | 183.241 | 265.238 | 257.049 |
| Trial | 108.868 | 148.571 | 139.079 |

All three also improved on direct Vortex, ORC and IPC. Independent Parquet
controls changed from no range partials to four each. Q12 merged eight
partial groups into two. Q14 and Q19 each merged four into one. The
controls verified 20 answers per input. Tests crossed 128-bit decimal
limits on both sides of a merge, preserved unmatched outer rows and checked
one global limit spanning two ranges. Floating sums retain input order.
