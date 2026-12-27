# Merge ordered join directories from workers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `5d9e2e18e`.** All 444 answers passed. The Parquet workflow
increased by 14.268 ms. Keep the [nested input build](../shared-prefilled-ranges/README.md).
The separate [CPU check](../worker-scaling-nested/README.md) measured that retained build.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 6.361249 | 6.375128 | 6.763222 | 6.777490 |
| Direct Vortex | 11.298203 | 11.262729 | 11.811567 | 11.774833 |
| ORC | 9.289753 | 9.234331 | 9.671513 | 9.618430 |
| Arrow IPC | 5.971542 | 5.969710 | 6.360772 | 6.353764 |

Revision `5d9e2e18ea4eeb040a8712e316dc2c6dc52e0d08` compared with
[shared prefilled ranges](../shared-prefilled-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

Workers built local directories for sorted signed keys. The merge joined
offset bitmaps and reconciled equal keys across range boundaries, including
hot groups. Missing proofs and local memory declines kept the complete
build available for ordinary sealing. Tests covered both sort directions,
gaps, duplicate keys, late NULLs, cancellation and outer completion.
In the two-lane fixture the coordinator revisited 16,384 keys on the
parent. It examined only its own 8,192 after this change.

The 84 independent operator controls matched the parent's recorded join
work, including index sizes and probe counts. The combined engine time
of Q03, Q05 and Q10 fell from 545.425 to 521.660 ms on Parquet, from
704.520 to 677.796 ms on direct Vortex, from 627.113 to 615.335 ms on
ORC and from 386.403 to 368.959 ms on IPC. Those are subsets of a
single pass. The full Parquet workflow still decides retention. Any
new trial needs a different approach to serial work after the scan.
