# Grouped distinct counts with complete integer pairs

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop the change.** All 444 answers verified. On Parquet the complete
111-request workflow rose by 33.194 ms against the retained arithmetic
build. Q16 improved on each input but did not cover the increase elsewhere.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 9.383148 | 9.411279 | 9.773576 | 9.806771 |
| Direct Vortex | 16.313340 | 16.287677 | 16.820128 | 16.795340 |
| ORC | 13.637922 | 13.639434 | 14.017951 | 14.021001 |
| Arrow IPC | 8.874339 | 8.819483 | 9.248997 | 9.195828 |

Revision `94b83a9a895bb5e4e18954a9e4cc6b45bd0d7afb` compared with
[typed decimal arithmetic](../typed-decimal-arithmetic/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The candidate paired the existing group ordinal with the exact integer
value in a private directory for each distinct measure. On a worker
merge the source ordinal first moved into the destination group space.
Only a newly inserted pair contributed to the result. The test included
duplicate dictionary aliases, nullable composite groups, filters, repeats,
signed and unsigned limits, a remapped group order and reservation denial.

| Q16 engine, ms | Parquet | Direct Vortex | ORC | Arrow IPC |
| --- | ---: | ---: | ---: | ---: |
| Parent | 81.470 | 79.773 | 81.479 | 77.149 |
| Trial | 77.341 | 79.596 | 77.470 | 71.833 |

These are individual observations. The saved result does not isolate
the cost of the directory from the rest of the grouping or join. Keep
the existing exact grouped set and scalar integer membership.
