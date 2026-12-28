# Coordinate the native Arrow and Vortex providers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Timing decision — drop.** Parquet took 79.060 ms longer across 111
requests. All 444 answers passed. Keep this as the initial integration
observation and compare subsequent candidates to their actual parents.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.413257 | 5.484385 | 5.814554 | 5.893614 |
| Direct Vortex | 10.157588 | 9.695882 | 10.665859 | 10.217062 |
| ORC | 7.743811 | 7.678421 | 8.131194 | 8.073486 |
| Arrow IPC | 5.076443 | 5.068589 | 5.463394 | 5.463095 |

Revision `79c6e85d64003238553cd3e4c55120745fd3a5ef` compared with
[shared row extents](../shared-row-extents/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

[The provider review](../../../dependencies/vortex-upstream-review.md)
covers the shared dependency graph. Retain required-field validation
for Arrow dictionaries and runs, including nested values. Use the
provider's stored integer width when reading decimal parts. Preserve
the native compute boundary and report unsupported cases explicitly.

The four inputs together used 427.743 ms less time. Direct Vortex
accounted for a 448.797 ms decrease. A separate profile identified
repeated resolution of projected decimal fields during indexed reads.
The [indexed field trial](../indexed-record-fields/README.md) checks
that change against the same reference.
