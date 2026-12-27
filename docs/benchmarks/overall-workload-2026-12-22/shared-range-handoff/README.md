# Share reduction handoffs and retain replay owners

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop.** All 444 answers passed. Parquet took 6.400982 s from SQL
through Arrow, up 11.114 ms from `fbe4a4eb6`. Keep the parent for
the next trial.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.984129 | 5.997128 | 6.389868 | 6.400982 |
| Direct Vortex | 10.997240 | 10.925469 | 11.514175 | 11.443941 |
| ORC | 8.936523 | 8.878562 | 9.318745 | 9.268778 |
| Arrow IPC | 5.837249 | 5.870374 | 6.225823 | 6.263114 |

Revision `9818a40e7b70420ae9f82696a45c0ddf1aaffed3` compared with
[shared reduction claims](../shared-reduction-claims/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

This trial let a worker accept another reader's completed input
for a bounded reduction. It also admitted a retained replay owner
when its live credit could follow the worker. The caller still owned
ordered publication. Early termination had to wake both sides of a
pending handoff and drain all work before returning.

The [CPU check](../worker-scaling-handoff/README.md) verified all
1,332 answers. Four workers used 84.4% of their allowance and
automatic used 67.5%. Automatic took 0.21 s longer than the retained
parent across all four inputs. The higher peak worker count on ORC
did not carry through to a higher average.

Keep the trial separate from the [full parent trace](../worker-entire-study/README.md).
Test the cost of repeated computation and ordered delivery separately.
A later replay trial can change ownership without changing the
scheduler at the same time.
