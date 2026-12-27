# Share unused workers across long reduction ranges

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `f71a427bf`.** All 444 answers passed. Across 111 calls,
Parquet took 27.528 ms longer than the retained build. ORC saved
96.370 ms and direct Vortex saved 84.682 ms. IPC took 51.097 ms
longer. The retained reference remains `09ac587e2`.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.991949 | 6.021288 | 6.390502 | 6.418030 |
| Direct Vortex | 10.847347 | 10.759327 | 11.358993 | 11.274310 |
| ORC | 8.870127 | 8.775908 | 9.255703 | 9.159333 |
| Arrow IPC | 5.740369 | 5.792571 | 6.127430 | 6.178527 |

Revision `f71a427bf5e62a45a82487bf4a0d51c7c8a14699` compared with
[shared window ranges](../shared-window-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The trial let a free worker read the next batch from any eligible
long range. Each range kept its own cursor, one pending batch at
most and one ordered reduction. The consumer could keep reading
when no worker was available. Helpers shared the existing grant,
memory reservations and cancellation scope.

The uneven ORC fixture had three stripes of 196,613 rows and a tail
of 99 rows. The checks compared 138 groups with serial execution,
including nulls, ordering, row counts and bytes read. The worker
controls also covered cancellation, a disconnected cursor, errors,
idle workers and one worker serving multiple ranges.

The separate [CPU check](../worker-scaling-pipeline/README.md)
found a larger change for ORC than for the other inputs. The
automatic ORC calls used 56.9% of the available cores, up from 54.4%.
This observation suggests testing the supply of batches to workers
on long ranges. It does not establish a repeatable speedup.
