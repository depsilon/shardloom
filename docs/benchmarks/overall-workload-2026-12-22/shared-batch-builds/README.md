# Join builds over one physical region

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `9b6171fc3`.** All 444 answers passed. The 111 Parquet
requests took 39.151 ms longer from SQL to Arrow. Keep `09ac587e2`
as the reference.

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.991949 | 6.026619 | 6.390502 | 6.429653 |
| Direct Vortex | 10.847347 | 10.806425 | 11.358993 | 11.317352 |
| ORC | 8.870127 | 8.903492 | 9.255703 | 9.293467 |
| Arrow IPC | 5.740369 | 5.842135 | 6.127430 | 6.227319 |

Revision `9b6171fc32fbcf4755102a6c33923fc010be6418` compared with
[shared window ranges](../shared-window-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

One independent cursor supplied owned batches to the same workers
that prepare retained join records and signed membership summaries
across physical ranges. The caller merged results in source order.
A single reader produced no additional physical range tasks, and
the operator count used real input batches, independent of the
aggregate counters.

An independent fixture used 98,327 keys, with duplicate matches,
a late reversal, a null and unmatched probes. It checked left,
semi and anti joins with one, two and four workers. The Q16 control
used three source workers on both Parquet and ORC. Its peak operator
count rose from three to four. The build kept the same 24,596 rows.

| Q16 engine, ms | Prior | Trial |
| --- | ---: | ---: |
| Parquet | 81.823 | 72.337 |
| Direct Vortex | 72.141 | 71.586 |
| ORC | 81.789 | 70.643 |
| Arrow IPC | 68.752 | 69.478 |

The [CPU check](../worker-scaling-builds/README.md) measured
the same build separately. Automatic used more CPU on Q16 than
four workers and took longer across the four inputs.
