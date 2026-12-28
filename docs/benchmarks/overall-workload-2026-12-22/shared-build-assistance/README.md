# Overlap credited join builds with independent readers

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `e5a7f435a`.** All 444 answers passed. Parquet took
95.124 ms longer from SQL through Arrow. The four-input total rose by
396.466 ms. Keep the [shared ordering build](../shared-order-ranges/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.265977 | 5.354392 | 5.668800 | 5.763924 |
| Direct Vortex | 8.334435 | 8.541758 | 8.857795 | 9.069925 |
| ORC | 7.467555 | 7.545575 | 7.862577 | 7.940586 |
| Arrow IPC | 4.960082 | 4.963901 | 5.355324 | 5.366527 |

Revision `e5a7f435a27efccb3297ce2b7378a9646c2d490c` compared with
[shared order ranges](../shared-order-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-costs/README.md) showed long join
builds with fewer physical readers than workers. This trial let a spare
worker take ownership of an independent reader's current build state
while the reader advanced. It used the existing exchange, one state
per physical range, and the same ordered completion. Both retained
rows and membership builds required reader and directory credits.
Borrowed payloads and recording scans stayed with their owner.

A two-range fixture with a duplicate at the boundary, a null and a
reversal checked left, semi and anti results. Four workers admitted
two helpers. Two admitted none. Admission did not guarantee overlap.
Read counts and the number of detached rows stayed fixed. The grant
tests also covered a budget that could pay for only one more worker.

The six inspected TPC-H cases (Q03, Q05, Q10, Q12, Q13 and Q22) each
took longer across the four inputs. All four complete workflows also
took longer. These single observations cannot distinguish handoff
overhead from other variation. The Parquet loss ended the trial before
a separate CPU run.
