# Reuse worker credits for exact grouped reductions

[Timing breakdown](timings.md) · [All 111 requests](cases.csv) ·
[Build and input identities](environment.json) ·
[Replay instructions](../../../../benchmarks/traditional_analytics/query_surface/overall_workload/README.md)

**Drop `eedc16e8b`.** All 444 answers passed. The 111 Parquet workflows
took 156.923 ms longer. The four-input total rose from 27.745 to
28.090 seconds. Keep the [shared ordering build](../shared-order-ranges/README.md).

| Input | Prior engine, s | Trial engine, s | Prior SQL through Arrow, s | Trial SQL through Arrow, s |
| --- | ---: | ---: | ---: | ---: |
| Parquet | 5.265977 | 5.407743 | 5.668800 | 5.825723 |
| Direct Vortex | 8.334435 | 8.406386 | 8.857795 | 8.940002 |
| ORC | 7.467555 | 7.541671 | 7.862577 | 7.934776 |
| Arrow IPC | 4.960082 | 4.985849 | 5.355324 | 5.389521 |

Revision `eedc16e8b7cd1001d303837335f5b6f23f04c40d` compared with
[shared order ranges](../shared-order-ranges/README.md). Each input ran once per statement.
The 111 include the independently verified truncating cast for
`monthly_like`. The four-engine comparison uses 109 common answers
and reuses the local Polars, DuckDB and DataFusion results. Session
setup and input preparation are outside the decision clock.

## What the controls show

The [worker trace](../worker-stage-costs/README.md) found uneven
finish times in grouped scans and joins. The candidate split eligible
exact groups into two windows of whole source units using the existing
bounded dispatcher. The oldest result released its credit before another
range could start. First recordings, streaming cursors, ordered group
directories and non-exact reductions kept their original schedules.

The compressed IPC control returned the same ordered groups as the
serial request through four tasks on two lanes, reading all 13 batches
once. Tests checked physical boundaries, a depleted budget, an earlier
receiver error followed by a worker failure, full credit return and retry.

All four input totals rose. Across the four inputs, grouping took 56.7 ms
longer and TPC-H took 229.7 ms longer. Joins took 26.6 ms less. A single
observation cannot attribute shifts on unchanged paths to the candidate.
The maintainer stopped the separate CPU check after the workflow loss.
The one-worker Parquet control completed and the four-worker run stopped
partway through. The partial record remains unscored. No utilization
comparison is available for this change.
